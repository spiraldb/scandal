//! One scheduled transition of a worker, read, task or control.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Waker;

use scandal::io::{ByteRead, DispatchPriority, PhysicalReadResult};
use scandal::operator::ComputeWork;
use scandal::operator::scan::ScanWorkerProgress;
use vortex_array::buffer::BufferHandle;
use vortex_error::{VortexError, vortex_err};

use super::super::generate::Choices;
use super::super::{Budget, Check, Control, Finding, Kind};
use super::{Action, Actor, Bell, Host, Observed, Read, ScanWorker, State, Task, Worker};

impl Worker {
    fn scan(&mut self) -> &mut ScanWorker {
        match self {
            Self::Scan(w) => w,
            #[cfg(feature = "merge")]
            Self::Op(_) => unreachable!("operators only poll"),
        }
    }
}

impl Host<'_> {
    /// A host stops driving a worker that reports an error.
    pub(super) fn failed(&mut self, id: usize, error: VortexError) -> Observed {
        self.actors.remove(&id);
        self.tasks.retain(|_, (issuer, _)| *issuer != id);
        self.failure.reported.get_or_insert(error.to_string());
        Observed::Error
    }

    pub(super) fn issue_compute(&mut self, id: usize, work: ComputeWork) -> Observed {
        let ticket = self.next_ticket;
        self.next_ticket += 1;
        let row = work.delivery_row_start();
        self.tasks.insert(ticket, (id, Task::Issued(work)));
        Observed::Compute { ticket, row }
    }

    /// Called only after validating the exact action and its actor against enabled().
    pub(super) fn step(&mut self, action: Action) -> Check<Observed> {
        let stopped = self.stopped()
            || (self.current.as_ref())
                .and_then(|c| c.scan.as_ref())
                .is_some_and(|(s, _)| s.is_cancelled());
        match action {
            #[cfg(feature = "merge")]
            Action::Poll(id) if matches!(self.actors[&id].worker, Worker::Op(_)) => {
                self.poll_op(id)
            }
            Action::Poll(id) => {
                let actor = self.actors.get_mut(&id).expect("enabled actor");
                let polled = if self.case.schedule.offload {
                    actor.worker.scan().step()
                } else {
                    actor.worker.scan().step_inline()
                };
                let step = match polled {
                    Err(error) => return Ok(self.failed(id, error)),
                    Ok(step) => step,
                };
                if stopped && !matches!(step, ScanWorkerProgress::Done) {
                    return Err(Finding::new(
                        Kind::Engine,
                        "worker did not finish after the scan stopped",
                    ));
                }
                let actor = self.actors.get_mut(&id).expect("enabled actor");
                match step {
                    ScanWorkerProgress::Compute(work) => Ok(self.issue_compute(id, work)),
                    ScanWorkerProgress::Done => {
                        // Only Done releases speculation. LIMIT may still owe
                        // committed slices even when input has already closed.
                        let streamed = self
                            .case
                            .aggregate
                            .as_ref()
                            .is_none_or(|a| a.partials.is_some());
                        if !self.cancelled && !streamed {
                            let mut partial = actor.worker.scan().take_accumulators()?;
                            self.accumulators.merge_from(&mut partial)?;
                        }
                        self.tasks.retain(|_, (issuer, _)| *issuer != id);
                        self.actors.remove(&id);
                        Ok(Observed::Done)
                    }
                    ScanWorkerProgress::Yield => Ok(Observed::Yield),
                    ScanWorkerProgress::Blocked(wait) => {
                        let p = self.next_park;
                        self.next_park += 1;
                        actor.state = State::Register(p, wait);
                        Ok(Observed::Blocked(p))
                    }
                    ScanWorkerProgress::Batch(batch) => self.publish(batch),
                }
            }
            Action::Execute(ticket) => {
                let (issuer, Task::Issued(work)) = self.tasks.remove(&ticket).expect("issued")
                else {
                    unreachable!()
                };
                let result = match work.execute_with(&mut self.ctx) {
                    Ok(result) => result,
                    // The next scan step observes the terminal decision. A
                    // concurrent LIMIT may still owe committed rows.
                    Err(_) if matches!(self.actors[&issuer].worker, Worker::Scan(_)) => {
                        return Ok(Observed::Error);
                    }
                    Err(error) => return Ok(self.failed(issuer, error)),
                };
                self.tasks.insert(ticket, (issuer, Task::Executed(result)));
                Ok(Observed::Ok)
            }
            Action::Return(ticket) => {
                let (issuer, Task::Executed(result)) =
                    self.tasks.remove(&ticket).expect("executed")
                else {
                    unreachable!()
                };
                // A return may publish while parked. Keep the registration
                // live until the worker's own wake is delivered.
                let actor = self.actors.get_mut(&issuer).expect("live issuer");
                let completion = match &mut actor.worker {
                    Worker::Scan(worker) => worker.complete(result),
                    #[cfg(feature = "merge")]
                    Worker::Op(op) => op.complete(result),
                };
                match completion {
                    Ok(()) => Ok(Observed::Ok),
                    Err(error) => Ok(self.failed(issuer, error)),
                }
            }
            Action::Register(id, park) => {
                let actor = self.actors.get_mut(&id).expect("enabled actor");
                let State::Register(_, wait) = &actor.state else {
                    unreachable!()
                };
                let bell = Arc::new(Bell::default());
                let Some(guard) = wait.register_scoped(Waker::from(Arc::clone(&bell))) else {
                    actor.state = State::Ready;
                    return Ok(Observed::AlreadyAwake);
                };
                actor.state = State::Sleeping {
                    park,
                    bell,
                    _guard: guard,
                };
                Ok(Observed::Parked)
            }
            Action::Deliver(id, _) => {
                let actor = self.actors.get_mut(&id).expect("enabled actor");
                if self.case.control == Control::SuppressWake && !self.suppressed {
                    let State::Sleeping { bell, .. } = &actor.state else {
                        unreachable!()
                    };
                    bell.0.store(false, Ordering::Release);
                    self.suppressed = true;
                    return Ok(Observed::Suppressed);
                }
                actor.state = State::Ready;
                Ok(Observed::Ok)
            }
            Action::Issue(id) => {
                self.withheld = None;
                let driver = self.engine.io.driver_waiter();
                let Some((read, ack)) = self.engine.io.issue_owned_reads(None, 1).next() else {
                    if self.case.budget == Budget::Unlimited && self.reads.is_empty() {
                        return Err(Finding::new(
                            Kind::Stalled,
                            "unmetered queued read could not issue",
                        ));
                    }
                    let bell = Arc::new(Bell::default());
                    let waker = Waker::from(Arc::clone(&bell));
                    self.withheld = driver.register_scoped(waker).map(|guard| (bell, guard));
                    return Ok(Observed::Withheld);
                };
                let ByteRead::Range {
                    byte_offset: offset,
                    ..
                } = read.read
                else {
                    return Err(Finding::new(Kind::Harness, "unexpected suffix"));
                };
                let offset = usize::try_from(offset)
                    .map_err(|_| Finding::new(Kind::Harness, "range offset"))?;
                let bytes = read.read.len();
                if read.object != self.engine.object
                    || bytes == 0
                    || offset
                        .checked_add(bytes)
                        .is_none_or(|end| end > self.engine.storage.len())
                {
                    return Err(Finding::new(
                        Kind::Engine,
                        format!("unexpected read {offset}+{bytes}"),
                    ));
                }
                // Only the first read, or the global pioneer's, may exceed the window.
                let window = self.engine.window;
                let before: usize = self.reads.values().map(|r| r.bytes).sum();
                if window != 0
                    && before > 0
                    && read.priority != DispatchPriority::Pioneer
                    && before + bytes > window
                {
                    return Err(Finding::new(
                        Kind::Conservation,
                        format!("read of {bytes} over {before} in flight exceeds window {window}"),
                    ));
                }
                let fails =
                    (self.case.faults).is_some_and(|n| Choices::fails(self.case.seed, id, n));
                self.reads.insert(
                    id,
                    Read {
                        offset,
                        bytes,
                        ack,
                        fails,
                    },
                );
                self.next_read += 1;
                Ok(Observed::Read { offset, bytes })
            }
            Action::Tighten(floor) => {
                self.engine.evidence.tighten(floor);
                self.tightened = true;
                Ok(Observed::Ok)
            }
            Action::Complete(id) => {
                let Read {
                    offset, bytes, ack, ..
                } = self.reads.remove(&id).expect("enabled read");
                if self.case.control == Control::HoldCredit {
                    // Deliberately omit settlement while retaining real credit.
                    self.held = Some(ack);
                    return Ok(Observed::Ok);
                }
                let data = self.engine.storage.slice(offset..offset + bytes);
                ack.complete(Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(data),
                    None,
                )));
                Ok(if self.cancelled {
                    Observed::Late
                } else {
                    Observed::Ok
                })
            }
            Action::Fail(id) => {
                let read = self.reads.remove(&id).expect("enabled read");
                read.ack
                    .complete(Err(Arc::new(vortex_err!("injected read failure"))));
                self.failure.faulted = true;
                Ok(if stopped {
                    Observed::Late
                } else {
                    Observed::Ok
                })
            }
            Action::Retire(id) => {
                self.actors.remove(&id);
                self.retired = true;
                self.replacing = true;
                Ok(Observed::Ok)
            }
            Action::Join(id) => {
                let worker = self
                    .scan()
                    .try_worker(self.case.workers)
                    .ok_or_else(|| Finding::new(Kind::Engine, "replacement cap not released"))?;
                self.actors.insert(
                    id,
                    Actor {
                        worker: Worker::Scan(worker),
                        state: State::Ready,
                    },
                );
                self.replacing = false;
                Ok(Observed::Ok)
            }
            Action::Cancel => {
                let quiet: Vec<_> = self
                    .actors
                    .values()
                    .filter_map(|a| match &a.state {
                        State::Sleeping { bell, .. } if !bell.0.load(Ordering::Acquire) => {
                            Some(bell)
                        }
                        _ => None,
                    })
                    .collect();
                self.scan().cancel();
                let woken = quiet
                    .iter()
                    .filter(|bell| bell.0.load(Ordering::Acquire))
                    .count();
                self.cancelled = true;
                Ok(Observed::Cancelled { woken })
            }
        }
    }
}
