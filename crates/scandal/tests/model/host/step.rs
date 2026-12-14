//! One scheduled transition of a worker, read, task or control.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::Waker;

use scandal::io::{ByteRead, PhysicalReadResult};
use scandal::operator::scan::{ScanWorkerProgress, WorkerStep};
use vortex_array::buffer::BufferHandle;

use super::super::{Check, Control, Finding, Kind};
use super::{Action, Actor, Bell, Host, Observed, Read, State, Task};

impl Host<'_> {
    /// Called only after validating the exact action and its actor against enabled().
    pub(super) fn step(&mut self, action: Action) -> Check<Observed> {
        match action {
            Action::Poll(id) => {
                let actor = self.actors.get_mut(&id).expect("enabled actor");
                let step = if self.case.schedule.offload {
                    match actor.worker.poll()? {
                        WorkerStep::Done => ScanWorkerProgress::Done,
                        WorkerStep::Blocked(wait) => ScanWorkerProgress::Blocked(wait),
                        WorkerStep::Batch(batch) => ScanWorkerProgress::Batch(batch),
                        WorkerStep::Compute(work) => {
                            if self.cancelled {
                                return Err(Finding::new(
                                    Kind::Engine,
                                    "compute after cancellation",
                                ));
                            }
                            let ticket = self.next_ticket;
                            self.next_ticket += 1;
                            let row = work.delivery_row_start();
                            self.tasks.insert(ticket, (id, Task::Issued(work)));
                            return Ok(Observed::Compute { ticket, row });
                        }
                    }
                } else {
                    actor.worker.step()?
                };
                if self.cancelled && !matches!(step, ScanWorkerProgress::Done) {
                    return Err(Finding::new(
                        Kind::Engine,
                        "worker did not finish after cancellation",
                    ));
                }
                match step {
                    ScanWorkerProgress::Done => {
                        // Only Done releases speculation. LIMIT may still owe
                        // committed slices even when input has already closed.
                        let streamed = self
                            .case
                            .aggregate
                            .as_ref()
                            .is_none_or(|a| a.partials.is_some());
                        if !self.cancelled && !streamed {
                            let mut partial = actor.worker.take_accumulators()?;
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
                let result = work.execute_with(&mut self.ctx)?;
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
                match actor.worker.complete(result)? {
                    Some(batch) => self.publish(batch),
                    None => Ok(Observed::Ok),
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
                let Some((read, ack)) = self.engine.io.issue_owned_reads(None, 1).next() else {
                    return Err(Finding::new(
                        Kind::Stalled,
                        "unmetered queued read could not issue",
                    ));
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
                self.reads.insert(id, Read { offset, bytes, ack });
                self.next_read += 1;
                Ok(Observed::Read { offset, bytes })
            }
            Action::Complete(id) => {
                let Read { offset, bytes, ack } = self.reads.remove(&id).expect("enabled read");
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
                        worker,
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
