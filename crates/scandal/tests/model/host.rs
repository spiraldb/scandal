//! Worker state and deterministic delivery of real waiter callbacks. A park
//! owns its registration. Neither an epoch lookup nor the next turn polls it.
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Wake, Waker};

use scandal::Waiter;
use scandal::host::ReadAck;
use scandal::io::{ByteRead, ReadResult};
use scandal::scan::{Progress, ScanParticipant, Worker};
use scandal::sync::WaitRegistration;
use serde::{Deserialize, Serialize};
use vortex_array::ExecutionCtx;
use vortex_array::buffer::BufferHandle;

use super::layout::{self, Engine};
use super::{Case, Check, Contract, Control, Finding, Kind, Output, oracle};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Action {
    Poll(usize),
    Register(usize, usize),
    Deliver(usize, usize),
    Issue(usize),
    Complete(usize),
    Retire(usize),
    Join(usize),
    Cancel,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Observed {
    Batch(usize),
    Yield,
    Blocked(usize),
    Done,
    Parked,
    AlreadyAwake,
    Suppressed,
    Read { offset: usize, bytes: usize },
    Cancelled { woken: usize },
    Late,
    Ok,
}

#[derive(Default)]
struct Bell(AtomicBool);
impl Wake for Bell {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

enum State {
    Ready,
    Register(usize, Waiter),
    Sleeping {
        park: usize,
        bell: Arc<Bell>,
        _guard: WaitRegistration,
    },
}
struct Actor {
    state: State,
    worker: Worker,
}
struct Read {
    offset: usize,
    bytes: usize,
    ack: ReadAck,
}

pub(super) struct Host<'a> {
    case: &'a Case,
    actors: BTreeMap<usize, Actor>,
    reads: BTreeMap<usize, Read>,
    engine: Engine,
    _participant: ScanParticipant,
    ctx: ExecutionCtx,
    output: Vec<Output>,
    next_park: usize,
    next_read: usize,
    retired: bool,
    replacing: bool,
    cancelled: bool,
    suppressed: bool,
}

impl<'a> Host<'a> {
    pub fn new(case: &'a Case) -> Check<Self> {
        let engine = layout::build(case)?;
        if engine.storage.len() > 65536 {
            return Err(Finding::new(
                Kind::InvalidCase,
                "virtual object exceeds byte cap",
            ));
        }
        let participant = engine.scan.participate();
        let actors = (0..case.workers)
            .map(|id| {
                (
                    id,
                    Actor {
                        worker: engine.scan.worker(),
                        state: State::Ready,
                    },
                )
            })
            .collect();
        let ctx = ExecutionCtx::new(engine.scan.session().clone());
        Ok(Self {
            case,
            actors,
            reads: BTreeMap::new(),
            engine,
            _participant: participant,
            ctx,
            output: vec![],
            next_park: 0,
            next_read: 0,
            retired: false,
            replacing: false,
            cancelled: false,
            suppressed: false,
        })
    }

    pub fn finished(&self) -> bool {
        self.actors.is_empty() && !self.replacing && self.reads.is_empty()
    }

    pub fn enabled(&self) -> Vec<Action> {
        let mut events = Vec::new();
        if self.replacing {
            events.push(Action::Join(self.case.workers));
        }
        for (&id, actor) in &self.actors {
            match &actor.state {
                State::Ready => events.push(Action::Poll(id)),
                State::Register(p, _) => events.push(Action::Register(id, *p)),
                State::Sleeping { park, bell, .. } if bell.0.load(Ordering::Acquire) => {
                    events.push(Action::Deliver(id, *park))
                }
                State::Sleeping { .. } => {}
            }
        }
        if !self.cancelled && self.engine.io.has_formable_io() && self.reads.len() < self.case.reads
        {
            events.push(Action::Issue(self.next_read));
        }
        if !self.reads.is_empty() && !self.cancelled {
            if self.case.contract == Contract::CancelAfterIssue {
                events.push(Action::Cancel);
                return events;
            }
            if self.case.schedule.handoff && !self.retired {
                for (&id, actor) in &self.actors {
                    if matches!(actor.state, State::Sleeping { .. } | State::Register(..)) {
                        events.push(Action::Retire(id));
                    }
                }
            }
        }
        // A late read must not rescue a missed cancellation wake.
        if self.cancelled && !self.actors.is_empty() {
            return events;
        }
        events.extend(self.reads.keys().copied().map(Action::Complete));
        events
    }

    /// Called only after validating the exact action and its actor against enabled().
    pub fn apply(&mut self, action: Action) -> Check<Observed> {
        match action {
            Action::Poll(id) => {
                let actor = self.actors.get_mut(&id).expect("enabled actor");
                let step = actor.worker.step()?;
                if self.cancelled && !matches!(step, Progress::Done) {
                    return Err(Finding::new(
                        Kind::Engine,
                        "worker did not finish after cancellation",
                    ));
                }
                match step {
                    Progress::Done => {
                        self.actors.remove(&id);
                        Ok(Observed::Done)
                    }
                    Progress::Yield => Ok(Observed::Yield),
                    Progress::Blocked(wait) => {
                        let p = self.next_park;
                        self.next_park += 1;
                        actor.state = State::Register(p, wait);
                        Ok(Observed::Blocked(p))
                    }
                    Progress::Batch(batch) => {
                        let rows = layout::decode(batch, self.case, &mut self.ctx)?;
                        let len = rows.len();
                        if self.output.len() + len > self.case.rows.len() {
                            return Err(Finding::new(
                                Kind::Answer,
                                "emitted more than the entire table",
                            ));
                        }
                        self.output.extend(rows);
                        Ok(Observed::Batch(len))
                    }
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
                let ByteRead::Range { offset, .. } = read.read else {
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
                ack.complete(Ok(ReadResult::new(BufferHandle::new_host(data), None)));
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
                    .engine
                    .scan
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
                self.engine.scan.cancel();
                let woken = quiet
                    .iter()
                    .filter(|bell| bell.0.load(Ordering::Acquire))
                    .count();
                self.cancelled = true;
                Ok(Observed::Cancelled { woken })
            }
        }
    }

    pub fn verify(&self) -> Check<()> {
        let gauge = self.engine.io.admission();
        let bytes: usize = self.reads.values().map(|r| r.bytes).sum();
        let expected = bytes + usize::from(self.case.control == Control::ExtraByte && bytes > 0);
        if gauge.submitted_reads != self.reads.len() {
            return Err(Finding::new(
                Kind::Conservation,
                format!(
                    "outstanding reads expected {}, observed {}",
                    self.reads.len(),
                    gauge.submitted_reads
                ),
            ));
        }
        if gauge.submitted_bytes != expected {
            let delta = expected as i128 - gauge.submitted_bytes as i128;
            return Err(Finding::new(
                Kind::Conservation,
                format!(
                    "outstanding bytes off by {delta:+} over {} issued reads",
                    self.reads.len()
                ),
            ));
        }
        Ok(())
    }

    pub fn finish(&self) -> Check<()> {
        let scan = &self.engine.scan;
        if self.cancelled {
            if !scan.is_cancelled() || scan.is_drained().is_ok() {
                return Err(Finding::new(Kind::Engine, "cancellation reported success"));
            }
        } else if self.case.contract == Contract::CancelAfterIssue {
            return Err(Finding::new(
                Kind::Harness,
                "cancellation never reached issue",
            ));
        } else if !scan.is_drained()? {
            return Err(Finding::new(
                Kind::Stalled,
                "workers retired before logical drain",
            ));
        }
        let gauge = self.engine.io.admission();
        if gauge.queued_reads != 0 || gauge.queued_bytes != 0 || self.engine.io.has_pending_io() {
            return Err(Finding::new(
                Kind::Conservation,
                format!("undrained I/O: {gauge:?}"),
            ));
        }
        oracle::check(self.case, &self.output, self.cancelled)
    }
}
