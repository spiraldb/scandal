//! The worker admits one speculative read at an idle point. The pending
//! acquisition resolves on a usable proof or a complete, resident filter input.
//! Neither a queued read nor a failed attempt establishes readiness.

use super::*;
use crate::scan::EvidenceEvent;
use crate::scan::scheduling::{EvidencePlan, Opportunity};
use parking_lot::Mutex;
use std::future::{Future, poll_fn};
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::Weak;

#[derive(Debug, Clone, Copy)]
struct Candidate {
    read: IoRequest,
    id: u64,
    complete: bool,
}

#[derive(Debug, Default)]
enum State {
    #[default]
    Idle,
    Offered(Candidate),
    Armed(Candidate),
    Submitted(Waiter),
    Spent,
}

/// The worker and the format future alternate at poll boundaries. They never
/// hold the cell while polling, notifying, accessing the scheduler or suspending.
#[derive(Debug)]
pub(super) struct Alternative {
    state: Mutex<State>,
    // The frontier can own this task between worker attachments.
    owner: Weak<Work>,
}

impl Alternative {
    pub(super) fn for_queue(
        queue: &[(usize, EvidencePlan)],
        owner: &Arc<Work>,
    ) -> Option<Arc<Self>> {
        // Only subsequent operations can be repriced after a suspension.
        let eligible = queue.iter().enumerate().any(|(i, (_, plan))| {
            plan.opportunity.is_some_and(|offer| {
                if i == 0 {
                    plan.deferred_bytes()
                        .and_then(|bytes| offer.race(bytes))
                        .is_some()
                } else {
                    offer.overlap.is_some()
                }
            })
        });
        eligible.then(|| {
            Arc::new(Self {
                owner: Arc::downgrade(owner),
                state: Mutex::default(),
            })
        })
    }

    pub(super) fn peers(&self) -> Option<usize> {
        if matches!(*self.state.lock(), State::Spent | State::Submitted(..)) {
            return None;
        }
        Some(self.owner.upgrade()?.evidence_peers())
    }

    /// A resolved operation always wins a tie, including its error. On data
    /// readiness return accumulated proofs and retire the queue's session.
    pub(super) async fn resolve(
        &self,
        plan: &EvidencePlan,
        operation: impl Future<Output = VortexResult<()>>,
    ) -> VortexResult<ControlFlow<()>> {
        let Some((read, complete)) = plan
            .opportunity
            .and_then(|offer| Some((offer.race(plan.deferred_bytes()?)?, offer.complete_input)))
        else {
            return operation.await.map(ControlFlow::Continue);
        };
        if matches!(*self.state.lock(), State::Spent) {
            return operation.await.map(ControlFlow::Continue);
        }
        let id = plan.decision_id;
        *self.state.lock() = State::Offered(Candidate { read, id, complete });
        let retired = {
            let mut operation = pin!(operation);
            poll_fn(|cx| {
                if let Poll::Ready(answer) = operation.as_mut().poll(cx) {
                    return Poll::Ready(answer.map(|()| false));
                }
                let waiter = match &*self.state.lock() {
                    State::Submitted(waiter) => waiter.clone(),
                    _ => return Poll::Pending,
                };
                if !waiter.register(cx.waker().clone()) {
                    return Poll::Pending;
                }
                *self.state.lock() = State::Spent;
                if self
                    .owner
                    .upgrade()
                    .is_some_and(|work| work.scheduler.read_is_resident(read))
                {
                    Poll::Ready(Ok(true))
                } else {
                    Poll::Pending
                }
            })
            .await?
        };
        if retired {
            if let Some(work) = self.owner.upgrade()
                && let Some(observer) = &work.observer
            {
                observer.emit(EvidenceEvent::InputReady {
                    id,
                    target: read.target,
                });
            }
            return Ok(ControlFlow::Break(()));
        }
        let mut state = self.state.lock();
        *state = match *state {
            State::Submitted(..) | State::Spent => State::Spent,
            _ => State::Idle,
        };
        Ok(ControlFlow::Continue(()))
    }

    fn consider(&self, idle: &mut Idle<'_>, region: &mut RegionContext) {
        let work = idle.work;
        let (candidate, arm) = {
            let mut state = self.state.lock();
            match *state {
                State::Offered(candidate) => {
                    *state = State::Armed(candidate);
                    (candidate, true)
                }
                State::Armed(candidate) => (candidate, false),
                _ => return,
            }
        };
        let Candidate { id, read, complete } = candidate;
        if arm {
            idle.recheck = true;
            if let Some(observer) = &work.observer {
                observer.emit(EvidenceEvent::Armed {
                    id,
                    target: read.target,
                });
            }
            return;
        }
        let scheduler = &work.scheduler;
        if region.speculative.is_some() {
            return;
        }
        // A peer can start this page after pricing, consuming the last
        // slot. Joining needs no new credit. Flush rechecks under the
        // demand lock so a disappearing peer cannot authorize a new GET.
        let joining = scheduler.read_is_committed(read);
        let scope = if joining {
            if !complete {
                *self.state.lock() = State::Spent;
                return;
            }
            work.io_scope.subscribing_child()
        } else {
            let Some(profile) = scheduler.latency_profile(read.target.object) else {
                return;
            };
            if idle.issued != 0
                || Opportunity::room(scheduler, read, work.evidence_peers(), 1, profile).is_none()
            {
                return;
            }
            work.io_scope.speculative_child()
        };
        let mut session = scope.session();
        if complete {
            let batch = ReadBatch::stage(
                &mut session,
                Priority::Prefetch,
                std::iter::once((read.target, read.placement(), true)),
            );
            // The scheduler owns delivery. Retain only the wakeup so an
            // evicted page cannot leave an uncharged buffer in this task.
            if let Some(waiter) = batch.waiter() {
                *self.state.lock() = State::Submitted(waiter.clone());
                idle.recheck |= waiter.register(idle.waker.clone());
            }
        } else {
            let _ = session.submit(read.target, IoIntent::Prefetch);
            *self.state.lock() = State::Spent;
        }
        scope.flush(&mut session);
        region.speculative = Some(Arc::new(scope));
        if joining {
            return;
        }
        idle.issued = read.target.read.len();
        if let Some(observer) = &work.observer {
            observer.emit(EvidenceEvent::Prefetched {
                id,
                target: read.target,
            });
        }
    }
}

struct Idle<'a> {
    work: &'a Work,
    waker: Waker,
    issued: usize,
    recheck: bool,
}

impl Worker {
    pub(super) fn reconsider_evidence(&mut self) {
        let mut idle = Idle {
            work: &self.shared,
            waker: Waker::from(Arc::clone(&self.wake_bridge)),
            issued: 0,
            recheck: false,
        };
        for slot in &mut self.slots {
            let PipelineSlot::PendingEvidence { pending, .. } = slot else {
                continue;
            };
            match pending {
                PendingEvidence::Scout { task, lease, .. } => {
                    if let Some(alt) = &task.alternative {
                        alt.consider(&mut idle, &mut lease.lease_evidence);
                    }
                }
                PendingEvidence::Lease { task, state, .. } => {
                    if let Some(alt) = &task.alternative {
                        alt.consider(&mut idle, &mut state.lease.lease_evidence);
                    }
                }
                PendingEvidence::Fields { tasks, state, .. } => {
                    for task in tasks {
                        if let Some(alt) = &task.task.alternative {
                            alt.consider(&mut idle, &mut state.lease.lease_evidence);
                        }
                    }
                }
            }
        }
        if idle.recheck {
            self.wake_queue.notify_all();
        }
        self.stats.evidence_prefetch_bytes = self
            .stats
            .evidence_prefetch_bytes
            .saturating_add(idle.issued as u64);
    }
}
