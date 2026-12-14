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
    owner: Weak<SharedScan>,
}

impl Alternative {
    pub(super) fn for_queue(
        queue: &[(usize, EvidencePlan)],
        owner: &Arc<SharedScan>,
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
        Some(self.owner.upgrade()?.peers())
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
            let mut subscription = None;
            poll_fn(|cx| {
                if let Poll::Ready(answer) = operation.as_mut().poll(cx) {
                    return Poll::Ready(answer.map(|()| false));
                }
                let waiter = match &*self.state.lock() {
                    State::Submitted(waiter) => waiter.clone(),
                    _ => return Poll::Pending,
                };
                subscription = waiter.register_scoped(cx.waker().clone());
                if subscription.is_some() {
                    return Poll::Pending;
                }
                *self.state.lock() = State::Spent;
                if self
                    .owner
                    .upgrade()
                    .is_some_and(|shared_scan| shared_scan.scheduler.read_is_resident(read))
                {
                    Poll::Ready(Ok(true))
                } else {
                    Poll::Pending
                }
            })
            .await?
        };
        if retired {
            if let Some(shared_scan) = self.owner.upgrade()
                && let Some(observer) = &shared_scan.observer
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

    fn consider(&self, idle: &mut Idle<'_>, subtree_context: &mut SubtreeContext) {
        let shared_scan = idle.shared_scan;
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
            if let Some(observer) = &shared_scan.observer {
                observer.emit(EvidenceEvent::Armed {
                    id,
                    target: read.target,
                });
            }
            return;
        }
        let scheduler = &shared_scan.scheduler;
        if subtree_context.resources.speculative.is_some() {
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
            shared_scan.io_scope.subscribing_child()
        } else {
            let Some(profile) = scheduler.latency_profile(read.target.object) else {
                return;
            };
            if idle.issued != 0
                || Opportunity::room(scheduler, read, shared_scan.peers(), 1, profile).is_none()
            {
                return;
            }
            shared_scan.io_scope.speculative_child()
        };
        let mut session = scope.session();
        let subscription = if complete {
            // Keep the wake-only subscription alongside its regional
            // cache scope. A completed notification never pins the page.
            let batch = ReadBatch::subscribe(&mut session, read.target, read.placement());
            if let Some(waiter) = batch.waiter() {
                *self.state.lock() = State::Submitted(waiter);
                idle.recheck = true;
            }
            Some(batch)
        } else {
            let _ = session.submit(read.target, IoIntent::Prefetch);
            *self.state.lock() = State::Spent;
            None
        };
        scope.flush(&mut session);
        subtree_context.resources.speculative = Some(Arc::new((subscription, scope)));
        if joining {
            return;
        }
        idle.issued = read.target.read.len();
        if let Some(observer) = &shared_scan.observer {
            observer.emit(EvidenceEvent::Prefetched {
                id,
                target: read.target,
            });
        }
    }
}

struct Idle<'a> {
    shared_scan: &'a SharedScan,
    issued: usize,
    recheck: bool,
}

impl ScanWorker {
    pub(super) fn reconsider_evidence(&mut self) {
        let mut idle = Idle {
            shared_scan: &self.registration,
            issued: 0,
            recheck: false,
        };
        for slot in &mut self.slots {
            let WorkerTask::PendingEvidence { pending, .. } = slot else {
                continue;
            };
            match pending {
                PendingEvidence::Subtree { task, subtree, .. } => {
                    if let Some(alt) = &task.alternative {
                        alt.consider(&mut idle, &mut subtree.subtree_context);
                    }
                }
                PendingEvidence::Fields {
                    tasks, execution, ..
                } => {
                    for task in tasks {
                        if let Some(alt) = &task.task.alternative {
                            alt.consider(&mut idle, &mut execution.morsel.subtree_context);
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
