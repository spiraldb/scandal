//! The worker admits one speculative read at an idle point. The pending
//! acquisition resolves on a usable proof or a complete, resident filter input.
//! Neither a queued read nor a failed attempt establishes readiness.

use super::*;
use crate::scan::EvidenceEvent;
use crate::scan::scheduling::{EvidenceCostInputs, EvidencePlan};
use parking_lot::Mutex;
use std::future::{Future, poll_fn};
use std::ops::ControlFlow;
use std::pin::pin;
use std::sync::Weak;

#[derive(Debug, Clone, Copy)]
struct FilterReadCandidate {
    read: IoRequest,
    id: u64,
    complete: bool,
}

#[derive(Debug, Default)]
enum FilterReadPhase {
    #[default]
    Idle,
    Offered(FilterReadCandidate),
    Armed(FilterReadCandidate),
    Submitted(Waiter),
    Spent,
}

/// The worker and the format future alternate at poll boundaries. They never
/// hold the cell while polling, notifying, accessing the scheduler or suspending.
#[derive(Debug)]
pub(super) struct FilterReadRace {
    phase: Mutex<FilterReadPhase>,
    // The frontier can own this task between worker attachments.
    owner: Weak<SharedScan>,
}

impl FilterReadRace {
    pub(super) fn for_queue(
        queue: &[(usize, EvidencePlan)],
        owner: &Arc<SharedScan>,
    ) -> Option<Arc<Self>> {
        // Only subsequent operations can be repriced after a suspension.
        let eligible = queue.iter().enumerate().any(|(i, (_, plan))| {
            plan.evidence_cost_inputs.is_some_and(|cost_inputs| {
                if i == 0 {
                    plan.deferred_bytes()
                        .and_then(|bytes| cost_inputs.race(bytes))
                        .is_some()
                } else {
                    cost_inputs.overlap.is_some()
                }
            })
        });
        eligible.then(|| {
            Arc::new(Self {
                owner: Arc::downgrade(owner),
                phase: Mutex::default(),
            })
        })
    }

    pub(super) fn peers(&self) -> Option<usize> {
        if matches!(
            *self.phase.lock(),
            FilterReadPhase::Spent | FilterReadPhase::Submitted(..)
        ) {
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
        let Some((read, complete)) = plan.evidence_cost_inputs.and_then(|cost_inputs| {
            Some((
                cost_inputs.race(plan.deferred_bytes()?)?,
                cost_inputs.complete_input,
            ))
        }) else {
            return operation.await.map(ControlFlow::Continue);
        };
        if matches!(*self.phase.lock(), FilterReadPhase::Spent) {
            return operation.await.map(ControlFlow::Continue);
        }
        let id = plan.decision_id;
        *self.phase.lock() = FilterReadPhase::Offered(FilterReadCandidate { read, id, complete });
        let retired = {
            let mut operation = pin!(operation);
            let mut subscription = None;
            poll_fn(|cx| {
                if let Poll::Ready(answer) = operation.as_mut().poll(cx) {
                    return Poll::Ready(answer.map(|()| false));
                }
                let waiter = match &*self.phase.lock() {
                    FilterReadPhase::Submitted(waiter) => waiter.clone(),
                    _ => return Poll::Pending,
                };
                subscription = waiter.register_scoped(cx.waker().clone());
                if subscription.is_some() {
                    return Poll::Pending;
                }
                *self.phase.lock() = FilterReadPhase::Spent;
                if self
                    .owner
                    .upgrade()
                    .is_some_and(|shared_scan| shared_scan.scheduler.read_residency_hint(read))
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
                && let Some(evidence_observer) = &shared_scan.bindings.evidence_observer
            {
                evidence_observer.emit(EvidenceEvent::InputReady {
                    id,
                    target: read.target,
                });
            }
            return Ok(ControlFlow::Break(()));
        }
        let mut phase = self.phase.lock();
        *phase = match *phase {
            FilterReadPhase::Submitted(..) | FilterReadPhase::Spent => FilterReadPhase::Spent,
            _ => FilterReadPhase::Idle,
        };
        Ok(ControlFlow::Continue(()))
    }

    fn consider(&self, idle: &mut Idle<'_>, subtree_context: &mut SubtreeContext) {
        let shared_scan = idle.shared_scan;
        let (candidate, arm) = {
            let mut phase = self.phase.lock();
            match *phase {
                FilterReadPhase::Offered(candidate) => {
                    *phase = FilterReadPhase::Armed(candidate);
                    (candidate, true)
                }
                FilterReadPhase::Armed(candidate) => (candidate, false),
                _ => return,
            }
        };
        let FilterReadCandidate { id, read, complete } = candidate;
        if arm {
            idle.recheck = true;
            if let Some(evidence_observer) = &shared_scan.bindings.evidence_observer {
                evidence_observer.emit(EvidenceEvent::Armed {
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
        let joining = scheduler.read_commitment_hint(read);
        let scope = if joining {
            if !complete {
                *self.phase.lock() = FilterReadPhase::Spent;
                return;
            }
            shared_scan.io_scope.subscribing_child()
        } else {
            let Some(profile) = scheduler.latency_profile(read.target.object) else {
                return;
            };
            if idle.issued != 0
                || EvidenceCostInputs::room(scheduler, read, shared_scan.peers(), 1, profile)
                    .is_none()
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
                *self.phase.lock() = FilterReadPhase::Submitted(waiter);
                idle.recheck = true;
            }
            Some(batch)
        } else {
            let _ = session.submit(read.target, IoIntent::Hint(ReadHint::Prefetch));
            *self.phase.lock() = FilterReadPhase::Spent;
            None
        };
        scope.flush(&mut session);
        subtree_context.resources.speculative = Some(Arc::new((subscription, scope)));
        if joining {
            return;
        }
        idle.issued = read.target.read.len();
        if let Some(evidence_observer) = &shared_scan.bindings.evidence_observer {
            evidence_observer.emit(EvidenceEvent::Prefetched {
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
                PendingEvidence::Resident(_) | PendingEvidence::Retained(_) => {}
                PendingEvidence::Subtree { task, subtree, .. } => {
                    if let Some(alt) = &task.filter_read_race {
                        alt.consider(&mut idle, &mut subtree.subtree_context);
                    }
                }
                PendingEvidence::Fields {
                    tasks,
                    execution,
                    selection,
                    ..
                } => {
                    if matches!(selection, FieldSelection::Applying(_)) {
                        continue;
                    }
                    for task in tasks {
                        if let Some(alt) = &task.task.filter_read_race {
                            alt.consider(&mut idle, &mut execution.morsel.subtree_context);
                        }
                    }
                }
            }
        }
        if idle.recheck {
            self.wake_queue.notify_all();
        }
        self.stats.offered_filter_bytes = self
            .stats
            .offered_filter_bytes
            .saturating_add(idle.issued as u64);
    }
}
