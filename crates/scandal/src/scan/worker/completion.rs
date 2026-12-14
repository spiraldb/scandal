//! Resume a suspended subtree or field evidence wave.

use super::*;

impl ScanWorker {
    pub(super) fn poll_pending_evidence_slot(
        &mut self,
        pending: PendingEvidence,
        estimated_bytes: usize,
    ) -> VortexResult<bool> {
        let waker = Waker::from(Arc::clone(&self.wake_queue));
        let mut cx = Context::from_waker(&waker);

        let mut progressed = false;
        let pending = match pending {
            PendingEvidence::Resident(mut task) => {
                if let Poll::Ready(result) = task.poll(&mut cx) {
                    self.resume_resident(result?)?;
                    return Ok(true);
                }
                PendingEvidence::Resident(task)
            }
            PendingEvidence::Retained(mut task) => {
                if let Poll::Ready(result) = task.poll(&mut cx) {
                    self.resume_recheck(result?)?;
                    return Ok(true);
                }
                PendingEvidence::Retained(task)
            }
            PendingEvidence::Fields {
                mut execution,
                order,
                step,
                mut selection,
                carried_bufs,
                mut tasks,
            } => {
                let mut idx = 0;
                loop {
                    // Never poll past a result that could reject the remaining
                    // rows. Keep sibling resources visible until that is known.
                    let active = match selection {
                        FieldSelection::Applying(mut task) => {
                            let Poll::Ready(result) = task.poll(&mut cx) else {
                                selection = FieldSelection::Applying(task);
                                break;
                            };
                            progressed = true;
                            let rows = result?.publish(self, &mut execution.satisfaction_by_slot);
                            if rows.is_empty() {
                                self.prune_morsel(execution);
                                return Ok(true);
                            }
                            rows
                        }
                        FieldSelection::Ready(rows) => rows,
                    };
                    if tasks.is_empty() {
                        self.advance_filter_step(execution, order, step, active, &carried_bufs)?;
                        return Ok(true);
                    }
                    if idx == tasks.len() {
                        selection = FieldSelection::Ready(active);
                        break;
                    }
                    let Poll::Ready(result) = tasks[idx].task.poll(&mut cx) else {
                        idx += 1;
                        selection = FieldSelection::Ready(active);
                        continue;
                    };
                    progressed = true;
                    let done = tasks.swap_remove(idx);
                    let progress = result?;
                    if progress.unchanged() {
                        selection = FieldSelection::Ready(active);
                        continue;
                    }
                    let column = ColumnEvidence {
                        idx: done.c_idx,
                        generation: done.generation,
                        bounds: done.bounds,
                        progress,
                    };
                    let slots = std::mem::take(&mut execution.satisfaction_by_slot);
                    let observe = self.registration.bindings.evidence_observer.is_some();
                    selection = FieldSelection::Applying(NodeTask::for_worker(
                        Arc::new(()),
                        (),
                        Arc::clone(&self.registration.io_scope),
                        move |_, _, io| {
                            Box::pin(io.compute(move |_| {
                                Ok(AppliedFields::reduce(active, slots, [column], observe))
                            }))
                        },
                    ));
                }
                PendingEvidence::Fields {
                    execution,
                    order,
                    step,
                    selection,
                    carried_bufs,
                    tasks,
                }
            }
            PendingEvidence::Subtree {
                subtree,
                subtree_evidence,
                discovery_guard,
                mut task,
            } => {
                if let Poll::Ready(result) = task.poll(&mut cx) {
                    self.finish_subtree_evidence(
                        subtree,
                        discovery_guard,
                        subtree_evidence,
                        result?,
                    )?;
                    return Ok(true);
                }
                PendingEvidence::Subtree {
                    subtree,
                    subtree_evidence,
                    discovery_guard,
                    task,
                }
            }
        };
        self.slots.push(WorkerTask::PendingEvidence {
            pending,
            estimated_bytes,
        });
        Ok(progressed)
    }
}
