//! Seed the physical root, poll one wave of metadata tasks and retain their
//! physical order regardless of completion order.

use std::sync::Arc;
use std::task::{Context, Poll};

use vortex_error::VortexResult;

use crate::format::ExpansionRequest;
use crate::io::IoScheduler;
use crate::kernel::RowSet;
use crate::plan::{NodeTask, Plan, RowRestriction};
use crate::split::prune::ZonePruner;

use super::segment::PlanSegment;
use super::{ExpansionDepth, SplitterStats};

#[derive(Debug)]
pub(super) enum FrontierSlot {
    Unresolved(PlanSegment),
    ExpandingLazy {
        seg: PlanSegment,
        task: NodeTask<Arc<Plan>>,
    },
    LookingUpRows {
        seg: PlanSegment,
        task: NodeTask<Option<RowSet>>,
    },
    PruningZones {
        seg: PlanSegment,
        data: Arc<Plan>,
        driver: Box<ZonePruner>,
    },
    FetchingDeletes {
        seg: PlanSegment,
        task: NodeTask<RowSet>,
    },
    Ready(PlanSegment),
}

#[derive(Debug)]
pub(super) struct Frontier {
    pub(super) request: Arc<ExpansionRequest>,
    pub(super) candidates: Vec<FrontierSlot>,
}

impl Frontier {
    pub(super) fn seed(root_plan: Arc<Plan>, total: u64, request: Arc<ExpansionRequest>) -> Self {
        Self {
            request,
            candidates: vec![FrontierSlot::Unresolved(PlanSegment {
                root_row_range: 0..total,
                plan: root_plan,
                pending_deletes: None,
                deleted: None,
                restriction: None,
                estimated_live_rows: total,
            })],
        }
    }

    pub(super) fn poll(
        &mut self,
        cx: &mut Context<'_>,
        target_splits: usize,
        depth: ExpansionDepth,
        scheduler: &Arc<IoScheduler>,
        stats: &mut SplitterStats,
    ) -> VortexResult<Poll<Vec<PlanSegment>>> {
        loop {
            self.classify_candidates(target_splits, depth, scheduler, stats)?;
            let candidates = &mut self.candidates;
            let mut any_pending = false;
            let mut next_candidates = Vec::with_capacity(candidates.len());

            for candidate in std::mem::take(candidates) {
                match candidate {
                    FrontierSlot::ExpandingLazy { seg, mut task } => match task.poll(cx) {
                        Poll::Ready(Ok(expanded)) => {
                            if let Some(new_seg) =
                                PlanSegment::finish_lazy_segment(seg, expanded, stats)?
                            {
                                next_candidates.push(FrontierSlot::Unresolved(new_seg));
                            }
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            any_pending = true;
                            next_candidates.push(FrontierSlot::ExpandingLazy { seg, task });
                        }
                    },
                    FrontierSlot::LookingUpRows { mut seg, mut task } => match task.poll(cx) {
                        Poll::Ready(result) => {
                            if let Some(rows) = result? {
                                let before = seg.estimated_live_rows;
                                seg.restrict(RowRestriction::Include(rows));
                                stats.pruned_rows = stats
                                    .pruned_rows
                                    .saturating_add(before.saturating_sub(seg.estimated_live_rows));
                            }
                            if seg.estimated_live_rows == 0 {
                                stats.segments_pruned += 1;
                            } else {
                                next_candidates.push(FrontierSlot::Unresolved(seg));
                            }
                        }
                        Poll::Pending => {
                            any_pending = true;
                            next_candidates.push(FrontierSlot::LookingUpRows { seg, task });
                        }
                    },
                    FrontierSlot::PruningZones {
                        seg,
                        data,
                        mut driver,
                    } => match driver.poll(cx, scheduler) {
                        Poll::Ready(Ok(runs_opt)) => {
                            PlanSegment::finish_zoned_segment(
                                seg,
                                data,
                                runs_opt,
                                &mut next_candidates,
                                stats,
                            )?;
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            any_pending = true;
                            next_candidates.push(FrontierSlot::PruningZones { seg, data, driver });
                        }
                    },
                    FrontierSlot::FetchingDeletes { seg, mut task } => match task.poll(cx) {
                        Poll::Ready(Ok(deleted)) => {
                            stats.delete_sources_resolved += 1;
                            if let Some(ready_seg) = seg.apply_delete_mask(&deleted, stats) {
                                next_candidates.push(FrontierSlot::Unresolved(ready_seg));
                            }
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            any_pending = true;
                            next_candidates.push(FrontierSlot::FetchingDeletes { seg, task });
                        }
                    },
                    other => next_candidates.push(other),
                }
            }
            *candidates = next_candidates;

            if candidates
                .iter()
                .any(|s| matches!(s, FrontierSlot::Unresolved(_)))
            {
                continue;
            }

            if any_pending {
                return Ok(Poll::Pending);
            }

            let ready_segments: Vec<PlanSegment> = std::mem::take(candidates)
                .into_iter()
                .filter_map(|s| match s {
                    FrontierSlot::Ready(seg) if seg.estimated_live_rows > 0 => Some(seg),
                    _ => None,
                })
                .collect();
            return Ok(Poll::Ready(ready_segments));
        }
    }
}

impl FrontierSlot {
    pub(super) fn estimated_rows(&self) -> u64 {
        match self {
            FrontierSlot::Unresolved(s)
            | FrontierSlot::ExpandingLazy { seg: s, .. }
            | FrontierSlot::LookingUpRows { seg: s, .. }
            | FrontierSlot::PruningZones { seg: s, .. }
            | FrontierSlot::FetchingDeletes { seg: s, .. }
            | FrontierSlot::Ready(s) => s.estimated_live_rows,
        }
    }
}
