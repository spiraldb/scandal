//! Balance surviving rows, respect physical seek boundaries and reconstruct
//! executable windows without renumbering gaps in root positions.

use std::collections::VecDeque;
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_bail};

use crate::format::ExpansionRequest;
use crate::kernel::RowSet;
use crate::plan::{PartitionSequence, Plan, RowSpan, SeekGranularity};
use crate::split::window::{ResolvedDeleteSource, WindowedPlan, skipped_interval};

use super::segment::PlanSegment;
use super::{Split, Splitter};

impl Splitter {
    pub(super) fn partition_segments(
        &self,
        segments: Vec<PlanSegment>,
        request: &ExpansionRequest,
    ) -> VortexResult<Vec<Split>> {
        let mut remaining_rows: u64 = segments.iter().map(|s| s.estimated_live_rows).sum();
        if remaining_rows == 0 || segments.is_empty() {
            return Ok(Vec::new());
        }
        let target_k = usize::try_from((self.target_splits as u64).min(remaining_rows))
            .unwrap_or(self.target_splits)
            .max(1);

        let mut queue: VecDeque<PlanSegment> = segments.into_iter().collect();
        let mut splits = Vec::with_capacity(target_k);

        for split_idx in 0..target_k {
            if queue.is_empty() || remaining_rows == 0 {
                break;
            }
            let splits_left = (target_k - split_idx) as u64;
            let want = if splits_left <= 1 {
                remaining_rows
            } else {
                remaining_rows.div_ceil(splits_left).max(1)
            };

            let mut bucket: Vec<PlanSegment> = Vec::new();
            let mut bucket_rows = 0u64;

            while let Some(seg) = queue.pop_front() {
                if splits_left == 1 || bucket_rows + seg.estimated_live_rows <= want {
                    bucket_rows += seg.estimated_live_rows;
                    bucket.push(seg);
                    if splits_left > 1 && bucket_rows >= want {
                        break;
                    }
                    continue;
                }

                let needed = want - bucket_rows;
                if needed > 0 && self.can_sub_slice(&seg, needed)? {
                    let (left, right) = self.split_segment_at_live_rows(seg, needed, request)?;
                    bucket_rows += left.estimated_live_rows;
                    bucket.push(left);
                    if right.estimated_live_rows > 0 {
                        queue.push_front(right);
                    }
                    break;
                }

                // Indivisible segment (`SeekGranularity::RowGroup` or unexpanded `Lazy`):
                if bucket.is_empty() {
                    bucket_rows += seg.estimated_live_rows;
                    bucket.push(seg);
                    break;
                }
                let overshoot = (bucket_rows + seg.estimated_live_rows) - want;
                let undershoot = want - bucket_rows;
                let enough_left_after = (queue.len() as u64) >= (splits_left - 1);
                if overshoot <= undershoot && enough_left_after {
                    bucket_rows += seg.estimated_live_rows;
                    bucket.push(seg);
                } else {
                    queue.push_front(seg);
                }
                break;
            }

            if !bucket.is_empty() {
                remaining_rows = remaining_rows.saturating_sub(bucket_rows);
                splits.push(Self::build_split_from_bucket(bucket, bucket_rows)?);
            }
        }

        // The final bucket drains every remaining segment, including indivisible inputs.
        debug_assert!(queue.is_empty());
        Ok(splits)
    }

    fn can_sub_slice(&self, seg: &PlanSegment, needed: u64) -> VortexResult<bool> {
        if PlanSegment::has_opaque_window(&seg.plan) {
            return Ok(false);
        }
        if !self.respect_seek_granularity {
            return Ok(true);
        }
        if let Plan::Concat(seq @ PartitionSequence::OnDemand(_)) = seg.plan.as_ref()
            && !seg.has_restrictions()
        {
            // An earlier source can leave a partially filled bucket. Cutting
            // at a child boundary is always legal. Only inspect the descriptor
            // containing the cut when the bucket would divide a child.
            let (index, span) = seq.locate(needed)?;
            if span.parent_row_range().start == needed {
                return Ok(true);
            }
            let child = seq.partition_plan(index, None)?;
            return Ok(WindowedPlan::seek_granularity(&child) == SeekGranularity::Row);
        }
        Ok(WindowedPlan::seek_granularity(&seg.plan) == SeekGranularity::Row)
    }

    fn split_segment_at_live_rows(
        &self,
        seg: PlanSegment,
        live_take: u64,
        request: &ExpansionRequest,
    ) -> VortexResult<(PlanSegment, PlanSegment)> {
        let total_phys = seg.physical_rows();
        let live_set = seg.live_rows();
        let raw_cut = find_physical_cut_for_live_rows(total_phys, &live_set, live_take);
        let masks = request
            .program()
            .masks()
            .output_cols
            .to_field_masks(seg.plan.dtype());
        let max_drift = raw_cut.min(total_phys.saturating_sub(raw_cut)) / 2;
        let cut = if let Some(advice) = WindowedPlan::split_advice(&seg.plan, &masks)
            && let Some(snapped) = advice.snap_cut(raw_cut, 0..total_phys, max_drift)
            && !live_set.intersect_range(0..snapped).is_empty()
            && !live_set.intersect_range(snapped..total_phys).is_empty()
        {
            snapped
        } else {
            raw_cut
        };
        let slice = |span: RowSpan| -> VortexResult<PlanSegment> {
            Ok(seg.child(
                span,
                WindowedPlan::slice(&seg.plan, span.parent_row_range())?,
            ))
        };
        let left = slice(RowSpan::new(0..cut))?;
        let right = slice(RowSpan::new(cut..total_phys))?;
        Ok((left, right))
    }

    fn build_split_from_bucket(
        bucket: Vec<PlanSegment>,
        estimated_live_rows: u64,
    ) -> VortexResult<Split> {
        let g_start = bucket.first().map_or(0, |s| s.root_row_range.start);
        let g_end = bucket.last().map_or(g_start, |s| s.root_row_range.end);

        let mut children: Vec<Arc<Plan>> = Vec::with_capacity(bucket.len());

        let mut next = g_start;
        for seg in bucket {
            if seg.root_row_range.start < next {
                vortex_bail!("overlapping physical split segments")
            }
            if seg.root_row_range.start > next {
                children.push(skipped_interval(
                    seg.plan.dtype(),
                    seg.root_row_range.start - next,
                ));
            }
            next = seg.root_row_range.end;
            let node_plan = match seg.deleted {
                Some(del) if !del.is_empty() => Arc::new(Plan::Deleted {
                    data: seg.plan,
                    deletes: Arc::new(ResolvedDeleteSource::new(del)),
                }),
                _ => seg.plan,
            };
            children.push(match seg.restriction {
                Some(restriction) => Arc::new(Plan::Selected {
                    data: node_plan,
                    restriction,
                }),
                None => node_plan,
            });
        }

        let plan = if children.len() == 1
            && let Some(only) = children.pop()
        {
            only
        } else {
            let dtype = children
                .first()
                .map_or(vortex_array::dtype::DType::Null, |p| p.dtype().clone());
            Plan::try_from_partitions(dtype, children)?
        };

        if plan.row_domain().exact_rows() != Some(g_end - g_start) {
            vortex_bail!("split data does not cover its physical range")
        }
        Ok(Split {
            root_row_range: g_start..g_end,
            estimated_live_rows,
            plan,
        })
    }
}

fn find_physical_cut_for_live_rows(total_phys: u64, live_set: &RowSet, live_take: u64) -> u64 {
    if live_take == 0 {
        return 0;
    }
    let mut rem = live_take;
    for run in live_set.to_runs_vec() {
        let r_len = run.end - run.start;
        if rem <= r_len {
            return run.start + rem;
        }
        rem -= r_len;
    }
    total_phys
}
