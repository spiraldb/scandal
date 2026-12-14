//! Zone-cluster partitioning and disjoint `PassthroughZone` detection across $K$ sorted runs.

use std::ops::Range;
use std::sync::Arc;

use crate::kernel::key_span::Endpoint;
use crate::kernel::{DuplicateKeyPolicy, LoserTree, SortOrder, ZoneKeySpan};
use crate::plan::{PartitionSequence, Plan, PreloadedDeletes};

use super::key::MergeKey;

/// Per-run zone cursor state in $K$-way `Merge`.
#[derive(Debug)]
pub(crate) struct MergeRunCursor<K> {
    pub(crate) plan: Arc<Plan>,
    pub(crate) zones: Vec<(Range<u64>, Option<ZoneKeySpan<K>>)>,
    pub(crate) zone_cursor: usize,
}

impl<K: MergeKey> MergeRunCursor<K> {
    fn lower(&self, order: SortOrder) -> Option<Endpoint<K>> {
        let (_, span) = self.zones.get(self.zone_cursor)?;
        Some(
            span.as_ref()
                .map_or(Endpoint::First, |span| span.lower(order).cloned()),
        )
    }
}

/// Zone-level passthrough check and transitive overlapping-cluster builder across `MergeRunCursor<K>`s.
pub(crate) struct ZoneClusterPlanner;

impl ZoneClusterPlanner {
    /// Checks whether the winning front zone across `runs` is strictly disjoint from all other
    /// live runs (`has_nulls == false`) via [`LoserTree::runner_up_key`].
    pub(crate) fn try_pop_passthrough<K: MergeKey>(
        runs: &mut [MergeRunCursor<K>],
        cached: &mut Option<LoserTree<Endpoint<K>>>,
        order: SortOrder,
    ) -> Option<(usize, Arc<Plan>, Range<u64>)> {
        // Take ownership so any failed proof invalidates the tournament before
        // overlap planning can advance multiple cursors. Only a strict winner
        // passes, so zone heads never need row-level duplicate resolution.
        let cmp = |a: &Endpoint<K>, b: &Endpoint<K>| a.compare(b, |a, b| a.cmp_lower(b, order));
        let mut tree = match cached.take() {
            Some(tree) => tree,
            None => {
                let heads = runs.iter().map(|run| run.lower(order)).collect();
                LoserTree::new(heads, DuplicateKeyPolicy::KeepAll, cmp)
            }
        };
        let (win_s, _) = tree.peek_winner()?;
        let Some(ZoneKeySpan::Bounded {
            max,
            has_nulls: false,
            ..
        }) = &runs[win_s].zones[runs[win_s].zone_cursor].1
        else {
            return None;
        };
        if tree
            .runner_up_key(cmp)
            .is_some_and(|(_, lower)| !Endpoint::Key(max).before(&lower.as_ref(), order))
        {
            return None;
        }
        let z_idx = runs[win_s].zone_cursor;
        let z_range = runs[win_s].zones[z_idx].0.clone();
        if !Self::can_splice(&runs[win_s].plan, &z_range) {
            return None;
        }
        runs[win_s].zone_cursor += 1;
        // Replay only the winning path, O(log K) per consecutive disjoint zone.
        let _ = tree.next_step(|_| runs[win_s].lower(order), cmp);
        *cached = Some(tree);
        Some((win_s, Arc::clone(&runs[win_s].plan), z_range))
    }

    /// A physical reference bypasses decoding and all visibility masks.
    /// Require a proof without opening children just to speculate on a splice.
    fn can_splice(plan: &Plan, rows: &Range<u64>) -> bool {
        if plan.preserves_physical_rows() {
            return true;
        }
        match plan {
            // A delete in one partition cannot invalidate the proof for a
            // sibling. Stay on one path, even for deeply nested sequences.
            Plan::Concat(PartitionSequence::Stored(children)) => {
                let Some((index, span)) = children.locate(rows.start) else {
                    return false;
                };
                let child = &children[index];
                rows.end <= span.end
                    && child.dtype() == children.dtype()
                    && Self::can_splice(child, &(rows.start - span.start..rows.end - span.start))
            }
            Plan::WithFileMetadata { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. } => Self::can_splice(data, rows),
            Plan::Selected { data, restriction } => {
                restriction.validate(data).is_ok()
                    && restriction
                        .apply(&crate::RowSet::from_range(rows.clone()))
                        .len()
                        == rows.end - rows.start
                    && Self::can_splice(data, rows)
            }
            Plan::Deleted { data, deletes } => {
                let visible = match deletes.preloaded() {
                    PreloadedDeletes::Excluded(mask) => !mask.overlaps_range(rows.clone()),
                    PreloadedDeletes::Included(keep) => keep.covers_range(rows.clone()),
                    PreloadedDeletes::Lazy => false,
                };
                visible && Self::can_splice(data, rows)
            }
            _ => false,
        }
    }

    /// Pops the minimal transitive connected cluster of overlapping zones across `runs`.
    pub(crate) fn pop_connected_overlap_cluster<K: MergeKey>(
        runs: &mut [MergeRunCursor<K>],
        order: SortOrder,
    ) -> Vec<Option<Range<u64>>> {
        // Keep a tournament of lower endpoints. A newly exposed head can
        // extend the cluster, even if its run wasn't adjacent to the seed.
        let cmp = |a: &Endpoint<K>, b: &Endpoint<K>| a.compare(b, |a, b| a.cmp_lower(b, order));
        let heads = runs.iter().map(|run| run.lower(order)).collect();
        let mut tree = LoserTree::new(heads, DuplicateKeyPolicy::KeepAll, cmp);
        let mut ranges: Vec<Option<Range<u64>>> = vec![None; runs.len()];
        let mut upper: Option<Endpoint<K>> = None;
        while let Some((source, lower)) = tree.peek_winner() {
            if upper
                .as_ref()
                .is_some_and(|end| end.as_ref().before(&lower.as_ref(), order))
            {
                break;
            }

            let run = &mut runs[source];
            let (rows, span) = &run.zones[run.zone_cursor];
            let start = ranges[source].as_ref().map_or(rows.start, |r| r.start);
            ranges[source] = Some(start..rows.end);
            let end = span
                .as_ref()
                .map_or(Endpoint::Last, |s| s.upper(order).cloned());
            if upper
                .as_ref()
                .is_none_or(|prev| prev.compare(&end, |a, b| a.cmp_upper(b, order)).is_lt())
            {
                upper = Some(end);
            }
            run.zone_cursor += 1;
            if matches!(upper, Some(Endpoint::Last)) {
                // Unknown bounds or NULLS LAST cover the entire remaining
                // key space. Avoid replaying every zone of an unindexed run.
                for (run, range) in runs.iter_mut().zip(&mut ranges) {
                    let remaining = &run.zones[run.zone_cursor..];
                    if let (Some(first), Some(last)) = (remaining.first(), remaining.last()) {
                        let start = range.as_ref().map_or(first.0.start, |r| r.start);
                        *range = Some(start..last.0.end);
                        run.zone_cursor = run.zones.len();
                    }
                }
                break;
            }
            let _ = tree.next_step(|_| run.lower(order), cmp);
        }
        ranges
    }
}

#[cfg(test)]
mod tests;
