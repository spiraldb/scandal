//! Zone-cluster partitioning and disjoint `PassthroughZone` detection across $K$ sorted runs.

use std::collections::BTreeMap;
use std::ops::Range;
use std::sync::Arc;

use crate::kernel::key_span::Endpoint;
use crate::kernel::{DuplicateKeyPolicy, LoserTree, SortOrder, ZoneKeySpan};
use crate::plan::Plan;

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

/// One tournament follows the run cursors through both passthrough and
/// overlapping windows. A failed passthrough proof leaves all heads intact.
#[derive(Debug)]
pub(super) struct ZoneClusterPlanner<K> {
    heads: LoserTree<Endpoint<K>>,
    order: SortOrder,
}

impl<K: MergeKey> ZoneClusterPlanner<K> {
    pub(super) fn new(runs: &[MergeRunCursor<K>], order: SortOrder) -> Self {
        let heads = runs.iter().map(|run| run.lower(order)).collect();
        Self {
            heads: LoserTree::new(heads, DuplicateKeyPolicy::KeepAll, |a, b| {
                a.compare(b, |a, b| a.cmp_lower(b, order))
            }),
            order,
        }
    }

    pub(super) fn exhausted(&self) -> bool {
        self.heads.is_exhausted()
    }

    pub(super) fn try_pop_passthrough(
        &mut self,
        runs: &mut [MergeRunCursor<K>],
    ) -> Option<(usize, Range<u64>)> {
        let order = self.order;
        let cmp = |a: &Endpoint<K>, b: &Endpoint<K>| a.compare(b, |a, b| a.cmp_lower(b, order));
        let tree = &mut self.heads;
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
        if !runs[win_s].plan.proves_visible_range(z_range.clone()) {
            return None;
        }
        runs[win_s].zone_cursor += 1;
        // Replay only the winning path, O(log K) per consecutive disjoint zone.
        let _ = tree.next_step(|_| runs[win_s].lower(order), cmp);
        Some((win_s, z_range))
    }

    /// Pops the minimal transitive connected cluster of overlapping zones across `runs`.
    pub(super) fn pop_connected_overlap_cluster(
        &mut self,
        runs: &mut [MergeRunCursor<K>],
    ) -> BTreeMap<usize, Range<u64>> {
        let order = self.order;
        let cmp = |a: &Endpoint<K>, b: &Endpoint<K>| a.compare(b, |a, b| a.cmp_lower(b, order));
        // Dense page indices must preserve original source order for ties,
        // even when zones join the cluster in a different order.
        let mut ranges = BTreeMap::new();
        let tree = &mut self.heads;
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
            ranges.entry(source).or_insert_with(|| rows.clone()).end = rows.end;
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
                for (source, run) in runs.iter_mut().enumerate() {
                    let remaining = &run.zones[run.zone_cursor..];
                    if let (Some(first), Some(last)) = (remaining.first(), remaining.last()) {
                        ranges.entry(source).or_insert_with(|| first.0.clone()).end = last.0.end;
                        run.zone_cursor = run.zones.len();
                    }
                }
                *self = Self::new(&[], order);
                break;
            }
            let _ = tree.next_step(|_| run.lower(order), cmp);
        }
        ranges
    }
}

#[cfg(test)]
mod tests;
