//! Zone-cluster partitioning and disjoint `PassthroughZone` detection across $K$ sorted runs.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::dtype::DType;

use crate::kernel::{LoserTree, MergeOutput, MergePolicy, NullsOrder, SortOrder, ZoneKeySpan};
use crate::plan::{Plan, RowSet};

use super::key::MergeKey;

/// Per-run zone cursor state in $K$-way `Merge`.
#[derive(Debug)]
pub(crate) struct RunState<K> {
    pub(crate) plan: Arc<Plan>,
    pub(crate) zones: Vec<(Range<u64>, Option<ZoneKeySpan<K>>)>,
    pub(crate) zone_cursor: usize,
    pub(crate) preloaded_deleted: RowSet,
}

impl<K: MergeKey> RunState<K> {
    /// Outer None vetoes passthrough. An exhausted run contributes an empty tree slot.
    fn passthrough_head(&self) -> Option<Option<K>> {
        match self.zones.get(self.zone_cursor) {
            None => Some(None),
            Some((
                _,
                Some(ZoneKeySpan::Bounded {
                    min,
                    has_nulls: false,
                    ..
                }),
            )) => Some(Some(min.clone())),
            _ => None,
        }
    }
}

/// Zone-level passthrough check and transitive overlapping-cluster builder across `RunState<K>`s.
pub(crate) struct ZoneClusterPlanner;

impl ZoneClusterPlanner {
    /// Checks whether the winning front zone across `runs` is strictly disjoint from all other
    /// live runs (`has_nulls == false`) via [`LoserTree::check_passthrough_zone`].
    pub(crate) fn try_pop_passthrough<K: MergeKey>(
        runs: &mut [RunState<K>],
        cached: &mut Option<LoserTree<K>>,
        order: SortOrder,
    ) -> Option<(usize, Arc<Plan>, Range<u64>)> {
        // Take ownership so any failed proof invalidates the tournament before
        // overlap planning can advance multiple cursors. Only a strict winner
        // passes, so zone heads never need row-level duplicate resolution.
        let cmp = |a: &K, b: &K| a.cmp_order(b, order);
        let mut tree = match cached.take() {
            Some(tree) => tree,
            None => {
                let heads = runs
                    .iter()
                    .map(RunState::passthrough_head)
                    .collect::<Option<_>>()?;
                LoserTree::new(heads, MergePolicy::KeepAll, cmp)
            }
        };
        let (win_s, _) = tree.peek_winner()?;
        let Some(ZoneKeySpan::Bounded { max, .. }) = &runs[win_s].zones[runs[win_s].zone_cursor].1
        else {
            return None;
        };
        if tree.check_passthrough_zone(max, cmp) != Some(win_s) {
            return None;
        }
        let z_idx = runs[win_s].zone_cursor;
        let z_range = runs[win_s].zones[z_idx].0.clone();
        if !runs[win_s].preloaded_deleted.is_empty()
            && !runs[win_s]
                .preloaded_deleted
                .intersect(&RowSet::from_range(z_range.clone()))
                .is_empty()
        {
            return None;
        }
        runs[win_s].zone_cursor += 1;
        // Replay only the winning path, O(log K) per consecutive disjoint zone.
        // A newly exposed unknown or nullable head forces a fresh proof next time.
        if let Some(mut next) = runs[win_s].passthrough_head() {
            let _ = tree.next_step(|_| next.take(), cmp);
            *cached = Some(tree);
        }
        Some((win_s, Arc::clone(&runs[win_s].plan), z_range))
    }

    /// Pops the minimal transitive connected cluster of overlapping zones across `runs`.
    pub(crate) fn pop_connected_overlap_cluster<K: MergeKey>(
        runs: &mut [RunState<K>],
        order: SortOrder,
    ) -> Vec<Option<Range<u64>>> {
        let k = runs.len();
        let mut window_ranges: Vec<Option<Range<u64>>> = vec![None; k];

        let mut seed_s: Option<usize> = None;
        for (s, r) in runs.iter().enumerate() {
            if r.zone_cursor >= r.zones.len() {
                continue;
            }
            match &r.zones[r.zone_cursor].1 {
                None => {
                    seed_s = Some(s);
                    break;
                }
                Some(ZoneKeySpan::NullOnly) if order.nulls == NullsOrder::First => {
                    seed_s = Some(s);
                    break;
                }
                Some(ZoneKeySpan::Bounded {
                    has_nulls: true, ..
                }) if order.nulls == NullsOrder::First => {
                    seed_s = Some(s);
                    break;
                }
                Some(ZoneKeySpan::Bounded { min, .. }) => {
                    seed_s = match seed_s {
                        None => Some(s),
                        Some(best_s) => {
                            if let Some(ZoneKeySpan::Bounded { min: b_min, .. }) =
                                &runs[best_s].zones[runs[best_s].zone_cursor].1
                            {
                                if min.cmp_order(b_min, order).is_lt() {
                                    Some(s)
                                } else {
                                    Some(best_s)
                                }
                            } else {
                                Some(best_s)
                            }
                        }
                    };
                }
                Some(ZoneKeySpan::NullOnly) => {
                    if seed_s.is_none() {
                        seed_s = Some(s);
                    }
                }
            }
        }

        let Some(first_s) = seed_s else {
            return window_ranges;
        };

        let mut unbounded = false;
        let mut cluster_upper: Option<K> = None;
        let mut include_null_only = false;

        let take_zone = |run: &mut RunState<K>,
                         slot: &mut Option<Range<u64>>,
                         unbounded: &mut bool,
                         cluster_upper: &mut Option<K>,
                         include_null_only: &mut bool| {
            let (zr, zspan) = run.zones[run.zone_cursor].clone();
            run.zone_cursor += 1;
            *slot = Some(match slot.take() {
                Some(prev) => prev.start..zr.end,
                None => zr,
            });
            match zspan {
                None => *unbounded = true,
                Some(ZoneKeySpan::NullOnly) => {
                    *include_null_only = true;
                    if order.nulls == NullsOrder::Last {
                        *unbounded = true;
                    }
                }
                Some(ZoneKeySpan::Bounded { max, has_nulls, .. }) => {
                    if has_nulls {
                        *include_null_only = true;
                        if order.nulls == NullsOrder::Last {
                            *unbounded = true;
                        }
                    }
                    *cluster_upper = match cluster_upper.take() {
                        None => Some(max),
                        Some(cur) => {
                            if max.cmp_order(&cur, order).is_gt() {
                                Some(max)
                            } else {
                                Some(cur)
                            }
                        }
                    };
                }
            }
        };

        take_zone(
            &mut runs[first_s],
            &mut window_ranges[first_s],
            &mut unbounded,
            &mut cluster_upper,
            &mut include_null_only,
        );

        loop {
            let mut changed = false;
            for s in 0..k {
                while runs[s].zone_cursor < runs[s].zones.len() {
                    let should_join = if unbounded {
                        true
                    } else {
                        match &runs[s].zones[runs[s].zone_cursor].1 {
                            None => true,
                            Some(ZoneKeySpan::NullOnly) => {
                                include_null_only || order.nulls == NullsOrder::First
                            }
                            Some(ZoneKeySpan::Bounded { min, has_nulls, .. }) => {
                                let null_pull = *has_nulls
                                    && (include_null_only || order.nulls == NullsOrder::First);
                                let key_pull = match &cluster_upper {
                                    Some(upper) => !min.cmp_order(upper, order).is_gt(),
                                    None => false,
                                };
                                null_pull || key_pull
                            }
                        }
                    };
                    if !should_join {
                        break;
                    }
                    take_zone(
                        &mut runs[s],
                        &mut window_ranges[s],
                        &mut unbounded,
                        &mut cluster_upper,
                        &mut include_null_only,
                    );
                    changed = true;
                }
            }
            if !changed {
                break;
            }
        }

        window_ranges
    }

    pub(crate) fn empty_null_plan() -> Arc<Plan> {
        Arc::new(Plan::Concat {
            row_count: 0,
            dtype: DType::Null,
            children: Vec::new(),
        })
    }

    pub(crate) fn merge_plain_i64_slices(runs: &[Vec<i64>], policy: MergePolicy) -> Vec<i64> {
        let mut pos = vec![0usize; runs.len()];
        let initial: Vec<Option<i64>> = runs.iter().map(|r| r.first().copied()).collect();
        let mut tree = LoserTree::new(initial, policy, Ord::cmp);
        let mut out = Vec::new();
        while let MergeOutput::Single { key, .. }
        | MergeOutput::LastWrite { key, .. }
        | MergeOutput::Combined { key, .. } = tree.next_step(
            |src| {
                pos[src] += 1;
                runs[src].get(pos[src]).copied()
            },
            Ord::cmp,
        ) {
            out.push(key);
        }
        out
    }
}

#[cfg(test)]
mod tests;
