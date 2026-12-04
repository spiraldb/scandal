//! Driver 3 (`Merge`): K-way synchronized merge over `Plan`s.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;

use crate::kernel::{LoserTree, MergeOutput, MergePolicy, ZoneKeySpan};
use crate::plan::Plan;

use super::state::{MergeProgress, MergeState};

/// Driver 3: K-way `Merge` over sorted `Plan` sources.
#[derive(Debug)]
pub struct Merge {
    sources: Vec<Arc<Plan>>,
    zones: Vec<(usize, Range<u64>, ZoneKeySpan<i64>)>,
    overlapping_runs: Vec<Vec<i64>>,
    policy: MergePolicy,
    state: MergeState,
}

impl Merge {
    /// Creates a new `Merge` driver over `sources` with `policy`.
    #[must_use]
    pub fn new(sources: Vec<Arc<Plan>>, policy: MergePolicy) -> Self {
        let state = if sources.is_empty() {
            MergeState::Done
        } else {
            MergeState::Active
        };
        Self {
            sources,
            zones: Vec::new(),
            overlapping_runs: Vec::new(),
            policy,
            state,
        }
    }

    /// Attaches sorted zones `(source_idx, row_range, key_span)` for passthrough/merge.
    #[must_use]
    pub fn with_zones(mut self, mut zones: Vec<(usize, Range<u64>, ZoneKeySpan<i64>)>) -> Self {
        zones.sort_by_key(|(_, _, span)| match span {
            ZoneKeySpan::Bounded { min, .. } => *min,
            ZoneKeySpan::NullOnly { .. } => i64::MIN,
        });
        zones.reverse();
        self.zones = zones;
        self
    }

    /// Attaches overlapping sorted key streams for `LoserTree` merging.
    #[must_use]
    pub fn with_overlapping_runs(mut self, runs: Vec<Vec<i64>>) -> Self {
        self.overlapping_runs = runs;
        self
    }

    /// Returns the `MergePolicy`.
    #[must_use]
    pub fn policy(&self) -> MergePolicy {
        self.policy
    }

    /// Returns the current `MergeState`.
    #[must_use]
    pub fn state(&self) -> MergeState {
        self.state
    }

    /// Returns the number of merge sources.
    #[must_use]
    pub fn num_sources(&self) -> usize {
        self.sources.len()
    }

    /// Advances `Merge` by one step, emitting `PassthroughZone` for disjoint zones or `Batch` via `LoserTree`.
    pub fn step(&mut self) -> MergeProgress {
        match self.state {
            MergeState::Active => {
                if let Some((source_idx, row_range, span)) = self.zones.pop() {
                    if let ZoneKeySpan::Bounded {
                        min,
                        max,
                        has_nulls: false,
                    } = span
                    {
                        let all_other_bounded_non_null = self.zones.iter().all(|(_, _, other)| {
                            matches!(
                                other,
                                ZoneKeySpan::Bounded {
                                    has_nulls: false,
                                    ..
                                }
                            )
                        });
                        if all_other_bounded_non_null {
                            let mut heads: Vec<(usize, i64)> = vec![(0, min)];
                            for (idx, (_, _, other)) in self.zones.iter().enumerate() {
                                if let ZoneKeySpan::Bounded { min: o_min, .. } = other {
                                    heads.push((idx + 1, *o_min));
                                }
                            }
                            if heads.len() == 1 {
                                return MergeProgress::PassthroughZone {
                                    source_idx,
                                    row_range,
                                };
                            }
                            let tree = LoserTree::new(
                                heads.into_iter().map(|(_, k)| Some(k)).collect(),
                                self.policy,
                                Ord::cmp,
                            );
                            if tree.check_passthrough_zone(&max, Ord::cmp) == Some(0) {
                                return MergeProgress::PassthroughZone {
                                    source_idx,
                                    row_range,
                                };
                            }
                        }
                    }
                    // Overlapping or nullable zones: merge decoded keys from sources via LoserTree.
                    let mut cluster = vec![(source_idx, row_range)];
                    while let Some((s_idx, r_range, _)) = self.zones.pop() {
                        cluster.push((s_idx, r_range));
                    }
                    let mut runs = Vec::with_capacity(cluster.len());
                    let mut slots = crate::morsel::CanonicalSlots::new();
                    let mut cache = crate::morsel::ColumnCache::new();
                    let bufs = crate::plan::ReadBuffers::empty();
                    for (s_idx, r_range) in cluster {
                        if let Some(src) = self.sources.get(s_idx)
                            && let Plan::Leaf(leaf) = src.as_ref()
                        {
                            let mut cx = crate::plan::EvalCx::new(&mut slots, &mut cache);
                            if let Ok(arr) =
                                leaf.decode(&crate::plan::RowSet::from_range(r_range), &bufs, &mut cx)
                            {
                                let mut ctx = vortex_array::ExecutionCtx::new(
                                    crate::scan::worker::WORKER_SESSION.clone(),
                                );
                                if let Ok(prim) = arr.execute::<PrimitiveArray>(&mut ctx) {
                                    runs.push(prim.as_slice::<i64>().to_vec());
                                }
                            }
                        }
                    }
                    let mut pos = vec![0usize; runs.len()];
                    let initial: Vec<Option<i64>> =
                        runs.iter().map(|r| r.first().copied()).collect();
                    let mut tree = LoserTree::new(initial, self.policy, Ord::cmp);
                    let mut out = Vec::new();
                    loop {
                        match tree.next_step(
                            |src| {
                                pos[src] += 1;
                                runs[src].get(pos[src]).copied()
                            },
                            Ord::cmp,
                        ) {
                            MergeOutput::Single { key, .. }
                            | MergeOutput::LastWrite { key, .. }
                            | MergeOutput::Combined { key, .. } => out.push(key),
                            MergeOutput::Done => break,
                        }
                    }
                    return MergeProgress::Batch(PrimitiveArray::from_iter(out).into_array());
                }

                if !self.overlapping_runs.is_empty() {
                    let runs = std::mem::take(&mut self.overlapping_runs);
                    let mut pos = vec![0usize; runs.len()];
                    let initial: Vec<Option<i64>> = runs
                        .iter()
                        .map(|r| r.first().copied())
                        .collect();
                    let mut tree = LoserTree::new(initial, self.policy, Ord::cmp);
                    let mut out = Vec::new();
                    loop {
                        match tree.next_step(
                            |src| {
                                pos[src] += 1;
                                runs[src].get(pos[src]).copied()
                            },
                            Ord::cmp,
                        ) {
                            MergeOutput::Single { key, .. }
                            | MergeOutput::LastWrite { key, .. }
                            | MergeOutput::Combined { key, .. } => out.push(key),
                            MergeOutput::Done => break,
                        }
                    }
                    self.state = MergeState::Done;
                    return MergeProgress::Batch(PrimitiveArray::from_iter(out).into_array());
                }

                self.state = MergeState::Done;
                MergeProgress::Done
            }
            MergeState::Done => MergeProgress::Done,
        }
    }
}
