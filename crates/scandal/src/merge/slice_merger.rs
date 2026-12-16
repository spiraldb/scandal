//! Scalar, encoded and nullable keys share the kernel tournament and recipe assembly.

use std::cmp::Ordering;

use vortex_array::arrays::BoolArray;

use crate::kernel::{DuplicateKeyPolicy, KeyMergeResult, LoserTree};

use super::combine::MergeRecipe;

#[derive(Debug)]
pub(crate) struct SliceMergeOutcome {
    pub(crate) recipe: MergeRecipe,
    pub(crate) winning_counts: Vec<usize>,
    pub(crate) winning_local_indices: Vec<Vec<u64>>,
    pub(crate) superseded_rows: u64,
    pub(crate) combined_groups: u64,
}

impl SliceMergeOutcome {
    /// A head can borrow primitive or encoded bytes, or own a nullable key.
    /// Only exhaustion is represented by the outer Option.
    pub(super) fn merge<K: Clone>(
        lengths: &[usize],
        policy: DuplicateKeyPolicy,
        validity: &[Option<BoolArray>],
        key: impl Fn(usize, usize) -> Option<K>,
        compare: impl Fn(&K, &K) -> Ordering,
    ) -> Self {
        let streams = lengths.len();
        let mut result = SliceMergeOutcome {
            recipe: MergeRecipe::with_capacity(lengths.iter().sum::<usize>() / 2 + 16),
            winning_counts: vec![0; streams],
            winning_local_indices: lengths
                .iter()
                .map(|&len| match policy {
                    DuplicateKeyPolicy::KeepAll => Vec::new(),
                    _ => Vec::with_capacity(len),
                })
                .collect(),
            superseded_rows: 0,
            combined_groups: 0,
        };
        let heads = (0..streams).map(|stream| key(stream, 0)).collect();
        let mut tree = LoserTree::new(heads, policy, &compare);
        let mut cursors = vec![0; streams];
        let mut entries = Vec::with_capacity(streams);
        while let Some((winner, _)) = tree.peek_winner() {
            let start = cursors[winner];
            // KeepAll can consume a contiguous span with a single tree replay.
            // On ties the older stream wins, including at the span boundary.
            if policy == DuplicateKeyPolicy::KeepAll && start + 1 < lengths[winner] {
                if let Some((other, bound)) = tree.runner_up_key(&compare) {
                    while let Some(next) = key(winner, cursors[winner] + 1) {
                        if compare(&next, bound).then(winner.cmp(&other)).is_gt() {
                            break;
                        }
                        cursors[winner] += 1;
                    }
                } else {
                    cursors[winner] = lengths[winner] - 1;
                }
            }

            let step = tree.next_step(
                |stream| {
                    cursors[stream] += 1;
                    key(stream, cursors[stream])
                },
                &compare,
            );
            match step {
                KeyMergeResult::Single { .. } => {
                    let count = cursors[winner] - start;
                    result.winning_counts[winner] += count;
                    let mut remaining = count;
                    while remaining > 0 {
                        let span = u32::try_from(remaining).unwrap_or(u32::MAX);
                        result.recipe.push_span(winner, span);
                        remaining -= span as usize;
                    }
                }
                KeyMergeResult::LastWrite {
                    superseded_count, ..
                } => {
                    result.superseded_rows += superseded_count as u64;
                    result.winning_counts[winner] += 1;
                    result.winning_local_indices[winner].push(start as u64);
                    result.recipe.push_span(winner, 1);
                }
                KeyMergeResult::Combined { streams, .. } => {
                    result.combined_groups += u64::from(streams.len() > 1);
                    result.recipe.push_group(
                        streams
                            .into_iter()
                            .map(|stream| (stream, cursors[stream] - 1)),
                        validity,
                        &mut result.winning_counts,
                        &mut result.winning_local_indices,
                        &mut entries,
                    );
                }
                KeyMergeResult::Done => break,
            }
        }
        result
    }
}
