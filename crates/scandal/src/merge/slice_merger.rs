//! Specialized flat tournament over non-null `&[K]` key slices producing compact [`MergeRecipePlan`]s.

use std::cmp::Ordering;

use crate::kernel::{MergePolicy, RowKeyTable, SortOrder};

use super::combine::MergeRecipePlan;
use super::key::MergeKey;

/// Outcome statistics produced alongside [`MergeRecipePlan`] by [`SliceMerger::merge_slices`].
#[derive(Debug)]
pub(crate) struct SliceMergeOutcome {
    pub(crate) plan: MergeRecipePlan,
    pub(crate) winning_counts: Vec<usize>,
    pub(crate) winning_local_indices: Vec<Vec<u64>>,
    pub(crate) superseded_rows: u64,
    pub(crate) combined_groups: u64,
}

/// Zero-allocation-per-step tournament loser tree specialized for non-null `&[K]` slices.
pub(crate) struct SliceMerger;

impl SliceMerger {
    const SENTINEL: u32 = u32::MAX;

    pub(crate) fn merge_slices<K: MergeKey>(
        slices: &[&[K]],
        policy: MergePolicy,
        order: SortOrder,
    ) -> SliceMergeOutcome {
        let k = slices.len();
        let is_keep_all = policy == MergePolicy::KeepAll;
        let total_in_rows: usize = slices.iter().map(|s| s.len()).sum();

        let mut winning_counts = vec![0usize; k];
        let mut winning_local_indices: Vec<Vec<u64>> = vec![Vec::new(); k];
        if !is_keep_all {
            for (s, sl) in slices.iter().enumerate() {
                winning_local_indices[s].reserve(sl.len());
            }
        }
        let mut plan = MergeRecipePlan::with_capacity(total_in_rows / 2 + 16);
        if k == 0 || total_in_rows == 0 {
            return SliceMergeOutcome {
                plan,
                winning_counts,
                winning_local_indices,
                superseded_rows: 0,
                combined_groups: 0,
            };
        }

        let cap = k.max(1).next_power_of_two();
        let mut tree = vec![Self::SENTINEL; cap];
        let mut cursors = vec![0usize; k];
        let mut lens: Vec<usize> = slices.iter().map(|s| s.len()).collect();

        // Build tournament bottom-up once, indexing `&slices[s][cursors[s]]` directly (zero `Option<K>`!).
        let mut winners: Vec<u32> = (0..cap)
            .map(|i| {
                if i < k && lens[i] > 0 {
                    u32::try_from(i).unwrap_or(Self::SENTINEL)
                } else {
                    Self::SENTINEL
                }
            })
            .collect();
        let mut level = cap;
        while level > 1 {
            let half = level / 2;
            for i in 0..half {
                let (w, l) = Self::play_match(
                    winners[2 * i],
                    winners[2 * i + 1],
                    slices,
                    &cursors,
                    policy,
                    order,
                );
                tree[half + i] = l;
                winners[i] = w;
            }
            level = half;
        }
        tree[0] = winners[0];

        let mut superseded_rows = 0u64;
        let mut combined_groups = 0u64;
        let mut combined_buf: Vec<(u32, u32)> = Vec::with_capacity(k);

        match policy {
            MergePolicy::KeepAll => {
                while tree[0] != Self::SENTINEL {
                    let win = tree[0] as usize;
                    let win_slice = slices[win];
                    let win_len = lens[win];
                    let mut cur = cursors[win] + 1;
                    let mut run_len = 1u32;

                    // Peek runner-up key along leaf-to-root path to drain contiguous runs in a tight
                    // inner slice loop before touching the tournament tree!
                    if cur < win_len {
                        match Self::runner_up(&tree, slices, &cursors, cap, win, policy, order) {
                            None => {
                                let rem = win_len - cur;
                                run_len =
                                    run_len.saturating_add(u32::try_from(rem).unwrap_or(u32::MAX));
                                cur = win_len;
                            }
                            Some((ru_s, ru_key)) => {
                                while cur < win_len
                                    && Self::stream_wins(
                                        win,
                                        &win_slice[cur],
                                        ru_s,
                                        ru_key,
                                        policy,
                                        order,
                                    )
                                {
                                    cur += 1;
                                    run_len += 1;
                                }
                            }
                        }
                    }

                    cursors[win] = cur;
                    winning_counts[win] += run_len as usize;
                    plan.push_span(win, run_len);
                    Self::replay_from(&mut tree, slices, &cursors, &lens, cap, win, policy, order);
                }
            }
            MergePolicy::LastWriteWins => {
                while tree[0] != Self::SENTINEL {
                    let win = tree[0] as usize;
                    let popped_idx = cursors[win];
                    let win_key = slices[win][popped_idx].clone();
                    cursors[win] = popped_idx + 1;
                    Self::replay_from(&mut tree, slices, &cursors, &lens, cap, win, policy, order);

                    while tree[0] != Self::SENTINEL {
                        let next_s = tree[0] as usize;
                        if next_s == win {
                            break;
                        }
                        let next_k = &slices[next_s][cursors[next_s]];
                        if win_key.cmp_order(next_k, order) != Ordering::Equal {
                            break;
                        }
                        cursors[next_s] += 1;
                        Self::replay_from(
                            &mut tree, slices, &cursors, &lens, cap, next_s, policy, order,
                        );
                        superseded_rows += 1;
                    }

                    winning_counts[win] += 1;
                    winning_local_indices[win].push(popped_idx as u64);
                    plan.push_span(win, 1);
                }
            }
            MergePolicy::Combine => {
                while tree[0] != Self::SENTINEL {
                    let win = tree[0] as usize;
                    let popped_idx = cursors[win];
                    let win_key = slices[win][popped_idx].clone();
                    cursors[win] = popped_idx + 1;
                    Self::replay_from(&mut tree, slices, &cursors, &lens, cap, win, policy, order);

                    let win_pos_0 = winning_counts[win];
                    winning_counts[win] = win_pos_0 + 1;
                    winning_local_indices[win].push(popped_idx as u64);

                    combined_buf.clear();
                    combined_buf.push((
                        u32::try_from(win).unwrap_or(0),
                        u32::try_from(win_pos_0).unwrap_or(0),
                    ));
                    let mut last_stream = win;

                    while tree[0] != Self::SENTINEL {
                        let next_s = tree[0] as usize;
                        if next_s == last_stream {
                            break;
                        }
                        let next_k = &slices[next_s][cursors[next_s]];
                        if win_key.cmp_order(next_k, order) != Ordering::Equal {
                            break;
                        }
                        let n_popped = cursors[next_s];
                        cursors[next_s] = n_popped + 1;
                        Self::replay_from(
                            &mut tree, slices, &cursors, &lens, cap, next_s, policy, order,
                        );

                        let wp = winning_counts[next_s];
                        winning_counts[next_s] = wp + 1;
                        winning_local_indices[next_s].push(n_popped as u64);
                        combined_buf.push((
                            u32::try_from(next_s).unwrap_or(0),
                            u32::try_from(wp).unwrap_or(0),
                        ));
                        last_stream = next_s;
                    }

                    if combined_buf.len() == 1 {
                        plan.push_span(win, 1);
                    } else {
                        combined_groups += 1;
                        plan.push_combined(&combined_buf);
                    }
                }
            }
        }
        let _ = &mut lens;

        SliceMergeOutcome {
            plan,
            winning_counts,
            winning_local_indices,
            superseded_rows,
            combined_groups,
        }
    }

    #[inline]
    fn runner_up<'a, K: MergeKey>(
        tree: &[u32],
        slices: &[&'a [K]],
        cursors: &[usize],
        cap: usize,
        win: usize,
        policy: MergePolicy,
        order: SortOrder,
    ) -> Option<(usize, &'a K)> {
        let mut best: Option<(usize, &'a K)> = None;
        let mut node = (cap + win) / 2;
        while node >= 1 {
            let loser = tree[node];
            if loser != Self::SENTINEL {
                let l_idx = loser as usize;
                let l_key = &slices[l_idx][cursors[l_idx]];
                best = match best {
                    None => Some((l_idx, l_key)),
                    Some((b_idx, b_key)) => {
                        if Self::stream_wins(l_idx, l_key, b_idx, b_key, policy, order) {
                            Some((l_idx, l_key))
                        } else {
                            best
                        }
                    }
                };
            }
            node /= 2;
        }
        best
    }

    #[inline]
    #[expect(clippy::too_many_arguments)]
    fn replay_from<K: MergeKey>(
        tree: &mut [u32],
        slices: &[&[K]],
        cursors: &[usize],
        lens: &[usize],
        cap: usize,
        stream_idx: usize,
        policy: MergePolicy,
        order: SortOrder,
    ) {
        let mut candidate = if cursors[stream_idx] < lens[stream_idx] {
            u32::try_from(stream_idx).unwrap_or(Self::SENTINEL)
        } else {
            Self::SENTINEL
        };
        let mut node = (cap + stream_idx) / 2;
        while node >= 1 {
            let opponent = tree[node];
            let (w, l) = Self::play_match(candidate, opponent, slices, cursors, policy, order);
            tree[node] = l;
            candidate = w;
            node /= 2;
        }
        tree[0] = candidate;
    }

    #[inline]
    fn play_match<K: MergeKey>(
        a: u32,
        b: u32,
        slices: &[&[K]],
        cursors: &[usize],
        policy: MergePolicy,
        order: SortOrder,
    ) -> (u32, u32) {
        match (a, b) {
            (Self::SENTINEL, _) => (b, a),
            (_, Self::SENTINEL) => (a, b),
            (ai, bi) => {
                let au = ai as usize;
                let bu = bi as usize;
                let ka = &slices[au][cursors[au]];
                let kb = &slices[bu][cursors[bu]];
                if Self::stream_wins(au, ka, bu, kb, policy, order) {
                    (a, b)
                } else {
                    (b, a)
                }
            }
        }
    }

    #[inline]
    fn stream_wins<K: MergeKey>(
        a_idx: usize,
        a_key: &K,
        b_idx: usize,
        b_key: &K,
        policy: MergePolicy,
        order: SortOrder,
    ) -> bool {
        match a_key.cmp_order(b_key, order) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => match policy {
                MergePolicy::LastWriteWins => a_idx > b_idx,
                MergePolicy::KeepAll | MergePolicy::Combine => a_idx < b_idx,
            },
        }
    }

    /// Zero-per-row-allocation tournament loser tree over `vortex-row` [`RowKeyTable`]s!
    ///
    /// Indexes contiguous `&[u8]` slices directly inside each stream's `RowKeyTable` (handling
    /// arbitrary composite keys, mixed `ASC/DESC`, `NULLS FIRST/LAST`, strings, decimals, structs,
    /// and lists without allocating a single per-row `Vec<u8>`, `String`, or `Option<K>`).
    pub(crate) fn merge_row_tables(
        tables: &[Option<&RowKeyTable>],
        policy: MergePolicy,
    ) -> SliceMergeOutcome {
        let k = tables.len();
        let is_keep_all = policy == MergePolicy::KeepAll;
        let lens: Vec<usize> = tables
            .iter()
            .map(|t| t.map_or(0, RowKeyTable::len))
            .collect();
        let total_in_rows: usize = lens.iter().sum();

        let mut winning_counts = vec![0usize; k];
        let mut winning_local_indices: Vec<Vec<u64>> = vec![Vec::new(); k];
        if !is_keep_all {
            for (s, &len) in lens.iter().enumerate() {
                winning_local_indices[s].reserve(len);
            }
        }
        let mut plan = MergeRecipePlan::with_capacity(total_in_rows / 2 + 16);
        if k == 0 || total_in_rows == 0 {
            return SliceMergeOutcome {
                plan,
                winning_counts,
                winning_local_indices,
                superseded_rows: 0,
                combined_groups: 0,
            };
        }

        let cap = k.max(1).next_power_of_two();
        let mut tree = vec![Self::SENTINEL; cap];
        let mut cursors = vec![0usize; k];

        let mut winners: Vec<u32> = (0..cap)
            .map(|i| {
                if i < k && lens[i] > 0 {
                    u32::try_from(i).unwrap_or(Self::SENTINEL)
                } else {
                    Self::SENTINEL
                }
            })
            .collect();
        let mut level = cap;
        while level > 1 {
            let half = level / 2;
            for i in 0..half {
                let (w, l) = Self::play_row_match(
                    winners[2 * i],
                    winners[2 * i + 1],
                    tables,
                    &cursors,
                    policy,
                );
                tree[half + i] = l;
                winners[i] = w;
            }
            level = half;
        }
        tree[0] = winners[0];

        let mut superseded_rows = 0u64;
        let mut combined_groups = 0u64;
        let mut combined_buf: Vec<(u32, u32)> = Vec::with_capacity(k);

        match policy {
            MergePolicy::KeepAll => {
                while tree[0] != Self::SENTINEL {
                    let win = tree[0] as usize;
                    let win_len = lens[win];
                    let mut cur = cursors[win] + 1;
                    let mut run_len = 1u32;

                    if cur < win_len
                        && let Some(win_tbl) = tables[win]
                    {
                        match Self::row_runner_up(&tree, tables, &cursors, cap, win, policy) {
                            None => {
                                let rem = win_len - cur;
                                run_len =
                                    run_len.saturating_add(u32::try_from(rem).unwrap_or(u32::MAX));
                                cur = win_len;
                            }
                            Some((ru_s, ru_bytes)) => {
                                while cur < win_len
                                    && Self::row_stream_wins(
                                        win,
                                        win_tbl.bytes_at(cur),
                                        ru_s,
                                        ru_bytes,
                                        policy,
                                    )
                                {
                                    cur += 1;
                                    run_len += 1;
                                }
                            }
                        }
                    }

                    cursors[win] = cur;
                    winning_counts[win] += run_len as usize;
                    plan.push_span(win, run_len);
                    Self::replay_row_from(&mut tree, tables, &cursors, &lens, cap, win, policy);
                }
            }
            MergePolicy::LastWriteWins => {
                while tree[0] != Self::SENTINEL {
                    let win = tree[0] as usize;
                    let popped_idx = cursors[win];
                    let win_bytes = tables[win].map_or(&[][..], |t| t.bytes_at(popped_idx));
                    cursors[win] = popped_idx + 1;
                    Self::replay_row_from(&mut tree, tables, &cursors, &lens, cap, win, policy);

                    while tree[0] != Self::SENTINEL {
                        let next_s = tree[0] as usize;
                        if next_s == win {
                            break;
                        }
                        let next_bytes =
                            tables[next_s].map_or(&[][..], |t| t.bytes_at(cursors[next_s]));
                        if win_bytes != next_bytes {
                            break;
                        }
                        cursors[next_s] += 1;
                        Self::replay_row_from(
                            &mut tree, tables, &cursors, &lens, cap, next_s, policy,
                        );
                        superseded_rows += 1;
                    }

                    winning_counts[win] += 1;
                    winning_local_indices[win].push(popped_idx as u64);
                    plan.push_span(win, 1);
                }
            }
            MergePolicy::Combine => {
                while tree[0] != Self::SENTINEL {
                    let win = tree[0] as usize;
                    let popped_idx = cursors[win];
                    let win_bytes = tables[win].map_or(&[][..], |t| t.bytes_at(popped_idx));
                    cursors[win] = popped_idx + 1;
                    Self::replay_row_from(&mut tree, tables, &cursors, &lens, cap, win, policy);

                    let win_pos_0 = winning_counts[win];
                    winning_counts[win] = win_pos_0 + 1;
                    winning_local_indices[win].push(popped_idx as u64);

                    combined_buf.clear();
                    combined_buf.push((
                        u32::try_from(win).unwrap_or(0),
                        u32::try_from(win_pos_0).unwrap_or(0),
                    ));
                    let mut last_stream = win;

                    while tree[0] != Self::SENTINEL {
                        let next_s = tree[0] as usize;
                        if next_s == last_stream {
                            break;
                        }
                        let next_bytes =
                            tables[next_s].map_or(&[][..], |t| t.bytes_at(cursors[next_s]));
                        if win_bytes != next_bytes {
                            break;
                        }
                        let n_popped = cursors[next_s];
                        cursors[next_s] = n_popped + 1;
                        Self::replay_row_from(
                            &mut tree, tables, &cursors, &lens, cap, next_s, policy,
                        );

                        let wp = winning_counts[next_s];
                        winning_counts[next_s] = wp + 1;
                        winning_local_indices[next_s].push(n_popped as u64);
                        combined_buf.push((
                            u32::try_from(next_s).unwrap_or(0),
                            u32::try_from(wp).unwrap_or(0),
                        ));
                        last_stream = next_s;
                    }

                    if combined_buf.len() == 1 {
                        plan.push_span(win, 1);
                    } else {
                        combined_groups += 1;
                        plan.push_combined(&combined_buf);
                    }
                }
            }
        }

        SliceMergeOutcome {
            plan,
            winning_counts,
            winning_local_indices,
            superseded_rows,
            combined_groups,
        }
    }

    #[inline]
    fn row_runner_up<'a>(
        tree: &[u32],
        tables: &[Option<&'a RowKeyTable>],
        cursors: &[usize],
        cap: usize,
        win: usize,
        policy: MergePolicy,
    ) -> Option<(usize, &'a [u8])> {
        let mut best: Option<(usize, &'a [u8])> = None;
        let mut node = (cap + win) / 2;
        while node >= 1 {
            let loser = tree[node];
            if loser != Self::SENTINEL {
                let l_idx = loser as usize;
                let l_bytes = tables[l_idx].map_or(&[][..], |t| t.bytes_at(cursors[l_idx]));
                best = match best {
                    None => Some((l_idx, l_bytes)),
                    Some((b_idx, b_bytes)) => {
                        if Self::row_stream_wins(l_idx, l_bytes, b_idx, b_bytes, policy) {
                            Some((l_idx, l_bytes))
                        } else {
                            best
                        }
                    }
                };
            }
            node /= 2;
        }
        best
    }

    #[inline]
    fn replay_row_from(
        tree: &mut [u32],
        tables: &[Option<&RowKeyTable>],
        cursors: &[usize],
        lens: &[usize],
        cap: usize,
        stream_idx: usize,
        policy: MergePolicy,
    ) {
        let mut candidate = if cursors[stream_idx] < lens[stream_idx] {
            u32::try_from(stream_idx).unwrap_or(Self::SENTINEL)
        } else {
            Self::SENTINEL
        };
        let mut node = (cap + stream_idx) / 2;
        while node >= 1 {
            let opponent = tree[node];
            let (w, l) = Self::play_row_match(candidate, opponent, tables, cursors, policy);
            tree[node] = l;
            candidate = w;
            node /= 2;
        }
        tree[0] = candidate;
    }

    #[inline]
    fn play_row_match(
        a: u32,
        b: u32,
        tables: &[Option<&RowKeyTable>],
        cursors: &[usize],
        policy: MergePolicy,
    ) -> (u32, u32) {
        match (a, b) {
            (Self::SENTINEL, _) => (b, a),
            (_, Self::SENTINEL) => (a, b),
            (ai, bi) => {
                let au = ai as usize;
                let bu = bi as usize;
                let ka = tables[au].map_or(&[][..], |t| t.bytes_at(cursors[au]));
                let kb = tables[bu].map_or(&[][..], |t| t.bytes_at(cursors[bu]));
                if Self::row_stream_wins(au, ka, bu, kb, policy) {
                    (a, b)
                } else {
                    (b, a)
                }
            }
        }
    }

    #[inline]
    fn row_stream_wins(
        a_idx: usize,
        a_bytes: &[u8],
        b_idx: usize,
        b_bytes: &[u8],
        policy: MergePolicy,
    ) -> bool {
        match a_bytes.cmp(b_bytes) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => match policy {
                MergePolicy::LastWriteWins => a_idx > b_idx,
                MergePolicy::KeepAll | MergePolicy::Combine => a_idx < b_idx,
            },
        }
    }
}
