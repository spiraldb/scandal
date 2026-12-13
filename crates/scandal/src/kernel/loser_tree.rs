//! Key-only $K$-way tournament `LoserTree` for Driver 3 (`Merge`: LSM compaction / MoR).
//!
//! Resolves `DuplicateKeyPolicy::{KeepAll, LastWriteWins, Combine}` in $O(\log K)$ comparisons per item
//! and detects zero-decode disjoint passthrough opportunities (`PassthroughZone`) when the current
//! winning stream has no key overlap with the runner-up stream!

use std::cmp::Ordering;

use smallvec::SmallVec;

/// Duplicate-key resolution policy across $K$ sorted runs (ordered `0..K` from oldest to newest,
/// with higher `stream_idx` representing newer writes in `LastWriteWins`).
/// `LastWriteWins` and `Combine` require keys to be unique within each input run.
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
pub enum DuplicateKeyPolicy {
    /// Emit every row from every stream in `(key, stream_idx)` stable order.
    KeepAll,
    /// For equal keys across streams, emit ONLY the newest stream's entry (highest `stream_idx`)
    /// and advance/discard all older streams sharing that exact key.
    LastWriteWins,
    /// Coalesce all streams currently positioned at the winning key into a single `Combine` group
    /// (ordered oldest `stream_idx` -> newest `stream_idx`) for associative state folding.
    Combine,
}

/// Output step produced by `LoserTree` under its configured `DuplicateKeyPolicy`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KeyMergeResult<K> {
    /// Single winning `(stream_idx, key)` (`KeepAll` or uncontested key).
    Single { stream_idx: usize, key: K },
    /// Newest `(stream_idx, key)` won while `superseded_count` older duplicates were skipped.
    LastWrite {
        stream_idx: usize,
        key: K,
        superseded_count: usize,
    },
    /// All streams sharing `key` (sorted ascending by `stream_idx`: oldest to newest).
    Combined {
        key: K,
        streams: SmallVec<[usize; 4]>,
    },
    /// Every stream in the tournament is exhausted.
    Done,
}

/// $O(\log K)$ tournament loser tree over $K$ sorted key streams.
///
/// Internal layout:
/// - `capacity` is rounded up to a power of two (`>= 1`).
/// - `tree[0]` stores the overall **winner** stream index (`SENTINEL` when exhausted).
/// - `tree[1..capacity]` stores the **loser** at each internal tournament node.
/// - `keys[0..num_streams]` holds each stream's current head key (`None` when exhausted).
#[derive(Clone, Debug)]
pub struct LoserTree<K> {
    num_streams: usize,
    capacity: usize,
    /// `u32::MAX` denotes an exhausted sentinel stream (loses to every live stream).
    tree: Vec<u32>,
    keys: Vec<Option<K>>,
    duplicate_key_policy: DuplicateKeyPolicy,
}

impl<K: Clone> LoserTree<K> {
    const SENTINEL: u32 = u32::MAX;

    /// Builds a `LoserTree` from initial stream head keys (`None` = already empty stream).
    #[must_use]
    pub fn new<F>(
        initial_keys: Vec<Option<K>>,
        duplicate_key_policy: DuplicateKeyPolicy,
        mut cmp: F,
    ) -> Self
    where
        F: FnMut(&K, &K) -> Ordering,
    {
        let num_streams = initial_keys.len();
        let capacity = num_streams.max(1).next_power_of_two();
        let mut lt = Self {
            num_streams,
            capacity,
            tree: vec![Self::SENTINEL; capacity],
            keys: initial_keys,
            duplicate_key_policy,
        };
        lt.rebuild(&mut cmp);
        lt
    }

    /// Returns the number of input streams $K$.
    #[must_use]
    #[inline]
    pub const fn num_streams(&self) -> usize {
        self.num_streams
    }

    /// Returns the active `DuplicateKeyPolicy`.
    #[must_use]
    #[inline]
    pub const fn duplicate_key_policy(&self) -> DuplicateKeyPolicy {
        self.duplicate_key_policy
    }

    /// Returns `true` when all $K$ streams are exhausted.
    #[must_use]
    #[inline]
    pub fn is_exhausted(&self) -> bool {
        self.num_streams == 0 || self.tree[0] == Self::SENTINEL
    }

    /// Peeks `(winner_stream_idx, &winner_key)` without advancing any stream.
    #[must_use]
    #[inline]
    pub fn peek_winner(&self) -> Option<(usize, &K)> {
        if self.is_exhausted() {
            return None;
        }
        let win = self.tree[0] as usize;
        self.keys.get(win)?.as_ref().map(|k| (win, k))
    }

    /// Peeks the runner-up key (smallest key across all streams OTHER than `winner_stream`),
    /// by inspecting only the $O(\log K)$ losers along the leaf-to-root path of `winner_stream`!
    ///
    /// Crucial for zero-decode `PassthroughZone`: if the winning stream's current zone `max_key`
    /// is strictly `< runner_up_key` (in `cmp` order) — or `None` when only 1 live stream remains
    /// — the entire zone can be passed through verbatim with ZERO row-level decoding!
    #[must_use]
    pub fn runner_up_key<F>(&self, mut cmp: F) -> Option<(usize, &K)>
    where
        F: FnMut(&K, &K) -> Ordering,
    {
        let (win, _) = self.peek_winner()?;
        let mut best: Option<(usize, &K)> = None;
        let mut node = (self.capacity + win) / 2;
        while node >= 1 {
            let loser = self.tree[node];
            if loser != Self::SENTINEL {
                let l_idx = loser as usize;
                if let Some(l_key) = self.keys[l_idx].as_ref() {
                    best = match best {
                        None => Some((l_idx, l_key)),
                        Some((b_idx, b_key)) => {
                            if Self::stream_wins(
                                l_idx,
                                l_key,
                                b_idx,
                                b_key,
                                self.duplicate_key_policy,
                                &mut cmp,
                            ) {
                                Some((l_idx, l_key))
                            } else {
                                Some((b_idx, b_key))
                            }
                        }
                    };
                }
            }
            node /= 2;
        }
        best
    }

    /// Returns `Some(winner_stream)` if the winning stream's zone ending at `zone_max_key` is
    /// strictly disjoint from all other live streams and can be copied with zero decode!
    ///
    /// Note: Under `LastWriteWins` or `Combine`, internal duplicates *within* the same single run
    /// are assumed already compacted per LSM run invariant; if `allow_multi_row` is true, returns
    /// `Some(winner_stream)` whenever `runner_up` is absent or `cmp(zone_max_key, runner_up) == Less`.
    #[must_use]
    pub fn check_passthrough_zone<F>(&self, zone_max_key: &K, mut cmp: F) -> Option<usize>
    where
        F: FnMut(&K, &K) -> Ordering,
    {
        let (win, _) = self.peek_winner()?;
        match self.runner_up_key(&mut cmp) {
            None => Some(win),
            Some((_, next_key)) => (cmp(zone_max_key, next_key) == Ordering::Less).then_some(win),
        }
    }

    /// Steps the tournament according to `self.duplicate_key_policy`, pulling replacement keys via
    /// `next_key(stream_idx)` ONLY for streams whose head key was consumed.
    pub fn next_step<N, F>(&mut self, mut next_key: N, mut cmp: F) -> KeyMergeResult<K>
    where
        N: FnMut(usize) -> Option<K>,
        F: FnMut(&K, &K) -> Ordering,
    {
        if self.is_exhausted() {
            return KeyMergeResult::Done;
        }
        let win = self.tree[0] as usize;
        let Some(win_key) = self.keys[win].take() else {
            return KeyMergeResult::Done;
        };
        self.keys[win] = next_key(win);
        self.replay_from(win, &mut cmp);

        match self.duplicate_key_policy {
            DuplicateKeyPolicy::KeepAll => KeyMergeResult::Single {
                stream_idx: win,
                key: win_key,
            },
            DuplicateKeyPolicy::LastWriteWins => {
                // Under `LastWriteWins`, `stream_wins` breaks ties in favor of HIGHER `stream_idx`
                // (newest run wins first!), so any remaining streams currently equal to `win_key`
                // are older versions (or same-stream duplicates) that must be skipped!
                let mut superseded_count = 0usize;
                while let Some((next_s, next_k)) = self.peek_winner() {
                    if cmp(&win_key, next_k) != Ordering::Equal {
                        break;
                    }
                    // Only discard strictly older streams (`next_s < win`); if the SAME stream
                    // had duplicate keys, keep or supersede? In LSM runs keys are unique per run;
                    // if a single run has duplicates, higher/equal ties still advance older ones.
                    if next_s == win {
                        break;
                    }
                    self.keys[next_s] = next_key(next_s);
                    self.replay_from(next_s, &mut cmp);
                    superseded_count += 1;
                }
                KeyMergeResult::LastWrite {
                    stream_idx: win,
                    key: win_key,
                    superseded_count,
                }
            }
            DuplicateKeyPolicy::Combine => {
                // Under `Combine`, `stream_wins` breaks ties by LOWER `stream_idx` (oldest first),
                // so draining equal keys yields ascending `stream_idx`s cleanly!
                let mut streams: SmallVec<[usize; 4]> = SmallVec::new();
                streams.push(win);
                while let Some((next_s, next_k)) = self.peek_winner() {
                    if cmp(&win_key, next_k) != Ordering::Equal {
                        break;
                    }
                    // Avoid merging two consecutive rows from the exact same stream if non-unique.
                    if streams.last() == Some(&next_s) {
                        break;
                    }
                    self.keys[next_s] = next_key(next_s);
                    self.replay_from(next_s, &mut cmp);
                    streams.push(next_s);
                }
                KeyMergeResult::Combined {
                    key: win_key,
                    streams,
                }
            }
        }
    }

    fn rebuild<F>(&mut self, cmp: &mut F)
    where
        F: FnMut(&K, &K) -> Ordering,
    {
        if self.num_streams == 0 {
            self.tree[0] = Self::SENTINEL;
            return;
        }
        // Seed leaves and play bottom-up winners, recording losers at each internal node.
        let mut winners: Vec<u32> = (0..self.capacity)
            .map(|i| {
                if i < self.num_streams && self.keys[i].is_some() {
                    u32::try_from(i).unwrap_or(Self::SENTINEL)
                } else {
                    Self::SENTINEL
                }
            })
            .collect();

        let mut level_size = self.capacity;
        while level_size > 1 {
            let half = level_size / 2;
            for i in 0..half {
                let left = winners[2 * i];
                let right = winners[2 * i + 1];
                let (w, l) = self.play_match(left, right, cmp);
                self.tree[half + i] = l;
                winners[i] = w;
            }
            level_size = half;
        }
        self.tree[0] = winners[0];
    }

    #[inline]
    fn replay_from<F>(&mut self, stream_idx: usize, cmp: &mut F)
    where
        F: FnMut(&K, &K) -> Ordering,
    {
        let mut candidate = if self.keys[stream_idx].is_some() {
            u32::try_from(stream_idx).unwrap_or(Self::SENTINEL)
        } else {
            Self::SENTINEL
        };
        let mut node = (self.capacity + stream_idx) / 2;
        while node >= 1 {
            let opponent = self.tree[node];
            let (w, l) = self.play_match(candidate, opponent, cmp);
            self.tree[node] = l;
            candidate = w;
            node /= 2;
        }
        self.tree[0] = candidate;
    }

    #[inline]
    fn play_match<F>(&self, a: u32, b: u32, cmp: &mut F) -> (u32, u32)
    where
        F: FnMut(&K, &K) -> Ordering,
    {
        match (a, b) {
            (Self::SENTINEL, _) => (b, a),
            (_, Self::SENTINEL) => (a, b),
            (ai, bi) => {
                let a_usize = ai as usize;
                let b_usize = bi as usize;
                match (&self.keys[a_usize], &self.keys[b_usize]) {
                    (None, _) => (b, a),
                    (_, None) => (a, b),
                    (Some(ka), Some(kb)) => {
                        if Self::stream_wins(
                            a_usize,
                            ka,
                            b_usize,
                            kb,
                            self.duplicate_key_policy,
                            cmp,
                        ) {
                            (a, b)
                        } else {
                            (b, a)
                        }
                    }
                }
            }
        }
    }

    #[inline]
    fn stream_wins<F>(
        a_idx: usize,
        a_key: &K,
        b_idx: usize,
        b_key: &K,
        duplicate_key_policy: DuplicateKeyPolicy,
        cmp: &mut F,
    ) -> bool
    where
        F: FnMut(&K, &K) -> Ordering,
    {
        match cmp(a_key, b_key) {
            Ordering::Less => true,
            Ordering::Greater => false,
            Ordering::Equal => match duplicate_key_policy {
                // Newest stream (higher `stream_idx`) wins ties first under `LastWriteWins`!
                DuplicateKeyPolicy::LastWriteWins => a_idx > b_idx,
                // Oldest stream (lower `stream_idx`) wins ties first under `KeepAll` & `Combine`!
                DuplicateKeyPolicy::KeepAll | DuplicateKeyPolicy::Combine => a_idx < b_idx,
            },
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_streams(
        streams: &[Vec<i64>],
        duplicate_key_policy: DuplicateKeyPolicy,
    ) -> Vec<KeyMergeResult<i64>> {
        let mut cursors: Vec<usize> = vec![0; streams.len()];
        let init: Vec<Option<i64>> = streams
            .iter()
            .enumerate()
            .map(|(s, v)| {
                v.first().copied().inspect(|_| {
                    cursors[s] = 1;
                })
            })
            .collect();

        let mut tree = LoserTree::new(init, duplicate_key_policy, i64::cmp);
        let mut out = Vec::new();
        loop {
            let step = tree.next_step(
                |s| {
                    let c = cursors[s];
                    if c < streams[s].len() {
                        cursors[s] = c + 1;
                        Some(streams[s][c])
                    } else {
                        None
                    }
                },
                i64::cmp,
            );
            if step == KeyMergeResult::Done {
                break;
            }
            out.push(step);
        }
        out
    }

    #[test]
    fn policies_keep_all_last_write_wins_combine_and_passthrough() {
        // 3 LSM runs (0 = oldest, 2 = newest)
        let runs = vec![vec![1, 5, 10, 20], vec![2, 5, 15], vec![5, 20, 30, 40, 50]];

        // 1. KeepAll: 11 total items, ties ordered 0 -> 1 -> 2
        let keep = run_streams(&runs, DuplicateKeyPolicy::KeepAll);
        let keep_pairs: Vec<(usize, i64)> = keep
            .into_iter()
            .filter_map(|m| match m {
                KeyMergeResult::Single { stream_idx, key } => Some((stream_idx, key)),
                _ => None,
            })
            .collect();
        assert_eq!(
            keep_pairs,
            vec![
                (0, 1),
                (1, 2),
                (0, 5),
                (1, 5),
                (2, 5),
                (0, 10),
                (1, 15),
                (0, 20),
                (2, 20),
                (2, 30),
                (2, 40),
                (2, 50),
            ]
        );

        // 2. LastWriteWins: key 5 won by stream 2 (superseding 2), key 20 won by stream 2 (superseding 1)
        let lww = run_streams(&runs, DuplicateKeyPolicy::LastWriteWins);
        assert_eq!(
            lww,
            vec![
                KeyMergeResult::LastWrite {
                    stream_idx: 0,
                    key: 1,
                    superseded_count: 0
                },
                KeyMergeResult::LastWrite {
                    stream_idx: 1,
                    key: 2,
                    superseded_count: 0
                },
                KeyMergeResult::LastWrite {
                    stream_idx: 2,
                    key: 5,
                    superseded_count: 2
                },
                KeyMergeResult::LastWrite {
                    stream_idx: 0,
                    key: 10,
                    superseded_count: 0
                },
                KeyMergeResult::LastWrite {
                    stream_idx: 1,
                    key: 15,
                    superseded_count: 0
                },
                KeyMergeResult::LastWrite {
                    stream_idx: 2,
                    key: 20,
                    superseded_count: 1
                },
                KeyMergeResult::LastWrite {
                    stream_idx: 2,
                    key: 30,
                    superseded_count: 0
                },
                KeyMergeResult::LastWrite {
                    stream_idx: 2,
                    key: 40,
                    superseded_count: 0
                },
                KeyMergeResult::LastWrite {
                    stream_idx: 2,
                    key: 50,
                    superseded_count: 0
                },
            ]
        );

        // 3. Combine: key 5 combines [0, 1, 2], key 20 combines [0, 2]
        let comb = run_streams(&runs, DuplicateKeyPolicy::Combine);
        assert_eq!(
            comb[2],
            KeyMergeResult::Combined {
                key: 5,
                streams: SmallVec::from_slice(&[0, 1, 2]),
            }
        );
        assert_eq!(
            comb[5],
            KeyMergeResult::Combined {
                key: 20,
                streams: SmallVec::from_slice(&[0, 2]),
            }
        );

        // 4. Disjoint passthrough detection (`check_passthrough_zone`):
        // Stream 0 has [1..=8], stream 1 starts at 10, stream 2 starts at 25.
        let pt_tree = LoserTree::new(
            vec![Some(1i64), Some(10), Some(25)],
            DuplicateKeyPolicy::LastWriteWins,
            i64::cmp,
        );
        assert_eq!(pt_tree.runner_up_key(i64::cmp), Some((1, &10)));
        assert_eq!(pt_tree.check_passthrough_zone(&8, i64::cmp), Some(0));
        assert_eq!(pt_tree.check_passthrough_zone(&10, i64::cmp), None); // overlaps 10!
        assert_eq!(pt_tree.check_passthrough_zone(&12, i64::cmp), None);
    }
}
