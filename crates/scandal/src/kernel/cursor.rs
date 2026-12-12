//! Cache-line-padded single-`AtomicU64` Bisect-on-Steal `Cursor` (`R15`, `S0`).
//!
//! Packs `(claimed_idx: u32, end_idx: u32)` into a single `AtomicU64` so sequential claims and
//! cross-worker midpoint steals execute linearizably without double-claim or lost tail races.

#[cfg(all(loom, feature = "loom"))]
use loom::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::atomic::{AtomicU64, Ordering};

use crate::plan::traits::SeekGranularity;

/// Cache-line-isolated work-stealing index cursor over `[start_idx .. end_idx)`.
///
/// Bit layout of `state`:
/// - High 32 bits: `claimed_idx: u32` (next unclaimed item index).
/// - Low 32 bits: `end_idx: u32` (exclusive upper bound).
#[repr(align(64))]
#[derive(Debug)]
pub struct Cursor {
    state: AtomicU64,
    granularity: SeekGranularity,
}

impl Cursor {
    /// Creates a new `Cursor` over `[start_idx .. end_idx)` with `granularity`.
    #[must_use]
    pub fn new(start_idx: u32, end_idx: u32, granularity: SeekGranularity) -> Self {
        let clamped_start = start_idx.min(end_idx);
        Self {
            state: AtomicU64::new(Self::pack(clamped_start, end_idx)),
            granularity,
        }
    }

    /// Returns the seek granularity governing whether `try_split()` is permitted.
    #[must_use]
    #[inline]
    pub const fn granularity(&self) -> SeekGranularity {
        self.granularity
    }

    /// Snapshot of `(claimed_idx, end_idx)` for telemetry / tests.
    #[must_use]
    #[inline]
    pub fn snapshot(&self) -> (u32, u32) {
        Self::unpack(self.state.load(Ordering::Acquire))
    }

    /// Returns the approximate remaining unclaimed items in this cursor.
    #[must_use]
    #[inline]
    pub fn remaining(&self) -> u32 {
        let (claimed, end) = self.snapshot();
        end.saturating_sub(claimed)
    }

    /// Claims only the ordinal whose row range was admitted. A peer advancing
    /// the head invalidates that admission, so the caller must recheck demand.
    #[inline]
    pub(crate) fn claim_at(&self, claimed: u32) -> Option<u32> {
        let (head, end) = self.snapshot();
        if head != claimed || head >= end {
            return None;
        }
        self.state
            .compare_exchange(
                Self::pack(head, end),
                Self::pack(head + 1, end),
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .ok()
            .map(|_| head)
    }

    /// Atomically claims the next sequential index `claimed_idx`, returning `None` when exhausted.
    #[inline]
    pub fn claim_next(&self) -> Option<u32> {
        let mut cur = self.state.load(Ordering::Acquire);
        loop {
            let (claimed, end) = Self::unpack(cur);
            if claimed >= end {
                return None;
            }
            let next = Self::pack(claimed + 1, end);
            match self
                .state
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Some(claimed),
                Err(actual) => cur = actual,
            }
        }
    }

    /// Atomically claims up to `batch` contiguous indices `(start, end)` from the front.
    #[inline]
    pub fn claim_batch(&self, batch: u32) -> Option<(u32, u32)> {
        if batch == 0 {
            return None;
        }
        let mut cur = self.state.load(Ordering::Acquire);
        loop {
            let (claimed, end) = Self::unpack(cur);
            if claimed >= end {
                return None;
            }
            let take = (end - claimed).min(batch);
            let new_claimed = claimed + take;
            let next = Self::pack(new_claimed, end);
            match self
                .state
                .compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Some((claimed, new_claimed)),
                Err(actual) => cur = actual,
            }
        }
    }

    /// Bisect-on-Steal: atomically steals the upper half `[mid .. end)` into a new `Cursor`
    /// while shrinking `self` to `[claimed .. mid)` in a single `compare_exchange`.
    ///
    /// Returns `None` when locked to `SeekGranularity::RowGroup` (e.g., Parquet lacking `OffsetIndex`)
    /// or when fewer than 2 unclaimed items remain.
    pub fn try_split(&self) -> Option<Self> {
        if self.granularity == SeekGranularity::RowGroup {
            return None;
        }

        let mut cur = self.state.load(Ordering::Acquire);
        loop {
            let (claimed, end) = Self::unpack(cur);
            let rem = end.saturating_sub(claimed);
            if rem < 2 {
                return None;
            }
            let mid = claimed + (rem / 2);
            let shrunk = Self::pack(claimed, mid);
            match self
                .state
                .compare_exchange_weak(cur, shrunk, Ordering::AcqRel, Ordering::Acquire)
            {
                Ok(_) => return Some(Self::new(mid, end, self.granularity)),
                Err(actual) => cur = actual,
            }
        }
    }

    #[inline]
    const fn pack(claimed: u32, end: u32) -> u64 {
        ((claimed as u64) << 32) | (end as u64)
    }

    #[inline]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "packed u64 intentionally holds two u32s"
    )]
    const fn unpack(word: u64) -> (u32, u32) {
        ((word >> 32) as u32, word as u32)
    }
}

#[cfg(all(test, not(all(loom, feature = "loom"))))]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::Arc;
    use std::thread;

    use super::*;

    #[test]
    fn row_group_granularity_disables_split() {
        let cursor = Cursor::new(0, 100, SeekGranularity::RowGroup);
        assert_eq!(align_of::<Cursor>(), 64);
        assert!(cursor.try_split().is_none());
        assert_eq!(cursor.claim_next(), Some(0));
        assert!(cursor.try_split().is_none());
    }

    #[test]
    fn concurrent_claim_and_bisect_exact_partition() {
        let total = 2_048u32;
        let root = Arc::new(Cursor::new(0, total, SeekGranularity::Row));
        let mut handles = Vec::new();

        // Owner claims sequentially from root.
        let r0 = Arc::clone(&root);
        handles.push(thread::spawn(move || {
            let mut claimed = Vec::new();
            while let Some(idx) = r0.claim_next() {
                claimed.push(idx);
                thread::yield_now();
            }
            claimed
        }));

        // 7 thieves repeatedly bisect and drain stolen sub-cursors.
        for _ in 0..7 {
            let r = Arc::clone(&root);
            handles.push(thread::spawn(move || {
                let mut claimed = Vec::new();
                loop {
                    if let Some(stolen) = r.try_split() {
                        while let Some(idx) = stolen.claim_next() {
                            claimed.push(idx);
                        }
                    } else if let Some(idx) = r.claim_next() {
                        claimed.push(idx);
                    } else if r.remaining() == 0 {
                        break;
                    }
                    thread::yield_now();
                }
                claimed
            }));
        }

        let mut all = Vec::new();
        for h in handles {
            if let Ok(part) = h.join() {
                all.extend(part);
            }
        }
        assert_eq!(all.len(), total as usize);
        let unique: BTreeSet<u32> = all.into_iter().collect();
        assert_eq!(unique.len(), total as usize);
        assert_eq!(unique.first(), Some(&0));
        assert_eq!(unique.last(), Some(&(total - 1)));
    }
}

#[cfg(all(test, loom, feature = "loom"))]
mod loom_tests {
    use loom::sync::Arc;
    use loom::thread;

    use super::*;

    #[test]
    fn loom_ordered_admission_cannot_claim_the_next_child_by_racing() {
        loom::model(|| {
            let run = Arc::new(Cursor::new(0, 2, SeekGranularity::Row));
            let peer = Arc::clone(&run);
            let other = thread::spawn(move || peer.claim_at(0));
            let here = run.claim_at(0);
            let there = other.join().unwrap_or_default();
            assert!(matches!((here, there), (Some(0), None) | (None, Some(0))));
            assert_eq!(run.claim_next(), Some(1));
            assert_eq!(run.remaining(), 0);
        });
    }

    #[test]
    fn loom_cursor_claim_and_split_linearizable() {
        loom::model(|| {
            let root = Arc::new(Cursor::new(0, 5, SeekGranularity::Row));
            let r1 = Arc::clone(&root);
            let r2 = Arc::clone(&root);

            let t1 = thread::spawn(move || {
                let mut out = Vec::new();
                while let Some(i) = r1.claim_next() {
                    out.push(i);
                }
                out
            });

            let t2 = thread::spawn(move || {
                let mut out = Vec::new();
                if let Some(stolen) = r2.try_split() {
                    while let Some(i) = stolen.claim_next() {
                        out.push(i);
                    }
                }
                while let Some(i) = r2.claim_next() {
                    out.push(i);
                }
                out
            });

            let mut all = t1.join().unwrap_or_default();
            all.extend(t2.join().unwrap_or_default());
            all.sort_unstable();
            assert_eq!(all, vec![0, 1, 2, 3, 4]);
        });
    }
}
