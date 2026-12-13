//! Linearizable sequential claims and midpoint steals over native-width ordinals.
//! Ordinary runs fit in one atomic word. Very large virtual directories use
//! one short critical section per update, never spanning a format callback.

#[cfg(all(loom, feature = "loom"))]
use loom::sync::Mutex;
#[cfg(all(loom, feature = "loom"))]
use loom::sync::atomic::{AtomicU64, Ordering};
#[cfg(not(all(loom, feature = "loom")))]
use parking_lot::Mutex;
#[cfg(not(all(loom, feature = "loom")))]
use std::sync::atomic::{AtomicU64, Ordering};

use crate::plan::traits::SeekGranularity;

#[derive(Debug)]
enum State {
    Packed(AtomicU64),
    Wide(Mutex<(usize, usize)>),
}

/// Cache-line-isolated work-stealing index cursor over a half-open range.
#[repr(align(64))]
#[derive(Debug)]
pub struct Cursor {
    state: State,
    granularity: SeekGranularity,
}

impl Cursor {
    /// Creates a cursor over `[start_idx .. end_idx)`.
    #[must_use]
    pub fn new(start_idx: usize, end_idx: usize, granularity: SeekGranularity) -> Self {
        let range = (start_idx.min(end_idx), end_idx);
        let state = if u32::try_from(end_idx).is_ok() {
            State::Packed(AtomicU64::new(Self::pack(range)))
        } else {
            State::Wide(Mutex::new(range))
        };
        Self { state, granularity }
    }

    #[must_use]
    #[inline]
    pub const fn granularity(&self) -> SeekGranularity {
        self.granularity
    }

    /// Snapshot of the next unclaimed ordinal and exclusive end.
    #[must_use]
    #[inline]
    pub fn snapshot(&self) -> (usize, usize) {
        match &self.state {
            State::Packed(word) => Self::unpack(word.load(Ordering::Acquire)),
            State::Wide(bounds) => *Self::lock(bounds),
        }
    }

    #[must_use]
    #[inline]
    pub fn remaining(&self) -> usize {
        let (claimed, end) = self.snapshot();
        end - claimed
    }

    /// Claims only the ordinal whose row range was admitted. A peer advancing
    /// the head invalidates that admission, so the caller must recheck demand.
    #[inline]
    pub(crate) fn claim_at(&self, claimed: usize) -> Option<usize> {
        self.update(|head, end| {
            if head != claimed || head == end {
                return None;
            }
            Some(((head + 1, end), head))
        })
    }

    /// Claims the next sequential index, returning `None` when exhausted.
    #[inline]
    pub fn claim_next(&self) -> Option<usize> {
        self.claim_batch(1).map(|(start, _)| start)
    }

    /// Claims up to `batch` contiguous indices from the front.
    #[inline]
    pub fn claim_batch(&self, batch: usize) -> Option<(usize, usize)> {
        self.update(|head, end| {
            let take = batch.min(end - head);
            (take > 0).then_some(((head + take, end), (head, head + take)))
        })
    }

    /// Steals the upper half unless locked to a row group or fewer than two
    /// items remain. The split and shrink are a single state transition.
    pub fn try_bisect(&self) -> Option<Self> {
        if self.granularity == SeekGranularity::RowGroup {
            return None;
        }
        let (mid, end) = self.update(|head, end| {
            let half = (end - head) / 2;
            (half > 0).then_some(((head, head + half), (head + half, end)))
        })?;
        Some(Self::new(mid, end, self.granularity))
    }

    /// Both representations apply the same pure transition. Every transition
    /// shrinks the range, so packed endpoints always stay representable.
    #[inline]
    fn update<T>(
        &self,
        transition: impl Fn(usize, usize) -> Option<((usize, usize), T)>,
    ) -> Option<T> {
        match &self.state {
            State::Packed(word) => {
                let mut current = word.load(Ordering::Acquire);
                loop {
                    let (head, end) = Self::unpack(current);
                    let (next, result) = transition(head, end)?;
                    match word.compare_exchange_weak(
                        current,
                        Self::pack(next),
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => return Some(result),
                        Err(actual) => current = actual,
                    }
                }
            }
            State::Wide(bounds) => {
                let mut bounds = Self::lock(bounds);
                let (next, result) = transition(bounds.0, bounds.1)?;
                *bounds = next;
                Some(result)
            }
        }
    }

    fn lock(
        bounds: &Mutex<(usize, usize)>,
    ) -> impl std::ops::DerefMut<Target = (usize, usize)> + '_ {
        #[cfg(all(loom, feature = "loom"))]
        {
            bounds
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
        }
        #[cfg(not(all(loom, feature = "loom")))]
        bounds.lock()
    }

    #[inline]
    const fn pack((head, end): (usize, usize)) -> u64 {
        ((head as u64) << 32) | end as u64
    }

    #[inline]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "each endpoint occupies 32 bits"
    )]
    const fn unpack(word: u64) -> (usize, usize) {
        ((word >> 32) as usize, word as u32 as usize)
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
        assert!(cursor.try_bisect().is_none());
        assert_eq!(cursor.claim_next(), Some(0));
        assert!(cursor.try_bisect().is_none());
    }

    #[test]
    fn concurrent_claim_and_bisect_exact_partition() {
        let total = 2_048usize;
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
                    if let Some(stolen) = r.try_bisect() {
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
        assert_eq!(all.len(), total);
        let unique: BTreeSet<usize> = all.into_iter().collect();
        assert_eq!(unique.len(), total);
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
        check_partition(0);
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn loom_wide_cursor_claim_and_split_linearizable() {
        check_partition(usize::MAX - 5);
    }

    fn check_partition(start: usize) {
        loom::model(move || {
            let root = Arc::new(Cursor::new(start, start + 5, SeekGranularity::Row));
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
                if let Some(stolen) = r2.try_bisect() {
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
            assert_eq!(all, (start..start + 5).collect::<Vec<_>>());
        });
    }
}
