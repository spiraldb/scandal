//! A selection used as part of a work key.

use std::hash::{Hash, Hasher};
use std::ops::Range;

use scandal::kernel::RowSet;

pub use scandal_next_core::seam::Selection;

#[derive(Debug,PartialEq,Eq)]
#[cfg_attr(not(any(test, feature = "planner-work")), derive(Clone))]
pub struct Rows {
    set: RowSet,
}

#[cfg(any(test, feature = "planner-work"))]
impl Clone for Rows {
    fn clone(&self) -> Self {
        crate::lattice::work::count(|t| t.selection_clones += 1);
        Self { set: self.set.clone() }
    }
}

impl Hash for Rows {
    fn hash<H: Hasher>(&self, state: &mut H) {
        // The key already includes the work and its range. Only selections
        // of that same work compete here. Resolve ties by exact RowSet
        // equality instead of walking every bitmap on its first lookup.
        self.set.len().hash(state);
        self.set.bounds().hash(state);
    }
}

impl From<RowSet> for Rows {
    fn from(set: RowSet) -> Self { Self { set } }
}

impl Rows {
    pub const fn empty() -> Self {
        Self { set: RowSet::empty() }
    }

    pub fn as_set(&self) -> &RowSet {
        &self.set
    }
}

impl Selection for Rows {
    fn all(rows: Range<u64>) -> Self {
        RowSet::from_range(rows).into()
    }

    fn count(&self) -> u64 {
        self.set.len()
    }

    fn first(&self, n: u64) -> Self {
        if n >= self.count() {
            return self.clone();
        }
        self.set.delivery_prefix(n, false).into()
    }

    fn clip(&self, rows: &Range<u64>) -> Self {
        if self.set.bounds().is_none_or(|r| rows.start <= r.start && r.end <= rows.end) {
            return self.clone();
        }
        self.set.intersect(&RowSet::from_range(rows.clone())).into()
    }

    fn meets(&self, rows: &Range<u64>) -> bool {
        self.set.overlaps_range(rows.clone())
    }

    fn and(&self, o: &Self) -> Self {
        self.set.intersect(&o.set).into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::{BTreeSet,HashSet};
    use std::hash::DefaultHasher;

    use vortex_mask::Mask;
    use scandal::kernel::row_set::RUN_WORK;

    fn sparse() -> Rows {
        RowSet::from_ranges((0..4096).map(|i| i*1024..i*1024+2)).into()
    }

    #[test]
    fn first_stops_at_the_cut() {
        let rows = sparse();
        RUN_WORK.set(0);
        let prefix = rows.first(1);
        let work = RUN_WORK.get();
        assert_eq!(prefix, Rows::all(0..1));
        assert!(work < 10, "{work} visits");
    }

    #[test]
    fn covering_clip_does_not_walk_runs() {
        let rows = sparse();
        RUN_WORK.set(0);
        let same = rows.clip(&(0..u64::MAX));
        assert_eq!(RUN_WORK.get(), 0);
        assert_eq!(same, rows);
    }

    #[test]
    fn hashing_a_selection_and_its_clones_never_walks_runs() {
        let rows = sparse();
        let same = rows.clone();
        RUN_WORK.set(0);
        let first = hash(&rows);
        assert_eq!(hash(&same),first);
        assert_eq!(RUN_WORK.get(),0);
    }

    #[test]
    fn same_extent_and_count_do_not_alias_work() {
        let first = Rows::from(RowSet::from_indices(vec![1,9,29]).unwrap());
        let second = Rows::from(RowSet::from_indices(vec![1,10,29]).unwrap());
        assert_eq!(hash(&first),hash(&second));
        let mut keys = HashSet::from([first,second]);
        assert!(!keys.insert(Rows::from(RowSet::from_ranges([1..2,9..10,29..30]))));
        assert_eq!(keys.len(),2);
    }

    fn hash(rows: &Rows) -> u64 {
        let mut h = DefaultHasher::new();
        rows.hash(&mut h);
        h.finish()
    }

    fn check(rows: &Rows, expected: &BTreeSet<u64>) {
        assert_eq!(rows.count(), expected.len() as u64);
        assert!(rows.as_set().to_runs_vec().into_iter().flatten().eq(expected.iter().copied()));
        let runs = Rows::from(RowSet::from_ranges(expected.iter().map(|&i| i..i + 1)));
        assert_eq!(hash(rows), hash(&runs));
        assert_eq!(rows, &runs);
    }

    #[test]
    fn encodings_and_cuts() {
        let mut seed = 813u64;
        let mut random = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        for base in [0, (1 << 32) - 31, 1 << 48] {
            for len in [63, 64, 65, 128, 4097] {
                for rate in [0, 1, 500, 999, 1000] {
                    for cluster in [1, 17] {
                        let mut keep = false;
                        let expected: BTreeSet<_> = (base..base + len).filter(|i| {
                            if (i - base) % cluster == 0 {
                                keep = random() % 1000 < rate;
                            }
                            keep
                        }).collect();
                        let mask = Mask::from_iter((base..base + len).map(|i| expected.contains(&i)));
                        let bitmap = Rows::from(RowSet::from_mask(base, mask).unwrap());
                        let sorted = Rows::from(RowSet::from_indices(expected.iter().copied().collect()).unwrap());
                        check(&bitmap, &expected);
                        assert_eq!(sorted, bitmap);
                        if rate == 1000 {
                            assert_eq!(bitmap, Rows::all(base..base + len));
                        }
                        let other: BTreeSet<_> = (base..base + len).filter(|_| random() % 2 == 0).collect();
                        let rhs = Rows::from(RowSet::from_ranges(other.iter().map(|&i| i..i + 1)));
                        let common = expected.intersection(&other).copied().collect();
                        check(&bitmap.and(&rhs), &common);
                        check(&rhs.and(&sorted), &common);
                        for cut in [0, len, random() % len, 64] {
                            let span = base + cut..base + len;
                            let remaining: BTreeSet<_> = expected.iter().copied().filter(|i| span.contains(i)).collect();
                            assert_eq!(bitmap.meets(&span), !remaining.is_empty());
                            check(&bitmap.clip(&span), &remaining);
                            check(&sorted.first(cut), &expected.iter().copied().take(cut as usize).collect());
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn shifted_bitmap_and_sorted_points_across_word_edges() {
        let base = (1u64 << 32) - 64;
        let points = [base, base + 63, base + 64, base + 255];
        let expected = BTreeSet::from(points);
        let sorted = Rows::from(RowSet::from_indices(points.into()).unwrap());
        for pad in 0..64 {
            let mask = Mask::from_iter((base - pad..base + 260).map(|i| expected.contains(&i)));
            let bitmap = Rows::from(RowSet::from_mask(base - pad, mask).unwrap());
            assert!(bitmap.as_set().is_bitmap());
            assert_eq!(bitmap, sorted);
            check(&bitmap, &expected);
            assert_eq!(bitmap.first(3), sorted.clip(&(base..base + 65)));
        }
    }

    #[test]
    fn sparse_extremes_and_hash_collision() {
        let end = u64::MAX;
        let points = [1, 2, 1 << 32, end - 1];
        let rows = Rows::from(RowSet::from_indices(points.to_vec()).unwrap());
        check(&rows, &points.into_iter().collect());
        let huge = Rows::all(2..end);
        assert_eq!(huge.first(end - 3), Rows::all(2..end - 1));
        check(&rows.and(&huge), &points[1..].iter().copied().collect());
        assert!(!rows.meets(&(3..1 << 32)));
        let collision = Rows::from(RowSet::from_indices(vec![1,3,end - 2,end - 1]).unwrap());
        assert_eq!(hash(&rows),hash(&collision));
        assert_ne!(rows, collision);
    }
}
