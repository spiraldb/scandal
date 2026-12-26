//! A selection used as part of a work key.

use std::hash::{Hash, Hasher};
use std::ops::Range;
use std::sync::{Arc,OnceLock};

use scandal::kernel::RowSet;
use vortex_mask::AllOr;

pub use scandal_next_core::seam::Selection;

#[derive(Debug)]
#[cfg_attr(not(any(test, feature = "planner-work")), derive(Clone))]
pub struct Rows {
    // Ordinary clipping, narrowing and comparison never compute a digest.
    digest: Option<Arc<OnceLock<u128>>>,
    set: RowSet,
}

#[cfg(any(test, feature = "planner-work"))]
impl Clone for Rows {
    fn clone(&self) -> Self {
        crate::lattice::work::count(|t| t.selection_clones += 1);
        Self { digest: self.digest.clone(), set: self.set.clone() }
    }
}

impl PartialEq for Rows {
    fn eq(&self, other: &Self) -> bool {
        if let (Some(a), Some(b)) = (self.digest.as_ref().and_then(|d| d.get()), other.digest.as_ref().and_then(|d| d.get())) && a != b { return false }
        self.set == other.set
    }
}
impl Eq for Rows {}

impl Hash for Rows {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match &self.digest {
            Some(d) => state.write_u128(*d.get_or_init(|| self.fingerprint())),
            None => self.set.bounds().hash(state),
        }
    }
}

impl From<RowSet> for Rows {
    fn from(set: RowSet) -> Self {
        // A contiguous selection is its bounds. Only share the lazy
        // run walk when there are gaps worth remembering.
        let digest = set.bounds().filter(|r| set.len() < r.end-r.start)
            .map(|_| Arc::new(OnceLock::new()));
        Self { digest, set }
    }
}

impl Rows {
    fn fingerprint(&self) -> u128 {
        let set = &self.set;
        let Some(span) = set.bounds() else { return 0 };
        // Pack canonical run boundaries into nonzero words relative to the
        // first row. Sparse runs skip arbitrarily many interior words.
        let (mut a, mut b) = (span.start, span.end);
        let mut feed = |word: u64, edges: u64| {
            if edges != 0 {
                a = (a.rotate_left(23) ^ edges).wrapping_mul(0x9e3779b185ebca87);
                b = (b.rotate_left(37) ^ word ^ a).wrapping_mul(0xc2b2ae3d27d4eb4f);
            }
        };
        if set.is_bitmap() {
            let mask = set.slice_to_mask(span).unwrap();
            let AllOr::Some(bits) = mask.bit_buffer() else { unreachable!() };
            let mut carry = 0;
            // A change from the previous bit starts or ends a run. Add
            // a zero word for an exclusive end on a word boundary.
            for (i, bits) in bits.chunks().iter_padded().enumerate() {
                feed(i as u64, bits ^ (bits << 1 | carry));
                carry = bits >> 63;
            }
        } else {
            let (mut word, mut edges) = (0, 0);
            set.visit_runs(|r| {
                for pos in [r.start - span.start, r.end - span.start] {
                    if pos / 64 != word {
                        feed(word, edges);
                        word = pos / 64;
                        edges = 0;
                    }
                    edges |= 1 << (pos % 64);
                }
            });
            feed(word, edges);
        }
        (u128::from(a) << 64) | u128::from(b)
    }

    pub const fn empty() -> Self {
        Self { digest: None, set: RowSet::empty() }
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
    use std::collections::BTreeSet;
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
    fn covering_clip_reuses_digest() {
        let rows = sparse();
        RUN_WORK.set(0);
        let same = rows.clip(&(0..u64::MAX));
        assert_eq!(RUN_WORK.get(), 0);
        assert_eq!(same, rows);
    }

    #[test]
    fn keys_that_clone_a_selection_before_hashing_visit_its_runs_once() {
        let rows = sparse();
        let same = rows.clone();
        let first = hash(&rows);
        RUN_WORK.set(0);
        assert_eq!(hash(&same),first);
        assert_eq!(RUN_WORK.get(),0);
    }

    #[test]
    fn digest_is_lazy_until_key_lookup() {
        let rows = Rows::from(RowSet::from_indices(vec![1,9,29]).unwrap());
        assert_eq!(rows, rows.clip(&(0..30)));
        assert!(rows.digest.as_ref().unwrap().get().is_none());
        hash(&rows);
        assert!(rows.digest.as_ref().unwrap().get().is_some());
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
        assert_eq!(rows.fingerprint(), runs.fingerprint());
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
    fn sparse_extremes_and_digest_collision() {
        let end = u64::MAX;
        let points = [1, 2, 1 << 32, end - 1];
        let rows = Rows::from(RowSet::from_indices(points.to_vec()).unwrap());
        check(&rows, &points.into_iter().collect());
        let huge = Rows::all(2..end);
        assert_eq!(huge.first(end - 3), Rows::all(2..end - 1));
        check(&rows.and(&huge), &points[1..].iter().copied().collect());
        assert!(!rows.meets(&(3..1 << 32)));
        let mut collision = Rows::all(0..4);
        collision.digest = rows.digest.clone();
        assert_ne!(rows, collision);
    }
}
