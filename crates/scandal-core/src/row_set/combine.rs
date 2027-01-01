//! Combine selections while preserving packed bitmaps.
use smallvec::SmallVec;
use vortex_buffer::BitBufferMut;
use vortex_mask::{AllOr, Mask};

use super::{RowSet, RowSetRepr};

impl RowSet {
    /// Keep untested rows and the hits among tested rows. The caller must
    /// supply hits drawn from `tested`. The live set may have narrowed since
    /// testing began, so only an exact match can adopt the result directly.
    pub fn retain_hits(&self, tested: &Self, hits: Self) -> Self {
        if hits.len() == tested.len() {
            self.clone()
        } else if self == tested {
            hits
        } else {
            self.difference(&tested.difference(&hits))
        }
    }

    /// Union of selections, optimized for successive pieces of a scan.
    /// Keep packed inputs packed when the gaps also fit in bitmap space.
    pub fn union_all(sets: impl IntoIterator<Item = Self>) -> Self {
        let mut sets = sets.into_iter().filter(|s| !s.is_empty());
        let Some(first) = sets.next() else {
            return Self::empty();
        };
        let Some(second) = sets.next() else {
            return first;
        };
        let parts: SmallVec<[_; 4]> = [first, second].into_iter().chain(sets).collect();
        if let Some(packed) = Self::combine_bitmaps(&parts) {
            return packed;
        }
        let mut runs = Vec::new();
        for set in parts {
            set.visit_runs(|r| runs.push(r));
        }
        Self::from_ranges(runs)
    }

    fn combine_bitmaps(parts: &[Self]) -> Option<Self> {
        let mut packed = 0u64;
        let start = parts.first()?.bounds()?.start;
        let mut end = start;
        for part in parts {
            let rows = part.bounds()?;
            if rows.start < end {
                return None;
            }
            if let RowSetRepr::Bitmap { mask, .. } = &part.0 {
                packed = packed.saturating_add(mask.len() as u64);
            }
            end = rows.end;
        }
        if packed == 0 || end - start > Self::MAX_BITMAP_SPAN.max(packed.saturating_mul(2)) {
            return None;
        }

        let mut bits = BitBufferMut::with_capacity(usize::try_from(end - start).ok()?);
        let mut cursor = start;
        for part in parts {
            let rows = part.bounds()?;
            bits.append_n(false, (rows.start - cursor) as usize);
            cursor = rows.end;
            let mask = part.slice_to_mask(rows)?;
            match mask.bit_buffer() {
                AllOr::All => bits.append_n(true, mask.len()),
                AllOr::Some(chunk) => bits.append_buffer(chunk),
                AllOr::None => return None,
            }
        }
        Some(Self::bounded_mask(start, Mask::from_buffer(bits.freeze())))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retain_hits_only_removes_tested_misses() {
        let tested = RowSet::from_range(8..73);
        let mask = Mask::from_iter((0..65).map(|i| i % 2 == 0));
        let hits = RowSet::from_mask(8, mask).unwrap();
        for live in [
            tested.clone(),
            RowSet::from_range(9..74), // Equal cardinality, different rows.
            RowSet::from_range(8..31), // A prefix survived a failure.
            RowSet::from_range(0..80),
            RowSet::from_mask(3, Mask::from_iter((0..77).map(|i| i % 3 != 0))).unwrap(),
        ] {
            for passed in [RowSet::empty(), hits.clone(), tested.clone()] {
                let kept = live.retain_hits(&tested, passed.clone());
                for row in 0..80 {
                    assert_eq!(
                        kept.contains(row),
                        live.contains(row) && (!tested.contains(row) || passed.contains(row))
                    );
                }
            }
        }

        let kept = tested.retain_hits(&tested, hits.clone());
        let bitmap = |set: &RowSet| match &set.0 {
            RowSetRepr::Bitmap {
                mask: Mask::Values(bits),
                ..
            } => std::sync::Arc::as_ptr(bits),
            _ => panic!("expected a fragmented bitmap"),
        };
        assert_eq!(bitmap(&kept), bitmap(&hits));
    }

    #[test]
    fn fragmented_bitmap_union_matches_selected_rows() {
        let base = u64::MAX - 100_000;
        for density in [0, 1, 500, 999, 1000] {
            let selected = |i: usize| (i * 137 + 31) % 1000 < density;
            let parts = (0..9).map(|j| {
                let mask = Mask::from_iter((0..10_003).map(selected));
                RowSet::from_mask(base + j * 10_011, mask).unwrap()
            });
            let tail = RowSet::from_range(u64::MAX - 5..u64::MAX);
            let result = RowSet::union_all(parts.chain([tail]));
            for i in 0..100_000 {
                let page = i / 10_011;
                let row = i % 10_011;
                assert_eq!(
                    result.contains(base + i),
                    page < 9 && row < 10_003 && selected(row as usize) || i >= 99_995
                );
            }
            if density == 500 {
                assert!(result.is_bitmap());
                let sparse = RowSet::union_all([RowSet::from_range(0..1), result.clone()]);
                assert!(sparse.contains(0));
                assert_eq!(sparse.len(), result.len() + 1);
                assert_eq!(RowSet::union_all([result.clone(), result.clone()]), result);
            }
        }
    }
}
