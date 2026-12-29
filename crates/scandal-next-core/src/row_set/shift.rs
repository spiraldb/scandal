//! Renumbering a [`RowSet`]: moving every row the same distance along the row axis, as between
//! a file's row numbers and those of a chunk of it.

use std::sync::Arc;

use super::{RowSet, RowSetRepr};
use vortex_error::{VortexResult, vortex_bail};

impl RowSet {
    /// The rows of `self`, each `by` rows later.
    /// Reject the entire translation if any selected row would reach or
    /// exceed `u64::MAX`. Trailing zero bits carry no row coordinates.
    pub fn shifted_forward(&self, by: u64) -> VortexResult<Self> {
        if by == 0 {
            return Ok(self.clone());
        }
        if self
            .bounds()
            .is_some_and(|bounds| bounds.end.checked_add(by).is_none())
        {
            vortex_bail!("row selection shifted by {by} exceeds the representable row domain");
        }
        Ok(match self.repr() {
            RowSetRepr::Empty => Self::empty(),
            RowSetRepr::Range(r) => Self::from_range(r.start + by..r.end + by),
            RowSetRepr::Bitmap { base, mask } => return Self::from_mask(base + by, mask.clone()),
            RowSetRepr::Indices(rows) => Self(RowSetRepr::Indices(
                rows.iter().map(|row| row + by).collect(),
            )),
            RowSetRepr::Runs(_) | RowSetRepr::Roaring(_) => Self::from_normalized_runs(
                self.to_runs_vec()
                    .into_iter()
                    .map(|r| r.start + by..r.end + by)
                    .collect(),
            ),
        })
    }

    /// The rows of `self` from row `by` on, each `by` rows earlier, so row `by` becomes row 0.
    /// Rows before `by` are dropped.
    #[must_use]
    pub fn shifted_back(&self, by: u64) -> Self {
        if by == 0 {
            return self.clone();
        }
        let kept = match self.bounds() {
            None => return Self::empty(),
            Some(bounds) if bounds.end <= by => return Self::empty(),
            Some(bounds) if bounds.start < by => self.intersect(&Self::from_range(by..bounds.end)),
            Some(_) => self.clone(),
        };
        match kept.0 {
            RowSetRepr::Empty => Self::empty(),
            RowSetRepr::Range(r) => Self::from_range(r.start - by..r.end - by),
            RowSetRepr::Bitmap { base, mask } if base >= by => Self(RowSetRepr::Bitmap {
                base: base - by,
                mask,
            }),
            // The first set bit may lie after the offset even when the
            // backing mask starts earlier. Trim padding without expanding runs.
            RowSetRepr::Bitmap { base, mask } => {
                let offset = usize::try_from(by - base).unwrap_or(mask.len());
                Self::bounded_mask(0, mask.slice(offset..))
            }
            RowSetRepr::Indices(rows) => Self(RowSetRepr::Indices(
                rows.iter().map(|row| row - by).collect::<Arc<_>>(),
            )),
            other => Self::from_normalized_runs(
                Self(other)
                    .to_runs_vec()
                    .into_iter()
                    .map(|r| r.start - by..r.end - by)
                    .collect(),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::ops::Range;

    use roaring::RoaringTreemap;
    use vortex_buffer::BitBufferMut;
    use vortex_mask::Mask;

    use super::RowSet;

    const UNIVERSE: u64 = 3_000;

    /// `oracle` as each representation a `RowSet` can take.
    fn variants(oracle: &BTreeSet<u64>) -> Vec<RowSet> {
        let rows: Vec<u64> = oracle.iter().copied().collect();
        let mut bits = BitBufferMut::new_unset(usize::try_from(UNIVERSE).unwrap_or(0));
        let mut roaring = RoaringTreemap::new();
        for &row in &rows {
            bits.set(usize::try_from(row).unwrap_or(0));
            roaring.insert(row);
        }
        let mut out = vec![
            RowSet::from_ranges(rows.iter().map(|&r| r..r + 1)),
            RowSet::from_mask(0, Mask::from_buffer(bits.freeze())).unwrap(),
            RowSet::from_roaring(roaring).unwrap(),
            RowSet::from_indices(rows.clone()).unwrap(),
        ];
        if !rows.is_empty() {
            out.push(RowSet::indexed(rows.into()).unwrap());
        }
        if let (Some(&lo), Some(&hi)) = (oracle.first(), oracle.last())
            && hi - lo + 1 == u64::try_from(oracle.len()).unwrap_or(0)
        {
            out.push(RowSet::from_range(lo..hi + 1));
        }
        out
    }

    /// Rows of `universe` kept with probability `permille / 1000`, from a fixed seed.
    fn sample(permille: u64, seed: u64) -> BTreeSet<u64> {
        let mut state = seed ^ 0x9E37_79B9_7F4A_7C15;
        (0..UNIVERSE)
            .filter(|_| {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                state % 1_000_000 < permille * 1_000
            })
            .collect()
    }

    fn rows(set: &RowSet) -> Vec<u64> {
        set.to_runs_vec()
            .into_iter()
            .flat_map(Range::into_iter)
            .collect()
    }

    /// Both shifts agree with shifting every row of a brute-force oracle, across densities from
    /// empty to full, every representation, and shifts inside, at and past the set.
    #[test]
    fn shifts_match_oracle_across_densities_and_representations() {
        bolero::check!()
            .with_type::<(u8, u64, u64)>()
            .with_iterations(32)
            .for_each(|&(density, seed, random)| {
                let oracle = match [0, 1, 500, 999, 1_000].get(usize::from(density % 6)) {
                    Some(&permille) => sample(permille, seed),
                    None => (1_000..1_400).collect(),
                };
                let edges = [0, 1, 7, 1_000, 1_399, 1_400, 2_999, UNIVERSE + 5];
                for set in variants(&oracle) {
                    for by in edges.into_iter().chain([random % (2 * UNIVERSE)]) {
                        let forward: Vec<u64> = oracle.iter().map(|&r| r + by).collect();
                        assert_eq!(
                            rows(&set.shifted_forward(by).unwrap()),
                            forward,
                            "{set:?} + {by}"
                        );
                        let back: Vec<u64> = oracle.range(by..).map(|&r| r - by).collect();
                        let shifted = set.shifted_back(by);
                        assert_eq!(rows(&shifted), back, "{set:?} - {by}");
                        assert_eq!(shifted.len(), back.len() as u64);
                    }
                }
            });
    }

    #[test]
    fn shifting_back_undoes_shifting_forward() {
        let oracle = sample(500, 42);
        for set in variants(&oracle) {
            assert_eq!(set.shifted_forward(4_096).unwrap().shifted_back(4_096), set);
        }
    }

    #[test]
    fn exclusive_end_is_checked_across_representations() {
        let max = u64::MAX;
        for oracle in [BTreeSet::from([0, 100]), BTreeSet::from([99, 100])] {
            for rows in variants(&oracle) {
                let by = max - 101;
                let translated = rows.shifted_forward(by).unwrap();
                assert_eq!(translated.bounds().unwrap().end, max);
                assert!(translated.contains(max - 1));
                assert_eq!(translated.shifted_back(by), rows);
                assert!(rows.shifted_forward(by + 1).is_err());
                assert!(rows.shifted_forward(max).is_err());
            }
        }
        assert_eq!(
            RowSet::empty().shifted_forward(max).unwrap(),
            RowSet::empty()
        );
    }

    #[test]
    fn constructors_reject_unrepresentable_rows_and_trim_only_padding() {
        let max = u64::MAX;
        assert!(RowSet::from_indices(vec![max, 1]).is_err());
        assert!(RowSet::indexed([1, 1].into()).is_err());
        assert!(RowSet::indexed([2, 1].into()).is_err());
        assert!(RowSet::from_roaring([0, max].into_iter().collect()).is_err());
        assert!(RowSet::from_mask(max, Mask::from_iter([true])).is_err());
        let mask = Mask::from_iter([true, false, true, false]);
        assert!(RowSet::from_mask(max - 2, mask.clone()).is_err());
        let padded = RowSet::from_mask(max - 3, mask).unwrap();
        assert_eq!(padded.to_runs_vec(), [max - 3..max - 2, max - 1..max]);
        let last = RowSet::from_indices(vec![max - 1]).unwrap();
        assert_eq!(last.bounds(), Some(max - 1..max));
        assert_eq!(padded.intersect(&last), last);
    }
}
