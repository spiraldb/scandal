//! Preserve original ordinals across intersections and disjoint slices.
use std::ops::Range;
use std::sync::Arc;
use vortex_mask::Mask;

use crate::plan::{RowSet, RowSpan};

fn forms(base: u64, bits: &[bool]) -> [RowSet; 6] {
    let points = (base..)
        .zip(bits)
        .filter_map(|(i, &hit)| hit.then_some(i))
        .collect::<Vec<_>>();
    let mut runs: Vec<Range<u64>> = Vec::new();
    for &i in &points {
        match runs.last_mut() {
            Some(r) if r.end == i => r.end += 1,
            _ => runs.push(i..i + 1),
        }
    }
    [
        RowSet::Empty,
        RowSet::Range(base + 1..base + 65),
        RowSet::Runs(runs.into()),
        RowSet::Bitmap {
            base,
            mask: Mask::from_iter(bits.iter().copied()),
        },
        RowSet::Roaring(Arc::new(points.iter().copied().collect())),
        RowSet::Indices(points.into()),
    ]
}

fn ordinals(rows: &RowSet) -> Vec<u64> {
    rows.to_runs_vec().into_iter().flatten().collect()
}

#[test]
fn every_representation_pair_survives_unrelated_cuts() {
    let base = (1_u64 << 32) - 64;
    for (stride, other) in [(2, 2), (2, 3), (7, 5), (67, 7)] {
        let left: Vec<_> = (0..141).map(|i| i % stride == 0).collect();
        let right: Vec<_> = (0..132).map(|i| i % other != 1).collect();
        let a = forms(base, &left);
        let b = forms(base + 9, &right);
        let hit = |kind, bits: &[bool], i: usize| match kind {
            0 => false,
            1 => (1..65).contains(&i),
            _ => bits[i],
        };
        for (i, lhs) in a.iter().enumerate() {
            for (j, rhs) in b.iter().enumerate() {
                let selected = lhs.intersect(rhs);
                let expected = (9..141)
                    .filter(|&k| hit(i, &left, k) && hit(j, &right, k - 9))
                    .map(|k| base + k as u64)
                    .collect::<Vec<_>>();
                assert_eq!(
                    ordinals(&selected),
                    expected,
                    "stride={stride},{other} pair={i},{j}"
                );
                let mut packed = Vec::new();
                for pair in [0, 11, 63, 64, 66, 127, 141].windows(2).rev() {
                    let cut = base + pair[0]..base + pair[1];
                    let span = RowSpan::new(cut.clone());
                    let local = span.selection_to_local(&selected);
                    let expected_local = expected
                        .iter()
                        .filter(|&p| cut.contains(p))
                        .map(|p| p - cut.start)
                        .collect::<Vec<_>>();
                    assert_eq!(ordinals(&local), expected_local, "cut={cut:?} pair={i},{j}");
                    packed.extend(
                        ordinals(&span.selection_to_parent(&local))
                            .into_iter()
                            .rev(),
                    );
                }
                assert!(packed.into_iter().eq(expected.into_iter().rev()));
            }
        }
    }
}
