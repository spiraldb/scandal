//! Physical ordinals remain stable through local cuts and out-of-order claims.

use smallvec::smallvec;
use vortex_array::scalar::Scalar;

use super::PartitionRun;
use crate::plan::{ConjunctSatisfaction, ConstantLeaf, Plan, RowSet, SeekGranularity};

#[test]
fn stolen_children_inherit_only_their_physical_proofs() {
    let children = [3, 0, 4, 2, 3].map(|n| ConstantLeaf::new(Scalar::from(0_i32), n).into_plan());
    let plan = Plan::from_partitions(children[0].dtype().clone(), Vec::from(children));
    let Plan::Concat(sequence) = plan.as_ref() else {
        panic!("expected sequence")
    };
    let proof = ConjunctSatisfaction::Partial(RowSet::from_indices(vec![1, 6]).unwrap());
    let live = [1, 4, 6, 10];
    for reverse in [false, true] {
        for stolen_first in [false, true] {
            let (run, _) =
                PartitionRun::from_sequence(100, sequence, reverse, SeekGranularity::Row)
                    .with_selection(RowSet::from_indices(live.to_vec()).unwrap(), true)
                    .unwrap();
            let run = run.with_satisfaction(smallvec![proof.clone()]);
            let tail = run.with_cursor(run.cursor.try_bisect().unwrap());
            let mut peers = [&run, &tail];
            if stolen_first {
                peers.reverse();
            }
            let mut delivered = Vec::new();
            for peer in peers {
                while let Some(ordinal) = peer.cursor.claim_next() {
                    let child = peer.child(ordinal).unwrap();
                    let mut proofs = peer.satisfaction_by_slot.clone();
                    let selection = child
                        .selection(&mut Default::default(), &mut proofs)
                        .unwrap()
                        .unwrap();
                    let residual = proofs[0].unsatisfied_rows(&selection.live_rows);
                    let span = child.row_placement.physical_row_range().unwrap();
                    let mut local: Vec<_> = selection
                        .live_rows
                        .to_runs_vec()
                        .into_iter()
                        .flatten()
                        .collect();
                    if reverse {
                        local.reverse();
                    }
                    for row in local {
                        let physical = span.start + row;
                        assert!(span.contains(&physical));
                        assert_eq!(residual.contains(row), !matches!(physical, 101 | 106));
                        delivered.push((ordinal, physical));
                    }
                }
                assert_eq!(
                    peer.satisfaction_by_slot.as_slice(),
                    std::slice::from_ref(&proof)
                );
            }
            delivered.sort_by_key(|&(ordinal, _)| ordinal);
            let mut expected = live.map(|row| row + 100);
            if reverse {
                expected.reverse();
            }
            assert!(delivered.into_iter().map(|(_, row)| row).eq(expected));
        }
    }
}
