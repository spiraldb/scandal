use super::*;

#[test]
fn completing_a_probe_never_restores_a_siblings_rows() {
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 3,
        row_count: 9,
    };
    for strength in [
        ProofStrength::Static,
        ProofStrength::NullableParent,
        ProofStrength::Dynamic,
    ] {
        let mut progress = PruningEvidence::new(3);
        progress.falsify(
            &Mask::from_iter([false, true, false]),
            ProofStrength::Static,
        );
        progress.index(1, IndexEvidence::Exact(RowSet::from_range(2..9)), strength);
        let mut proofs = [ConjunctSatisfaction::None, ConjunctSatisfaction::None];
        let outcome = progress.finish(
            &bounds,
            &RowSet::from_indices(vec![0, 2, 3, 8]).unwrap(),
            &mut proofs,
        );
        assert_eq!(outcome.candidate_rows.to_runs_vec(), [2..3, 8..9]);
        assert_eq!(outcome.live_zones.count(), 2);
        assert!(outcome.live_zones.contains(0));
        assert!(outcome.live_zones.contains(2));
        assert_eq!(outcome.static_zones_pruned, 1);
        assert_eq!(proofs[1].is_all(), strength == ProofStrength::Static);
    }
}

#[test]
fn stop_when_only_selected_zone_is_falsified() {
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 5,
        row_count: 10,
    };
    let mut progress = PruningEvidence::new(2);
    progress.restrict_acquisition(&RowSet::from_indices(vec![1, 3, 8]).unwrap(), 10);
    progress.index(
        0,
        IndexEvidence::Candidates(RowSet::from_range(4..10)),
        ProofStrength::Static,
    );
    assert!(!progress.exhausted_in(&bounds));
    progress.falsify(&Mask::from_iter([false, true]), ProofStrength::Static);
    assert!(progress.exhausted_in(&bounds));
}

#[test]
fn disjoint_indexes_finish_before_the_next_acquisition() {
    let mut progress = PruningEvidence::new(2);
    for (i, span) in [0..5, 5..10].into_iter().enumerate() {
        progress.index(
            i,
            IndexEvidence::Candidates(RowSet::from_range(span)),
            ProofStrength::Static,
        );
        assert_eq!(progress.exhausted(), i == 1);
    }
}

const BILLION: usize = 1_000_000_000;
const ROWS: u64 = 2_999_999_999;
const LARGE: ZoneBounds = ZoneBounds::Fixed {
    rows_per_zone: 3,
    row_count: ROWS,
};

#[test]
fn sparse_indexes_across_a_billion_zones() {
    let active = RowSet::from_range(0..ROWS);
    for hits in [vec![], vec![ROWS - 1], vec![1, 2, ROWS - 1]] {
        let expected = RowSet::from_indices(hits).unwrap();
        for exact in [true, false] {
            let mut progress = PruningEvidence::new(BILLION);
            let index = if exact {
                IndexEvidence::Exact(expected.clone())
            } else {
                IndexEvidence::Candidates(expected.clone())
            };
            progress.index(0, index, ProofStrength::Static);
            let mut proofs = [ConjunctSatisfaction::None];
            let decision = progress.finish(&LARGE, &active, &mut proofs);
            assert_eq!(decision.candidate_rows, expected);
            assert_eq!(decision.live_zones.contains(0), expected.contains(1));
            assert_eq!(
                decision.live_zones.contains(BILLION - 1),
                expected.contains(ROWS - 1)
            );
            let zones =
                usize::from(expected.contains(1)) + usize::from(expected.contains(ROWS - 1));
            assert_eq!(decision.live_zones.count(), zones);
            assert_eq!(decision.static_zones_pruned, 0);
            assert_eq!(decision.dynamic_zones_pruned, 0);
            if !expected.is_empty() {
                assert_eq!(proofs[0].is_all(), exact);
            }
        }
    }
}

#[test]
fn uniform_rejection_preserves_first_reason_over_indexes_and_later_proofs() {
    let active = RowSet::from_ranges(vec![0..3, 6..ROWS]);
    for (first, second) in [
        (ProofStrength::Static, ProofStrength::Dynamic),
        (ProofStrength::Dynamic, ProofStrength::Static),
    ] {
        let mut progress = PruningEvidence::new(BILLION);
        progress.index(
            0,
            IndexEvidence::Candidates(RowSet::from_range(1..3)),
            second,
        );
        progress.falsify(&Mask::new_true(BILLION), first);
        assert!(progress.exhausted());
        progress.falsify(&Mask::new_true(BILLION), second);
        let decision = progress.finish(&LARGE, &active, &mut [ConjunctSatisfaction::None]);
        assert!(decision.candidate_rows.is_empty());
        assert_eq!(decision.live_zones.count(), 0);
        let rejected = (BILLION - 1) as u64;
        let counts = if first == ProofStrength::Dynamic {
            (0, rejected)
        } else {
            (rejected, 0)
        };
        assert_eq!(
            (decision.static_zones_pruned, decision.dynamic_zones_pruned),
            counts
        );
    }
}

#[test]
fn proofs_union_only_over_surviving_rows() {
    let bounds = ZoneBounds::Ragged([0..3, 3..4, 4..9, 9..12].into());
    let mut progress = PruningEvidence::new(4);
    let mask = Mask::from_iter([true, false, true, false]);
    progress.satisfy(0, mask.clone(), ProofStrength::Static);
    progress.satisfy(1, mask, ProofStrength::Static);
    progress.falsify(
        &Mask::from_iter([false, true, false, false]),
        ProofStrength::Static,
    );
    let mut proofs = [
        ConjunctSatisfaction::Partial(RowSet::from_range(9..12)),
        ConjunctSatisfaction::Partial(RowSet::from_range(8..10)),
    ];
    let active = RowSet::from_indices(vec![0, 2, 3, 5, 9, 11]).unwrap();
    let decision = progress.finish(&bounds, &active, &mut proofs);
    assert_eq!(
        decision.candidate_rows,
        RowSet::from_indices(vec![0, 2, 5, 9, 11]).unwrap()
    );
    assert_eq!(proofs[0], ConjunctSatisfaction::All);
    assert_eq!(
        proofs[1],
        ConjunctSatisfaction::Partial(RowSet::from_indices(vec![0, 2, 5, 9]).unwrap())
    );
}

#[test]
fn pending_probes_match_row_oracle_after_sibling_selection() {
    let strengths = [
        ProofStrength::Static,
        ProofStrength::NullableParent,
        ProofStrength::Dynamic,
    ];
    for bounds in [
        ZoneBounds::Fixed {
            rows_per_zone: 3,
            row_count: 20,
        },
        ZoneBounds::Ragged([0..2, 2..8, 8..9, 9..10, 10..14, 14..17, 17..20].into()),
    ] {
        for strength in strengths {
            for index_strength in strengths {
                for seed in 0..64 {
                    check_pending(&bounds, strength, index_strength, seed);
                }
            }
        }
    }
}

fn check_pending(
    bounds: &ZoneBounds,
    strength: ProofStrength,
    index_strength: ProofStrength,
    seed: u64,
) {
    let select = |test: &dyn Fn(u64) -> bool| {
        RowSet::from_indices((0..20).filter(|&r| test(r)).collect()).unwrap()
    };
    let initial = |r| (r + seed) % 5 != 1;
    let active = |r| initial(r) && (r + seed / 2) % 3 != 0;
    let hit = |r| (r * 7 + seed) % 11 < seed % 12;
    let exact = seed % 2 == 0;
    let mut progress = PruningEvidence::new(bounds.len());
    progress.restrict_acquisition(&select(&initial), 20);
    let index = if exact {
        IndexEvidence::Exact(select(&hit))
    } else {
        IndexEvidence::Candidates(select(&hit))
    };
    progress.index(0, index, index_strength);
    let first = |z: usize| (z as u64 + seed) % 4 == 1;
    let second = |z: usize| (z as u64 + seed / 3) % 5 == 2;
    let satisfied = |z: usize| (z as u64 + seed) % 4 >= 2;
    let zones = 0..bounds.len();
    progress.falsify(&Mask::from_iter(zones.clone().map(first)), strength);
    progress.falsify(
        &Mask::from_iter(zones.clone().map(second)),
        ProofStrength::Dynamic,
    );
    progress.satisfy(1, Mask::from_iter(zones.clone().map(satisfied)), strength);
    let mut proofs = [
        ConjunctSatisfaction::None,
        ConjunctSatisfaction::Partial(RowSet::from_range(4..8)),
    ];
    let decision = progress.finish(bounds, &select(&active), &mut proofs);
    let index_residual = proofs[0].unsatisfied_rows(&decision.candidate_rows);
    let stat_residual = proofs[1].unsatisfied_rows(&decision.candidate_rows);
    let mut live = 0;
    let mut pruned = [0_u64; 2];
    for z in zones {
        let mut selected = false;
        let mut kept = false;
        for r in bounds.zone_row_range(z).unwrap() {
            let survives = active(r) && hit(r) && !first(z) && !second(z);
            selected |= active(r);
            kept |= survives;
            assert_eq!(decision.candidate_rows.contains(r), survives);
            let discharged = exact && index_strength == ProofStrength::Static;
            let proven = (4..8).contains(&r) || (satisfied(z) && strength == ProofStrength::Static);
            assert_eq!(index_residual.contains(r), survives && !discharged);
            assert_eq!(stat_residual.contains(r), survives && !proven);
        }
        assert_eq!(decision.live_zones.contains(z), kept);
        live += usize::from(kept);
        if selected && (first(z) || second(z)) {
            let dynamic = if first(z) {
                strength == ProofStrength::Dynamic
            } else {
                second(z)
            };
            pruned[usize::from(dynamic)] += 1;
        }
    }
    assert_eq!(decision.live_zones.count(), live);
    assert_eq!(
        [decision.static_zones_pruned, decision.dynamic_zones_pruned],
        pruned
    );
}

#[test]
fn dense_rejections_stay_packed_across_the_sparse_conversion_threshold() {
    let n = (1_usize << 20) + 16;
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 1,
        row_count: n as u64,
    };
    let mut progress = PruningEvidence::new(n);
    let alternating = Mask::from_iter((0..n).map(|i| i % 2 == 0));
    progress.falsify(&alternating, ProofStrength::Static);
    let active = RowSet::from_range(0..n as u64);
    let decision = progress.finish(&bounds, &active, &mut [ConjunctSatisfaction::None]);
    assert!(decision.candidate_rows.is_bitmap());
    assert_eq!(decision.candidate_rows.len(), (n / 2) as u64);
    assert_eq!(decision.live_zones.count(), n / 2);
    assert_eq!(decision.candidate_rows.union(&active), active);
    assert!(decision.live_zones.ordinals().eq((1..n).step_by(2)));
}

#[test]
fn sparse_row_ids_never_expand_a_rejected_physical_span() {
    let half = 1_u64 << 50;
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: half,
        row_count: 2 * half,
    };
    let rows = RowSet::from_roaring([1, half].into_iter().collect()).unwrap();
    let mut progress = PruningEvidence::new(2);
    progress.falsify(&Mask::from_iter([true, false]), ProofStrength::Static);
    let result = progress.finish(&bounds, &rows, &mut [ConjunctSatisfaction::None]);
    assert_eq!(result.candidate_rows, RowSet::from_range(half..half + 1));
}

#[test]
fn distant_singleton_proofs_extend_a_large_inherited_range() {
    let n = 1_u64 << 50;
    let bounds = ZoneBounds::Ragged([0..1, 1..n - 1, n - 1..n].into());
    let mut progress = PruningEvidence::new(3);
    progress.satisfy(
        0,
        Mask::from_iter([true, false, true]),
        ProofStrength::Static,
    );
    let mut proofs = [ConjunctSatisfaction::Partial(RowSet::from_range(2..n - 2))];
    progress.finish(&bounds, &RowSet::from_range(0..n), &mut proofs);
    assert_eq!(
        proofs,
        [ConjunctSatisfaction::Partial(RowSet::from_ranges([
            0..1,
            2..n - 2,
            n - 1..n
        ]))]
    );
}

#[test]
fn every_commit_preserves_truth_under_repeated_and_overlapping_proofs() {
    // Truth is generated first. Each source sees the original selection and
    // can finish late, even after another source has removed its entire scope.
    for seed in 0..64_u64 {
        let truth = |i: usize, row: u64| {
            let score = (row * 13 + seed * 7 + i as u64) % 19;
            // NULL for the child or its parent cannot satisfy WHERE.
            score > 2 + seed % 5 && (row + seed) % 11 != 0
        };
        let initial =
            RowSet::from_indices((0..37).filter(|r| (r + seed) % 7 != 0).collect()).unwrap();
        let mut live = initial.clone();
        let mut slots = [ConjunctSatisfaction::None, ConjunctSatisfaction::None];
        for (step, size) in [4, 6, 4, 7, 3, 5, 4, 6].into_iter().enumerate() {
            let slot = (step + seed as usize) % 2;
            let bounds = ZoneBounds::Fixed {
                row_count: 37,
                rows_per_zone: size,
            };
            let mut facts = PruningEvidence::new(bounds.len());
            let zones = 0..bounds.len();
            let proof = |all: bool| {
                Mask::from_iter(zones.clone().map(|z| {
                    bounds
                        .zone_row_range(z)
                        .unwrap()
                        .all(|r| truth(slot, r) == all)
                }))
            };
            facts.falsify(&proof(false), ProofStrength::Static);
            facts.satisfy(slot, proof(true), ProofStrength::Static);
            let hits = |exact: bool| {
                RowSet::from_indices(
                    (0..37)
                        .filter(|&r| truth(slot, r) || (!exact && r % 2 == 0))
                        .collect(),
                )
                .unwrap()
            };
            let index = match step {
                3 | 4 => IndexEvidence::Candidates(hits(false)),
                6 | 7 => IndexEvidence::Exact(hits(true)),
                _ => IndexEvidence::Unknown,
            };
            facts.index(slot, index, ProofStrength::Static);
            let next = facts.finish(&bounds, &live, &mut slots).candidate_rows;
            assert!(next.difference(&live).is_empty());
            for r in 0..37 {
                let eligible = initial.contains(r) && truth(0, r) && truth(1, r);
                assert!(!eligible || next.contains(r));
                if step == 7 {
                    assert_eq!(eligible, next.contains(r));
                }
            }
            for (i, fact) in slots.iter().enumerate() {
                let unknown = fact.unsatisfied_rows(&next);
                for r in 0..37 {
                    if next.contains(r) && !unknown.contains(r) {
                        assert!(truth(i, r));
                    }
                }
                if step == 7 {
                    assert!(unknown.is_empty());
                }
            }
            live = next;
        }
    }
}
