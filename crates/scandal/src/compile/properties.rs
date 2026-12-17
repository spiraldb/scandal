//! Compare zone proofs and the residual filter with scalar WHERE semantics.

use std::sync::Arc;

use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::expr::ExactBoundExpr;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_expr::{eq, lit, lt, not_eq, root};
use vortex_functions::expr::{in_list, list_contains};

use super::evidence::{CompiledProof, IntegerMembership};
use super::{EvidenceEvaluator, ZoneStats};
use crate::kernel::zone_set::ZoneSet;
use crate::plan::{ConjunctSatisfaction, RowSet, RowSpan, ZoneBounds};

fn sound(values: &[bool], falsified: bool, satisfied: bool) -> bool {
    values
        .iter()
        .all(|&hit| if hit { !falsified } else { !satisfied })
}

#[test]
fn nullable_proofs_and_sibling_residuals_agree_with_scalar_rows() -> VortexResult<()> {
    // Confusing a nullable zone with its non-null bounds must fail in either direction.
    assert!(!sound(&[true, false], false, true));
    assert!(!sound(&[true, false], true, false));

    let dtype = DType::Primitive(PType::I32, Nullability::Nullable);
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let mut values = [
        Some(2_i32),
        Some(2),
        Some(2),
        None,
        Some(1),
        Some(3),
        Some(4),
        Some(4),
        None,
    ];
    let mut hits = [[false; 3]; 3];
    for reverse in [false, true] {
        if reverse {
            values.reverse();
        }
        for width in [1, 2, 3, values.len()] {
            let bounds = ZoneBounds::Fixed {
                rows_per_zone: width as u64,
                row_count: values.len() as u64,
            };
            for missing in [None, Some(0), Some(2)] {
                let zones = values
                    .chunks(width)
                    .enumerate()
                    .map(|(z, chunk)| {
                        (Some(z) != missing).then(|| ZoneStats {
                            min: chunk.iter().flatten().min().copied().map(Scalar::from),
                            max: chunk.iter().flatten().max().copied().map(Scalar::from),
                            null_count: Some(chunk.iter().filter(|v| v.is_none()).count() as u64),
                            nan_count: None,
                            is_exact: true,
                        })
                    })
                    .collect::<Vec<_>>();
                for (op, expr) in [
                    eq(root(), lit(2_i32)),
                    not_eq(root(), lit(2_i32)),
                    lt(root(), lit(2_i32)),
                ]
                .into_iter()
                .enumerate()
                {
                    let predicate = expr.bind(&dtype)?;
                    let truth = values.map(|v| {
                        v.is_some_and(|x| match op {
                            0 => x == 2,
                            1 => x != 2,
                            _ => x < 2,
                        })
                    });
                    let mut eval = |proof| {
                        let compiled = CompiledProof::compile(proof)?;
                        EvidenceEvaluator::eval_compiled_proof_in_memory(
                            &compiled,
                            &bounds,
                            |_, agg, dt| {
                                ZoneStats::bind_stat_array(&zones, &bounds, &dtype, agg, dt)
                            },
                            &mut ctx,
                        )
                    };
                    let no = eval(EvidenceEvaluator::compile_falsify(&predicate).unwrap())?;
                    let yes = eval(EvidenceEvaluator::compile_satisfy(&predicate).unwrap())?;
                    for (z, rows) in truth.chunks(width).enumerate() {
                        assert!(
                            sound(rows, no.value(z), yes.value(z)),
                            "op={op} width={width} zone={z} missing={missing:?} rows={values:?}"
                        );
                        if Some(z) == missing {
                            assert!(!no.value(z) && !yes.value(z), "no proof without statistics");
                        }
                        hits[op][0] |= no.value(z);
                        hits[op][1] |= yes.value(z);
                        hits[op][2] |= !no.value(z) && !yes.value(z);
                    }

                    let candidates = RowSet::from_ranges([0..3, 4..9]);
                    let live = candidates.difference(&ZoneSet::from_mask(no.clone()).rows(&bounds));
                    let mut parent = ConjunctSatisfaction::None;
                    parent.merge_satisfied(&ZoneSet::from_mask(yes.clone()).rows(&bounds), &live);
                    for window in [5..9, 4..5, 1..4, 0..1] {
                        let local = RowSpan::new(window.clone()).selection_to_local(&live);
                        let proof = parent.slice_to_window(window.start, window.end, &local);
                        let residual = proof.unsatisfied_rows(&local);
                        for row in window.clone() {
                            let i = row as usize;
                            let j = row - window.start;
                            let active = i != 3 && !no.value(i / width);
                            let needs_filter = active && !yes.value(i / width);
                            assert_eq!(local.contains(j), active);
                            assert_eq!(residual.contains(j), needs_filter);
                            let kept = local.contains(j) && (!residual.contains(j) || truth[i]);
                            assert_eq!(kept, i != 3 && truth[i]);
                        }
                    }
                }
            }
        }
    }
    assert_eq!(hits, [[true; 3]; 3]);
    Ok(())
}

#[test]
fn sparse_membership_proofs_match_closed_intervals() -> VortexResult<()> {
    // Exercise the interval endpoints, gaps, duplicates and unknown statistics
    // in one batch. The two lists have identical extrema but different interiors.
    let dtype = DType::Primitive(PType::U64, Nullability::Nullable);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut intervals = (0..64_u64)
        .flat_map(|lo| (lo..=lo + 4).map(move |hi| (lo, hi)))
        .collect::<Vec<_>>();
    intervals.extend([(u64::MAX - 1, u64::MAX - 1), (u64::MAX, u64::MAX)]);
    let mut zones = intervals
        .iter()
        .map(|&(lo, hi)| {
            Some(ZoneStats {
                min: Some(Scalar::from(lo)),
                max: Some(Scalar::from(hi)),
                null_count: None,
                nan_count: None,
                is_exact: false,
            })
        })
        .collect::<Vec<_>>();
    zones.push(None);
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 2,
        row_count: 2 * zones.len() as u64,
    };
    for offset in [0, 1] {
        let mut values = vec![u64::MAX, 0, 0];
        values.extend((1..32).rev().map(|i| 4 * i + offset));
        let list = Scalar::list(
            Arc::new(DType::Primitive(PType::U64, Nullability::NonNullable)),
            values.iter().copied().map(Scalar::from).collect(),
            Nullability::NonNullable,
        );
        for expr in [
            in_list(root(), lit(list.clone())),
            list_contains(lit(list), root()),
        ] {
            let pred = expr.bind(&dtype)?;
            let proof = CompiledProof::compile(
                EvidenceEvaluator::compile_falsify(&pred).expect("integer membership proof"),
            )?;
            let mask = EvidenceEvaluator::eval_compiled_proof_in_memory(
                &proof,
                &bounds,
                |_, agg, dt| ZoneStats::bind_stat_array(&zones, &bounds, &dtype, agg, dt),
                &mut ctx,
            )?;
            for (i, &(lo, hi)) in intervals.iter().enumerate() {
                let miss = !values.iter().any(|key| (lo..=hi).contains(key));
                assert_eq!(mask.value(i), miss, "bounds {lo}..={hi}, offset {offset}");
            }
            assert!(
                !mask.value(intervals.len()),
                "missing bounds must retain the zone"
            );
        }
    }
    Ok(())
}

struct SingleKey;

impl IntegerMembership for SingleKey {
    type Snapshot = i128;

    fn may_contain(key: &i128, lo: i128, hi: i128) -> bool {
        assert!(lo <= hi);
        (lo..=hi).contains(key)
    }
}

#[test]
fn runtime_membership_rejects_only_proven_misses() -> VortexResult<()> {
    let session = EvidenceEvaluator::default_session();
    let dtype = DType::Primitive(PType::I64, Nullability::Nullable);
    let input = root().bind(&dtype)?;
    let zone = |lo: i64, hi: i64| {
        Some(ZoneStats {
            min: Some(Scalar::from(lo)),
            max: Some(Scalar::from(hi)),
            null_count: None,
            nan_count: None,
            is_exact: true,
        })
    };
    let zones = [zone(-8, -5), zone(-2, 2), zone(3, 7), zone(9, 6), None];
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 2,
        row_count: 2 * zones.len() as u64,
    };
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    for (key, expected) in [
        (-5, [false, true, true, false, false]),
        (0, [true, false, true, false, false]),
        (3, [true, true, false, false, false]),
    ] {
        let snapshot = Arc::new(key);
        let compile = |keys| {
            EvidenceEvaluator::falsify_integer_membership::<SingleKey>(&input, session, keys)
                .map(|proof| ExactBoundExpr(proof.expect("integer range proof")))
        };
        let proof = compile(Arc::clone(&snapshot))?;
        assert!(proof == compile(snapshot)?);
        assert!(proof != compile(Arc::new(key + 1))?);
        let mask = EvidenceEvaluator::eval_compiled_proof_in_memory(
            &CompiledProof::compile(proof.0)?,
            &bounds,
            |_, agg, dt| ZoneStats::bind_stat_array(&zones, &bounds, &dtype, agg, dt),
            &mut ctx,
        )?;
        assert_eq!(std::array::from_fn(|i| mask.value(i)), expected);
    }
    Ok(())
}
