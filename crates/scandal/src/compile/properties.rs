//! Compare zone proofs and the residual filter with scalar WHERE semantics.

use vortex_array::ExecutionCtx;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_expr::{eq, lit, lt, not_eq, root};

use super::evidence::CompiledProof;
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
