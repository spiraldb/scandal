//! Differential checks and paired timings for repeated evaluation of compiled zone proofs.
#![allow(clippy::tests_outside_test_module)]

use std::hint::black_box;
use std::time::Instant;

use scandal::compile::EvidenceEvaluator;
use scandal::compile::evidence::CompiledProof;
use scandal::plan::ZoneBounds;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::bound::{and, col, eq, gt, lit, lt, or, root};
use vortex_expr::stats::bound::{all_non_null, null_count};
use vortex_expr::stats::rewrite::helpers::{max, min, row_count};
use vortex_mask::Mask;

struct Case {
    name: &'static str,
    proof: CompiledProof,
    expected: fn(Option<u64>, Option<u64>, u64) -> bool,
}

fn cases() -> VortexResult<Vec<Case>> {
    let key = DType::Primitive(PType::U64, Nullability::Nullable);
    let dtype = DType::struct_([("x", key.clone()), ("y", key)], Nullability::NonNullable);
    let minimum = |name| {
        min(
            &col(name, dtype.clone()),
            EvidenceEvaluator::default_session(),
        )
        .ok_or_else(|| vortex_err!("missing min proof"))
    };
    let x = minimum("x")?;
    let y = minimum("y")?;
    let upper = max(
        &col("x", dtype.clone()),
        EvidenceEvaluator::default_session(),
    )
    .ok_or_else(|| vortex_err!("missing max proof"))?;
    let high = gt(x.clone(), lit(3_u64));
    let short = lt(row_count(), lit(8_u64));
    Ok(vec![
        Case {
            name: "single",
            proof: CompiledProof::compile(high.clone())?,
            expected: |x, _, _| x.is_some_and(|v| v > 3),
        },
        Case {
            name: "extrema",
            proof: CompiledProof::compile(and(eq(x.clone(), lit(3_u64)), eq(upper, lit(4_u64))))?,
            expected: |x, _, _| x == Some(3),
        },
        Case {
            name: "repeated",
            proof: CompiledProof::compile(and(high.clone(), lt(x, lit(7_u64))))?,
            expected: |x, _, _| x.is_some_and(|v| (4..7).contains(&v)),
        },
        Case {
            name: "columns",
            proof: CompiledProof::compile(or(high.clone(), gt(y.clone(), lit(5_u64))))?,
            expected: |x, y, _| x.is_some_and(|v| v > 3) || y.is_some_and(|v| v > 5),
        },
        Case {
            name: "rows",
            proof: CompiledProof::compile(short.clone())?,
            expected: |_, _, rows| rows < 8,
        },
        Case {
            name: "mixed",
            proof: CompiledProof::compile(or(short, and(high, lt(y, row_count()))))?,
            expected: |x, y, rows| {
                rows < 8 || (x.is_some_and(|v| v > 3) && y.is_some_and(|v| v < rows))
            },
        },
        Case {
            name: "true",
            proof: CompiledProof::compile(lit(true))?,
            expected: |_, _, _| true,
        },
        Case {
            name: "false",
            proof: CompiledProof::compile(lit(false))?,
            expected: |_, _, _| false,
        },
    ])
}

struct Inputs {
    bounds: ZoneBounds,
    x: ArrayRef,
    upper: ArrayRef,
    y: Option<ArrayRef>,
}

fn values(zone: usize) -> (Option<u64>, Option<u64>) {
    let i = zone as u64;
    (
        (!i.is_multiple_of(5)).then_some(i % 11),
        (!i.is_multiple_of(7)).then_some(9 - i % 10),
    )
}

impl Inputs {
    fn new(n: usize) -> VortexResult<Self> {
        // Slice at a non-byte boundary and leave a three-row tail.
        let (x, y): (Vec<_>, Vec<_>) = (0..=n).map(values).unzip();
        let column = |v: Vec<Option<u64>>| {
            PrimitiveArray::from_option_iter(v)
                .into_array()
                .slice(1..n + 1)
        };
        Ok(Self {
            bounds: ZoneBounds::Fixed {
                rows_per_zone: 8,
                row_count: (n as u64 * 8).saturating_sub(5),
            },
            upper: column(x.iter().map(|v| v.map(|k| k + (k % 2))).collect::<Vec<_>>())?,
            x: column(x)?,
            y: Some(column(y)?),
        })
    }

    fn eval(&self, case: &Case, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
        EvidenceEvaluator::eval_compiled_proof_in_memory(
            &case.proof,
            &self.bounds,
            |input, agg, _| match input.as_::<GetItem>().as_ref() {
                "x" if agg.is::<Max>() => Ok(Some(self.upper.clone())),
                "x" => Ok(Some(self.x.clone())),
                "y" => Ok(self.y.clone()),
                other => Err(vortex_err!("unexpected stat input {other}")),
            },
            ctx,
        )
    }

    fn verify(&self, case: &Case, ctx: &mut ExecutionCtx) -> VortexResult<()> {
        let actual = self.eval(case, ctx)?;
        let n = self.bounds.len();
        assert_eq!(actual.len(), n);
        for zone in 0..n {
            let (x, y) = values(zone + 1);
            let rows = if zone + 1 == n { 3 } else { 8 };
            let expected = (case.expected)(x, self.y.as_ref().and(y), rows);
            assert_eq!(
                actual.value(zone),
                expected,
                "{} zone {zone}/{n}",
                case.name
            );
        }
        Ok(())
    }
}

#[test]
fn count_proof_uses_zone_lengths_and_requires_known_null_counts() -> VortexResult<()> {
    let input = root(DType::Primitive(PType::U64, Nullability::Nullable));
    let proof = CompiledProof::compile(eq(null_count(input), row_count()))?;
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 8,
        row_count: 19,
    };
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let counts = PrimitiveArray::from_iter([8_u64, 6, 3]).into_array();
    for (column, expected) in [(Some(counts), [true, false, true]), (None, [false; 3])] {
        let mask = EvidenceEvaluator::eval_compiled_proof_in_memory(
            &proof,
            &bounds,
            |_, _, _| Ok(column.clone()),
            &mut ctx,
        )?;
        assert!(mask.iter().eq(expected));
    }
    Ok(())
}

#[test]
fn constant_statistic_preserves_known_values_and_declines_nulls() -> VortexResult<()> {
    let input = root(DType::Primitive(PType::U64, Nullability::Nullable));
    let proof = CompiledProof::compile(all_non_null(input))?;
    let bounds = ZoneBounds::Fixed {
        rows_per_zone: 8,
        row_count: 19,
    };
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    for value in [Some(true), Some(false), None] {
        let stat = ConstantArray::new(value, bounds.len()).into_array();
        let mask = EvidenceEvaluator::eval_compiled_proof_in_memory(
            &proof,
            &bounds,
            |_, _, _| Ok(Some(stat.clone())),
            &mut ctx,
        )?;
        assert!(mask.iter().eq([value.unwrap_or(false); 3]));
    }
    Ok(())
}

#[test]
fn raw_rows_cannot_alias_the_statistic() -> VortexResult<()> {
    let key = DType::Primitive(PType::U64, Nullability::Nullable);
    let input = root(key);
    let lower = min(&input, EvidenceEvaluator::default_session())
        .ok_or_else(|| vortex_err!("missing min proof"))?;
    assert!(CompiledProof::compile(eq(input, lower)).is_err());
    Ok(())
}

#[test]
fn compiled_inputs_match_scalar_proofs() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let cases = cases()?;
    for n in [0, 1, 8, 63, 65, 513] {
        let mut inputs = Inputs::new(n)?;
        for case in &cases {
            inputs.verify(case, &mut ctx)?;
        }
        inputs.y = None;
        for case in &cases {
            inputs.verify(case, &mut ctx)?;
        }
    }
    Ok(())
}

#[test]
#[ignore = "paired release timings for precompiled in-memory proofs"]
fn proof_scaling() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let cases = cases()?;
    println!("proof,zones,trial,evals,wall_ns");
    for n in [1, 8, 512, 8192] {
        let inputs = Inputs::new(n)?;
        let evals = 2048.min(262144 / n);
        for case in &cases {
            inputs.verify(case, &mut ctx)?;
            for trial in 0..7 {
                let start = Instant::now();
                for _ in 0..evals {
                    black_box(inputs.eval(case, &mut ctx)?);
                }
                println!(
                    "{},{n},{trial},{evals},{}",
                    case.name,
                    start.elapsed().as_nanos()
                );
            }
        }
    }
    Ok(())
}
