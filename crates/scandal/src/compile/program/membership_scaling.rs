//! Run ignored in release mode with --nocapture. Fixture generation and parity
//! checks are outside the timings. The first evaluation includes lazy preparation.

use std::sync::Arc;
use std::time::Instant;

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::dtype::Nullability::NonNullable;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::{ArrayExprExt, col, lit};
use vortex_functions::expr::in_list;

use super::{EvidenceEvaluator, ScanProgram};

const ROWS: u64 = 4096;

#[derive(Clone, Copy, Debug)]
enum Layout {
    Aligned,
    Mixed,
    Utf8,
}

impl Layout {
    fn value(self, index: u64) -> u64 {
        match self {
            Self::Aligned => index << 12,
            // An invertible permutation keeps the same hits and misses.
            Self::Mixed | Self::Utf8 => index.wrapping_mul(0x9e37_79b9_7f4a_7c15).rotate_left(29),
        }
    }

    fn batch(self, start: u64, keys: u64) -> VortexResult<ArrayRef> {
        let values = (start..start + ROWS).map(|i| self.value(i % (2 * keys)));
        let column = match self {
            Self::Utf8 => {
                VarBinViewArray::from_iter_str(values.map(|v| format!("{v:016x}"))).into_array()
            }
            _ => PrimitiveArray::from_iter(values).into_array(),
        };
        Ok(StructArray::from_fields(&[("k", column)])?.into_array())
    }
}

#[test]
#[ignore = "release benchmark for repeated IN-list evaluation"]
fn membership_scaling() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    println!("layout,keys,rows_per_batch,batches,round,compile_ns,eval_ns");
    for layout in [Layout::Aligned, Layout::Mixed, Layout::Utf8] {
        for keys in [17, 256, 4096, 65536] {
            let batches = (0..32)
                .map(|i| layout.batch(i * ROWS, keys))
                .collect::<VortexResult<Vec<_>>>()?;
            let dtype = batches[0].dtype();
            // Even indices belong to the set. Every odd index is a miss.
            let elements = (0..keys)
                .map(|i| {
                    let value = layout.value(2 * i);
                    match layout {
                        Layout::Utf8 => Scalar::utf8(format!("{value:016x}"), NonNullable),
                        _ => Scalar::from(value),
                    }
                })
                .collect::<Vec<_>>();
            let list = Scalar::list(Arc::new(elements[0].dtype().clone()), elements, NonNullable);
            let filter = in_list(col("k"), lit(list)).bind(dtype)?;

            for count in [1, batches.len()] {
                for round in 0..3 {
                    let start = Instant::now();
                    let program = ScanProgram::project_all(dtype, Some(filter.clone()));
                    let compile_ns = start.elapsed().as_nanos();
                    let eval = &program.conjuncts[0].eval;
                    let mut results = Vec::with_capacity(count);
                    let start = Instant::now();
                    for batch in &batches[..count] {
                        results.push(
                            batch
                                .clone()
                                .apply_bound(eval)?
                                .execute::<BoolArray>(&mut ctx)?,
                        );
                    }
                    let eval_ns = start.elapsed().as_nanos();
                    for result in results {
                        let mask = result
                            .maybe_execute_mask(&mut ctx)?
                            .expect("non-null inputs");
                        assert!(mask.iter().eq((0..ROWS).map(|i| i % 2 == 0)));
                    }
                    println!("{layout:?},{keys},{ROWS},{count},{round},{compile_ns},{eval_ns}");
                }
            }
        }
    }
    Ok(())
}
