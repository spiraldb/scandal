// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::time::Instant;

use vortex_array::arrays::bool::BoolArrayExt;

use super::*;
use crate::plan::{IntegerSum, SumWidth};

// Include the host merge. Singleton COUNT(*) partials can otherwise be
// returned as a constant without even looking at the input keys.
fn consume(groups: StructArray, distinct: bool, ctx: &mut ExecutionCtx) -> VortexResult<[u64; 3]> {
    let keys = groups.unmasked_field(0).clone().execute::<BoolArray>(ctx)?;
    let valid = groups
        .unmasked_field(0)
        .validity()?
        .execute_mask(groups.len(), ctx)?;
    let bits = keys.to_bit_buffer();
    let partials = if distinct {
        None
    } else {
        Some(
            groups
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(ctx)?,
        )
    };
    let values = partials.as_ref().map(|p| p.as_slice::<u64>());
    let mut totals = [0; 3];
    for i in 0..groups.len() {
        let slot = if valid.value(i) {
            usize::from(bits.value(i))
        } else {
            2
        };
        if let Some(values) = values {
            totals[slot] += values[i];
        } else {
            totals[slot] = 1;
        }
    }
    Ok(totals)
}

#[test]
#[ignore = "paired local CPU timings"]
fn boolean_group_scaling() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    println!("rows,nullable,stride,mode,round,batches,partial_rows,total_ns");
    for rows in [64_usize, 4096, 65536] {
        for (nullable, stride) in [(false, 2), (true, 2), (true, 64)] {
            let keys = (0..rows).map(|i| (!nullable || i % 7 != 0).then_some(i % stride == 0));
            let mut counts = [0_u64; 3];
            let mut sums = [0_u64; 3];
            for (i, key) in keys.clone().enumerate() {
                let slot = key.map_or(2, usize::from);
                counts[slot] += 1;
                sums[slot] += i as u64;
            }
            let key = if nullable {
                BoolArray::from_iter(keys)
            } else {
                BoolArray::from_iter(keys.flatten())
            };
            let values = PrimitiveArray::from_iter(0..rows as u64);
            let batch = StructArray::try_new(
                FieldNames::from(["k", "v"]),
                vec![key.into_array(), values.into_array()],
                rows,
                Validity::NonNullable,
            )?
            .into_array();
            let bound = [get_item("k", root()).bind(batch.dtype())?];
            let value = get_item("v", root()).bind(batch.dtype())?;
            let sum = AggRequest::expr(value, IntegerSum.bind(SumWidth::Wrapping));
            for (mode, aggs, expected) in [
                ("distinct", vec![], counts.map(|n| u64::from(n > 0))),
                ("count", vec![AggRequest::row_count()], counts),
                ("sum", vec![sum], sums),
            ] {
                let batches = 65536 / rows;
                for round in 0..=5 {
                    let mut results = Vec::with_capacity(batches);
                    let mut partial_rows = 0;
                    let start = Instant::now();
                    for _ in 0..batches {
                        let groups = eval_group_by_chunk(&batch, &bound, &aggs, &mut ctx)?
                            .execute::<StructArray>(&mut ctx)?;
                        partial_rows += groups.len();
                        results.push(consume(groups, aggs.is_empty(), &mut ctx)?);
                    }
                    let elapsed = start.elapsed().as_nanos();
                    assert!(results.iter().all(|r| *r == expected));
                    if round > 0 {
                        println!(
                            "{rows},{nullable},{stride},{mode},{round},{batches},{partial_rows},{elapsed}"
                        );
                    }
                }
            }
        }
    }
    Ok(())
}
