// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use vortex_array::arrays::BoolArray;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::{AggRequest, GroupByExecOpts, Slots};

pub(super) fn eval_group_by(
    batch: &ArrayRef,
    key: &ArrayRef,
    aggs: &[AggRequest],
    opts: GroupByExecOpts<'_>,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let values = key.clone().execute::<BoolArray>(ctx)?;
    let valid = BoolArrayExt::validity(&values).execute_mask(values.len(), ctx)?;
    let bits = values.bit_buffer_view();

    // Slots are false, true, null. DISTINCT and COUNT(*) need only their sizes.
    let rows = &mut opts.scratch.groups.rows;
    rows.clear();
    let counts = if aggs.iter().all(AggRequest::is_row_count) {
        let trues = match &valid {
            Mask::AllTrue(_) => bits.true_count(),
            Mask::AllFalse(_) => 0,
            Mask::Values(mask) => (mask.bit_buffer() & values.to_bit_buffer()).true_count(),
        };
        [
            (valid.true_count() - trues) as u64,
            trues as u64,
            valid.false_count() as u64,
        ]
    } else {
        rows.reserve(values.len());
        let mut counts = [0_u64; 3];
        for (value, present) in bits.iter().zip(valid.iter()) {
            let slot = if present { u32::from(value) } else { 2 };
            counts[slot as usize] += 1;
            rows.push(slot);
        }
        counts
    };

    let active: Vec<_> = (0..counts.len())
        .filter(|&slot| counts[slot] != 0)
        .collect();
    let keys = if key.dtype().is_nullable() {
        BoolArray::from_iter(active.iter().map(|&slot| (slot != 2).then_some(slot == 1)))
    } else {
        BoolArray::from_iter(active.iter().map(|&slot| slot == 1))
    };
    Slots {
        rows,
        counts: &counts,
        active: &active,
        reorderable_floats: opts.reorderable_floats,
    }
    .aggregate_with_sums(
        batch,
        vec![keys.into_array()],
        aggs,
        &mut opts.scratch.groups.sums,
        ctx,
    )
}
