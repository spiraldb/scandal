//! Whole visible zones may answer individual scalar measures. All other
//! rows contribute through the same accumulators as an ordinary batch.

use scandal::kernel::{AccumulatorSet, RowSet};
use scandal::kernel::group_by::group_by_field_names;
use scandal::plan::{AggRequest, IntegerSum, SumWidth};
use vortex_array::aggregate_fn::fns::{count::Count, max::Max, min::Min};
use vortex_array::dtype::{DType, DecimalDType, Nullability, PType};
use vortex_array::scalar::{DecimalValue, Scalar};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

use crate::condition::ZoneTable;
use crate::query::{BoundQuery, Output};
use crate::region::{Fact, Region, Rows};
use crate::scan::Shared;

/// Attained extrema and an unrounded, unwrapped sum of the non-null values.
/// None means unavailable. A null count equal to the zone length proves SQL NULL.
#[derive(Clone, Copy, Debug, Default)]
pub struct ExactI64 {
    pub min: Option<i64>,
    pub max: Option<i64>,
    pub sum: Option<i128>,
}

pub(crate) fn uses_i64_stats(req: &AggRequest) -> bool {
    let func = req.func();
    req.pure_field_path().is_some_and(|path| path.parts().len() == 1) && matches!(req.input_dtype(), DType::Primitive(PType::I64, _))
        && (func.is::<Count>() || func.is::<Min>() || func.is::<Max>() || func.is::<IntegerSum>())
}

impl BoundQuery {
    pub(crate) fn empty_group(&self) -> VortexResult<Option<ArrayRef>> {
        if let Some((_, Output::Aggregate { keys, requests, .. })) = &self.projection && keys.is_empty() {
            return AccumulatorSet::try_new(requests)?.flush_partials(group_by_field_names(0, requests.len())).map(Some);
        }
        Ok(None)
    }
}

impl Shared {
    pub(crate) fn answers(&self, live: &mut Rows, base: u64, column: usize, table: &ZoneTable) {
        let Some((_, Output::Aggregate { requests, .. })) = &self.query.projection else { return };
        let mut start = 0;
        for (i, &end) in table.row_ends().iter().enumerate() {
            let from = std::mem::replace(&mut start, end);
            let zone = base + from..base + end;
            let len = end - from;
            if len == 0 || live.count(zone.clone()) != len || !live.visible(zone.clone())
                || self.query.conditions.iter().any(|c| live.lacks(zone.clone(), &Fact::Holds(c.id()))) { continue }
            let Some((nulls, exact)) = table.i64_stats(i) else { continue };
            for (slot, (input, req)) in self.query.measures.iter().zip(requests).enumerate() {
                if input.columns.as_slice() != [column] || !uses_i64_stats(req) { continue }
                let func = req.func();
                let answer = if func.is::<Count>() { nulls.map(|n| i128::from(len - n)) }
                    else if nulls == Some(len) { None }
                    else if func.is::<Min>() { exact.min.map(i128::from) }
                    else if func.is::<Max>() { exact.max.map(i128::from) }
                    else { exact.sum };
                if answer.is_some() || nulls == Some(len) {
                    live.answer(slot, zone.clone(), answer);
                }
            }
        }
    }

    pub(crate) fn residual(&self, known: &Rows, column: usize) -> RowSet {
        self.query.measures.iter().enumerate().filter(|(_, input)| input.columns.contains(&column))
            .fold(RowSet::default(), |rows, (i, _)| rows.union(&known.residual(i)))
    }

    pub(crate) fn reduce(&self, region: &mut Region, requests: &[AggRequest], ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut state = AccumulatorSet::try_new(requests)?;
        for (slot, value) in region.rows().partials() {
            let func = requests[slot].func();
            let partial = if func.is::<Count>() {
                Scalar::from(value as u64)
            } else if func.as_opt::<IntegerSum>() == Some(&SumWidth::Wide) {
                Scalar::decimal(DecimalValue::I128(value), DecimalDType::new(39, 0), Nullability::Nullable)
            } else {
                Scalar::primitive(value as i64, Nullability::Nullable)
            };
            state.merge_partial(slot, &partial)?;
        }
        // Decode each column once for the union of its remaining consumers.
        let columns = (0..self.query.projected).map(|i| self.residual(region.rows(), i)).collect::<Vec<_>>();
        for (slot, input) in self.query.measures.iter().enumerate() {
            let rows = region.rows().residual(slot);
            if rows.is_empty() { continue }
            let root = input.build(rows.len() as usize, |i| {
                let array = region.value(i, &columns[i], true, ctx)?;
                if rows.len() == columns[i].len() { Ok(array) }
                else { array.filter(columns[i].subset_positional_mask(&rows)) }
            })?;
            state.accumulate_slot(slot, &root, ctx)?;
        }
        state.flush_partials(group_by_field_names(0, requests.len()))
    }
}
