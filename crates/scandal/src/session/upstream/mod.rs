//! Vortex upstream candidates, tracked against f76caba.
//!
//! Dict lacks a sum kernel. RunEnd supports checked SumV2, whose overflow
//! flag loses the wide partial. Upstream the multiplicity traversal for both
//! encodings once Vortex exposes a wide integer sum contract. Keep the SQL
//! partial representation and stored-statistic policy in ScanDAL.

use crate::plan::{IntegerSum, SumWidth};
use vortex_array::aggregate_fn::kernels::DynAggregateKernel;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnVTable};
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt, slice_relative_ends};
use vortex_array::arrays::{Constant, Dict, PrimitiveArray, RunEnd, ScalarFn};
use vortex_array::scalar::Scalar;
use vortex_array::{
    ArrayRef, ExecutionCtx, VTable, match_each_integer_ptype, match_each_unsigned_integer_ptype,
};
use vortex_error::{VortexResult, vortex_err};

pub(super) fn register(session: &AggregateFnSession) {
    for encoding in [Dict.id(), RunEnd.id()] {
        session.register_aggregate_kernel(encoding, Some(IntegerSum.id()), &EncodedSum);
    }
}

#[derive(Debug)]
struct EncodedSum;

impl DynAggregateKernel for EncodedSum {
    fn aggregate(
        &self,
        function: &AggregateFnRef,
        batch: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Scalar>> {
        let Some(SumWidth::Wide) = function.as_opt::<IntegerSum>() else {
            return Ok(None);
        };
        let Some(dtype) = IntegerSum.partial_dtype(&SumWidth::Wide, batch.dtype()) else {
            return Ok(None);
        };
        let sum = if batch.is_empty() {
            None
        } else if let Some(value) = IntegerSum::stored_value(batch) {
            Some(value)
        } else {
            // Taking a dictionary can prune fallible expressions before
            // evaluation. Never execute those over the entire domain here.
            if Self::has_expression(batch) {
                return Ok(None);
            }
            let Some(sum) = Self::weighted_sum(batch, ctx)? else {
                return Ok(None);
            };
            sum
        };
        Ok(Some(match sum {
            Some(value) => SumWidth::result(&dtype, value),
            None => Scalar::null(dtype),
        }))
    }
}

impl EncodedSum {
    fn has_expression(input: &ArrayRef) -> bool {
        input.is::<ScalarFn>() || input.children_iter().any(Self::has_expression)
    }

    // Each child slot inherits the number of logical rows it represents.
    // Counts are private scratch. Only the input children execute through
    // the session allocator, and the result is a scalar.
    fn weighted_sum(
        input: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Option<i128>>> {
        let mut input = input.clone();
        let mut weights: Option<Vec<usize>> = None;
        // Reduce encoded codes like any other integer input. At a leaf,
        // each code transfers its weight to the pending dictionary domain.
        let mut domains = Vec::new();
        loop {
            if let Some(dict) = input.as_opt::<Dict>() {
                // A take needs less space than a histogram on a sparse slice.
                if dict.values().len() > dict.codes().len() {
                    return Ok(None);
                }
                domains.push(dict.values().clone());
                input = dict.codes().clone();
            } else if let Some(runs) = input.as_opt::<RunEnd>() {
                let ends = runs.ends().clone().execute::<PrimitiveArray>(ctx)?;
                let mut start = 0;
                let mut counts = Vec::with_capacity(ends.len());
                match_each_unsigned_integer_ptype!(ends.ptype(), |E| {
                    for end in slice_relative_ends(ends.as_slice::<E>(), runs.offset(), input.len())
                    {
                        counts.push(
                            weights
                                .as_ref()
                                .map_or_else(|| end - start, |w| w[start..end].iter().sum()),
                        );
                        start = end;
                    }
                });
                weights = Some(counts);
                input = runs.values().clone();
            } else if let Some(constant) = input.as_opt::<Constant>() {
                let weight = weights.as_ref().map_or(input.len(), |w| w.iter().sum());
                let scalar = constant.scalar();
                if weight == 0 || scalar.is_null() {
                    return Ok(Some(None));
                }
                let Some(domain) = domains.pop() else {
                    let value = i64::try_from(scalar)?;
                    return Ok(Some(Some(i128::from(value) * weight as i128)));
                };
                // A constant code references exactly one entry, regardless
                // of the logical length of the codes or the domain.
                let code = usize::try_from(scalar)?;
                if code >= domain.len() {
                    return Err(vortex_err!("dictionary code out of bounds"));
                }
                input = domain.slice(code..code + 1)?;
                weights = Some(vec![weight]);
            } else if input.is_canonical() {
                let Some(domain) = domains.pop() else {
                    break;
                };
                let codes = input.execute::<PrimitiveArray>(ctx)?;
                let valid = codes.as_ref().validity()?.execute_mask(codes.len(), ctx)?;
                let mut counts = vec![0usize; domain.len()];
                match_each_integer_ptype!(codes.ptype(), |C| {
                    for (i, &code) in codes.as_slice::<C>().iter().enumerate() {
                        let weight = weights.as_ref().map_or(1, |w| w[i]);
                        if weight != 0 && valid.value(i) {
                            let count = counts
                                .get_mut(code as usize)
                                .ok_or_else(|| vortex_err!("dictionary code out of bounds"))?;
                            *count += weight;
                        }
                    }
                });
                // Null codes can legally reference an empty domain whose
                // retained run metadata does not cover any logical rows.
                if counts.iter().all(|&count| count == 0) {
                    return Ok(Some(None));
                }
                weights = Some(counts);
                input = domain;
            } else {
                // A single execution step can expose another dictionary or run.
                input = input.execute::<ArrayRef>(ctx)?;
            }
        }

        let values = input.execute::<PrimitiveArray>(ctx)?;
        let valid = values
            .as_ref()
            .validity()?
            .execute_mask(values.len(), ctx)?;
        // Signed inputs fit i128 for any addressable row count.
        Ok(Some(match_each_integer_ptype!(values.ptype(), |T| {
            values
                .as_slice::<T>()
                .iter()
                .enumerate()
                .filter_map(|(i, &value)| {
                    let count = weights.as_ref().map_or(1, |w| w[i]);
                    (count != 0 && valid.value(i)).then(|| i128::from(value) * count as i128)
                })
                .reduce(|a, b| a + b)
        })))
    }
}

#[cfg(test)]
mod tests;
