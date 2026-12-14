//! Integer SUM needs a non-null witness because a stored legacy zero is ambiguous.

use scandal::compile::ZoneStats;
use scandal::plan::{AggRequest, ZoneSelection, ZoneSource};
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::scalar::Scalar;
use vortex_array::stats::Stat;
use vortex_error::VortexResult;
use vortex_layout::layouts::zoned::{MAX_IS_TRUNCATED, MIN_IS_TRUNCATED};

use super::VortexZoneSource;
use crate::stats::extract::resolve_exact_stat_col;

impl VortexZoneSource {
    /// Probe only selected physical ordinals. Usually only the sum is needed,
    /// plus a null count for nullable inputs. Probe extrema lazily to witness
    /// a non-empty sum or recover an exact constant when the stored sum overflowed.
    pub(super) fn integer_sums(
        &self,
        table: &StructArray,
        req: &AggRequest,
        live: &ZoneSelection,
        base: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<Option<Scalar>>> {
        let bounds = self.zone_bounds();
        let exact = |stat| resolve_exact_stat_col(table, &self.aggregate_fns, stat);
        // Stat::Sum skips NaNs. Both configurations are identical for integers.
        let mut sums = self
            .aggregate_fns
            .iter()
            .filter(|f| f.is::<Sum>())
            .find_map(|f| table.unmasked_field_by_name_opt(f.to_string()).cloned())
            .or_else(|| exact(Stat::Sum))
            .map(|arr| arr.repeated_probe());
        let mut counts = exact(Stat::NullCount).map(|arr| arr.repeated_probe());
        let mut minima = exact(Stat::Min).map(|arr| arr.repeated_probe());
        let mut maxima = exact(Stat::Max).map(|arr| arr.repeated_probe());
        let untruncated = table.unmasked_field_by_name_opt(MIN_IS_TRUNCATED).is_none()
            && table.unmasked_field_by_name_opt(MAX_IS_TRUNCATED).is_none();

        let mut out = Vec::with_capacity(live.selected_count());
        for z in live.ordinals() {
            let Some(idx) = base.checked_add(z).filter(|&i| i < table.len()) else {
                out.push(None);
                continue;
            };
            let Some(range) = bounds.zone_row_range(z) else {
                out.push(None);
                continue;
            };
            let rows = range.end - range.start;
            let null_count = if self.col_dtype.is_nullable() {
                counts
                    .as_mut()
                    .map(|c| c.execute_scalar(idx, ctx))
                    .transpose()?
                    .and_then(|s| u64::try_from(&s).ok())
            } else {
                Some(0)
            };
            if null_count.is_some_and(|n| n >= rows) {
                out.push(if null_count == Some(rows) {
                    req.partial_dtype().map(Scalar::null)
                } else {
                    None
                });
                continue;
            }
            let sum = sums
                .as_mut()
                .map(|c| c.execute_scalar(idx, ctx))
                .transpose()?;
            if let Some(value) = &sum
                && let Some(partial) = req.partial_from_stored_sum(value, null_count.is_some())
            {
                out.push(Some(partial));
                continue;
            }
            let min = minima
                .as_mut()
                .map(|c| c.execute_scalar(idx, ctx))
                .transpose()?;
            if null_count.is_none() {
                let witness = untruncated
                    && min.as_ref().is_some_and(|s| {
                        !s.is_null() && s.dtype().eq_ignore_nullability(&self.col_dtype)
                    });
                out.push(
                    sum.as_ref()
                        .and_then(|s| req.partial_from_stored_sum(s, witness)),
                );
                continue;
            }
            let max = maxima
                .as_mut()
                .map(|c| c.execute_scalar(idx, ctx))
                .transpose()?;
            let stats = ZoneStats::from_raw_bounds(
                min,
                max,
                null_count,
                Some(0),
                untruncated,
                &self.col_dtype,
            );
            out.push(req.try_satisfy_from_zone_stats(Some(&stats), rows, Some(&self.col_dtype)));
        }
        Ok(out)
    }
}
