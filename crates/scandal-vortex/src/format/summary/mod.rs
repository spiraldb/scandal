//! Whole-file aggregates answered from the footer: row count, and a top-level column's `Min`,
//! `Max` and `NullCount` from the footer's exact whole-file statistics.

#[cfg(test)]
mod tests;

use scandal::compile::ZoneStats;
use scandal::plan::{AggRequest, FieldId};
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};

use super::VortexFileMetadata;
use super::zone_stats::scalar_to_u64;

impl VortexFileMetadata {
    /// Answers `request` exactly from the footer, or `None` when its statistics cannot.
    pub(super) fn summarize_from_footer(&self, request: &AggRequest) -> Option<Scalar> {
        if request.is_row_count() {
            return request.try_satisfy_from_zone_stats(
                None,
                self.footer.layout().row_count(),
                None,
            );
        }
        let func = &request.func;
        if !(func.is::<Min>() || func.is::<Max>() || func.is::<NullCount>()) {
            return None;
        }
        let stats = self.exact_file_stats(request.top_field_id()?, request)?;
        request.try_satisfy_from_zone_stats(Some(&stats), self.footer.layout().row_count(), None)
    }

    /// Column `col`'s exact whole-file statistics; inexact values are left out.
    fn exact_file_stats(&self, col: FieldId, request: &AggRequest) -> Option<ZoneStats> {
        let stats = self.file_stats(col)?;
        let exact = |stat: Stat| match stats.get(&stat.aggregate_fn()?) {
            Precision::Exact(s) => Some(s),
            _ => None,
        };
        let dtype = request.input_dtype();
        let count = |stat: Stat, applies: bool| {
            if applies {
                exact(stat).and_then(|s| scalar_to_u64(&s))
            } else {
                Some(0)
            }
        };
        let lo = exact(Stat::Min).filter(|s| !s.is_null());
        let hi = exact(Stat::Max).filter(|s| !s.is_null());
        Some(ZoneStats {
            is_exact: lo.is_some() && hi.is_some(),
            min: lo,
            max: hi,
            null_count: count(Stat::NullCount, dtype.is_nullable()),
            nan_count: count(Stat::NaNCount, dtype.is_float()),
        })
    }
}
