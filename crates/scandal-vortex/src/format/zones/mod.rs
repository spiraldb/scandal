//! Per-zone statistics of a Vortex column: one zone per zone-map entry, or the whole file from
//! the footer's statistics when the column has no zone map.

#[cfg(test)]
mod tests;

use scandal::compile::ZoneStats;
use scandal::format::{FileZone, FileZones};
use scandal::plan::FieldId;
use vortex_array::aggregate_fn::fns::is_sorted::{IsSorted, IsSortedOptions};
use vortex_array::aggregate_fn::{AggregateFnRef, AggregateFnVTableExt as _};
use vortex_array::dtype::DType;
use vortex_array::dtype::FieldPath;
use vortex_array::scalar::Scalar;
use vortex_array::stats::{Precision, Stat};
use vortex_layout::layouts::file_stats::AggregateStats;
use vortex_layout::layouts::zoned::Zoned;

use super::VortexFileMetadata;
use super::zone_stats::{proven_sorted, scalar_to_u64};

impl VortexFileMetadata {
    /// Column `col`'s zones, from its prefetched zone map or else the footer's statistics.
    pub(super) fn column_zones(&self, col: FieldId) -> Option<FileZones> {
        let rows = self.footer.layout().row_count();
        if rows == 0 {
            return Some(FileZones::default());
        }
        let file_sorted = [false, true].into_iter().any(|strict| {
            proven_sorted(self.file_stat(col, &IsSorted.bind(IsSortedOptions { strict })))
        });
        let file_sorted = file_sorted.then_some(false);
        let zones = match self.prefetched_zone_stat_column(col) {
            Some((zone_len, entries)) => entries
                .iter()
                .enumerate()
                .map_while(|(z, entry)| {
                    let start = u64::try_from(z).ok()?.checked_mul(zone_len)?;
                    (start < rows).then(|| FileZone {
                        rows: zone_len.min(rows - start),
                        stats: ZoneStats {
                            min: entry.min.as_ref().map(ZoneStats::widen_min_zero),
                            max: entry.max.as_ref().map(ZoneStats::widen_max_zero),
                            null_count: entry.null_count,
                            nan_count: (!entry.has_nan).then_some(0),
                            is_exact: entry.min.is_some() && entry.max.is_some(),
                        },
                        sorted_descending: file_sorted.or(entry.is_sorted.then_some(false)),
                    })
                })
                .collect(),
            None if self.has_zone_map(col) => return None,
            None => vec![FileZone {
                rows,
                stats: self.file_zone_stats(col)?,
                sorted_descending: file_sorted,
            }],
        };
        Some(FileZones { zones, fine: false })
    }

    /// The column's whole-file bounds and counts from the footer's statistics.
    fn file_zone_stats(&self, col: FieldId) -> Option<ZoneStats> {
        let stats = self.file_stats(col)?;
        let exact = |stat: Stat| match stats.get(&stat.aggregate_fn()?) {
            Precision::Exact(s) => Some(s),
            _ => None,
        };
        let lo = exact(Stat::Min).filter(|s| !s.is_null());
        let hi = exact(Stat::Max).filter(|s| !s.is_null());
        let dtype = self.column_dtype(col)?;
        let count = |stat: Stat, applies: bool| {
            if applies {
                exact(stat).and_then(|s| scalar_to_u64(&s))
            } else {
                Some(0)
            }
        };
        Some(ZoneStats {
            min: lo.as_ref().map(ZoneStats::widen_min_zero),
            max: hi.as_ref().map(ZoneStats::widen_max_zero),
            null_count: count(Stat::NullCount, dtype.is_nullable()),
            nan_count: count(Stat::NaNCount, dtype.is_float()),
            is_exact: lo.is_some() && hi.is_some(),
        })
    }

    /// One exact whole-file statistic of column `col`.
    fn file_stat(&self, col: FieldId, func: &AggregateFnRef) -> Option<Scalar> {
        match self.file_stats(col)?.get(func) {
            Precision::Exact(s) => Some(s),
            _ => None,
        }
    }

    /// The footer's whole-file statistics of top-level column `col`.
    pub(super) fn file_stats(&self, col: FieldId) -> Option<&AggregateStats> {
        let stats = self.footer.statistics()?;
        let root = self.footer.layout();
        let path = match root.dtype().as_struct_fields_opt() {
            Some(fields) => FieldPath::from_name(fields.field_name(col.0)?.clone()),
            None if col.0 == 0 => FieldPath::root(),
            None => return None,
        };
        stats.get_by_path(&path).map(|(set, _)| set)
    }

    /// Top-level column `col`'s type.
    pub(super) fn column_dtype(&self, col: FieldId) -> Option<DType> {
        let root = self.footer.layout().dtype();
        match root.as_struct_fields_opt() {
            Some(fields) => fields.field_by_index(col.0),
            None => (col.0 == 0).then(|| root.clone()),
        }
    }

    /// Whether top-level column `col` is laid out with a zone map.
    fn has_zone_map(&self, col: FieldId) -> bool {
        self.field_layout(col)
            .is_some_and(|layout| layout.as_opt::<Zoned>().is_some())
    }
}
