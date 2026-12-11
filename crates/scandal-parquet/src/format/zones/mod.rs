//! Per-zone statistics of a Parquet column: pages where every row group has a page index, row
//! groups otherwise.

use scandal::compile::ZoneStats;
use scandal::format::{FileZone, FileZones, ZoneGrain};
use scandal::plan::FieldId;
use vortex_array::dtype::DType;

use super::ParquetFileMetadata;
use crate::ParquetStatsExtractor;

#[cfg(test)]
mod tests;

impl ParquetFileMetadata {
    /// Column `col`'s zones at `grain`.
    pub(super) fn column_zones(&self, col: FieldId, grain: ZoneGrain) -> Option<FileZones> {
        let num_rgs = self.metadata().num_row_groups();
        match grain {
            ZoneGrain::Reorderable if num_rgs == 0 => Some(FileZones::default()),
            ZoneGrain::Reorderable if num_rgs > 1 => self.row_group_zones(col, false),
            ZoneGrain::Reorderable | ZoneGrain::Finest => {
                if num_rgs == 0 {
                    return Some(FileZones {
                        zones: Vec::new(),
                        fine: true,
                    });
                }
                let leaf = self.single_leaf(col)?;
                self.page_zones(col, leaf)
                    .or_else(|| self.row_group_zones(col, true))
            }
        }
    }

    /// The column's only leaf, if it has exactly one.
    fn single_leaf(&self, col: FieldId) -> Option<usize> {
        let leaves = self.schema_map().leaf_range(col)?;
        (leaves.len() == 1).then_some(leaves.start)
    }

    /// The direction a row group's first sorting column declares, when that column is `leaf`.
    fn declared_sort(&self, rg: usize, leaf: usize) -> Option<bool> {
        let leaf = i32::try_from(leaf).ok()?;
        self.metadata()
            .row_group(rg)
            .sorting_columns()?
            .first()
            .filter(|sc| sc.column_idx == leaf)
            .map(|sc| sc.descending)
    }

    /// Page zones of every row group, or `None` unless every page is fully described.
    fn page_zones(&self, col: FieldId, leaf: usize) -> Option<FileZones> {
        let metadata = self.metadata();
        let dtype = self.column_dtype(col)?;
        let mut zones = Vec::new();
        for rg in 0..metadata.num_row_groups() {
            if metadata.row_group(rg).num_rows() == 0 {
                continue;
            }
            let (ranges, stats) = ParquetStatsExtractor::extract_page_stats(
                metadata,
                self.schema_map(),
                rg,
                col,
                &self.session,
            )
            .ok()??;
            if ranges.len() != stats.len() || ranges.is_empty() {
                return None;
            }
            let sorted_descending = self.declared_sort(rg, leaf);
            for (range, stats) in ranges.iter().zip(stats) {
                let rows = range.end.saturating_sub(range.start);
                if rows == 0 {
                    continue;
                }
                let stats = known_counts(stats, &dtype);
                if !describes(&stats, rows, &dtype) {
                    return None;
                }
                zones.push(FileZone {
                    rows,
                    stats,
                    sorted_descending,
                });
            }
        }
        (!zones.is_empty()).then_some(FileZones { zones, fine: true })
    }

    /// One zone per non-empty row group; `with_sort` reports each row group's declared order.
    fn row_group_zones(&self, col: FieldId, with_sort: bool) -> Option<FileZones> {
        let metadata = self.metadata();
        let stats = ParquetStatsExtractor::extract_row_group_stats(
            metadata,
            self.schema_map(),
            col,
            &self.session,
        )
        .ok()??;
        if stats.len() != metadata.num_row_groups() {
            return None;
        }
        let dtype = self.column_dtype(col)?;
        let leaf = if with_sort {
            self.single_leaf(col)
        } else {
            None
        };
        let zones = stats
            .into_iter()
            .enumerate()
            .filter_map(|(rg, stats)| {
                let rows = u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0);
                (rows > 0).then(|| FileZone {
                    rows,
                    stats: known_counts(stats, &dtype),
                    sorted_descending: leaf.and_then(|leaf| self.declared_sort(rg, leaf)),
                })
            })
            .collect();
        Some(FileZones { zones, fine: false })
    }

    pub(super) fn column_dtype(&self, col: FieldId) -> Option<DType> {
        self.schema_map()
            .vortex_dtype()
            .as_struct_fields_opt()?
            .field_by_index(col.0)
    }
}

/// `stats` with the counts the column's type settles: no nulls in a non-nullable column, no
/// `NaN`s outside a float one.
pub(super) fn known_counts(mut stats: ZoneStats, dtype: &DType) -> ZoneStats {
    if !dtype.is_nullable() {
        stats.null_count.get_or_insert(0);
    }
    if !dtype.is_float() {
        stats.nan_count.get_or_insert(0);
    }
    stats
}

/// Whether `stats` describe a zone of `rows` rows completely: a known null count, no `NaN`s, and
/// exact bounds unless every row is null.
fn describes(stats: &ZoneStats, rows: u64, dtype: &DType) -> bool {
    let null_count = match stats.null_count {
        Some(nc) if nc <= rows => nc,
        None if !dtype.is_nullable() => 0,
        _ => return false,
    };
    if dtype.is_float() && stats.nan_count != Some(0) {
        return false;
    }
    null_count == rows || (stats.is_exact && stats.min.is_some() && stats.max.is_some())
}
