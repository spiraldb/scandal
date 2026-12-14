//! Per-zone statistics of a Parquet column: pages where every row group has a page index, row
//! groups otherwise.

use scandal::compile::ZoneStats;
use scandal::format::{FileZone, FileZones, ZoneAnswers, ZoneGrain};
use scandal::plan::{FieldId, MetadataRequest};
use vortex_array::dtype::DType;

use self::table::ZoneTable;
use super::ParquetFile;
use crate::ParquetStatsExtractor;

mod table;
#[cfg(test)]
mod tests;

impl ParquetFile {
    /// Answers `requests`, all over column `col`, at `grain`: from the column's zone table, with
    /// the scalar [`FileZones::answer`] path for requests the table cannot answer.
    pub(super) fn answer_zones(
        &self,
        col: FieldId,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        let scalar = || {
            let dtype = self.column_dtype(col)?;
            self.column_zones(col, grain)?.answer(requests, &dtype).ok()
        };
        let bounds_suffice = ZoneTable::bounds_suffice(requests);
        let Some(table) = self.zone_table(col, grain == ZoneGrain::Finest, bounds_suffice) else {
            return scalar();
        };
        let Ok(columns) = table.answer(requests, &self.session) else {
            return scalar();
        };
        if columns.iter().all(Option::is_some) {
            return Some(table.into_answers(columns.into_iter().flatten().collect()));
        }
        let fallback = scalar()?;
        if fallback.fine != table.fine() || fallback.zone_row_counts.as_slice() != table.rows() {
            return Some(fallback);
        }
        let columns = columns
            .into_iter()
            .zip(fallback.columns)
            .map(|(column, scalar)| column.unwrap_or(scalar))
            .collect();
        Some(table.into_answers(columns))
    }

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

    /// A top-level column whose leaf statistics describe the column itself.
    pub(super) fn single_leaf(&self, col: FieldId) -> Option<usize> {
        ParquetStatsExtractor::single_leaf(self.schema_map(), col).map(|(index, _)| index)
    }

    /// The direction a row group's first sorting column declares, when that column is `leaf`.
    fn declared_sort(&self, rg: usize, leaf: usize) -> Option<bool> {
        // A numeric Parquet declaration cannot establish Vortex's total
        // ordering of signed zeros and NaNs. Retain the bounds for planning.
        if self
            .column_dtype(self.schema_map().root_for_leaf(leaf)?)?
            .is_float()
        {
            return None;
        }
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
                    row_count: rows,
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
                    row_count: rows,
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
