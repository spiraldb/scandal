//! Hardened Parquet row-group & page-index statistics and `ZoneSource` (`R6`, `R15`, `survey_3`).
//!
//! Eliminates all four `parquet-rs` `StatisticsConverter` soundness/panic traps:
//! 1. Calls `.with_missing_null_counts_as_zero(false)` so omitted `null_count` stays `None`.
//! 2. Calls `.with_column_orders(file_metadata.column_orders())` for `INT96` timestamp safety.
//! 3. Explicitly suppresses `Statistics::is_min_max_deprecated()`, `ColumnOrder::UNDEFINED` /
//!    `UNKNOWN` on byte-array / fixed-len / unsigned / `INT96` columns, rejects `NaN` min/max
//!    bounds, marks page-level variable/byte bounds `is_exact = false` (truncation safety), and
//!    widens float signed zeros (`min == +0.0 -> -0.0`, `max == -0.0 -> +0.0`) to unlock 100% sound
//!    IEEE-754 `FloatOrder::Ieee754` pruning without `NanCount` (`R6`).
//! 4. Computes page row spans directly with an empty `page_locations` guard, avoiding
//!    `StatisticsConverter::data_page_row_counts`'s `page_locations.last().unwrap()` panic!

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef as ArrowArrayRef, BooleanArray, UInt64Array};
use arrow_schema::{DataType, Field};
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::basic::{ColumnOrder, ConvertedType, LogicalType, Type as PhysicalType};
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::file::page_index::offset_index::{OffsetIndexMetaData, PageLocation};
use parquet::schema::types::ColumnDescriptor;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::PType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, IntoArray, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::{BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use scandal::compile::ZoneStats;
use scandal::plan::FieldOrdinal;

mod pages;
mod pruning;
#[cfg(test)]
mod tests;
pub use pages::{ParquetColumnZoneSource, ParquetZoneSource};
pub(crate) use pruning::OpenRgStats;

use super::metadata::ParquetSchemaMap;

/// Page-level `(page_row_ranges, zone_stats)` extracted from Parquet `ColumnIndex` + `OffsetIndex`.
pub type PageZoneStats = (Arc<[Range<u64>]>, Vec<ZoneStats>);

/// Hardened statistics extractor wrapping `parquet::arrow::arrow_reader::statistics::StatisticsConverter`.
pub struct ParquetStatsExtractor;

impl ParquetStatsExtractor {
    /// Returns `true` iff `column_order` defines a valid min/max total/type ordering for `col_descr`.
    #[must_use]
    pub(crate) fn is_column_order_sound(
        col_descr: &ColumnDescriptor,
        column_order: Option<ColumnOrder>,
    ) -> bool {
        let phys = col_descr.physical_type();
        let order = column_order.unwrap_or(ColumnOrder::UNDEFINED);
        match order {
            ColumnOrder::UNKNOWN => false,
            ColumnOrder::UNDEFINED => {
                // Pre-2.4.0 signed comparison is UNSOUND for BYTE_ARRAY, FIXED_LEN_BYTE_ARRAY,
                // INT96, and unsigned logical/converted integer types.
                if matches!(
                    phys,
                    PhysicalType::BYTE_ARRAY
                        | PhysicalType::FIXED_LEN_BYTE_ARRAY
                        | PhysicalType::INT96
                ) {
                    return false;
                }
                !Self::is_unsigned_integer(col_descr)
            }
            ColumnOrder::INT96_TIMESTAMP_ORDER => phys == PhysicalType::INT96,
            ColumnOrder::IEEE_754_TOTAL_ORDER => {
                matches!(phys, PhysicalType::FLOAT | PhysicalType::DOUBLE)
                    || col_descr.logical_type_ref() == Some(&LogicalType::Float16)
            }
            ColumnOrder::TYPE_DEFINED_ORDER(sort_order) => {
                if phys == PhysicalType::INT96 {
                    return false;
                }
                !matches!(sort_order, parquet::basic::SortOrder::UNDEFINED)
            }
        }
    }

    /// Whether the bounds that `schema`'s file records for a leaf can be trusted, for its order
    /// and for its writer.
    #[must_use]
    pub fn has_sound_bounds(
        schema: &ParquetSchemaMap,
        metadata: &ParquetMetaData,
        leaf: usize,
    ) -> bool {
        let column = metadata.file_metadata().schema_descr().column(leaf);
        Self::bounds_sound(metadata, leaf, &column, schema.signed_decimal_bytes)
    }

    fn bounds_sound(
        metadata: &ParquetMetaData,
        leaf: usize,
        column: &ColumnDescriptor,
        signed_decimal_bytes: bool,
    ) -> bool {
        // A signed comparison of every byte can invert the order even
        // within one sign. Neither extreme is safe for pruning or answers.
        if signed_decimal_bytes
            && matches!(
                column.physical_type(),
                PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY
            )
            && (matches!(column.logical_type_ref(), Some(LogicalType::Decimal(_)))
                || column.converted_type() == ConvertedType::DECIMAL)
        {
            return false;
        }
        Self::is_column_order_sound(column, Some(metadata.file_metadata().column_order(leaf)))
    }

    fn is_unsigned_integer(col_descr: &ColumnDescriptor) -> bool {
        if let Some(LogicalType::Integer(int_ty)) = col_descr.logical_type_ref()
            && !int_ty.is_signed
        {
            return true;
        }
        matches!(
            col_descr.converted_type(),
            ConvertedType::UINT_8
                | ConvertedType::UINT_16
                | ConvertedType::UINT_32
                | ConvertedType::UINT_64
        )
    }

    pub fn import_stat_bounds_array(
        arr: ArrowArrayRef,
        arrow_field: &Field,
        session: &VortexSession,
    ) -> VortexResult<ArrayRef> {
        if arrow_field.extension_type_name().is_none()
            && matches!(arrow_field.data_type(), DataType::FixedSizeBinary(_))
        {
            let bin_arr = arrow_cast::cast(arr.as_ref(), &DataType::Binary)
                .map_err(|e| vortex_err!("{e}"))?;
            let bin_field = Field::new(
                arrow_field.name(),
                DataType::Binary,
                arrow_field.is_nullable(),
            );
            return session.arrow().from_arrow_array(bin_arr, &bin_field);
        }
        session.arrow().from_arrow_array(arr, arrow_field)
    }

    /// Safely computes `[start..end)` row-group-local page intervals from `OffsetIndexMetaData`,
    /// returning `None` if `page_locations` is empty or non-monotonic (never panics!).
    #[must_use]
    pub fn compute_page_row_ranges(
        offset_index: &OffsetIndexMetaData,
        rg_num_rows: u64,
    ) -> Option<Arc<[Range<u64>]>> {
        let starts = Self::page_starts(offset_index, rg_num_rows)?;
        let mut ranges = Vec::with_capacity(starts.len());
        let mut start = 0;
        for page in &starts[1..] {
            let end = page.first_row_index.cast_unsigned();
            ranges.push(start..end);
            start = end;
        }
        ranges.push(start..rg_num_rows);
        Some(ranges.into())
    }

    /// Window planning only needs the cut positions. Validate the borrowed
    /// index with the same rules used when constructing physical evidence.
    pub(crate) fn page_starts(index: &OffsetIndexMetaData, rows: u64) -> Option<&[PageLocation]> {
        let pages = index.page_locations();
        if pages.first()?.first_row_index != 0
            || pages.last()?.first_row_index.cast_unsigned() >= rows
            || pages
                .windows(2)
                .any(|pair| pair[0].first_row_index >= pair[1].first_row_index)
        {
            return None;
        }
        Some(pages)
    }

    /// Extracts hardened `ZoneStats` across all row groups for a single-leaf top-level `field`.
    pub fn extract_row_group_stats(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        field: FieldOrdinal,
        session: &VortexSession,
    ) -> VortexResult<Option<Vec<ZoneStats>>> {
        if metadata.num_row_groups() == 0 {
            return Ok(Some(Vec::new()));
        }
        Self::selected_group_stats(
            metadata,
            schema_map,
            field,
            session,
            metadata.row_groups().iter(),
        )?
        .map(Iterator::collect)
        .transpose()
    }

    pub(crate) fn single_leaf(
        schema: &ParquetSchemaMap,
        field: FieldOrdinal,
    ) -> Option<(usize, &Arc<Field>)> {
        let leaves = schema.leaf_range(field)?;
        if leaves.len() != 1 {
            return None;
        }
        let arrow_field = schema.arrow_schema().fields().get(field.0)?;
        // A single descendant still has its own validity. Its null count
        // includes null parents and present parents with a null child.
        if arrow_field.data_type().is_nested() {
            return None;
        }
        Some((leaves.start, arrow_field))
    }

    pub fn is_float_column(col_descr: &ColumnDescriptor) -> bool {
        matches!(
            col_descr.physical_type(),
            PhysicalType::FLOAT | PhysicalType::DOUBLE
        ) || col_descr.logical_type_ref() == Some(&LogicalType::Float16)
    }

    pub fn is_page_type_untruncated(col_descr: &ColumnDescriptor) -> bool {
        matches!(
            col_descr.physical_type(),
            PhysicalType::BOOLEAN
                | PhysicalType::INT32
                | PhysicalType::INT64
                | PhysicalType::FLOAT
                | PhysicalType::DOUBLE
        ) && col_descr.logical_type_ref() != Some(&LogicalType::Float16)
    }

    /// Batch only the requested footer entries, keeping the caller's order.
    pub(crate) fn selected_group_stats<'a>(
        metadata: &'a ParquetMetaData,
        schema_map: &'a ParquetSchemaMap,
        field: FieldOrdinal,
        session: &VortexSession,
        groups: impl ExactSizeIterator<Item = &'a RowGroupMetaData> + Clone,
    ) -> VortexResult<Option<impl Iterator<Item = VortexResult<ZoneStats>>>> {
        let Some((leaf, arrow_field)) = Self::single_leaf(schema_map, field) else {
            return Ok(None);
        };
        Self::extract_leaf_row_group_stats(
            metadata,
            schema_map.signed_decimal_bytes,
            leaf,
            arrow_field,
            session,
            groups,
        )
    }

    fn extract_leaf_row_group_stats<'a>(
        metadata: &'a ParquetMetaData,
        signed_decimal_bytes: bool,
        leaf_idx: usize,
        arrow_field: &'a Field,
        session: &VortexSession,
        rgs: impl ExactSizeIterator<Item = &'a RowGroupMetaData> + Clone,
    ) -> VortexResult<Option<impl Iterator<Item = VortexResult<ZoneStats>>>> {
        let parquet_schema = metadata.file_metadata().schema_descr();
        if leaf_idx >= parquet_schema.num_columns() {
            return Ok(None);
        }
        let col_descr = parquet_schema.column(leaf_idx);
        if col_descr.max_rep_level() > 0 {
            return Ok(None);
        }

        let order_sound = Self::bounds_sound(metadata, leaf_idx, &col_descr, signed_decimal_bytes);
        let is_float = Self::is_float_column(col_descr.as_ref());

        let converter =
            StatisticsConverter::from_column_index(leaf_idx, arrow_field, parquet_schema)
                .map_err(|e| vortex_err!("{e}"))?
                .with_missing_null_counts_as_zero(false)
                .with_column_orders(metadata.file_metadata().column_orders().map(Vec::as_slice));

        let null_counts = converter
            .row_group_null_counts(rgs.clone())
            .map_err(|e| vortex_err!("{e}"))?;
        let nan_counts = is_float
            .then(|| {
                converter
                    .row_group_nan_counts(rgs.clone())
                    .map_err(|e| vortex_err!("{e}"))
            })
            .transpose()?;

        let need_bounds = order_sound
            && rgs.clone().any(|rg| {
                rg.column(leaf_idx)
                    .statistics()
                    .is_some_and(|s| !s.is_min_max_deprecated())
            });
        let bounds = if need_bounds {
            let mins_arrow = converter
                .row_group_mins(rgs.clone())
                .map_err(|e| vortex_err!("{e}"))?;
            let maxes_arrow = converter
                .row_group_maxes(rgs.clone())
                .map_err(|e| vortex_err!("{e}"))?;
            let min_exact = converter
                .row_group_is_min_value_exact(rgs.clone())
                .map_err(|e| vortex_err!("{e}"))?;
            let max_exact = converter
                .row_group_is_max_value_exact(rgs.clone())
                .map_err(|e| vortex_err!("{e}"))?;
            Some((mins_arrow, maxes_arrow, min_exact, max_exact))
        } else {
            None
        };

        // A singleton probe with absent or deprecated bounds should need
        // neither a Vortex import nor an execution context.
        let mut imported = None;
        Ok(Some(rgs.enumerate().map(move |(idx, rg)| {
            let stats = rg.column(leaf_idx).statistics();
            let null_count = array_u64_opt(&null_counts, idx);
            let nan_count = match &nan_counts {
                Some(arr) => array_u64_opt(arr, idx),
                None => Some(0),
            };
            let Some((mins_arrow, maxes_arrow, min_exact, max_exact)) = &bounds else {
                return Ok(ZoneStats {
                    min: None,
                    max: None,
                    null_count,
                    nan_count,
                    is_exact: false,
                });
            };
            if stats.is_some_and(|s| s.is_min_max_deprecated())
                || mins_arrow.is_null(idx)
                || maxes_arrow.is_null(idx)
            {
                return Ok(ZoneStats {
                    min: None,
                    max: None,
                    null_count,
                    nan_count,
                    is_exact: false,
                });
            }

            let (mins, maxes, ctx) = match &mut imported {
                Some(arrays) => arrays,
                None => imported.insert((
                    Self::import_stat_bounds_array(Arc::clone(mins_arrow), arrow_field, session)?,
                    Self::import_stat_bounds_array(Arc::clone(maxes_arrow), arrow_field, session)?,
                    session.create_execution_ctx(),
                )),
            };
            let min = mins.execute_scalar(idx, ctx)?;
            let max = maxes.execute_scalar(idx, ctx)?;
            let (min, max) = if ZoneStats::is_nan_scalar(&min) || ZoneStats::is_nan_scalar(&max) {
                (None, None)
            } else {
                (Some(min), Some(max))
            };
            Ok(ZoneStats::from_raw_bounds(
                min,
                max,
                null_count,
                nan_count,
                bool_opt(min_exact, idx) && bool_opt(max_exact, idx),
                mins.dtype(),
            ))
        })))
    }

    /// Extracts hardened page-level `(page_ranges, Vec<ZoneStats>)` for `(row_group_idx, field)`
    /// when both `ColumnIndex` and a non-empty `OffsetIndex` are present.
    pub fn extract_page_stats(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        row_group_idx: usize,
        field: FieldOrdinal,
        session: &VortexSession,
    ) -> VortexResult<Option<PageZoneStats>> {
        let Some((leaf, arrow_field)) = Self::single_leaf(schema_map, field) else {
            return Ok(None);
        };
        Self::extract_page_stats_for_leaf_with_index(
            metadata,
            schema_map.signed_decimal_bytes,
            metadata.page_index(),
            row_group_idx,
            leaf,
            arrow_field.as_ref(),
            session,
        )
    }

    /// Extracts hardened page-level `(page_ranges, Vec<ZoneStats>)` for a physical Parquet `leaf_idx`.
    pub fn extract_page_stats_for_leaf(
        metadata: &ParquetMetaData,
        row_group_idx: usize,
        leaf_idx: usize,
        arrow_field: &Field,
        session: &VortexSession,
    ) -> VortexResult<Option<PageZoneStats>> {
        Self::extract_page_stats_for_leaf_with_index(
            metadata,
            ParquetSchemaMap::writer_compares_signed_bytes(metadata),
            metadata.page_index(),
            row_group_idx,
            leaf_idx,
            arrow_field,
            session,
        )
    }

    /// Extracts hardened page-level `(page_ranges, Vec<ZoneStats>)` using an explicit
    /// `PageIndexProvider` (avoiding `ParquetMetaData::clone` per RowGroup).
    pub(crate) fn extract_page_stats_for_leaf_with_index(
        metadata: &ParquetMetaData,
        signed_decimal_bytes: bool,
        page_index: Option<&Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
        row_group_idx: usize,
        leaf_idx: usize,
        arrow_field: &Field,
        session: &VortexSession,
    ) -> VortexResult<Option<PageZoneStats>> {
        let Some(page_index) = page_index else {
            return Ok(None);
        };
        let parquet_schema = metadata.file_metadata().schema_descr();
        if leaf_idx >= parquet_schema.num_columns() {
            return Ok(None);
        }
        let col_descr = parquet_schema.column(leaf_idx);
        if col_descr.max_rep_level() > 0 {
            return Ok(None);
        }

        let Some(col_idx_meta) = page_index.column_index(row_group_idx, leaf_idx) else {
            return Ok(None);
        };
        let Some(off_idx_meta) = page_index.offset_index(row_group_idx, leaf_idx) else {
            return Ok(None);
        };

        let rg_rows = u64::try_from(metadata.row_group(row_group_idx).num_rows()).unwrap_or(0);
        let Some(page_ranges) = Self::compute_page_row_ranges(off_idx_meta, rg_rows) else {
            return Ok(None);
        };
        let num_pages = usize::try_from(col_idx_meta.num_pages()).unwrap_or(0);
        if num_pages == 0 || num_pages != page_ranges.len() {
            return Ok(None);
        }

        let order_sound = Self::bounds_sound(metadata, leaf_idx, &col_descr, signed_decimal_bytes);
        let is_float = Self::is_float_column(col_descr.as_ref());
        let page_type_untruncated = Self::is_page_type_untruncated(col_descr.as_ref());

        let converter =
            StatisticsConverter::from_column_index(leaf_idx, arrow_field, parquet_schema)
                .map_err(|e| vortex_err!("{e}"))?
                .with_missing_null_counts_as_zero(false)
                .with_column_orders(metadata.file_metadata().column_orders().map(Vec::as_slice));

        let rg_slice = [row_group_idx];
        let null_counts = converter
            .data_page_null_counts(page_index.as_ref(), rg_slice.iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let nan_counts = is_float
            .then(|| {
                converter
                    .data_page_nan_counts(page_index.as_ref(), rg_slice.iter())
                    .map_err(|e| vortex_err!("{e}"))
            })
            .transpose()?;

        let bounds = if order_sound {
            let mins_arrow = converter
                .data_page_mins(page_index.as_ref(), rg_slice.iter())
                .map_err(|e| vortex_err!("{e}"))?;
            let maxes_arrow = converter
                .data_page_maxes(page_index.as_ref(), rg_slice.iter())
                .map_err(|e| vortex_err!("{e}"))?;
            if mins_arrow.len() != num_pages || maxes_arrow.len() != num_pages {
                return Ok(None);
            }
            let mins_vx =
                Self::import_stat_bounds_array(Arc::clone(&mins_arrow), arrow_field, session)?;
            let maxes_vx =
                Self::import_stat_bounds_array(Arc::clone(&maxes_arrow), arrow_field, session)?;
            Some((
                mins_arrow,
                maxes_arrow,
                mins_vx,
                maxes_vx,
                session.create_execution_ctx(),
            ))
        } else {
            None
        };
        let mut bounds = bounds;

        let mut stats = Vec::with_capacity(num_pages);
        for p in 0..num_pages {
            let is_all_null_page = col_idx_meta.is_null_page(p);
            let page_len = page_ranges[p].end.saturating_sub(page_ranges[p].start);
            let null_count = if is_all_null_page {
                Some(page_len)
            } else {
                array_u64_opt(&null_counts, p)
            };
            let nan_count = match &nan_counts {
                Some(arr) => array_u64_opt(arr, p),
                None => Some(0),
            };

            let stats_entry = if let Some((mins_arrow, maxes_arrow, mins_vx, maxes_vx, exec_ctx)) =
                &mut bounds
                && !is_all_null_page
                && !mins_arrow.is_null(p)
                && !maxes_arrow.is_null(p)
            {
                let raw_min = mins_vx.execute_scalar(p, exec_ctx)?;
                let raw_max = maxes_vx.execute_scalar(p, exec_ctx)?;
                let (rmin, rmax) =
                    if ZoneStats::is_nan_scalar(&raw_min) || ZoneStats::is_nan_scalar(&raw_max) {
                        (None, None)
                    } else {
                        (Some(raw_min), Some(raw_max))
                    };
                ZoneStats::from_raw_bounds(
                    rmin,
                    rmax,
                    null_count,
                    nan_count,
                    page_type_untruncated,
                    mins_vx.dtype(),
                )
            } else {
                ZoneStats {
                    min: None,
                    max: None,
                    null_count,
                    nan_count,
                    is_exact: false,
                }
            };

            stats.push(stats_entry);
        }

        Ok(Some((page_ranges, stats)))
    }

    /// Normalizes a columnar float min/max bound array for IEEE-754 proofs:
    /// widens `+0.0 -> -0.0` (for `Min`) or `-0.0 -> +0.0` (for `Max`), and masks any `NaN`
    /// element (in either `arr` or `peer_nan_mask`) to null.
    pub(crate) fn normalize_float_bound_column(
        arr: ArrayRef,
        is_max: bool,
        invalid_pages: &[bool],
        ctx: &mut vortex_array::ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let canon = arr.execute::<Canonical>(ctx)?;
        let Canonical::Primitive(prim) = canon else {
            return Ok(canon.into_array());
        };
        let len = prim.len();
        let mut valid_bits = BitBufferMut::new_unset(len);
        match prim.ptype() {
            PType::F32 => {
                let src = prim.as_slice::<f32>();
                let mut out = BufferMut::<f32>::with_capacity(len);
                let src_valid = prim.as_ref().validity()?.execute_mask(prim.len(), ctx)?;
                for (i, &v) in src.iter().enumerate() {
                    if invalid_pages[i] || !src_valid.value(i) || v.is_nan() {
                        out.push(0.0);
                    } else {
                        let widened = if v == 0.0 {
                            if is_max { 0.0_f32 } else { -0.0_f32 }
                        } else {
                            v
                        };
                        out.push(widened);
                        valid_bits.set(i);
                    }
                }
                Ok(
                    PrimitiveArray::new(out.freeze(), Validity::from(valid_bits.freeze()))
                        .into_array(),
                )
            }
            PType::F64 => {
                let src = prim.as_slice::<f64>();
                let mut out = BufferMut::<f64>::with_capacity(len);
                let src_valid = prim.as_ref().validity()?.execute_mask(prim.len(), ctx)?;
                for (i, &v) in src.iter().enumerate() {
                    if invalid_pages[i] || !src_valid.value(i) || v.is_nan() {
                        out.push(0.0);
                    } else {
                        let widened = if v == 0.0 {
                            if is_max { 0.0_f64 } else { -0.0_f64 }
                        } else {
                            v
                        };
                        out.push(widened);
                        valid_bits.set(i);
                    }
                }
                Ok(
                    PrimitiveArray::new(out.freeze(), Validity::from(valid_bits.freeze()))
                        .into_array(),
                )
            }
            _ => Ok(prim.into_array()),
        }
    }
}

fn array_u64_opt(arr: &UInt64Array, idx: usize) -> Option<u64> {
    (idx < arr.len() && !arr.is_null(idx)).then(|| arr.value(idx))
}

fn bool_opt(arr: &BooleanArray, idx: usize) -> bool {
    idx < arr.len() && !arr.is_null(idx) && arr.value(idx)
}
