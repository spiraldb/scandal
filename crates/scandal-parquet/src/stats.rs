//! Hardened Parquet row-group & page-index statistics and `ZoneSource` (`R6`, `R15`, `survey_3`).
//!
//! Eliminates all four `parquet-rs` `StatisticsConverter` soundness/panic traps:
//! 1. Calls `.with_missing_null_counts_as_zero(false)` so omitted `null_count` stays `None`.
//! 2. Calls `.with_column_orders(file_metadata.column_orders())` for `INT96` timestamp safety.
//! 3. Explicitly suppresses `Statistics::is_min_max_deprecated()`, `ColumnOrder::UNDEFINED` /
//!    `UNKNOWN` on byte-array / fixed-len / unsigned / `INT96` columns, rejects `NaN` min/max
//!    bounds, marks page-level variable/byte bounds `is_exact = false` (truncation safety), and
//!    widens float signed zeros (`min == +0.0 -> -0.0`, `max == -0.0 -> +0.0`) to unlock 100% sound
//!    IEEE-754 `CompareMode::Float` pruning without `NanCount` (`R6`).
//! 4. Computes page row spans directly with an empty `page_locations` guard, avoiding
//!    `StatisticsConverter::data_page_row_counts`'s `page_locations.last().unwrap()` panic!

use std::ops::Range;
use std::sync::Arc;

use arrow_array::{Array, ArrayRef as ArrowArrayRef, BooleanArray, UInt64Array};
use arrow_schema::{DataType, Field};
use futures::future::BoxFuture;
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::basic::{ColumnOrder, ConvertedType, LogicalType, Type as PhysicalType};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::schema::types::ColumnDescriptor;
use rustc_hash::FxHashMap;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use scandal::compile::{CompiledConjunct, ZoneStats};
use scandal::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
use scandal::plan::{
    AggOp, AggSpec, FieldId, IoCx, RowSet, StatExpr, Summary, ZoneBounds, ZoneMask, ZoneSource,
};

use super::bloom::ParquetBloomStore;
use super::metadata::ParquetSchemaMap;

/// Hardened statistics extractor wrapping `parquet::arrow::arrow_reader::statistics::StatisticsConverter`.
pub struct ParquetStatsExtractor;

impl ParquetStatsExtractor {
    /// Returns `true` iff `column_order` defines a valid min/max total/type ordering for `col_descr`.
    #[must_use]
    pub fn is_column_order_sound(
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

    fn import_stat_bounds_array(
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
        let locs = offset_index.page_locations();
        if locs.is_empty() || rg_num_rows == 0 {
            return None;
        }
        let mut ranges = Vec::with_capacity(locs.len());
        let first_start = u64::try_from(locs[0].first_row_index).ok()?;
        if first_start != 0 {
            return None;
        }
        for pair in locs.windows(2) {
            let s = u64::try_from(pair[0].first_row_index).ok()?;
            let e = u64::try_from(pair[1].first_row_index).ok()?;
            if e < s || e > rg_num_rows {
                return None;
            }
            ranges.push(s..e);
        }
        let last_start = u64::try_from(locs[locs.len() - 1].first_row_index).ok()?;
        if last_start > rg_num_rows {
            return None;
        }
        ranges.push(last_start..rg_num_rows);
        Some(Arc::from(ranges))
    }

    /// Extracts hardened `ZoneStats` across all row groups for a single-leaf top-level `field`.
    pub fn extract_row_group_stats(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        field: FieldId,
        session: &VortexSession,
    ) -> VortexResult<Option<Vec<ZoneStats>>> {
        let num_rgs = metadata.num_row_groups();
        if num_rgs == 0 {
            return Ok(Some(Vec::new()));
        }
        let Some(leaf_range) = schema_map.leaf_range(field) else {
            return Ok(None);
        };
        if leaf_range.len() != 1 {
            return Ok(None);
        }
        let leaf_idx = leaf_range.start;
        let parquet_schema = metadata.file_metadata().schema_descr();
        let col_descr = parquet_schema.column(leaf_idx);
        if col_descr.max_rep_level() > 0 {
            return Ok(None);
        }
        let Some(arrow_field) = schema_map.arrow_schema().fields().get(field.0) else {
            return Ok(None);
        };

        let converter =
            StatisticsConverter::from_column_index(leaf_idx, arrow_field.as_ref(), parquet_schema)
                .map_err(|e| vortex_err!("{e}"))?
                .with_missing_null_counts_as_zero(false)
                .with_column_orders(metadata.file_metadata().column_orders().map(Vec::as_slice));

        let rgs = metadata.row_groups();
        let mins_arrow = converter
            .row_group_mins(rgs.iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let maxes_arrow = converter
            .row_group_maxes(rgs.iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let min_exact = converter
            .row_group_is_min_value_exact(rgs.iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let max_exact = converter
            .row_group_is_max_value_exact(rgs.iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let null_counts = converter
            .row_group_null_counts(rgs.iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let nan_counts = converter
            .row_group_nan_counts(rgs.iter())
            .map_err(|e| vortex_err!("{e}"))?;

        let order_sound = Self::is_column_order_sound(
            col_descr.as_ref(),
            Some(metadata.file_metadata().column_order(leaf_idx)),
        );

        let mins_vx = Self::import_stat_bounds_array(mins_arrow.clone(), arrow_field, session)?;
        let maxes_vx = Self::import_stat_bounds_array(maxes_arrow.clone(), arrow_field, session)?;
        let mut exec_ctx = session.create_execution_ctx();

        let mut out = Vec::with_capacity(num_rgs);
        for (rg_idx, rg) in rgs.iter().enumerate() {
            let raw_stats = rg.column(leaf_idx).statistics();
            let deprecated = raw_stats.is_some_and(|s| s.is_min_max_deprecated());
            let bounds_allowed = order_sound && !deprecated;

            let null_count = array_u64_opt(&null_counts, rg_idx);
            let nan_count = Self::effective_nan_count(col_descr.as_ref(), &nan_counts, rg_idx);

            let (min, max, is_exact) =
                if bounds_allowed && !mins_arrow.is_null(rg_idx) && !maxes_arrow.is_null(rg_idx) {
                    let raw_min = mins_vx.execute_scalar(rg_idx, &mut exec_ctx)?;
                    let raw_max = maxes_vx.execute_scalar(rg_idx, &mut exec_ctx)?;
                    Self::sanitize_min_max(
                        raw_min,
                        raw_max,
                        bool_opt(&min_exact, rg_idx) && bool_opt(&max_exact, rg_idx),
                    )
                } else {
                    (None, None, false)
                };

            out.push(ZoneStats {
                min,
                max,
                null_count,
                nan_count,
                is_exact,
            });
        }

        Ok(Some(out))
    }

    /// Extracts hardened page-level `(page_ranges, Vec<ZoneStats>)` for `(row_group_idx, field)`
    /// when both `ColumnIndex` and a non-empty `OffsetIndex` are present.
    pub fn extract_page_stats(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        row_group_idx: usize,
        field: FieldId,
        session: &VortexSession,
    ) -> VortexResult<Option<(Arc<[Range<u64>]>, Vec<ZoneStats>)>> {
        let Some(leaf_range) = schema_map.leaf_range(field) else {
            return Ok(None);
        };
        if leaf_range.len() != 1 {
            return Ok(None);
        }
        let Some(arrow_field) = schema_map.arrow_schema().fields().get(field.0) else {
            return Ok(None);
        };
        Self::extract_page_stats_for_leaf(
            metadata,
            row_group_idx,
            leaf_range.start,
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
    ) -> VortexResult<Option<(Arc<[Range<u64>]>, Vec<ZoneStats>)>> {
        let Some(page_index) = metadata.page_index() else {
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

        let converter =
            StatisticsConverter::from_column_index(leaf_idx, arrow_field, parquet_schema)
                .map_err(|e| vortex_err!("{e}"))?
                .with_missing_null_counts_as_zero(false)
                .with_column_orders(metadata.file_metadata().column_orders().map(Vec::as_slice));

        let rg_slice = [row_group_idx];
        let mins_arrow = converter
            .data_page_mins(page_index.as_ref(), rg_slice.iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let maxes_arrow = converter
            .data_page_maxes(page_index.as_ref(), rg_slice.iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let null_counts = converter
            .data_page_null_counts(page_index.as_ref(), rg_slice.iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let nan_counts = converter
            .data_page_nan_counts(page_index.as_ref(), rg_slice.iter())
            .map_err(|e| vortex_err!("{e}"))?;

        if mins_arrow.len() != num_pages || maxes_arrow.len() != num_pages {
            return Ok(None);
        }

        let order_sound = Self::is_column_order_sound(
            col_descr.as_ref(),
            Some(metadata.file_metadata().column_order(leaf_idx)),
        );
        // Parquet `ColumnIndex` does not carry per-page `is_min_value_exact` / `is_max_value_exact`
        // flags and writers truncate `BYTE_ARRAY` / `FIXED_LEN_BYTE_ARRAY` bounds (e.g. 64 bytes).
        // Fixed-width primitives (`BOOLEAN`, `INT32`, `INT64`, `FLOAT`, `DOUBLE`) are never truncated.
        let page_type_untruncated = matches!(
            col_descr.physical_type(),
            PhysicalType::BOOLEAN
                | PhysicalType::INT32
                | PhysicalType::INT64
                | PhysicalType::FLOAT
                | PhysicalType::DOUBLE
        ) && col_descr.logical_type_ref()
            != Some(&LogicalType::Float16);

        let mins_vx = Self::import_stat_bounds_array(mins_arrow.clone(), arrow_field, session)?;
        let maxes_vx = Self::import_stat_bounds_array(maxes_arrow.clone(), arrow_field, session)?;
        let mut exec_ctx = session.create_execution_ctx();

        let mut stats = Vec::with_capacity(num_pages);
        for p in 0..num_pages {
            let is_all_null_page = col_idx_meta.is_null_page(p);
            let page_len = page_ranges[p].end.saturating_sub(page_ranges[p].start);
            let null_count = if is_all_null_page {
                Some(page_len)
            } else {
                array_u64_opt(&null_counts, p)
            };
            let nan_count = Self::effective_nan_count(col_descr.as_ref(), &nan_counts, p);

            let (min, max, is_exact) = if order_sound
                && !is_all_null_page
                && !mins_arrow.is_null(p)
                && !maxes_arrow.is_null(p)
            {
                let raw_min = mins_vx.execute_scalar(p, &mut exec_ctx)?;
                let raw_max = maxes_vx.execute_scalar(p, &mut exec_ctx)?;
                Self::sanitize_min_max(raw_min, raw_max, page_type_untruncated)
            } else {
                (None, None, false)
            };

            stats.push(ZoneStats {
                min,
                max,
                null_count,
                nan_count,
                is_exact,
            });
        }

        Ok(Some((page_ranges, stats)))
    }

    /// Prunes RowGroups in Phase 1 before any PageIndex or Bloom filter I/O is issued!
    pub fn prune_row_groups(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        conjuncts: &[CompiledConjunct],
        session: &VortexSession,
    ) -> VortexResult<Vec<usize>> {
        let num_rgs = metadata.num_row_groups();
        if num_rgs == 0 {
            return Ok(Vec::new());
        }
        if conjuncts.is_empty() {
            return Ok((0..num_rgs).collect());
        }

        // Extract row-group stats ONLY for columns referenced in `conjuncts` (`O(K_filter)`).
        let mut col_stats: FxHashMap<FieldId, Vec<ZoneStats>> = FxHashMap::default();
        for c in conjuncts {
            let cols: Vec<FieldId> = match c.filter_cols.indices() {
                Some(ids) => ids.to_vec(),
                None => (0..schema_map.num_roots()).map(FieldId).collect(),
            };
            for col in cols {
                if !col_stats.contains_key(&col)
                    && let Some(st) =
                        Self::extract_row_group_stats(metadata, schema_map, col, session)?
                {
                    col_stats.insert(col, st);
                }
            }
        }

        let mut surviving = Vec::with_capacity(num_rgs);
        for rg_idx in 0..num_rgs {
            if metadata.row_group(rg_idx).num_rows() <= 0 {
                continue;
            }
            let falsified = conjuncts.iter().any(|c| {
                c.falsify
                    .eval(&|col| col_stats.get(&col).and_then(|v| v.get(rg_idx)))
            });
            if !falsified {
                surviving.push(rg_idx);
            }
        }
        Ok(surviving)
    }

    /// Extracts sorted `(plan_row_range, ZoneKeySpan<K>)` intervals for `SemiJoin` across all
    /// RowGroups in `metadata`, preferring page-level `ColumnIndex` + `OffsetIndex` bounds and
    /// falling back to RowGroup `Statistics` when `PageIndex` is absent.
    ///
    /// Preserves all `R6` invariants (`ColumnOrder` soundness, `!is_min_max_deprecated()`,
    /// `NaN` rejection, float `±0.0` widening, `NullOnly` detection, and `Direction::Descending`
    /// bound ordering). Returns an empty `Vec` if any non-empty RowGroup lacks sound bounds so
    /// `SemiJoin` conservatively probes without skipping.
    pub fn extract_semi_join_spans<K: ProbeKey>(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        key_col: FieldId,
        order: SortOrder,
        session: &VortexSession,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        Self::extract_semi_join_spans_for_row_groups(
            metadata, schema_map, key_col, None, order, session,
        )
    }

    /// Extracts sorted `(plan_row_range, ZoneKeySpan<K>)` intervals across `surviving_row_groups`
    /// (or `0..num_row_groups()` when `None`), mapping row offsets into dense `0..plan_rows` space.
    pub fn extract_semi_join_spans_for_row_groups<K: ProbeKey>(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        key_col: FieldId,
        surviving_row_groups: Option<&[usize]>,
        order: SortOrder,
        session: &VortexSession,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        let num_rgs = metadata.num_row_groups();
        if num_rgs == 0 {
            return Ok(Vec::new());
        }
        let Some(rg_stats) = Self::extract_row_group_stats(metadata, schema_map, key_col, session)?
        else {
            return Ok(Vec::new());
        };

        let default_rgs: Vec<usize>;
        let rg_indices: &[usize] = match surviving_row_groups {
            Some(s) => s,
            None => {
                default_rgs = (0..num_rgs).collect();
                &default_rgs
            }
        };

        let mut spans: Vec<(Range<u64>, ZoneKeySpan<K>)> = Vec::new();
        let mut plan_row_base = 0u64;

        for &rg_idx in rg_indices {
            if rg_idx >= num_rgs {
                continue;
            }
            let rg_rows = u64::try_from(metadata.row_group(rg_idx).num_rows()).unwrap_or(0);
            if rg_rows == 0 {
                continue;
            }
            let rg_fallback = rg_stats
                .get(rg_idx)
                .and_then(|st| Self::zone_stats_to_key_span(st, rg_rows, order));

            if let Some((page_ranges, page_stats)) =
                Self::extract_page_stats(metadata, schema_map, rg_idx, key_col, session)?
            {
                for (local_r, p_st) in page_ranges.iter().zip(page_stats.iter()) {
                    let p_len = local_r.end.saturating_sub(local_r.start);
                    if p_len == 0 {
                        continue;
                    }
                    let Some(span) = Self::zone_stats_to_key_span(p_st, p_len, order)
                        .or_else(|| rg_fallback.clone())
                    else {
                        return Ok(Vec::new());
                    };
                    let abs_start = plan_row_base.saturating_add(local_r.start);
                    let abs_end = plan_row_base.saturating_add(local_r.end);
                    spans.push((abs_start..abs_end, span));
                }
            } else {
                let Some(span) = rg_fallback else {
                    return Ok(Vec::new());
                };
                spans.push((plan_row_base..plan_row_base.saturating_add(rg_rows), span));
            }

            plan_row_base = plan_row_base.saturating_add(rg_rows);
        }

        Ok(spans)
    }

    fn zone_stats_to_key_span<K: ProbeKey>(
        st: &ZoneStats,
        zone_rows: u64,
        order: SortOrder,
    ) -> Option<ZoneKeySpan<K>> {
        if zone_rows > 0 && st.null_count == Some(zone_rows) {
            return Some(ZoneKeySpan::NullOnly);
        }
        let (min_s, max_s) = (st.min.as_ref()?, st.max.as_ref()?);
        let (mut min_k, mut max_k) = (K::from_scalar(min_s)?, K::from_scalar(max_s)?);
        if min_k.cmp_order(&max_k, order).is_gt() {
            std::mem::swap(&mut min_k, &mut max_k);
        }
        let has_nulls = st.null_count != Some(0);
        Some(ZoneKeySpan::Bounded {
            min: min_k,
            max: max_k,
            has_nulls,
        })
    }

    fn effective_nan_count(
        col_descr: &ColumnDescriptor,
        nan_counts: &UInt64Array,
        idx: usize,
    ) -> Option<u64> {
        let is_float = matches!(
            col_descr.physical_type(),
            PhysicalType::FLOAT | PhysicalType::DOUBLE
        ) || col_descr.logical_type_ref() == Some(&LogicalType::Float16);
        if is_float {
            array_u64_opt(nan_counts, idx)
        } else {
            // Non-floating-point columns unconditionally have 0 NaNs (required for 4-part `ExactConstant`).
            Some(0)
        }
    }

    fn sanitize_min_max(
        raw_min: Scalar,
        raw_max: Scalar,
        exact_candidate: bool,
    ) -> (Option<Scalar>, Option<Scalar>, bool) {
        if raw_min.is_null()
            || raw_max.is_null()
            || is_nan_scalar(&raw_min)
            || is_nan_scalar(&raw_max)
        {
            return (None, None, false);
        }
        let widened_min = ZoneStats::widen_min_zero(&raw_min);
        let widened_max = ZoneStats::widen_max_zero(&raw_max);
        // If widening `-0.0` / `+0.0` changed either bound, the zone is NOT a single bit-identical
        // float constant unless `widened_min == widened_max` (which is never true for `-0.0` vs `+0.0`).
        let is_exact = exact_candidate && widened_min == raw_min && widened_max == raw_max
            || (exact_candidate && !is_float_scalar(&raw_min));
        (Some(widened_min), Some(widened_max), is_exact)
    }
}

fn array_u64_opt(arr: &UInt64Array, idx: usize) -> Option<u64> {
    (idx < arr.len() && !arr.is_null(idx)).then(|| arr.value(idx))
}

fn bool_opt(arr: &BooleanArray, idx: usize) -> bool {
    idx < arr.len() && !arr.is_null(idx) && arr.value(idx)
}

fn is_nan_scalar(s: &Scalar) -> bool {
    let Some(prim) = s.as_primitive_opt() else {
        return false;
    };
    match prim.pvalue() {
        Some(PValue::F16(v)) => v.is_nan(),
        Some(PValue::F32(v)) => v.is_nan(),
        Some(PValue::F64(v)) => v.is_nan(),
        _ => false,
    }
}

fn is_float_scalar(s: &Scalar) -> bool {
    let Some(prim) = s.as_primitive_opt() else {
        return false;
    };
    matches!(
        prim.pvalue(),
        Some(PValue::F16(_) | PValue::F32(_) | PValue::F64(_))
    )
}

#[derive(Clone, Debug)]
enum ColumnZoneData {
    Pages {
        ranges: Arc<[Range<u64>]>,
        stats: Arc<[ZoneStats]>,
    },
    RowGroup(ZoneStats),
    Unavailable,
}

/// Per-RowGroup `ZoneSource` combining ragged Parquet `ColumnIndex` page stats, RowGroup fallback
/// stats, and Split-Block Bloom Filters (`ParquetBloomStore`).
pub struct ParquetZoneSource {
    row_group_idx: usize,
    rg_rows: u64,
    metadata: Arc<ParquetMetaData>,
    schema_map: ParquetSchemaMap,
    session: VortexSession,
    bloom_store: Arc<ParquetBloomStore>,
    bounds: ZoneBounds,
    orig_subranges: Option<Arc<[Range<u64>]>>,
    col_cache: RwLock<FxHashMap<FieldId, ColumnZoneData>>,
    leaf_cache: RwLock<FxHashMap<usize, ColumnZoneData>>,
}

impl std::fmt::Debug for ParquetZoneSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetZoneSource")
            .field("row_group_idx", &self.row_group_idx)
            .field("rg_rows", &self.rg_rows)
            .field("num_zones", &self.bounds.len())
            .finish_non_exhaustive()
    }
}

impl ParquetZoneSource {
    /// Constructs a `ParquetZoneSource` for `row_group_idx`, computing the elementary ragged zone
    /// cut-points across any already-loaded `OffsetIndex` columns in this row group.
    #[must_use]
    pub fn new(
        row_group_idx: usize,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
    ) -> Self {
        let rg_rows = u64::try_from(metadata.row_group(row_group_idx).num_rows()).unwrap_or(0);
        let bounds = Self::compute_elementary_bounds(&metadata, row_group_idx, rg_rows);
        Self {
            row_group_idx,
            rg_rows,
            metadata,
            schema_map,
            session,
            bloom_store,
            bounds,
            orig_subranges: None,
            col_cache: RwLock::new(FxHashMap::default()),
            leaf_cache: RwLock::new(FxHashMap::default()),
        }
    }

    /// Constructs a `ParquetZoneSource` over statically-pruned `windows` (`0..rg_rows` RowGroup
    /// coordinates), exposing **compacted** `0..rg_live_rows` `ZoneBounds` matching `data_plan`
    /// while retaining original RowGroup subranges so `ColumnIndex` page stats resolve accurately.
    #[must_use]
    pub fn new_for_windows(
        row_group_idx: usize,
        windows: &[Range<u64>],
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
    ) -> Self {
        let rg_rows = u64::try_from(metadata.row_group(row_group_idx).num_rows()).unwrap_or(0);
        if windows.len() == 1 && windows[0] == (0..rg_rows) {
            return Self::new(row_group_idx, metadata, schema_map, session, bloom_store);
        }
        let raw_bounds = Self::compute_elementary_bounds(&metadata, row_group_idx, rg_rows);
        let mut compacted_ranges = Vec::new();
        let mut orig_ranges = Vec::new();
        let mut compacted_cursor = 0_u64;

        for win in windows {
            if win.start >= win.end {
                continue;
            }
            for z_idx in 0..raw_bounds.len() {
                let Some(raw_sub) = raw_bounds.range(z_idx) else {
                    continue;
                };
                if raw_sub.end <= win.start {
                    continue;
                }
                if raw_sub.start >= win.end {
                    break;
                }
                let ov_start = raw_sub.start.max(win.start);
                let ov_end = raw_sub.end.min(win.end);
                if ov_start < ov_end {
                    let seg_len = ov_end - ov_start;
                    compacted_ranges.push(compacted_cursor..(compacted_cursor + seg_len));
                    orig_ranges.push(ov_start..ov_end);
                    compacted_cursor = compacted_cursor.saturating_add(seg_len);
                }
            }
        }

        let bounds = if compacted_ranges.is_empty() {
            ZoneBounds::Fixed {
                zone_len: 0,
                row_count: 0,
            }
        } else {
            ZoneBounds::Ragged(Arc::from(compacted_ranges))
        };

        Self {
            row_group_idx,
            rg_rows,
            metadata,
            schema_map,
            session,
            bloom_store,
            bounds,
            orig_subranges: Some(Arc::from(orig_ranges)),
            col_cache: RwLock::new(FxHashMap::default()),
            leaf_cache: RwLock::new(FxHashMap::default()),
        }
    }

    fn orig_subrange(&self, z_idx: usize) -> Option<Range<u64>> {
        match &self.orig_subranges {
            Some(orig) => orig.get(z_idx).cloned(),
            None => self.bounds.range(z_idx),
        }
    }

    fn compute_elementary_bounds(
        metadata: &ParquetMetaData,
        row_group_idx: usize,
        rg_rows: u64,
    ) -> ZoneBounds {
        if rg_rows == 0 {
            return ZoneBounds::Fixed {
                zone_len: 0,
                row_count: 0,
            };
        }
        let Some(page_index) = metadata.page_index() else {
            return ZoneBounds::Fixed {
                zone_len: rg_rows,
                row_count: rg_rows,
            };
        };
        let num_cols = metadata.file_metadata().schema_descr().num_columns();
        let mut cuts = Vec::new();
        for leaf_idx in 0..num_cols {
            if page_index.column_index(row_group_idx, leaf_idx).is_none() {
                continue;
            }
            if let Some(off_idx) = page_index.offset_index(row_group_idx, leaf_idx)
                && let Some(ranges) =
                    ParquetStatsExtractor::compute_page_row_ranges(off_idx, rg_rows)
            {
                for r in ranges.iter() {
                    cuts.push(r.start);
                    cuts.push(r.end);
                }
            }
        }
        if cuts.is_empty() {
            return ZoneBounds::Fixed {
                zone_len: rg_rows,
                row_count: rg_rows,
            };
        }
        cuts.push(0);
        cuts.push(rg_rows);
        cuts.sort_unstable();
        cuts.dedup();
        let elementary: Vec<Range<u64>> = cuts
            .windows(2)
            .filter_map(|w| (w[0] < w[1]).then_some(w[0]..w[1]))
            .collect();
        if elementary.len() <= 1 {
            ZoneBounds::Fixed {
                zone_len: rg_rows,
                row_count: rg_rows,
            }
        } else {
            ZoneBounds::Ragged(Arc::from(elementary))
        }
    }

    fn get_or_extract_column(&self, col: FieldId) -> VortexResult<ColumnZoneData> {
        if let Some(cached) = self.col_cache.read().get(&col).cloned() {
            return Ok(cached);
        }

        let extracted = if let Some((ranges, stats)) = ParquetStatsExtractor::extract_page_stats(
            &self.metadata,
            &self.schema_map,
            self.row_group_idx,
            col,
            &self.session,
        )? {
            ColumnZoneData::Pages {
                ranges,
                stats: Arc::from(stats),
            }
        } else if let Some(rg_stats) = self.extract_single_rg_stat(col)? {
            ColumnZoneData::RowGroup(rg_stats)
        } else {
            ColumnZoneData::Unavailable
        };

        let mut guard = self.col_cache.write();
        let entry = guard.entry(col).or_insert_with(|| extracted.clone());
        Ok(entry.clone())
    }

    fn extract_single_rg_stat(&self, col: FieldId) -> VortexResult<Option<ZoneStats>> {
        let Some(leaf_range) = self.schema_map.leaf_range(col) else {
            return Ok(None);
        };
        if leaf_range.len() != 1 {
            return Ok(None);
        }
        let Some(arrow_field): Option<&Arc<Field>> =
            self.schema_map.arrow_schema().fields().get(col.0)
        else {
            return Ok(None);
        };
        self.extract_single_rg_stat_for_leaf(leaf_range.start, arrow_field.as_ref())
    }

    fn get_or_extract_leaf(
        &self,
        leaf_idx: usize,
        arrow_field: &Field,
    ) -> VortexResult<ColumnZoneData> {
        if let Some(cached) = self.leaf_cache.read().get(&leaf_idx).cloned() {
            return Ok(cached);
        }
        let extracted = if let Some((ranges, stats)) =
            ParquetStatsExtractor::extract_page_stats_for_leaf(
                &self.metadata,
                self.row_group_idx,
                leaf_idx,
                arrow_field,
                &self.session,
            )? {
            ColumnZoneData::Pages {
                ranges,
                stats: Arc::from(stats),
            }
        } else if let Some(rg_stats) =
            self.extract_single_rg_stat_for_leaf(leaf_idx, arrow_field)?
        {
            ColumnZoneData::RowGroup(rg_stats)
        } else {
            ColumnZoneData::Unavailable
        };
        let mut guard = self.leaf_cache.write();
        let entry = guard.entry(leaf_idx).or_insert_with(|| extracted.clone());
        Ok(entry.clone())
    }

    fn extract_single_rg_stat_for_leaf(
        &self,
        leaf_idx: usize,
        arrow_field: &Field,
    ) -> VortexResult<Option<ZoneStats>> {
        let parquet_schema = self.metadata.file_metadata().schema_descr();
        if leaf_idx >= parquet_schema.num_columns() {
            return Ok(None);
        }
        let col_descr = parquet_schema.column(leaf_idx);
        if col_descr.max_rep_level() > 0 {
            return Ok(None);
        }

        let converter =
            StatisticsConverter::from_column_index(leaf_idx, arrow_field, parquet_schema)
                .map_err(|e| vortex_err!("{e}"))?
                .with_missing_null_counts_as_zero(false)
                .with_column_orders(
                    self.metadata
                        .file_metadata()
                        .column_orders()
                        .map(Vec::as_slice),
                );

        let rg = self.metadata.row_group(self.row_group_idx);
        let rg_iter = std::iter::once(rg);
        let mins_arrow = converter
            .row_group_mins(rg_iter.clone())
            .map_err(|e| vortex_err!("{e}"))?;
        let maxes_arrow = converter
            .row_group_maxes(rg_iter.clone())
            .map_err(|e| vortex_err!("{e}"))?;
        let min_exact = converter
            .row_group_is_min_value_exact(rg_iter.clone())
            .map_err(|e| vortex_err!("{e}"))?;
        let max_exact = converter
            .row_group_is_max_value_exact(rg_iter.clone())
            .map_err(|e| vortex_err!("{e}"))?;
        let null_counts = converter
            .row_group_null_counts(rg_iter.clone())
            .map_err(|e| vortex_err!("{e}"))?;
        let nan_counts = converter
            .row_group_nan_counts(rg_iter)
            .map_err(|e| vortex_err!("{e}"))?;

        let order_sound = ParquetStatsExtractor::is_column_order_sound(
            col_descr.as_ref(),
            Some(self.metadata.file_metadata().column_order(leaf_idx)),
        );
        let deprecated = rg
            .column(leaf_idx)
            .statistics()
            .is_some_and(|s| s.is_min_max_deprecated());

        let null_count = array_u64_opt(&null_counts, 0);
        let nan_count =
            ParquetStatsExtractor::effective_nan_count(col_descr.as_ref(), &nan_counts, 0);

        let (min, max, is_exact) =
            if order_sound && !deprecated && !mins_arrow.is_null(0) && !maxes_arrow.is_null(0) {
                let mins_vx = self
                    .session
                    .arrow()
                    .from_arrow_array(Arc::clone(&mins_arrow), arrow_field)?;
                let maxes_vx = self
                    .session
                    .arrow()
                    .from_arrow_array(Arc::clone(&maxes_arrow), arrow_field)?;
                let mut exec_ctx = self.session.create_execution_ctx();
                let raw_min = mins_vx.execute_scalar(0, &mut exec_ctx)?;
                let raw_max = maxes_vx.execute_scalar(0, &mut exec_ctx)?;
                ParquetStatsExtractor::sanitize_min_max(
                    raw_min,
                    raw_max,
                    bool_opt(&min_exact, 0) && bool_opt(&max_exact, 0),
                )
            } else {
                (None, None, false)
            };

        Ok(Some(ZoneStats {
            min,
            max,
            null_count,
            nan_count,
            is_exact,
        }))
    }

    /// Resolves hardened `ZoneStats` for `col` on a sub-range `sub` (`sub` lies inside a single
    /// page of every indexed column by construction of `compute_elementary_bounds`).
    fn stats_for_subrange(
        data: &ColumnZoneData,
        sub: &Range<u64>,
        rg_rows: u64,
    ) -> Option<ZoneStats> {
        let sub_len = sub.end.saturating_sub(sub.start);
        match data {
            ColumnZoneData::Unavailable => None,
            ColumnZoneData::RowGroup(st) => Some(Self::project_to_subrange(st, sub_len, rg_rows)),
            ColumnZoneData::Pages { ranges, stats } => {
                // Binary search for the unique page containing `sub.start`.
                let idx = ranges.partition_point(|r| r.end <= sub.start);
                let page_range = ranges.get(idx)?;
                if sub.start < page_range.start || sub.end > page_range.end {
                    return None;
                }
                let page_len = page_range.end.saturating_sub(page_range.start);
                Some(Self::project_to_subrange(&stats[idx], sub_len, page_len))
            }
        }
    }

    fn project_to_subrange(parent: &ZoneStats, sub_len: u64, parent_len: u64) -> ZoneStats {
        if sub_len == parent_len {
            return parent.clone();
        }
        // Strict subset of `parent`:
        // - `min`/`max` remain valid outer bounds for `falsify`!
        // - `null_count == Some(0)` or `Some(parent_len)` (all-null) projects soundly;
        //   mixed `0 < null_count < parent_len` becomes `None` on strict sub-intervals.
        // - `nan_count == Some(0)` projects soundly (`0` NaNs in parent => `0` NaNs in subset),
        //   preserving 4-part `ExactConstant` (`min == max && null_count == 0 && nan_count == 0`)!
        let null_count = match parent.null_count {
            Some(0) => Some(0),
            Some(n) if n == parent_len => Some(sub_len),
            _ => None,
        };
        let nan_count = match parent.nan_count {
            Some(0) => Some(0),
            _ => None,
        };
        ZoneStats {
            min: parent.min.clone(),
            max: parent.max.clone(),
            null_count,
            nan_count,
            // Only a verified 4-part `ExactConstant` remains exact on a strict sub-interval!
            is_exact: parent.is_exact_constant(),
        }
    }

    /// Synchronously prunes elementary page-refined zones against `conjuncts` using `ColumnIndex`
    /// + RowGroup stats (zero I/O!), returning the `RowSet` of surviving rows in `0..rg_rows`.
    pub fn prune_pages_sync(&self, conjuncts: &[CompiledConjunct]) -> VortexResult<RowSet> {
        if self.rg_rows == 0 {
            return Ok(RowSet::empty());
        }
        let mut live = RowSet::from_range(0..self.rg_rows);
        if conjuncts.is_empty() {
            return Ok(live);
        }

        for conjunct in conjuncts {
            let cols: Vec<FieldId> = match conjunct.filter_cols.indices() {
                Some(ids) => ids.to_vec(),
                None => (0..self.schema_map.num_roots()).map(FieldId).collect(),
            };
            let mut col_map: FxHashMap<FieldId, ColumnZoneData> =
                FxHashMap::with_capacity_and_hasher(cols.len(), Default::default());
            for col in cols {
                col_map.insert(col, self.get_or_extract_column(col)?);
            }

            let mut falsified_runs = Vec::new();
            for z_idx in 0..self.bounds.len() {
                let Some(sub) = self.bounds.range(z_idx) else {
                    continue;
                };
                let mut local_stats: FxHashMap<FieldId, ZoneStats> =
                    FxHashMap::with_capacity_and_hasher(col_map.len(), Default::default());
                for (&col, data) in &col_map {
                    if let Some(st) = Self::stats_for_subrange(data, &sub, self.rg_rows) {
                        local_stats.insert(col, st);
                    }
                }
                if conjunct.falsify.eval(&|c| local_stats.get(&c)) {
                    falsified_runs.push(sub);
                }
            }
            if !falsified_runs.is_empty() {
                live = live.difference(&RowSet::from_ranges(falsified_runs));
                if live.is_empty() {
                    return Ok(live);
                }
            }
        }

        Ok(live)
    }

    /// Evaluates all `conjuncts` over this RowGroup's Bloom filters + ragged `ColumnIndex` pages,
    /// returning the `RowSet` of surviving rows in `0..rg_rows`.
    pub async fn prune(
        &self,
        conjuncts: &[CompiledConjunct],
        io: &mut IoCx<'_>,
    ) -> VortexResult<RowSet> {
        if self.rg_rows == 0 {
            return Ok(RowSet::empty());
        }
        let mut live = RowSet::from_range(0..self.rg_rows);
        for conjunct in conjuncts {
            let (falsified, _) = self.eval_conjunct_row_sets(conjunct, io).await?;
            if !falsified.is_empty() {
                live = live.difference(&falsified);
                if live.is_empty() {
                    return Ok(live);
                }
            }
        }
        Ok(live)
    }

    /// Evaluates a `CompiledConjunct` over this RowGroup's Bloom filters + ragged `ColumnIndex`
    /// pages, returning `(falsified_rows, satisfied_rows)` as `RowSet`s in `0..rg_rows` (`R15`).
    pub async fn eval_conjunct_row_sets(
        &self,
        conjunct: &CompiledConjunct,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(RowSet, RowSet)> {
        if self.rg_rows == 0 {
            return Ok((RowSet::empty(), RowSet::empty()));
        }

        // Step 1: Check row-group Split-Block Bloom Filter (`Sbbf` / `ArrowSbbf`) on equality clauses.
        if self
            .bloom_store
            .falsifies_row_group(self.row_group_idx, &conjunct.eval, &self.schema_map, io)
            .await?
        {
            return Ok((RowSet::from_range(0..self.rg_rows), RowSet::empty()));
        }

        // Step 2: Evaluate `falsify` and `satisfy` across elementary page-refined zones.
        let cols: Vec<FieldId> = match conjunct.filter_cols.indices() {
            Some(ids) => ids.to_vec(),
            None => (0..self.schema_map.num_roots()).map(FieldId).collect(),
        };
        let mut col_map: FxHashMap<FieldId, ColumnZoneData> =
            FxHashMap::with_capacity_and_hasher(cols.len(), Default::default());
        for col in cols {
            col_map.insert(col, self.get_or_extract_column(col)?);
        }

        let mut falsified_runs = Vec::new();
        let mut satisfied_runs = Vec::new();

        for z_idx in 0..self.bounds.len() {
            let Some(sub) = self.bounds.range(z_idx) else {
                continue;
            };
            let mut local_stats: FxHashMap<FieldId, ZoneStats> =
                FxHashMap::with_capacity_and_hasher(col_map.len(), Default::default());
            for (&col, data) in &col_map {
                if let Some(st) = Self::stats_for_subrange(data, &sub, self.rg_rows) {
                    local_stats.insert(col, st);
                }
            }
            if conjunct.falsify.eval(&|c| local_stats.get(&c)) {
                falsified_runs.push(sub);
            } else if conjunct.satisfy.eval(&|c| local_stats.get(&c)) {
                satisfied_runs.push(sub);
            }
        }

        Ok((
            RowSet::from_ranges(falsified_runs),
            RowSet::from_ranges(satisfied_runs),
        ))
    }

    /// Returns the shared `ParquetBloomStore` for this file.
    #[must_use]
    pub fn bloom_store(&self) -> &Arc<ParquetBloomStore> {
        &self.bloom_store
    }
}

impl ZoneSource for ParquetZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn zone_stats(&self, zone_idx: usize, col: FieldId) -> Option<std::borrow::Cow<'_, ZoneStats>> {
        let compacted_sub = self.bounds.range(zone_idx)?;
        let orig_sub = self.orig_subrange(zone_idx).unwrap_or(compacted_sub);
        let data = self.get_or_extract_column(col).ok()?;
        Self::stats_for_subrange(&data, &orig_sub, self.rg_rows).map(std::borrow::Cow::Owned)
    }

    fn zone_stats_for_path(
        &self,
        zone_idx: usize,
        path: &scandal::plan::FieldPath,
        _root_dtype: Option<&vortex_array::dtype::DType>,
    ) -> Option<std::borrow::Cow<'_, ZoneStats>> {
        let compacted_sub = self.bounds.range(zone_idx)?;
        let orig_sub = self.orig_subrange(zone_idx).unwrap_or(compacted_sub);
        let parquet_schema = self.metadata.file_metadata().schema_descr();
        let (leaf_idx, arrow_field) = self
            .schema_map
            .resolve_leaf_for_path(path, parquet_schema)?;
        let data = self
            .get_or_extract_leaf(leaf_idx, arrow_field.as_ref())
            .ok()?;
        Self::stats_for_subrange(&data, &orig_sub, self.rg_rows).map(std::borrow::Cow::Owned)
    }

    fn eval_stat_expr(
        &self,
        _expr: &StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ZoneMask>> {
        Box::pin(async move {
            let n = self.bounds.len();
            if n == 0 {
                return Ok(ZoneMask { live: Vec::new() });
            }
            // `StatExpr` carries only `(column, StatOp)` without the comparison predicate;
            // missing, `NaN`, deprecated, `ColumnOrder::UNDEFINED`, or nested stats MUST NOT
            // falsely mark a zone dead (`scan/worker.rs` prunes when all zones are `!live`!).
            // Actual Bloom + `ColumnIndex` pruning runs via `prune` / `eval_conjunct_row_sets`.
            Ok(ZoneMask {
                live: vec![self.rg_rows > 0; n],
            })
        })
    }

    fn eval_aggregate(
        &self,
        agg: &AggSpec,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Summary>>> {
        let agg = *agg;
        let live_flags = live_zones.live.clone();
        Box::pin(async move {
            let n = self.bounds.len();
            let mut summaries = Vec::with_capacity(n);
            let col_data = match agg.column {
                Some(col) => Some(self.get_or_extract_column(col)?),
                None => None,
            };

            for z_idx in 0..n {
                if !live_flags.get(z_idx).copied().unwrap_or(false) {
                    summaries.push(Summary::ExactCount(0));
                    continue;
                }
                let Some(compacted_sub) = self.bounds.range(z_idx) else {
                    summaries.push(Summary::Fallback);
                    continue;
                };
                let zone_rows = compacted_sub.end.saturating_sub(compacted_sub.start);
                let orig_sub = self.orig_subrange(z_idx).unwrap_or(compacted_sub);

                let summary = match (agg.op, &col_data) {
                    (AggOp::Count, None) => Summary::ExactCount(zone_rows),
                    (AggOp::Count, Some(data)) => {
                        match Self::stats_for_subrange(data, &orig_sub, self.rg_rows)
                            .and_then(|st| st.null_count)
                        {
                            Some(nc) if nc <= zone_rows => Summary::ExactCount(zone_rows - nc),
                            _ => Summary::Fallback,
                        }
                    }
                    (AggOp::Min, Some(data)) => {
                        match Self::stats_for_subrange(data, &orig_sub, self.rg_rows) {
                            // Exact non-truncated min with 0 NaNs (or non-float) answers MIN in 0 I/O!
                            Some(st) if st.is_exact && st.nan_count == Some(0) => st
                                .min
                                .and_then(|s| exact_scalar_to_f64(&s))
                                .map_or(Summary::Fallback, |v| Summary::Scalar(Scalar::from(v))),
                            _ => Summary::Fallback,
                        }
                    }
                    (AggOp::Max, Some(data)) => {
                        match Self::stats_for_subrange(data, &orig_sub, self.rg_rows) {
                            Some(st) if st.is_exact && st.nan_count == Some(0) => st
                                .max
                                .and_then(|s| exact_scalar_to_f64(&s))
                                .map_or(Summary::Fallback, |v| Summary::Scalar(Scalar::from(v))),
                            _ => Summary::Fallback,
                        }
                    }
                    (AggOp::Sum, Some(data)) => {
                        match Self::stats_for_subrange(data, &orig_sub, self.rg_rows) {
                            Some(st) if st.is_exact_constant() => {
                                if let Some(val) = st.min
                                    && let Some(sum_scalar) = multiply_constant_sum(&val, zone_rows)
                                {
                                    Summary::Scalar(sum_scalar)
                                } else {
                                    Summary::Fallback
                                }
                            }
                            _ => Summary::Fallback,
                        }
                    }
                    _ => Summary::Fallback,
                };
                summaries.push(summary);
            }

            Ok(summaries)
        })
    }
}

fn exact_scalar_to_f64(s: &Scalar) -> Option<f64> {
    let prim = s.as_primitive_opt()?;
    match prim.pvalue()? {
        PValue::F16(v) => {
            let f = f64::from(v.to_f32());
            (!f.is_nan()).then_some(f)
        }
        PValue::F32(v) => {
            let f = f64::from(v);
            (!f.is_nan()).then_some(f)
        }
        PValue::F64(v) => (!v.is_nan()).then_some(v),
        PValue::I8(v) => Some(f64::from(v)),
        PValue::I16(v) => Some(f64::from(v)),
        PValue::I32(v) => Some(f64::from(v)),
        PValue::U8(v) => Some(f64::from(v)),
        PValue::U16(v) => Some(f64::from(v)),
        PValue::U32(v) => Some(f64::from(v)),
        PValue::I64(v) if v.unsigned_abs() <= (1_u64 << 53) => Some(v as f64),
        PValue::U64(v) if v <= (1_u64 << 53) => Some(v as f64),
        _ => None,
    }
}

fn multiply_constant_sum(val: &Scalar, count: u64) -> Option<Scalar> {
    let prim = val.as_primitive_opt()?;
    let count_i128 = i128::from(count);
    let v_i128 = match prim.pvalue()? {
        PValue::I8(v) => i128::from(v),
        PValue::I16(v) => i128::from(v),
        PValue::I32(v) => i128::from(v),
        PValue::I64(v) => i128::from(v),
        PValue::U8(v) => i128::from(v),
        PValue::U16(v) => i128::from(v),
        PValue::U32(v) => i128::from(v),
        PValue::U64(v) => i128::from(v),
        PValue::F32(v) => {
            let prod = f64::from(v) * (count as f64);
            return prod.is_finite().then(|| Scalar::from(prod));
        }
        PValue::F64(v) => {
            let prod = v * (count as f64);
            return prod.is_finite().then(|| Scalar::from(prod));
        }
        _ => return None,
    };
    let prod = v_i128.checked_mul(count_i128)?;
    let prod_i64 = i64::try_from(prod).ok()?;
    Some(Scalar::from(prod_i64))
}
