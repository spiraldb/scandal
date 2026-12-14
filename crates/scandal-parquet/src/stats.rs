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

use std::iter;
use std::ops::Range;
use std::sync::{Arc, OnceLock};

use arrow_array::{Array, ArrayRef as ArrowArrayRef, BooleanArray, UInt64Array};
use arrow_schema::{DataType, Field};
use futures::future::BoxFuture;
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::statistics::StatisticsConverter;
use parquet::basic::{ColumnOrder, ConvertedType, LogicalType, Type as PhysicalType};
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::file::page_index::offset_index::OffsetIndexMetaData;
use parquet::schema::types::ColumnDescriptor;
use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::DType;
use vortex_array::expr::{BoundExpression, ExactBoundExpr};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, VortexSessionExecute};
use vortex_arrow::ArrowSessionExt;
use vortex_error::{VortexResult, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use scandal::compile::evidence::ZoneFacts;
use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
#[cfg(feature = "probe")]
use scandal::format::{FileZone, FileZones};
use scandal::format::{ZoneAnswers, ZoneGrain};
use scandal::io::{IoLimits, IoScheduler};
#[cfg(feature = "probe")]
use scandal::kernel::{ProbeKey, SortOrder, ZoneKeySpan};
#[cfg(feature = "probe")]
use scandal::operator::probe::KeySpanRequest;
use scandal::plan::{
    AggRequest, ColMask, DynamicExprUpdates, EvidenceCost, FieldId, FieldMaskOps, IndexEvidence,
    IoCx, MetadataRequest, RowSet, SecondaryIndex, ZoneBounds, ZoneSelection, ZoneSource,
};

use super::bloom::ParquetBloomStore;
use super::metadata::ParquetSchemaMap;

/// Page-level `(page_row_ranges, zone_stats)` extracted from Parquet `ColumnIndex` + `OffsetIndex`.
pub type PageZoneStats = (Arc<[Range<u64>]>, Vec<ZoneStats>);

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

    pub(crate) fn import_stat_bounds_array(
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
        field: FieldId,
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

    /// Batch only the requested footer entries, keeping the caller's order.
    pub(crate) fn selected_group_stats<'a>(
        metadata: &'a ParquetMetaData,
        schema_map: &'a ParquetSchemaMap,
        field: FieldId,
        session: &VortexSession,
        groups: impl ExactSizeIterator<Item = &'a RowGroupMetaData> + Clone,
    ) -> VortexResult<Option<impl Iterator<Item = VortexResult<ZoneStats>>>> {
        let Some((leaf, arrow_field)) = Self::single_leaf(schema_map, field) else {
            return Ok(None);
        };
        Self::extract_leaf_row_group_stats(metadata, leaf, arrow_field, session, groups)
    }

    fn extract_leaf_row_group_stats<'a>(
        metadata: &'a ParquetMetaData,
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

        let converter =
            StatisticsConverter::from_column_index(leaf_idx, arrow_field, parquet_schema)
                .map_err(|e| vortex_err!("{e}"))?
                .with_missing_null_counts_as_zero(false)
                .with_column_orders(metadata.file_metadata().column_orders().map(Vec::as_slice));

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
        let null_counts = converter
            .row_group_null_counts(rgs.clone())
            .map_err(|e| vortex_err!("{e}"))?;
        let nan_counts = converter
            .row_group_nan_counts(rgs.clone())
            .map_err(|e| vortex_err!("{e}"))?;

        let order_sound = Self::is_column_order_sound(
            col_descr.as_ref(),
            Some(metadata.file_metadata().column_order(leaf_idx)),
        );

        // A singleton probe with absent or deprecated bounds should need
        // neither a Vortex import nor an execution context.
        let mut imported = None;
        Ok(Some(rgs.enumerate().map(move |(idx, rg)| {
            let stats = rg.column(leaf_idx).statistics();
            let null_count = array_u64_opt(&null_counts, idx);
            let nan_count = Self::effective_nan_count(col_descr.as_ref(), &nan_counts, idx);
            if !order_sound
                || stats.is_some_and(|s| s.is_min_max_deprecated())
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
                    Self::import_stat_bounds_array(Arc::clone(&mins_arrow), arrow_field, session)?,
                    Self::import_stat_bounds_array(Arc::clone(&maxes_arrow), arrow_field, session)?,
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
                bool_opt(&min_exact, idx) && bool_opt(&max_exact, idx),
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
        field: FieldId,
        session: &VortexSession,
    ) -> VortexResult<Option<PageZoneStats>> {
        let Some((leaf, arrow_field)) = Self::single_leaf(schema_map, field) else {
            return Ok(None);
        };
        Self::extract_page_stats_for_leaf(
            metadata,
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

        let mins_vx =
            Self::import_stat_bounds_array(Arc::clone(&mins_arrow), arrow_field, session)?;
        let maxes_vx =
            Self::import_stat_bounds_array(Arc::clone(&maxes_arrow), arrow_field, session)?;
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

            let stats_entry = if order_sound
                && !is_all_null_page
                && !mins_arrow.is_null(p)
                && !maxes_arrow.is_null(p)
            {
                let raw_min = mins_vx.execute_scalar(p, &mut exec_ctx)?;
                let raw_max = maxes_vx.execute_scalar(p, &mut exec_ctx)?;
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
        let mut non_empty_rgs = Vec::with_capacity(num_rgs);
        let mut rg_ranges = Vec::with_capacity(num_rgs);
        let mut cursor = 0_u64;
        for rg_idx in 0..num_rgs {
            let n = metadata.row_group(rg_idx).num_rows();
            if n > 0 {
                let len = u64::try_from(n).unwrap_or(0);
                non_empty_rgs.push(rg_idx);
                rg_ranges.push(cursor..(cursor + len));
                cursor = cursor.saturating_add(len);
            }
        }
        if non_empty_rgs.is_empty() {
            return Ok(Vec::new());
        }
        if conjuncts.is_empty() || !conjuncts.iter().any(|c| c.falsify_proof.is_some()) {
            return Ok(non_empty_rgs);
        }

        let parquet_schema = metadata.file_metadata().schema_descr();
        let mut path_stats: FxHashMap<scandal::plan::FieldPath, Vec<Option<ZoneStats>>> =
            FxHashMap::default();
        for c in conjuncts {
            if c.falsify_proof.is_none() {
                continue;
            }
            if let Ok(paths) = scandal::compile::ScanMasks::referenced_field_paths(&c.eval) {
                for path in paths.into_iter() {
                    if path_stats.contains_key(&path) {
                        continue;
                    }
                    let leaf = if path.parts().is_empty() {
                        Self::single_leaf(schema_map, FieldId(0))
                            .map(|(idx, field)| (idx, Arc::clone(field)))
                    } else {
                        schema_map.resolve_leaf_for_path(&path, parquet_schema)
                    };
                    let Some((idx, field)) = leaf else {
                        continue;
                    };
                    let groups = non_empty_rgs.iter().map(|&rg| metadata.row_group(rg));
                    if let Some(stats) =
                        Self::extract_leaf_row_group_stats(metadata, idx, &field, session, groups)?
                    {
                        let mut filtered = Vec::with_capacity(non_empty_rgs.len());
                        for stat in stats {
                            filtered.push(Some(stat?));
                        }
                        path_stats.insert(path, filtered);
                    }
                }
            }
        }

        let rg_evidence = ParquetRowGroupEvidence {
            bounds: ZoneBounds::Ragged(Arc::from(rg_ranges)),
            path_stats,
        };

        let mut exec_ctx = EvidenceEvaluator::pruning_execution_ctx();

        let nzones = non_empty_rgs.len();
        let mut falsified = vec![false; nzones];
        for c in conjuncts {
            if let Some(ref proof) = c.falsify_proof
                && let Ok(mask) = EvidenceEvaluator::eval_compiled_proof_in_memory(
                    proof,
                    &rg_evidence.bounds,
                    |input, agg, stat_dtype| {
                        let Some(path) = FieldMaskOps::pure_field_path(input) else {
                            return Ok(None);
                        };
                        let Some(zones) = rg_evidence.path_stats.get(&path) else {
                            return Ok(None);
                        };
                        ZoneStats::bind_stat_array(
                            zones,
                            &rg_evidence.bounds,
                            input.dtype(),
                            agg,
                            stat_dtype,
                        )
                    },
                    &mut exec_ctx,
                )
            {
                for (z, slot) in falsified
                    .iter_mut()
                    .enumerate()
                    .take(nzones.min(mask.len()))
                {
                    if mask.value(z) {
                        *slot = true;
                    }
                }
            }
        }

        let surviving = non_empty_rgs
            .into_iter()
            .enumerate()
            .filter_map(|(z, rg_idx)| (!falsified[z]).then_some(rg_idx))
            .collect();
        Ok(surviving)
    }

    /// Extracts sorted `(plan_row_range, ZoneKeySpan<K>)` intervals for `SortedProbe` across all
    /// RowGroups in `metadata`, preferring page-level `ColumnIndex` + `OffsetIndex` bounds and
    /// falling back to RowGroup `Statistics` when `PageIndex` is absent.
    ///
    /// Preserves all `R6` invariants (`ColumnOrder` soundness, `!is_min_max_deprecated()`,
    /// `NaN` rejection, float `±0.0` widening, `NullOnly` detection, and `Direction::Descending`
    /// bound ordering). Returns an empty `Vec` if any non-empty RowGroup lacks sound bounds so
    /// `SortedProbe` conservatively probes without skipping.
    #[cfg(feature = "probe")]
    pub fn extract_sorted_probe_spans<K: ProbeKey>(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        key_col: FieldId,
        order: SortOrder,
        session: &VortexSession,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        Self::extract_sorted_probe_spans_for_row_groups(
            metadata, schema_map, key_col, None, order, session,
        )
    }

    /// Extracts sorted `(plan_row_range, ZoneKeySpan<K>)` intervals across `surviving_row_groups`
    /// (or `0..num_row_groups()` when `None`), mapping row offsets into dense `0..plan_rows` space.
    #[cfg(feature = "probe")]
    pub fn extract_sorted_probe_spans_for_row_groups<K: ProbeKey>(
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

        let root = schema_map.vortex_dtype();
        let Some(dtype) = root
            .as_struct_fields_opt()
            .and_then(|sf| sf.field_by_index(key_col.0))
        else {
            return Ok(Vec::new());
        };
        let Some(request) = KeySpanRequest::new(root, key_col) else {
            return Ok(Vec::new());
        };
        let default_rgs: Vec<usize>;
        let rg_indices = match surviving_row_groups {
            Some(indices) => indices,
            None => {
                default_rgs = (0..num_rgs).collect();
                &default_rgs
            }
        };

        // Preserve the plan's dense row coordinates. A page without usable bounds
        // may inherit its row group's bounds, but not whole-group counts.
        let mut zones = FileZones::default();
        let mut plan_rows = 0_u64;
        for &rg in rg_indices {
            let Some(stats) = rg_stats.get(rg) else {
                return Ok(Vec::new());
            };
            let Ok(rows) = u64::try_from(metadata.row_group(rg).num_rows()) else {
                return Ok(Vec::new());
            };
            if rows == 0 {
                continue;
            }
            let Some(total) = plan_rows.checked_add(rows) else {
                return Ok(Vec::new());
            };
            plan_rows = total;
            if let Some((ranges, pages)) =
                Self::extract_page_stats(metadata, schema_map, rg, key_col, session)?
            {
                for (range, page) in ranges.iter().zip(pages) {
                    let len = range.end - range.start;
                    if len == 0 {
                        return Ok(Vec::new());
                    }
                    let stats = if page.null_count == Some(len)
                        || (page.min.is_some() && page.upper_bound().is_some())
                    {
                        page
                    } else {
                        stats.project_to_subrange(len, rows)
                    };
                    zones.zones.push(FileZone {
                        row_count: len,
                        stats,
                        sorted_descending: None,
                    });
                }
            } else {
                zones.zones.push(FileZone {
                    row_count: rows,
                    stats: stats.clone(),
                    sorted_descending: None,
                });
            }
        }
        let answers = zones.answer(request.questions(), &dtype)?;
        let mut ctx = session.create_execution_ctx();
        Ok(request
            .resolve(&answers, plan_rows, order, &mut ctx)?
            .unwrap_or_default())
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
}

fn array_u64_opt(arr: &UInt64Array, idx: usize) -> Option<u64> {
    (idx < arr.len() && !arr.is_null(idx)).then(|| arr.value(idx))
}

fn bool_opt(arr: &BooleanArray, idx: usize) -> bool {
    idx < arr.len() && !arr.is_null(idx) && arr.value(idx)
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

type StaticProofKey = (ExactBoundExpr, Option<Arc<[usize]>>, usize);

#[derive(Clone, Debug, Default)]
pub(crate) struct RowGroupZoneCache {
    raw_bounds: Arc<OnceLock<ZoneBounds>>,
    scoped_raw_bounds: Arc<RwLock<FxHashMap<Arc<[usize]>, ZoneBounds>>>,
    col_cache: Arc<RwLock<FxHashMap<FieldId, ColumnZoneData>>>,
    leaf_cache: Arc<RwLock<FxHashMap<usize, ColumnZoneData>>>,
    static_proof_cache: Arc<RwLock<FxHashMap<StaticProofKey, Mask>>>,
}

#[derive(Clone, Debug)]
struct WindowZoneMapping {
    orig_range: Range<u64>,
    raw_zone_idx: usize,
}

#[derive(Clone, Debug)]
struct ResolvedWindowBounds {
    bounds: ZoneBounds,
    raw_len: usize,
    window_map: Option<Arc<[WindowZoneMapping]>>,
    all_full_raw_zones: bool,
}

impl ResolvedWindowBounds {
    fn from_raw_and_windows(raw_bounds: ZoneBounds, windows: Option<&[Range<u64>]>) -> Self {
        let raw_len = raw_bounds.len();
        let Some(wins) = windows else {
            return Self {
                bounds: raw_bounds,
                raw_len,
                window_map: None,
                all_full_raw_zones: true,
            };
        };
        let mut compacted_ranges = Vec::new();
        let mut mappings = Vec::new();
        let mut all_full_raw_zones = true;
        let mut compacted_cursor = 0_u64;

        for win in wins {
            if win.start >= win.end {
                continue;
            }
            for z_idx in raw_bounds.overlapping(win.clone()) {
                let Some(raw_sub) = raw_bounds.zone_row_range(z_idx) else {
                    continue;
                };
                let ov_start = raw_sub.start.max(win.start);
                let ov_end = raw_sub.end.min(win.end);
                if ov_start < ov_end {
                    let seg_len = ov_end - ov_start;
                    let is_full_raw_zone = ov_start == raw_sub.start && ov_end == raw_sub.end;
                    all_full_raw_zones &= is_full_raw_zone;
                    compacted_ranges.push(compacted_cursor..(compacted_cursor + seg_len));
                    mappings.push(WindowZoneMapping {
                        orig_range: ov_start..ov_end,
                        raw_zone_idx: z_idx,
                    });
                    compacted_cursor = compacted_cursor.saturating_add(seg_len);
                }
            }
        }

        let bounds = if compacted_ranges.is_empty() {
            ZoneBounds::Fixed {
                rows_per_zone: 0,
                row_count: 0,
            }
        } else {
            ZoneBounds::Ragged(Arc::from(compacted_ranges))
        };
        Self {
            bounds,
            raw_len,
            window_map: Some(Arc::from(mappings)),
            all_full_raw_zones,
        }
    }

    fn orig_subrange(&self, z_idx: usize) -> Option<Range<u64>> {
        match &self.window_map {
            Some(m) => m.get(z_idx).map(|entry| entry.orig_range.clone()),
            None => self.bounds.zone_row_range(z_idx),
        }
    }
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
    prior_offers: Option<Arc<[BoundExpression]>>,
    windows: Option<Arc<[Range<u64>]>>,
    relevant_leaves: Option<Arc<[usize]>>,
    shared_cache: RowGroupZoneCache,
    resolved_bounds: OnceLock<ResolvedWindowBounds>,
    // Unlike raw page data, projected facts cannot live in RowGroupZoneCache:
    // equal-sized compacted windows can represent disjoint physical rows.
    projected: RwLock<FxHashMap<BoundExpression, Arc<ZoneFacts>>>,
}

impl std::fmt::Debug for ParquetZoneSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetZoneSource")
            .field("row_group_idx", &self.row_group_idx)
            .field("rg_rows", &self.rg_rows)
            .field(
                "resolved_zones",
                &self.resolved_bounds.get().map(|r| r.bounds.len()),
            )
            .finish_non_exhaustive()
    }
}

impl ParquetZoneSource {
    pub(crate) fn attach(
        self: Arc<Self>,
        data: Arc<scandal::Plan>,
        membership: bool,
    ) -> Arc<scandal::Plan> {
        let data = Arc::new(scandal::Plan::zoned(data, Arc::<Self>::clone(&self)));
        if membership {
            Arc::new(scandal::Plan::Indexed { data, index: self })
        } else {
            data
        }
    }

    /// Constructs a `ParquetZoneSource` for `row_group_idx`, deferring ragged `OffsetIndex` cut-point
    /// computation until zone bounds are actually queried.
    #[must_use]
    pub(crate) fn new(
        row_group_idx: usize,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
    ) -> Self {
        Self::new_with_cache(
            row_group_idx,
            metadata,
            schema_map,
            session,
            bloom_store,
            RowGroupZoneCache::default(),
        )
    }

    pub(crate) fn new_with_cache(
        row_group_idx: usize,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
        shared_cache: RowGroupZoneCache,
    ) -> Self {
        let rg_rows = u64::try_from(metadata.row_group(row_group_idx).num_rows()).unwrap_or(0);
        Self {
            row_group_idx,
            rg_rows,
            metadata,
            schema_map,
            session,
            bloom_store,
            prior_offers: None,
            windows: None,
            relevant_leaves: None,
            shared_cache,
            resolved_bounds: OnceLock::new(),
            projected: RwLock::default(),
        }
    }

    /// Constructs a `ParquetZoneSource` over statically-pruned `windows` (`0..rg_rows` RowGroup
    /// coordinates), exposing **compacted** `0..rg_live_rows` `ZoneBounds` matching `data_plan`
    /// while retaining original RowGroup subranges so `ColumnIndex` page stats resolve accurately.
    #[must_use]
    #[cfg(test)]
    pub(crate) fn new_for_windows(
        row_group_idx: usize,
        windows: &[Range<u64>],
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
    ) -> Self {
        Self::new_for_windows_with_cache(
            row_group_idx,
            windows,
            metadata,
            schema_map,
            session,
            bloom_store,
            RowGroupZoneCache::default(),
        )
    }

    pub(crate) fn new_for_windows_with_cache(
        row_group_idx: usize,
        windows: &[Range<u64>],
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        session: VortexSession,
        bloom_store: Arc<ParquetBloomStore>,
        shared_cache: RowGroupZoneCache,
    ) -> Self {
        let rg_rows = u64::try_from(metadata.row_group(row_group_idx).num_rows()).unwrap_or(0);
        if windows.len() == 1 && windows[0] == (0..rg_rows) {
            return Self::new_with_cache(
                row_group_idx,
                metadata,
                schema_map,
                session,
                bloom_store,
                shared_cache,
            );
        }
        Self {
            row_group_idx,
            rg_rows,
            metadata,
            schema_map,
            session,
            bloom_store,
            prior_offers: None,
            windows: Some(Arc::from(windows)),
            relevant_leaves: None,
            shared_cache,
            resolved_bounds: OnceLock::new(),
            projected: RwLock::default(),
        }
    }

    /// Restricts ragged `OffsetIndex` elementary cut-point computation to `leaves` (sorted,
    /// deduplicated physical Parquet leaf indices), avoiding $10\text{--}20\times$ Cartesian zone
    /// explosion from unreferenced wide variable-length columns (e.g. 35-page `l_comment`)!
    #[must_use]
    pub fn with_relevant_leaves(mut self, leaves: Option<Arc<[usize]>>) -> Self {
        self.resolved_bounds = OnceLock::new();
        self.projected.get_mut().clear();
        self.relevant_leaves = leaves;
        self
    }

    /// Computes the sorted, deduplicated physical Parquet leaf columns referenced by `conjuncts`
    /// plus `extra_cols` (e.g. `dynamic_zone_cols` or `sorted_key_col`).
    #[must_use]
    pub fn collect_relevant_leaves(
        schema_map: &ParquetSchemaMap,
        metadata: &ParquetMetaData,
        conjuncts: &[CompiledConjunct],
        extra_cols: &[FieldId],
    ) -> Arc<[usize]> {
        let parquet_schema = metadata.file_metadata().schema_descr();
        let num_cols = parquet_schema.num_columns();
        let mut leaves = Vec::new();
        for c in conjuncts {
            if c.filter_cols.is_all() {
                return Arc::from((0..num_cols).collect::<Vec<_>>());
            }
            leaves.extend(schema_map.expand_leaf_columns(&c.filter_cols, parquet_schema));
        }
        if !extra_cols.is_empty() {
            let extra_mask = ColMask::from_indices(extra_cols.to_vec());
            leaves.extend(schema_map.expand_leaf_columns(&extra_mask, parquet_schema));
        }
        leaves.sort_unstable();
        leaves.dedup();
        Arc::from(leaves)
    }

    pub(crate) fn shared_cache(&self) -> RowGroupZoneCache {
        self.shared_cache.clone()
    }

    fn resolved(&self) -> &ResolvedWindowBounds {
        self.resolved_bounds.get_or_init(|| {
            let raw_bounds = match &self.relevant_leaves {
                None => self
                    .shared_cache
                    .raw_bounds
                    .get_or_init(|| {
                        Self::compute_elementary_bounds(
                            &self.metadata,
                            self.row_group_idx,
                            self.rg_rows,
                            None,
                        )
                    })
                    .clone(),
                Some(leaves) => {
                    if let Some(existing) = self.shared_cache.scoped_raw_bounds.read().get(leaves) {
                        existing.clone()
                    } else {
                        let computed = Self::compute_elementary_bounds(
                            &self.metadata,
                            self.row_group_idx,
                            self.rg_rows,
                            Some(leaves.as_ref()),
                        );
                        let mut guard = self.shared_cache.scoped_raw_bounds.write();
                        guard
                            .entry(Arc::clone(leaves))
                            .or_insert_with(|| computed.clone())
                            .clone()
                    }
                }
            };
            ResolvedWindowBounds::from_raw_and_windows(raw_bounds, self.windows.as_deref())
        })
    }

    #[inline]
    fn bounds_ref(&self) -> &ZoneBounds {
        &self.resolved().bounds
    }

    fn orig_subrange(&self, z_idx: usize) -> Option<Range<u64>> {
        self.resolved().orig_subrange(z_idx)
    }

    fn project_raw_proof_mask(&self, raw_mask: &Mask, res: &ResolvedWindowBounds) -> Option<Mask> {
        let Some(ref mappings) = res.window_map else {
            return (raw_mask.len() == res.bounds.len()).then(|| raw_mask.clone());
        };
        if !res.all_full_raw_zones {
            return None;
        }
        let n = mappings.len();
        if raw_mask.all_false() {
            return Some(Mask::new_false(n));
        }
        if raw_mask.all_true() {
            return Some(Mask::new_true(n));
        }
        Some(Mask::from_iter(mappings.iter().map(|m| {
            m.raw_zone_idx < raw_mask.len() && raw_mask.value(m.raw_zone_idx)
        })))
    }

    fn compute_elementary_bounds(
        metadata: &ParquetMetaData,
        row_group_idx: usize,
        rg_rows: u64,
        only_leaves: Option<&[usize]>,
    ) -> ZoneBounds {
        if rg_rows == 0 {
            return ZoneBounds::Fixed {
                rows_per_zone: 0,
                row_count: 0,
            };
        }
        let Some(page_index) = metadata.page_index() else {
            return ZoneBounds::Fixed {
                rows_per_zone: rg_rows,
                row_count: rg_rows,
            };
        };
        let num_cols = metadata.file_metadata().schema_descr().num_columns();
        let mut cuts = Vec::new();
        let mut push_leaf_cuts = |leaf_idx: usize| {
            if leaf_idx >= num_cols || page_index.column_index(row_group_idx, leaf_idx).is_none() {
                return;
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
        };
        match only_leaves {
            Some(leaves) => {
                for &leaf_idx in leaves {
                    push_leaf_cuts(leaf_idx);
                }
            }
            None => {
                for leaf_idx in 0..num_cols {
                    push_leaf_cuts(leaf_idx);
                }
            }
        }
        if cuts.is_empty() {
            return ZoneBounds::Fixed {
                rows_per_zone: rg_rows,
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
                rows_per_zone: rg_rows,
                row_count: rg_rows,
            }
        } else {
            ZoneBounds::Ragged(Arc::from(elementary))
        }
    }

    fn get_or_extract_column(&self, col: FieldId) -> VortexResult<ColumnZoneData> {
        if let Some(cached) = self.shared_cache.col_cache.read().get(&col).cloned() {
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

        let mut guard = self.shared_cache.col_cache.write();
        let entry = guard.entry(col).or_insert_with(|| extracted.clone());
        Ok(entry.clone())
    }

    fn extract_single_rg_stat(&self, col: FieldId) -> VortexResult<Option<ZoneStats>> {
        let Some((idx, field)) = ParquetStatsExtractor::single_leaf(&self.schema_map, col) else {
            return Ok(None);
        };
        self.extract_single_rg_stat_for_leaf(idx, field)
    }

    fn resolve_stat_leaf(
        &self,
        input: &BoundExpression,
    ) -> VortexResult<Option<(usize, Arc<Field>)>> {
        let Some(path) = FieldMaskOps::pure_field_path(input) else {
            return Ok(None);
        };
        // Resolve by physical name. A projected table schema can renumber
        // fields of the same type, and a struct root has no scalar statistics.
        let Some((leaf, field)) = self
            .schema_map
            .resolve_leaf_for_path(&path, self.metadata.file_metadata().schema_descr())
        else {
            return Ok(None);
        };
        let physical = super::metadata::arrow_field_to_vortex_dtype(&field, &self.session)?;
        if (physical.is_nullable() && !input.dtype().is_nullable())
            || !physical.eq_ignore_nullability(input.dtype())
        {
            return Ok(None);
        }
        Ok(Some((leaf, field)))
    }

    fn stat_data(&self, input: &BoundExpression) -> VortexResult<Option<ColumnZoneData>> {
        let Some((leaf, field)) = self.resolve_stat_leaf(input)? else {
            return Ok(None);
        };
        match self.get_or_extract_leaf(leaf, &field)? {
            ColumnZoneData::Unavailable => Ok(None),
            data => Ok(Some(data)),
        }
    }

    fn get_or_extract_leaf(
        &self,
        leaf_idx: usize,
        arrow_field: &Field,
    ) -> VortexResult<ColumnZoneData> {
        if let Some(cached) = self.shared_cache.leaf_cache.read().get(&leaf_idx).cloned() {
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
        let mut guard = self.shared_cache.leaf_cache.write();
        let entry = guard.entry(leaf_idx).or_insert_with(|| extracted.clone());
        Ok(entry.clone())
    }

    fn extract_single_rg_stat_for_leaf(
        &self,
        leaf_idx: usize,
        arrow_field: &Field,
    ) -> VortexResult<Option<ZoneStats>> {
        let Some(mut stats) = ParquetStatsExtractor::extract_leaf_row_group_stats(
            &self.metadata,
            leaf_idx,
            arrow_field,
            &self.session,
            iter::once(self.metadata.row_group(self.row_group_idx)),
        )?
        else {
            return Ok(None);
        };
        stats.next().transpose()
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
                if sub_len == 0 {
                    return None;
                }
                // Binary search for the first page overlapping `sub.start`.
                let idx = ranges.partition_point(|r| r.end <= sub.start);
                let page_range = ranges.get(idx)?;
                if sub.start < page_range.start {
                    return None;
                }
                if sub.end <= page_range.end {
                    let page_len = page_range.end.saturating_sub(page_range.start);
                    return Some(Self::project_to_subrange(&stats[idx], sub_len, page_len));
                }
                Self::merge_multi_page_subrange(ranges, stats, idx, sub)
            }
        }
    }

    fn merge_multi_page_subrange(
        ranges: &[Range<u64>],
        stats: &[ZoneStats],
        start_idx: usize,
        sub: &Range<u64>,
    ) -> Option<ZoneStats> {
        let mut cursor = sub.start;
        let mut p = start_idx;
        let mut min_acc: Option<Scalar> = None;
        let mut max_acc: Option<Scalar> = None;
        let mut has_non_null_slice = false;
        let mut min_valid = true;
        let mut max_valid = true;
        let mut null_sum: Option<u64> = Some(0);
        let mut nan_sum: Option<u64> = Some(0);
        let mut all_exact = true;

        while cursor < sub.end {
            let r = ranges.get(p)?;
            if r.start > cursor || r.end <= cursor {
                return None;
            }
            let ov_end = r.end.min(sub.end);
            let ov_len = ov_end.saturating_sub(cursor);
            let page_len = r.end.saturating_sub(r.start);
            let proj = Self::project_to_subrange(stats.get(p)?, ov_len, page_len);

            null_sum = match (null_sum, proj.null_count) {
                (Some(a), Some(b)) => a.checked_add(b),
                _ => None,
            };
            nan_sum = match (nan_sum, proj.nan_count) {
                (Some(a), Some(b)) => a.checked_add(b),
                _ => None,
            };

            let slice_all_null = proj.null_count == Some(ov_len);
            if !slice_all_null {
                has_non_null_slice = true;
                all_exact &= proj.is_exact;
                match proj.lower_bound() {
                    Some(lb) => {
                        let s = lb.into_scalar();
                        min_acc = match min_acc {
                            None => Some(s),
                            Some(cur) => match s.partial_cmp(&cur) {
                                Some(std::cmp::Ordering::Less) => Some(s),
                                Some(_) => Some(cur),
                                None => {
                                    min_valid = false;
                                    None
                                }
                            },
                        };
                    }
                    None => {
                        min_valid = false;
                        min_acc = None;
                    }
                }
                match proj.upper_bound() {
                    Some(ub) => {
                        let s = ub.into_scalar();
                        max_acc = match max_acc {
                            None => Some(s),
                            Some(cur) => match s.partial_cmp(&cur) {
                                Some(std::cmp::Ordering::Greater) => Some(s),
                                Some(_) => Some(cur),
                                None => {
                                    max_valid = false;
                                    None
                                }
                            },
                        };
                    }
                    None => {
                        max_valid = false;
                        max_acc = None;
                    }
                }
            }

            cursor = ov_end;
            p += 1;
        }

        let final_min = if min_valid && has_non_null_slice {
            min_acc
        } else {
            None
        };
        let final_max = if max_valid && has_non_null_slice {
            max_acc
        } else {
            None
        };
        let final_exact = if has_non_null_slice {
            all_exact && final_min.is_some() && final_max.is_some()
        } else {
            null_sum == Some(sub.end.saturating_sub(sub.start))
        };

        Some(ZoneStats {
            min: final_min,
            max: final_max,
            null_count: null_sum,
            nan_count: nan_sum,
            is_exact: final_exact,
        })
    }

    fn project_to_subrange(parent: &ZoneStats, sub_len: u64, parent_len: u64) -> ZoneStats {
        parent.project_to_subrange(sub_len, parent_len)
    }

    /// Synchronously prunes elementary page-refined zones against `conjuncts` using `ColumnIndex`
    /// + RowGroup stats (zero I/O!), returning the `RowSet` of surviving rows in `0..rg_rows`.
    pub fn prune_pages_sync(&self, conjuncts: &[CompiledConjunct]) -> VortexResult<RowSet> {
        if self.rg_rows == 0 {
            return Ok(RowSet::empty());
        }
        let mut live = RowSet::from_range(0..self.rg_rows);
        if conjuncts.is_empty() || !conjuncts.iter().any(|c| c.falsify_proof.is_some()) {
            return Ok(live);
        }

        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = sched.scope();
        let mut io_sess = scope.session();
        let mut node_io = IoCx::new(&scope, &mut io_sess);
        let mut exec_ctx = EvidenceEvaluator::pruning_execution_ctx();
        let bounds = self.bounds_ref();
        let nzones = bounds.len();

        for conjunct in conjuncts {
            let Some(ref proof) = conjunct.falsify_proof else {
                continue;
            };
            let Some(res) = EvidenceEvaluator::eval_compiled_proof_now(
                proof,
                self,
                bounds,
                &mut node_io,
                &mut exec_ctx,
            ) else {
                continue;
            };
            let mask = res?;
            let mut falsified_runs = Vec::new();
            for z_idx in 0..nzones.min(mask.len()) {
                if mask.value(z_idx)
                    && let Some(sub) = bounds.zone_row_range(z_idx)
                {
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

    /// The page inherits the group decision for an unchanged predicate.
    /// A live predicate can supply new keys while indexes are being read.
    #[must_use]
    pub(crate) fn after_group(mut self, offers: Arc<[BoundExpression]>) -> Self {
        self.prior_offers = Some(offers);
        self
    }

    /// Returns per-zone `ZoneStats` for top-level `col` at `zone_idx`.
    #[must_use]
    pub fn zone_stats(
        &self,
        zone_idx: usize,
        col: FieldId,
    ) -> Option<std::borrow::Cow<'_, ZoneStats>> {
        let compacted_sub = self.bounds_ref().zone_row_range(zone_idx)?;
        let orig_sub = self.orig_subrange(zone_idx).unwrap_or(compacted_sub);
        let data = self.get_or_extract_column(col).ok()?;
        Self::stats_for_subrange(&data, &orig_sub, self.rg_rows).map(std::borrow::Cow::Owned)
    }

    /// Returns per-zone `ZoneStats` for nested `path` at `zone_idx`.
    #[must_use]
    pub fn zone_stats_for_path(
        &self,
        zone_idx: usize,
        path: &scandal::plan::FieldPath,
        _root_dtype: Option<&DType>,
    ) -> Option<std::borrow::Cow<'_, ZoneStats>> {
        let compacted_sub = self.bounds_ref().zone_row_range(zone_idx)?;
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
}

#[derive(Debug)]
struct ParquetRowGroupEvidence {
    bounds: ZoneBounds,
    path_stats: FxHashMap<scandal::plan::FieldPath, Vec<Option<ZoneStats>>>,
}

impl ZoneSource for ParquetRowGroupEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let Some(path) = FieldMaskOps::pure_field_path(input) else {
            return Box::pin(async { Ok(None) });
        };
        let Some(zones) = self.path_stats.get(&path) else {
            return Box::pin(async { Ok(None) });
        };
        let res = ZoneStats::bind_stat_array(zones, &self.bounds, input.dtype(), agg, stat_dtype);
        Box::pin(async move { res })
    }
}

const MAX_PROJECTED_CELLS: usize = 4096;

impl SecondaryIndex for ParquetZoneSource {
    fn has_membership_index(&self, column: FieldId) -> bool {
        ParquetBloomStore::leaf(&self.schema_map, column)
            .and_then(|leaf| {
                self.metadata
                    .row_group(self.row_group_idx)
                    .columns()
                    .get(leaf)
            })
            .and_then(ParquetBloomStore::filter_bytes)
            .is_some()
    }

    fn supports_projected_index(&self) -> bool {
        // Both paths use ParquetBloomStore::probes to resolve typed names.
        true
    }

    fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
        if self
            .prior_offers
            .as_ref()
            .is_some_and(|offers| offers.contains(predicate))
        {
            return None;
        }
        self.bloom_store
            .index_cost(self.row_group_idx, &self.schema_map, predicate)
    }

    fn eval_index<'a>(
        &'a self,
        conjunct: &'a BoundExpression,
        _row_range: Range<u64>,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
        Box::pin(async move {
            if !self
                .prior_offers
                .as_ref()
                .is_some_and(|offers| offers.contains(conjunct))
                && self
                    .bloom_store
                    .falsifies_row_group(self.row_group_idx, &self.schema_map, conjunct, io)
                    .await?
            {
                // Count the exposed partition if discovered. A standalone
                // membership index refutes its one physical window without
                // constructing a page partition for diagnostics.
                self.bloom_store
                    .record_pruned(self.resolved_bounds.get().map_or(1, |r| r.bounds.len()));
                return Ok(IndexEvidence::Candidates(RowSet::empty()));
            }
            Ok(IndexEvidence::Unknown)
        })
    }
}

impl ZoneSource for ParquetZoneSource {
    // Shared pruning cuts may subdivide a page. Only the per-column
    // source and file catalogue know the column's actual page boundaries.
    fn zone_aggregates(
        &self,
        _requests: &[MetadataRequest],
        _grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        None
    }

    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds_ref().clone()
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        if DynamicExprUpdates::new(proof).is_some() {
            return None;
        }
        let res = self.resolved();
        if bounds != &res.bounds || !res.all_full_raw_zones {
            return None;
        }
        let key = (
            ExactBoundExpr(proof.clone()),
            self.relevant_leaves.clone(),
            res.raw_len,
        );
        let guard = self.shared_cache.static_proof_cache.read();
        let raw_mask = guard.get(&key)?;
        self.project_raw_proof_mask(raw_mask, res)
    }

    fn eval_proof_cached<'a>(
        &'a self,
        proof: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        if DynamicExprUpdates::new(proof).is_some() {
            return None;
        }
        let res = self.resolved();
        if bounds != &res.bounds {
            return None;
        }
        if let Some(cached) = self.try_cached_proof(proof, bounds) {
            return Some(Box::pin(async move { Ok(Some(cached)) }));
        }
        if self.windows.is_some() {
            return None;
        }
        Some(Box::pin(async move {
            let key = (
                ExactBoundExpr(proof.clone()),
                self.relevant_leaves.clone(),
                res.raw_len,
            );
            if let Some(cached) = self
                .shared_cache
                .static_proof_cache
                .read()
                .get(&key)
                .cloned()
            {
                return Ok(Some(cached));
            }
            let mask = EvidenceEvaluator::eval_proof_uncached(proof, self, bounds, io, ctx).await?;
            self.shared_cache
                .static_proof_cache
                .write()
                .insert(key, mask.clone());
            Ok(Some(mask))
        }))
    }

    fn zone_ranking_hints(
        &self,
        req: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        // Don't build the page partition or run the whole-column Arrow
        // converter just to rank visits. A prior proof can warm either cache.
        let resolved = self.resolved_bounds.get()?;
        let (leaf, _) = self.resolve_stat_leaf(req.input()?).ok()??;
        // A leaf omitted from the cuts could require merging arbitrarily
        // many pages to answer a single hint.
        if self
            .relevant_leaves
            .as_ref()
            .is_some_and(|leaves| leaves.binary_search(&leaf).is_err())
        {
            return None;
        }
        let data = self.shared_cache.leaf_cache.read().get(&leaf).cloned()?;
        if matches!(data, ColumnZoneData::Unavailable) {
            return None;
        }
        req.zone_ranking_hints(&resolved.bounds, zones, |z| {
            Self::stats_for_subrange(&data, &resolved.orig_subrange(z)?, self.rg_rows)
        })
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        zones: &'a ZoneSelection,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        Box::pin(async move {
            let n = zones.selected_count();
            if n == 0 || zones.zone_count() != self.bounds_ref().len() {
                return Ok(vec![None; n]);
            }
            let Some(input) = req.input.as_ref() else {
                return Ok(ZoneFacts::rows(self.zone_bounds()).partials(req, zones));
            };
            // A complete projection can warm the facts cache. Sparse folds
            // reuse a prior projection but never populate its unselected cells.
            if n == zones.zone_count() && n <= MAX_PROJECTED_CELLS {
                return Ok(match self.resident_zone_facts(Some(input))? {
                    Some(facts) => facts.partials(req, zones),
                    None => vec![None; n],
                });
            }
            let cached = self.projected.read().get(input).cloned();
            if let Some(facts) = cached {
                return Ok(facts.partials(req, zones));
            }
            let Some(data) = self.stat_data(input)? else {
                return Ok(vec![None; n]);
            };
            let resolved = self.resolved();
            let mut out = Vec::with_capacity(n);
            for z in zones.ordinals() {
                out.push(resolved.orig_subrange(z).and_then(|original| {
                    let stats = Self::stats_for_subrange(&data, &original, self.rg_rows)?;
                    let rows = original.end.checked_sub(original.start)?;
                    req.try_satisfy_from_zone_stats(Some(&stats), rows, None)
                }));
            }
            Ok(out)
        })
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        let key = input.clone();
        if let Some(hit) = self.projected.read().get(&key) {
            return Ok(Some(Arc::clone(hit)));
        }
        let Some(data) = self.stat_data(input)? else {
            return Ok(None);
        };
        let bounds = self.bounds_ref();
        let zones = (0..bounds.len())
            .map(|z| {
                let original = self.orig_subrange(z)?;
                Self::stats_for_subrange(&data, &original, self.rg_rows)
            })
            .collect();
        let facts = Arc::new(ZoneFacts::column(bounds.clone(), input.clone(), zones)?);
        // Bound retained projections for wide schemas with many page cuts.
        // An oversized request can still use the transient vector.
        let mut cache = self.projected.write();
        if cache.len().saturating_add(1).saturating_mul(bounds.len()) > MAX_PROJECTED_CELLS {
            return Ok(Some(facts));
        }
        Ok(Some(Arc::clone(cache.entry(key).or_insert(facts))))
    }
}

/// Per-column `ZoneSource` view into a shared [`ParquetZoneSource`] for dynamic mid-scan
/// single-column zone pruning inside `Plan::Struct` (matching Vortex per-column `ZonedLayout`s
/// even when a worker looks ahead past the outer RowGroup `Plan::Zoned`).
///
/// Computes its `ZoneBounds` strictly from `col`'s own page boundaries (not a 16-column Cartesian
/// union) so dynamic mid-scan probes evaluate `<= P_col` zones instead of `~100`!
pub struct ParquetColumnZoneSource {
    parent: Arc<ParquetZoneSource>,
    col: FieldId,
    resolved_bounds: OnceLock<ResolvedWindowBounds>,
}

impl std::fmt::Debug for ParquetColumnZoneSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ParquetColumnZoneSource")
            .field("col", &self.col)
            .field("num_zones", &self.bounds_ref().len())
            .finish_non_exhaustive()
    }
}

impl ParquetColumnZoneSource {
    fn matches_column(&self, input: &BoundExpression) -> bool {
        let schema = &self.parent.schema_map;
        input.is_root()
            && ParquetStatsExtractor::single_leaf(schema, self.col).is_some()
            && schema
                .vortex_dtype()
                .as_struct_fields_opt()
                .and_then(|fields| fields.field_by_index(self.col.0))
                .as_ref()
                == Some(input.dtype())
    }

    /// Creates a single-column `ZoneSource` sharing `parent`'s cached RowGroup/Page stats.
    #[must_use]
    pub const fn new(parent: Arc<ParquetZoneSource>, col: FieldId) -> Self {
        Self {
            parent,
            col,
            resolved_bounds: OnceLock::new(),
        }
    }

    fn resolved(&self) -> &ResolvedWindowBounds {
        self.resolved_bounds.get_or_init(|| {
            let leaves: Vec<usize> = self
                .parent
                .schema_map
                .leaf_range(self.col)
                .map_or_else(Vec::new, Iterator::collect);
            let raw_bounds = ParquetZoneSource::compute_elementary_bounds(
                &self.parent.metadata,
                self.parent.row_group_idx,
                self.parent.rg_rows,
                Some(&leaves),
            );
            ResolvedWindowBounds::from_raw_and_windows(raw_bounds, self.parent.windows.as_deref())
        })
    }

    #[inline]
    fn bounds_ref(&self) -> &ZoneBounds {
        &self.resolved().bounds
    }

    fn orig_subrange(&self, z_idx: usize) -> Option<Range<u64>> {
        self.resolved().orig_subrange(z_idx)
    }
}

impl ZoneSource for ParquetColumnZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds_ref().clone()
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        let Some(input) = input else {
            return Ok(Some(Arc::new(ZoneFacts::rows(self.zone_bounds()))));
        };
        if !self.matches_column(input) {
            return Ok(None);
        }
        let data = self.parent.get_or_extract_column(self.col)?;
        if matches!(data, ColumnZoneData::Unavailable) {
            return Ok(None);
        }
        let bounds = self.bounds_ref();
        let zones = (0..bounds.len())
            .map(|z| {
                let original = self.orig_subrange(z)?;
                ParquetZoneSource::stats_for_subrange(&data, &original, self.parent.rg_rows)
            })
            .collect();
        ZoneFacts::column(bounds.clone(), input.clone(), zones).map(|facts| Some(Arc::new(facts)))
    }

    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        if grain != ZoneGrain::Finest {
            return None;
        }
        let facts = self.resident_zone_facts(requests.first()?.input()).ok()??;
        facts.zone_aggregates(requests, self.bounds_ref(), self.bounds_ref().len() > 1)
    }

    fn zone_ranking_hints(
        &self,
        request: &MetadataRequest,
        zones: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        if !self.matches_column(request.input()?) {
            return None;
        }
        // Only look at warmed page statistics. Ranking must never force discovery.
        let resolved = self.resolved_bounds.get()?;
        let data = self
            .parent
            .shared_cache
            .col_cache
            .read()
            .get(&self.col)
            .cloned()?;
        request.zone_ranking_hints(&resolved.bounds, zones, |z| {
            ParquetZoneSource::stats_for_subrange(
                &data,
                &resolved.orig_subrange(z)?,
                self.parent.rg_rows,
            )
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{ArrayRef, Int32Array, RecordBatch};
    use bytes::Bytes;
    use futures::FutureExt;
    use parquet::arrow::ArrowWriter;
    use parquet::arrow::arrow_reader::ArrowReaderOptions;
    use parquet::file::metadata::{PageIndexPolicy, ParquetMetaDataReader};
    use parquet::file::properties::{EnabledStatistics, WriterProperties};
    use vortex_array::aggregate_fn::fns::max::Max;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
    use vortex_error::{VortexResult, vortex_err};

    use scandal::io::{IoLimits, IoScheduler, ObjectId};
    use scandal::plan::{AggRequest, FieldId, IoCx, ZoneSelection, ZoneSource};

    use super::{MAX_PROJECTED_CELLS, ParquetZoneSource};
    use crate::metadata::pq_err;
    use crate::{ParquetBloomStore, ParquetSchemaMap, ParquetSession};

    #[test]
    fn sparse_max_preserves_page_coverage_across_compacted_windows() -> VortexResult<()> {
        let keys: ArrayRef = Arc::new(Int32Array::from_iter_values(0..16_384));
        let batch = RecordBatch::try_from_iter([("key", keys)]).map_err(|e| vortex_err!("{e}"))?;
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(8192)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut buf = Vec::new();
        let mut writer =
            ArrowWriter::try_new(&mut buf, batch.schema(), Some(props)).map_err(pq_err)?;
        writer.write(&batch).map_err(pq_err)?;
        writer.close().map_err(pq_err)?;
        let metadata = Arc::new(
            ParquetMetaDataReader::new()
                .with_page_index_policy(PageIndexPolicy::Required)
                .parse_and_finish(&Bytes::from(buf))
                .map_err(pq_err)?,
        );
        let session = ParquetSession::new();
        let schema = ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
        let max = AggRequest::top_field(
            schema.vortex_dtype(),
            FieldId(0),
            Max.bind(NumericalAggregateOpts::default()),
        )?;
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scope = scheduler.scope();
        let mut io_session = scope.session();
        let mut io = IoCx::new(&scope, &mut io_session);
        for cuts in [3, MAX_PROJECTED_CELLS] {
            // Skip alternating rows on page one and retain all of page two.
            let mut windows: Vec<_> = (0..8192_u64)
                .step_by(2)
                .take(cuts)
                .map(|i| i..i + 1)
                .collect();
            windows.push(8192..16_384);
            let source = ParquetZoneSource::new_for_windows(
                0,
                &windows,
                Arc::clone(&metadata),
                schema.clone(),
                session.clone(),
                Arc::new(ParquetBloomStore::new(ObjectId(0), Arc::clone(&metadata))),
            );
            assert_eq!(source.zone_bounds().len(), windows.len());
            let zones: ZoneSelection = (0..windows.len()).map(|z| z == 1 || z == cuts).collect();
            let result = source
                .eval_aggregate(&max, &zones, &mut io)
                .now_or_never()
                .ok_or_else(|| vortex_err!("expected resident page statistics"))??;
            assert!(source.projected.read().is_empty());
            assert_eq!(result.len(), 2);
            assert!(result[0].is_none());
            assert_eq!(
                result[1].as_ref().map(i32::try_from).transpose()?,
                Some(16_383)
            );
        }
        Ok(())
    }
}
