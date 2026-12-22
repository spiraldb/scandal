//! `SortedProbe` (`MatchMode::{Include, Exclude}`) and `RandomProbe` (`S3FifoCache` + `Pinned`
//! metadata blocks) integration for pure-Rust `.duckdb` v1.5.2 files.

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::ExtensionArray;
use vortex_array::arrays::extension::ExtensionArrayExt;
use vortex_array::dtype::{DType, PType};
use vortex_array::{ArrayRef, VortexSessionExecute};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use scandal::io::{IoScheduler, ObjectId};
use scandal::kernel::{
    CompressedProbe, ParsedProbeKeys, ProbeAccess, ProbeBounds, ProbeKey, SegmentProbe, SortOrder,
    ZoneKeySpan,
};
use scandal::operator::probe::ProbeCache;
use scandal::operator::probe::{RandomProbe, RandomProbeBuilder};
use scandal::operator::probe::{SortedProbe, SortedProbeBuilder, SortedProbeOrderMode};
use scandal::plan::{ColumnSelection, FieldOrdinal, KeySlice, LeafNode, Plan, ReadBuffers, RowSet};

use crate::DuckDbSession;
use crate::catalog::{DuckDbStatsVecExt, DuckDbTableMeta};
use crate::codec::DuckDbColumnDecoder;

use crate::deser::{MetaReadError, MetadataBlockStore};
use crate::plan::{DuckDbColumnLeaf, DuckDbDatabase, DuckDbPlanBuilder};
use crate::types::{DuckDbCompression, DuckDbStatValue, DuckDbStats};

impl DuckDbTableMeta {
    /// Returns `true` iff any `RowGroup` in this table has committed `RowVersionManager` delete vectors.
    #[inline]
    #[must_use]
    pub fn has_deletes(&self) -> bool {
        self.row_groups.iter().any(|rg| rg.deleted_rows.is_some())
    }

    /// Returns the exact surviving live row count across all `RowGroup`s after subtracting
    /// committed `RowVersionManager` delete vectors (`0` data-block I/O).
    #[must_use]
    pub fn live_row_count(&self) -> u64 {
        self.row_groups
            .iter()
            .map(|rg| {
                rg.tuple_count
                    .saturating_sub(rg.deleted_rows.as_ref().map_or(0, RowSet::len))
            })
            .sum()
    }

    /// Extracts monotonic `(plan_row_range, ZoneKeySpan<K>)` bounds across all non-empty `RowGroup`s
    /// from DuckDB `BaseStatistics` (`0` data-block I/O!) so `SortedProbe` (`ZoneGallop`) skips
    /// disjoint `RowGroup`s in $O(\log R)$ on both `MatchMode::Include` and `MatchMode::Exclude`.
    pub fn sorted_probe_zones<K: ProbeKey>(
        &self,
        store: &MetadataBlockStore,
        key_col: FieldOrdinal,
        order: SortOrder,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        vortex_ensure!(
            !self.has_deletes(),
            "DuckDB table {:?} has committed delete vectors; SortedProbe/Merge requires delete-free sorted runs",
            self.table_name
        );
        let col_def = self.columns.get(key_col.0).ok_or_else(|| {
            vortex_err!(
                "SortedProbe key FieldOrdinal({}) out of bounds for table {:?}",
                key_col.0,
                self.table_name
            )
        })?;

        let mut spans = Vec::with_capacity(self.row_groups.len());
        let mut plan_row_base = 0_u64;

        for (rg_idx, rg) in self.row_groups.iter().enumerate() {
            let rg_rows = rg.tuple_count;
            if rg_rows == 0 {
                continue;
            }
            let segments = self
                .load_column_segments(store, rg_idx, key_col.0)
                .map_err(|e| match e {
                    MetaReadError::NeedBlock(b) => {
                        vortex_err!("Missing DuckDB metadata block {b} in sorted_probe_zones")
                    }
                    MetaReadError::Corrupt(err) => err,
                })?;

            let data_stats = segments.data.extract_stats_vec();
            let validity_stats = segments.validity.extract_stats_vec();
            let Some(st) = DuckDbStats::merge_row_group_zone_stats(
                &data_stats,
                &validity_stats,
                rg_rows,
                &col_def.vortex_dtype,
                false,
            ) else {
                return Ok(Vec::new());
            };

            let row_range = plan_row_base..plan_row_base.saturating_add(rg_rows);
            plan_row_base = row_range.end;

            if st.null_count == Some(rg_rows) {
                spans.push((row_range, ZoneKeySpan::NullOnly));
                continue;
            }
            if col_def.vortex_dtype.is_float() && st.nan_count != Some(0) {
                return Ok(Vec::new());
            }
            let (Some(min_s), Some(max_s)) = (&st.min, &st.max) else {
                return Ok(Vec::new());
            };
            let (Some(mut min_k), Some(mut max_k)) = (K::from_scalar(min_s), K::from_scalar(max_s))
            else {
                return Ok(Vec::new());
            };
            if min_k.cmp_order(&max_k, order).is_gt() {
                std::mem::swap(&mut min_k, &mut max_k);
            }
            let has_nulls = st.null_count != Some(0);
            spans.push((
                row_range,
                ZoneKeySpan::Bounded {
                    min: min_k,
                    max: max_k,
                    has_nulls,
                },
            ));
        }

        Ok(spans)
    }

    /// Lowers this DuckDB table into an eager RowGroup-indexed [`Plan`] (`Plan::Concat` ->
    /// `Plan::Deleted` -> `Plan::Zoned` -> `Plan::Struct`) suitable for $O(\log R)$ `_row_id`
    /// and key-based [`RandomProbe`] point-lookup waves.
    pub fn random_probe_plan(
        &self,
        object_id: ObjectId,
        store: &Arc<MetadataBlockStore>,
    ) -> VortexResult<Arc<Plan>> {
        DuckDbPlanBuilder::new(object_id, Arc::new(self.clone()), Arc::clone(store))
            .with_lazy_row_groups(false)
            .build()
    }
}

impl DuckDbDatabase {
    /// Extracts `(plan_row_range, ZoneKeySpan<K>)` bounds for `table_name` from `BaseStatistics`.
    pub fn sorted_probe_zones<K: ProbeKey>(
        &self,
        table_name: &str,
        key_col: FieldOrdinal,
        order: SortOrder,
    ) -> VortexResult<Vec<(Range<u64>, ZoneKeySpan<K>)>> {
        let tbl = self
            .catalog()
            .table(table_name)
            .ok_or_else(|| vortex_err!("DuckDB table {table_name:?} not found in catalog"))?;
        tbl.sorted_probe_zones(self.metadata_store(), key_col, order)
    }

    /// Requires resident metadata for the fields actually read. Use
    /// `DuckDbOpenOptions::new()` to discover all column blocks up front.
    /// Opens a [`SortedProbe<K>`] over `table_name` with RowGroup `BaseStatistics` `ZoneKeySpan`s
    /// installed for `ZoneGallop` (chain `.with_match_mode(MatchMode::Exclude).start()` for anti-joins).
    pub fn sorted_probe_builder<K: ProbeKey>(
        &self,
        table_name: &str,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<SortedProbeBuilder<K>> {
        let tbl = self.table_on(table_name, &scheduler)?;
        let spans = tbl.sorted_probe_zones(self.metadata_store(), key_col, order)?;
        let plan = DuckDbPlanBuilder::new(
            self.object_id(),
            Arc::new(tbl.clone()),
            Arc::clone(self.metadata_store()),
        )
        .with_lazy_row_groups(false)
        .build()?;
        Ok(
            SortedProbe::builder(plan, key_col, proj_cols, order, order_mode, scheduler)
                .with_zone_spans(spans),
        )
    }

    /// Requires resident metadata for the fields actually read. Use
    /// `DuckDbOpenOptions::new()` to discover all column blocks up front.
    /// Opens a [`RandomProbe`] (`RandomProbeWave::RowIds` & `RandomProbeWave::Keys`) over `table_name` with a
    /// dedicated `S3FifoCache` (`32 MiB` data + `8 MiB` pinned reserve).
    pub fn open_random_probe(
        &self,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<RandomProbe> {
        let cache = ProbeCache::for_scheduler(&scheduler);
        self.random_probe_builder_with_cache(table_name, proj_cols, scheduler, cache)?
            .start()
    }

    /// Opens a [`RandomProbe`] over `table_name` sharing the structural cache used by `open_cached`.
    pub fn random_probe_builder_with_cache(
        &self,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
        cache: ProbeCache,
    ) -> VortexResult<RandomProbeBuilder> {
        let tbl = self.table_on(table_name, &scheduler)?;
        cache.check_scheduler(&scheduler)?;
        let plan = tbl.random_probe_plan(self.object_id(), self.metadata_store())?;
        Ok(
            RandomProbe::builder_files_with_cache(vec![plan], proj_cols, None, scheduler, cache)
                .with_session(DuckDbSession::new()),
        )
    }
}

/// Extension trait attaching `.duckdb` constructors directly onto [`RandomProbe`].
pub trait DuckDbRandomProbeExt: Sized {
    /// Opens a [`RandomProbe`] over `table_name` in `db` with a dedicated `S3FifoCache` (`Pinned` metadata).
    fn open_duckdb(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self>;

    /// Opens a [`RandomProbe`] over `table_name` in `db` sharing `cache` (`Pinned` metadata).
    fn open_duckdb_with_cache(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
        cache: ProbeCache,
    ) -> VortexResult<Self>;
}

impl DuckDbRandomProbeExt for RandomProbe {
    fn open_duckdb(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        db.open_random_probe(table_name, proj_cols, scheduler)
    }

    fn open_duckdb_with_cache(
        db: &DuckDbDatabase,
        table_name: &str,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
        cache: ProbeCache,
    ) -> VortexResult<Self> {
        db.random_probe_builder_with_cache(table_name, proj_cols, scheduler, cache)?
            .start()
    }
}

/// Stateless sorted key-stream prober implementing [`scandal::plan::LeafNode::probe_sorted`] for [`DuckDbColumnLeaf`].
pub struct DuckDbSortedProber;

impl DuckDbSortedProber {
    /// Probes `keys` against sorted `leaf`, pruning disjoint intra-RowGroup `ColumnSegment`s via
    /// segment `DuckDbStats` before galloping (`ZoneGallop::partition_point_from`) over surviving segments.
    pub fn probe_leaf(
        leaf: &DuckDbColumnLeaf,
        keys: &KeySlice<'_>,
        order: SortOrder,
        bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        let storage_dtype = probe_storage_dtype(leaf.dtype())?;
        if (keys.len == 0 && keys.data.is_empty()) || leaf.rg_rows() == 0 {
            return Some(Ok(RowSet::empty()));
        }
        Some(Self::probe_leaf_inner(
            leaf,
            storage_dtype,
            keys,
            order,
            bufs,
        ))
    }

    fn probe_leaf_inner(
        leaf: &DuckDbColumnLeaf,
        storage_dtype: &DType,
        keys: &KeySlice<'_>,
        order: SortOrder,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        let parsed_keys = ParsedProbeKeys::parse(storage_dtype, keys)?;

        let mut candidate_segs = Vec::new();
        let mut candidate_ranges = Vec::new();
        let mut matched_runs = Vec::new();
        for seg in &leaf.segments().data {
            if seg.tuple_count == 0
                || (seg.compression != DuckDbCompression::Empty && !seg.stats.has_no_null)
            {
                continue;
            }
            let seg_end = seg.row_start.saturating_add(seg.tuple_count);
            let access = match seg.compression {
                DuckDbCompression::Constant => ProbeAccess::Constant,
                DuckDbCompression::BitPacking | DuckDbCompression::Uncompressed => {
                    ProbeAccess::Direct
                }
                _ => ProbeAccess::Bulk,
            };
            let null_free = || {
                seg.stats.has_no_null
                    && !seg.stats.has_null
                    && leaf
                        .segments()
                        .validity
                        .iter()
                        .filter(|v| {
                            v.row_start < seg_end
                                && v.row_start.saturating_add(v.tuple_count) > seg.row_start
                        })
                        .all(|v| v.stats.has_no_null && !v.stats.has_null)
            };

            let strategy = parsed_keys.segment_probe(
                seg.tuple_count,
                probe_bounds(&seg.stats),
                access,
                order,
                null_free,
            );
            let rows = seg.row_start..seg_end;
            match strategy {
                SegmentProbe::Skip => continue,
                SegmentProbe::All => matched_runs.push(rows),
                SegmentProbe::Points | SegmentProbe::Decode => {
                    candidate_ranges.push(rows);
                    candidate_segs.push((seg, strategy));
                }
            }
        }

        if candidate_segs.is_empty() {
            return Ok(RowSet::from_ranges(matched_runs));
        }

        let candidate_rows = RowSet::from_ranges(candidate_ranges);
        let block_map = leaf.build_block_payload_map(&candidate_rows, bufs)?;
        let session = DuckDbSession::new();
        let mut ctx = session.create_execution_ctx();
        for (seg, strategy) in candidate_segs {
            let seg_end = seg.row_start.saturating_add(seg.tuple_count);
            if strategy == SegmentProbe::Points {
                let mut point = |row| {
                    let decoded = DuckDbColumnDecoder::decode_column(
                        leaf.col_def(),
                        leaf.segments(),
                        &block_map,
                        &RowSet::from_range(row..row + 1),
                    )?;
                    peel_extension_storage(decoded, &mut ctx)?.execute_scalar(0, &mut ctx)
                };
                let range = seg.row_start..seg_end;
                let hits = match &parsed_keys {
                    ParsedProbeKeys::Signed(ks) => {
                        CompressedProbe::probe_sparse_ord(range, ks, order, &mut point)?
                    }
                    ParsedProbeKeys::Unsigned(ks) => {
                        CompressedProbe::probe_sparse_ord(range, ks, order, &mut point)?
                    }
                    _ => unreachable!(),
                };
                matched_runs.extend(hits);
                continue;
            }

            let seg_range = seg.row_start..seg_end;
            let seg_rs = RowSet::from_range(seg_range);
            let decoded = DuckDbColumnDecoder::decode_column(
                leaf.col_def(),
                leaf.segments(),
                &block_map,
                &seg_rs,
            )?;
            let storage_arr = peel_extension_storage(decoded, &mut ctx)?;
            let local_matches = parsed_keys.probe_decoded(storage_arr, order, &mut ctx)?;
            for r in local_matches {
                matched_runs.push((seg.row_start + r.start)..(seg.row_start + r.end));
            }
        }

        Ok(RowSet::from_ranges(matched_runs))
    }
}

fn probe_storage_dtype(dtype: &DType) -> Option<&DType> {
    match dtype {
        _ if ParsedProbeKeys::supports(dtype) => Some(dtype),
        DType::Extension(ext) => match ext.storage_dtype() {
            st @ DType::Primitive(PType::I32 | PType::I64, _) => Some(st),
            _ => None,
        },
        _ => None,
    }
}

fn peel_extension_storage(
    arr: ArrayRef,
    ctx: &mut vortex_array::ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if matches!(arr.dtype(), DType::Extension(_)) {
        let ext = arr.execute::<ExtensionArray>(ctx)?;
        Ok(ext.storage_array().clone())
    } else {
        Ok(arr)
    }
}

fn probe_bounds(stats: &DuckDbStats) -> ProbeBounds {
    if !stats.min_is_exact || !stats.max_is_exact {
        return ProbeBounds::Unknown;
    }
    match (&stats.min_val, &stats.max_val) {
        (Some(DuckDbStatValue::I64(a)), Some(DuckDbStatValue::I64(b))) => {
            ProbeBounds::Signed(*a, *b)
        }
        (Some(DuckDbStatValue::U64(a)), Some(DuckDbStatValue::U64(b))) => {
            ProbeBounds::Unsigned(*a, *b)
        }
        _ => ProbeBounds::Unknown,
    }
}
