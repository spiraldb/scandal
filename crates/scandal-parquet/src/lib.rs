//! Parquet (v1/v2) sans-IO format lowering into `scandal::Plan` and the 6 plug-in traits.
//!
//! Lowers unmodified Parquet v1/v2 files into:
//! `Plan::Concat[RowGroups / PageMorsels]` -> `Plan::Indexed(ParquetZoneSource)` ->
//! `Plan::Struct(ParquetRowGroupFieldTable)` -> `{ParquetColumnChunk, Plan::Dict, ShreddedPack}`.

pub mod bloom;
pub mod chunk;
pub mod metadata;
pub mod pages;
pub mod shredded_pack;
pub mod stats;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::arrays::StructArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_err};
use vortex_expr::stats::StatsSession;
use vortex_session::VortexSession;

use scandal::compile::CompiledConjunct;
use scandal::io::{ByteRead, IoRequest, IoScheduler, ObjectId, PhysicalRead, ReadResult};
#[cfg(feature = "probe")]
use scandal::kernel::{ProbeKey, SortOrder};
use scandal::plan::{
    ColMask, EvalCx, FieldId, FieldTable, IoCx, LeafNode, Plan, ReadBuffers, RowSet,
    SeekGranularity,
};
#[cfg(feature = "probe")]
use scandal::probe::sorted::{SemiJoin, SemiJoinOrderMode};

pub use bloom::ParquetBloomStore;
pub use chunk::{
    ParquetColumnChunk, ParquetDictCodesLeaf, ParquetDictValuesLeaf, ParquetRowGroupFieldTable,
    SharedRowGroupDictCache, is_all_dictionary_encoded,
};
pub use metadata::{
    ParquetLazyFileNode, ParquetMetadataLoader, ParquetRangeSlicer, ParquetSchemaMap,
};
pub use pages::ParquetPageDecoder;
pub use shredded_pack::{DremelCacheStats, ShreddedPack, ShreddedSubFieldLeaf};
pub use stats::{ParquetStatsExtractor, ParquetZoneSource};

#[derive(Debug)]
struct EmptyStructLeaf {
    dtype: DType,
}

impl LeafNode for EmptyStructLeaf {
    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        Ok(
            StructArray::try_new(FieldNames::default(), Vec::new(), 0, Validity::NonNullable)?
                .into_array(),
        )
    }
}

#[derive(Debug)]
struct EmptyFieldTable {
    dtype: DType,
}

impl FieldTable for EmptyFieldTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, masks: &[scandal::plan::FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let DType::Struct(sf, _) = &self.dtype else {
            return Ok(Vec::new());
        };
        let ids = scandal::plan::FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
        let mut out = Vec::with_capacity(ids.len());
        for idx in ids {
            let dt = sf.field_by_index(idx).unwrap_or_else(|| self.dtype.clone());
            out.push((
                idx,
                Arc::new(Plan::Leaf(Arc::new(EmptyStructLeaf { dtype: dt }))),
            ));
        }
        Ok(out)
    }
}

/// Builds a sans-IO `VortexSession` pre-populated with Arrow, Temporal, Parquet Variant
/// (`arrow.parquet.variant` + `arrow.json`), and `UUID` (`arrow.uuid`) plugins (zero `Instant::now()`).
pub struct ParquetSession;

impl ParquetSession {
    /// Creates a new sans-IO `VortexSession` with all Parquet extension importers/exporters registered.
    #[must_use]
    #[allow(clippy::new_ret_no_self)]
    pub fn new() -> VortexSession {
        let session = VortexSession::empty()
            .with::<DTypeSession>()
            .with::<ArraySession>()
            .with::<KernelSession>()
            .with::<ScalarFnSession>()
            .with::<StatsSession>()
            .with::<AggregateFnSession>()
            .with::<MemorySession>();
        vortex_expr::initialize(&session);
        vortex_functions::initialize(&session);
        vortex_temporal::initialize(&session);
        vortex_parquet_variant::initialize(&session);
        vortex_uuid::initialize(&session);
        session
    }
}

/// Ergonomic public builder lowering `ParquetMetaData` (or lazy unopened Parquet files) into `scandal::Plan`.
#[derive(Clone, Debug)]
pub struct ParquetPlanBuilder {
    session: VortexSession,
    object_id: ObjectId,
    file_len: Option<u64>,
    surviving_row_groups: Option<Vec<usize>>,
    conjuncts: Vec<CompiledConjunct>,
    target_morsel_rows: Option<u64>,
    custom_morsel_rows: bool,
    skip_offset_index: bool,
    tail_prefetch_bytes: Option<u64>,
    sorted_key_col: Option<FieldId>,
    page_granular_key_zones: bool,
    dict_pushdown_cols: Option<ColMask>,
    dynamic_zone_cols: Vec<FieldId>,
}

impl ParquetPlanBuilder {
    /// Default intra-row-group morsel target (`20,000` rows, matching `parquet-rs` default page row limit)
    /// when `OffsetIndex` enables row-level seeking, scaling 1..16 threads cleanly across single-RowGroup files!
    pub const DEFAULT_MORSEL_ROWS: u64 = 20_000;

    /// Creates a new `ParquetPlanBuilder` for `object_id`.
    #[must_use]
    pub fn new(session: VortexSession, object_id: ObjectId) -> Self {
        Self {
            session,
            object_id,
            file_len: None,
            surviving_row_groups: None,
            conjuncts: Vec::new(),
            target_morsel_rows: Some(Self::DEFAULT_MORSEL_ROWS),
            custom_morsel_rows: false,
            skip_offset_index: false,
            tail_prefetch_bytes: None,
            sorted_key_col: None,
            page_granular_key_zones: false,
            dict_pushdown_cols: None,
            dynamic_zone_cols: Vec::new(),
        }
    }

    /// Creates a `ParquetPlanBuilder` using [`ParquetSession::new()`].
    #[must_use]
    pub fn with_default_session(object_id: ObjectId) -> Self {
        Self::new(ParquetSession::new(), object_id)
    }

    /// Sets the validated byte length of the backing Parquet object (`<= file_len` chunk check).
    #[must_use]
    pub const fn with_file_len(mut self, file_len: u64) -> Self {
        self.file_len = Some(file_len);
        self
    }

    /// Restricts lowering to pre-pruned `surviving_row_groups`.
    #[must_use]
    pub fn with_surviving_row_groups(mut self, row_groups: Vec<usize>) -> Self {
        self.surviving_row_groups = Some(row_groups);
        self
    }

    /// Attaches compiled conjuncts for page-level `ColumnIndex` + Bloom pruning during lowering.
    #[must_use]
    pub fn with_conjuncts(mut self, conjuncts: Vec<CompiledConjunct>) -> Self {
        self.conjuncts = conjuncts;
        self
    }

    /// Configures intra-RowGroup page-aligned morsel splitting (`None` keeps 1 struct per RowGroup).
    #[must_use]
    pub const fn with_target_morsel_rows(mut self, target_morsel_rows: Option<u64>) -> Self {
        self.target_morsel_rows = target_morsel_rows;
        self.custom_morsel_rows = true;
        self
    }

    /// Restricts `Plan::Dict` lowering to `cols` (e.g. filter columns), eagerly materializing
    /// non-filtered dictionary columns directly into fused flat `PrimitiveArray` / `VarBinViewArray`!
    #[must_use]
    pub fn with_dict_pushdown_cols(mut self, cols: ColMask) -> Self {
        self.dict_pushdown_cols = Some(cols);
        self
    }

    /// Wraps listed top-level columns with a per-column [`stats::ParquetColumnZoneSource`] inside
    /// `Plan::Struct` so mid-scan dynamic filters prune leaves in 0 I/O even under worker lookahead.
    #[must_use]
    pub fn with_dynamic_zone_cols(mut self, cols: Vec<FieldId>) -> Self {
        self.dynamic_zone_cols = cols;
        self
    }

    /// Skips fetching `OffsetIndex` during `open_pruned` (used by pure 0-I/O footer-only aggregate
    /// queries so S3 issues strictly **1 GET** for the footer tail).
    #[must_use]
    pub const fn with_skip_offset_index(mut self, skip_offset_index: bool) -> Self {
        self.skip_offset_index = skip_offset_index;
        self
    }

    /// Overrides the speculative footer tail prefetch window (`0` disables speculative tail read).
    #[must_use]
    pub const fn with_tail_prefetch(mut self, tail_prefetch_bytes: u64) -> Self {
        self.tail_prefetch_bytes = Some(tail_prefetch_bytes);
        self
    }

    /// Configures lowering for sorted `SemiJoin` over `key_col`:
    /// - Cuts intra-RowGroup `Plan::Struct` windows on `key_col`'s exact `OffsetIndex` page
    ///   boundaries so `ZoneGallop` skips unmatched data pages in $O(K \log P)$ with zero page I/O.
    /// - Lowers `key_col` directly to [`ParquetColumnChunk`] so [`LeafNode::probe_sorted`] probes
    ///   both `PLAIN` and `RLE_DICTIONARY` pages via `CompressedProbe`.
    #[must_use]
    pub const fn with_sorted_key_col(mut self, key_col: FieldId) -> Self {
        self.sorted_key_col = Some(key_col);
        self.page_granular_key_zones = true;
        self
    }

    /// Opens a sorted Parquet file into Driver 2 [`SemiJoin<K>`] via two-phase sans-IO metadata +
    /// selective `ColumnIndex` (`key_col` only) + `OffsetIndex` (`key_col ∪ proj_cols` only) reads,
    /// reusing the initial footer tail slice whenever `PageIndex` fits in the prefetched tail!
    #[cfg(feature = "probe")]
    #[expect(clippy::too_many_arguments)]
    pub async fn open_semi_join<K: ProbeKey>(
        self,
        file_len: u64,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SemiJoinOrderMode,
        scheduler: Arc<IoScheduler>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<SemiJoin<K>> {
        let mut loader = ParquetMetadataLoader::new(self.object_id, file_len);
        if let Some(tail) = self.tail_prefetch_bytes {
            loader = loader.with_tail_prefetch(tail);
        }

        let (enriched_meta, schema_map, pruned_rgs) = loader
            .load_pruned_with_extra_cols(
                &proj_cols,
                &self.conjuncts,
                &[key_col],
                !self.skip_offset_index,
                &self.session,
                io,
            )
            .await?;

        let surviving_rgs = match self.surviving_row_groups.clone() {
            Some(explicit) => explicit
                .into_iter()
                .filter(|rg| pruned_rgs.contains(rg))
                .collect(),
            None => pruned_rgs,
        };

        self.with_file_len(file_len)
            .with_surviving_row_groups(surviving_rgs)
            .build_semi_join_with_schema_map(
                enriched_meta,
                schema_map,
                key_col,
                proj_cols,
                order,
                order_mode,
                scheduler,
            )
    }

    /// Synchronously builds a Driver 2 [`SemiJoin<K>`] from an already-loaded `Arc<ParquetMetaData>`,
    /// attaching page-level `ColumnIndex` (or RowGroup fallback) `ZoneKeySpan<K>`s for `ZoneGallop`.
    #[cfg(feature = "probe")]
    pub fn build_semi_join<K: ProbeKey>(
        self,
        metadata: Arc<ParquetMetaData>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SemiJoinOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<SemiJoin<K>> {
        let schema_map =
            ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &self.session)?;
        self.build_semi_join_with_schema_map(
            metadata, schema_map, key_col, proj_cols, order, order_mode, scheduler,
        )
    }

    /// Synchronously builds a Driver 2 [`SemiJoin<K>`] from `(metadata, schema_map)`.
    #[cfg(feature = "probe")]
    #[expect(clippy::too_many_arguments)]
    pub fn build_semi_join_with_schema_map<K: ProbeKey>(
        self,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SemiJoinOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<SemiJoin<K>> {
        let surviving_opt = self.surviving_row_groups.clone();
        let spans = ParquetStatsExtractor::extract_semi_join_spans_for_row_groups::<K>(
            &metadata,
            &schema_map,
            key_col,
            surviving_opt.as_deref(),
            order,
            &self.session,
        )?;
        let plan = self
            .with_sorted_key_col(key_col)
            .build_with_schema_map(metadata, schema_map)?;
        let sj = SemiJoin::open(plan, key_col, proj_cols, order, order_mode, scheduler);
        if spans.is_empty() {
            Ok(sj)
        } else {
            Ok(sj.with_zone_spans(spans))
        }
    }

    /// Runs two-phase sans-IO metadata + selective page-index + Bloom/page pruning via `IoCx`
    /// and lowers the pruned `Plan`.
    pub async fn open_pruned(
        self,
        file_len: u64,
        cols: &ColMask,
        conjuncts: &[CompiledConjunct],
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let mut loader = ParquetMetadataLoader::new(self.object_id, file_len);
        if let Some(tail) = self.tail_prefetch_bytes {
            loader = loader.with_tail_prefetch(tail);
        }
        let (meta, schema_map, surviving_rgs) = loader
            .load_pruned_with_options(cols, conjuncts, !self.skip_offset_index, &self.session, io)
            .await?;
        self.with_file_len(file_len)
            .with_surviving_row_groups(surviving_rgs)
            .with_conjuncts(conjuncts.to_vec())
            .build_pruned_with_schema_map(meta, schema_map, io)
            .await
    }

    /// Lowers `metadata` + `schema_map` after evaluating async Bloom + `ColumnIndex` page pruning via `IoCx`.
    pub async fn build_pruned_with_schema_map(
        self,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<Plan>> {
        if self.conjuncts.is_empty() {
            return self.build_with_schema_map(metadata, schema_map);
        }
        let bloom_store = Arc::new(ParquetBloomStore::new(
            self.object_id,
            Arc::clone(&metadata),
        ));
        let rg_indices: Vec<usize> = match self.surviving_row_groups {
            Some(ref rgs) => rgs.clone(),
            None => (0..metadata.num_row_groups()).collect(),
        };
        let mut live_per_rg = Vec::with_capacity(rg_indices.len());
        for &rg_idx in &rg_indices {
            if rg_idx >= metadata.num_row_groups() {
                continue;
            }
            let zones = ParquetZoneSource::new(
                rg_idx,
                Arc::clone(&metadata),
                schema_map.clone(),
                self.session.clone(),
                Arc::clone(&bloom_store),
            );
            let live = zones.prune(&self.conjuncts, io).await?;
            if !live.is_empty() {
                live_per_rg.push((rg_idx, Some(live), Some(zones.shared_cache())));
            }
        }
        self.build_from_live_rgs(metadata, schema_map, bloom_store, live_per_rg)
    }

    /// Lowers an already-decoded `Arc<ParquetMetaData>` into `scandal::Plan`.
    pub fn build(self, metadata: Arc<ParquetMetaData>) -> VortexResult<Arc<Plan>> {
        let schema_map =
            ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &self.session)?;
        self.build_with_schema_map(metadata, schema_map)
    }

    /// Lowers `metadata` with a precomputed `ParquetSchemaMap` into `scandal::Plan`.
    pub fn build_with_schema_map(
        self,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
    ) -> VortexResult<Arc<Plan>> {
        let bloom_store = Arc::new(ParquetBloomStore::new(
            self.object_id,
            Arc::clone(&metadata),
        ));
        let rg_indices: Vec<usize> = match self.surviving_row_groups {
            Some(ref rgs) => rgs.clone(),
            None => (0..metadata.num_row_groups()).collect(),
        };
        let mut live_per_rg = Vec::with_capacity(rg_indices.len());
        for rg_idx in rg_indices {
            if rg_idx >= metadata.num_row_groups() {
                continue;
            }
            if self.conjuncts.is_empty() {
                live_per_rg.push((rg_idx, None, None));
            } else {
                let zones = ParquetZoneSource::new(
                    rg_idx,
                    Arc::clone(&metadata),
                    schema_map.clone(),
                    self.session.clone(),
                    Arc::clone(&bloom_store),
                );
                let live = zones.prune_pages_sync(&self.conjuncts)?;
                if !live.is_empty() {
                    live_per_rg.push((rg_idx, Some(live), Some(zones.shared_cache())));
                }
            }
        }
        self.build_from_live_rgs(metadata, schema_map, bloom_store, live_per_rg)
    }

    fn build_from_live_rgs(
        self,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        bloom_store: Arc<ParquetBloomStore>,
        live_per_rg: Vec<(usize, Option<RowSet>, Option<stats::RowGroupZoneCache>)>,
    ) -> VortexResult<Arc<Plan>> {
        let arrow_meta = schema_map.arrow_metadata().clone();
        let effective_file_len = self.file_len.unwrap_or(u64::MAX);
        let next_share_id = Arc::new(AtomicU64::new(1));

        let num_surviving_rgs = live_per_rg.len();
        let mut rg_plans = Vec::with_capacity(num_surviving_rgs);
        let mut total_rows = 0u64;

        for (rg_idx, live_opt, cache_opt) in live_per_rg {
            let rg_rows = u64::try_from(metadata.row_group(rg_idx).num_rows()).unwrap_or(0);
            if rg_rows == 0 {
                continue;
            }

            let rg_zone_cache = cache_opt.unwrap_or_default();
            let shared_dicts = Arc::new(SharedRowGroupDictCache::new());
            let windows = self.compute_row_group_windows(
                &metadata,
                &schema_map,
                rg_idx,
                rg_rows,
                live_opt.as_ref(),
                num_surviving_rgs,
            );
            if windows.is_empty() {
                continue;
            }

            for win in windows {
                let win_len = win.end.saturating_sub(win.start);
                if win_len == 0 {
                    continue;
                }
                total_rows = total_rows.saturating_add(win_len);

                let zones = Arc::new(ParquetZoneSource::new_for_windows_with_cache(
                    rg_idx,
                    std::slice::from_ref(&win),
                    Arc::clone(&metadata),
                    schema_map.clone(),
                    self.session.clone(),
                    Arc::clone(&bloom_store),
                    rg_zone_cache.clone(),
                ));

                let table = ParquetRowGroupFieldTable::new(
                    self.object_id,
                    effective_file_len,
                    rg_idx,
                    rg_rows,
                    win,
                    Arc::clone(&metadata),
                    arrow_meta.clone(),
                    schema_map.clone(),
                    self.session.clone(),
                    Arc::clone(&next_share_id),
                    Arc::clone(&shared_dicts),
                )
                .with_sorted_key_col(self.sorted_key_col)
                .with_dict_pushdown_cols(self.dict_pushdown_cols.clone())
                .with_dynamic_zone_source(
                    (!self.dynamic_zone_cols.is_empty()).then(|| Arc::clone(&zones)),
                    self.dynamic_zone_cols.clone(),
                );

                let data_plan = Arc::new(Plan::Struct {
                    row_count: win_len,
                    fields: Arc::new(table),
                });

                rg_plans.push(Arc::new(Plan::Indexed {
                    data: data_plan,
                    evidence: zones,
                }));
            }
        }

        if rg_plans.is_empty() {
            return Ok(Arc::new(Plan::Struct {
                row_count: 0,
                fields: Arc::new(EmptyFieldTable {
                    dtype: schema_map.vortex_dtype().clone(),
                }),
            }));
        }

        if rg_plans.len() == 1
            && let Some(only) = rg_plans.pop()
        {
            return Ok(only);
        }

        Ok(Arc::new(Plan::Concat {
            row_count: total_rows,
            dtype: schema_map.vortex_dtype().clone(),
            children: rg_plans,
        }))
    }

    /// Partitions a seekable RowGroup (`OffsetIndex` present) into parallel morsel windows over
    /// `live_rows` so 1..16 workers scale across single-RowGroup files while skipping pruned pages!
    /// Never splits a RowGroup lacking `OffsetIndex` (`SeekGranularity::RowGroup`, `R15`).
    #[allow(clippy::single_range_in_vec_init)]
    fn compute_row_group_windows(
        &self,
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        rg_idx: usize,
        rg_rows: u64,
        live_rows: Option<&RowSet>,
        num_surviving_rgs: usize,
    ) -> Vec<Range<u64>> {
        let Some(pi) = metadata.page_index() else {
            return vec![0..rg_rows];
        };
        let rg = metadata.row_group(rg_idx);
        let num_cols = rg.num_columns();
        if num_cols == 0 {
            return vec![0..rg_rows];
        }

        // For sorted `SemiJoin`, cut RowGroup windows at `sorted_key_col`'s exact `OffsetIndex`
        // page boundaries so every non-empty key page is an independently addressable zone in `ZoneGallop`!
        if self.page_granular_key_zones
            && live_rows.is_none()
            && let Some(key_col) = self.sorted_key_col
            && let Some(leaf_r) = schema_map.leaf_range(key_col)
            && leaf_r.len() == 1
            && let Some(oi) = pi.offset_index(rg_idx, leaf_r.start)
            && let Some(key_pages) = ParquetStatsExtractor::compute_page_row_ranges(oi, rg_rows)
        {
            let non_empty: Vec<Range<u64>> = key_pages
                .iter()
                .filter(|r| r.start < r.end)
                .cloned()
                .collect();
            if !non_empty.is_empty() {
                return non_empty;
            }
        }

        // Anchor morsel cuts on the heaviest indexed column (`uncompressed_size`) with `> 1` pages
        // so high-compression Zstd/Snappy string pages (e.g. ClickBench `URL`, `37.7 MiB` uncompressed
        // vs `518 KiB` compressed) are never split across workers and decompressed twice (`#151`, `#196`)!
        let mut best_multi: Option<(i64, Arc<[Range<u64>]>)> = None;
        let mut fallback_single: Option<Arc<[Range<u64>]>> = None;
        let mut max_col_values = rg_rows;
        for c in 0..num_cols {
            if let Some(oi) = pi.offset_index(rg_idx, c) {
                if oi.page_locations().is_empty() {
                    return vec![0..rg_rows];
                }
                let col_vals = u64::try_from(rg.column(c).num_values()).unwrap_or(0);
                if col_vals > max_col_values {
                    max_col_values = col_vals;
                }
                if let Some(ranges) = ParquetStatsExtractor::compute_page_row_ranges(oi, rg_rows) {
                    if ranges.len() > 1 {
                        let weight = rg
                            .column(c)
                            .uncompressed_size()
                            .max(rg.column(c).compressed_size());
                        if best_multi
                            .as_ref()
                            .is_none_or(|(best_w, _)| weight > *best_w)
                        {
                            best_multi = Some((weight, ranges));
                        }
                    } else if fallback_single.is_none() {
                        fallback_single = Some(ranges);
                    }
                }
            }
        }
        let Some(pages) = best_multi.map(|(_, r)| r).or(fallback_single) else {
            return vec![0..rg_rows];
        };

        let base_runs: Vec<Range<u64>> = match live_rows {
            Some(rs) => {
                if rs.is_empty() {
                    return Vec::new();
                }
                rs.to_runs_vec()
            }
            None => vec![0..rg_rows],
        };

        let Some(target) = self.target_morsel_rows else {
            return base_runs;
        };
        if target == 0 || pages.len() <= 1 {
            return base_runs;
        }
        let fanout = (max_col_values / rg_rows.max(1)).max(1);
        // When a Parquet file already has >= 16 surviving RowGroups and no nested list fanout
        // (matching `formats/vortex/mod.rs:219`), preserve whole RowGroup runs without sub-splitting!
        if !self.custom_morsel_rows && num_surviving_rgs >= 16 && fanout == 1 {
            return base_runs;
        }
        let min_parent_rows = (65_536 / fanout).clamp(1, 256);
        let effective_target = (target / fanout).max(min_parent_rows);

        let mut windows = Vec::new();
        for run in base_runs {
            if run.end.saturating_sub(run.start) <= effective_target {
                windows.push(run);
                continue;
            }
            let mut cur_start = run.start;
            for p in pages.iter() {
                let cut = p.end;
                if cut > cur_start
                    && cut < run.end
                    && cut.saturating_sub(cur_start) >= effective_target
                {
                    windows.push(cur_start..cut);
                    cur_start = cut;
                }
            }
            if cur_start < run.end {
                windows.push(cur_start..run.end);
            }
        }
        windows
    }
}

/// Sans-IO & `ObjectStore` I/O pump helpers driving `IoScheduler` for Parquet scans.
pub struct ParquetIoPump;

impl ParquetIoPump {
    /// Synchronously satisfies all queued `PhysicalRead`s in `scheduler` from an in-memory `Bytes` buffer.
    /// Returns `(reads_completed, total_bytes_transferred)`.
    pub fn pump_in_memory(scheduler: &IoScheduler, file_bytes: &Bytes) -> (usize, u64) {
        let mut reads = Vec::new();
        scheduler.take_reads(usize::MAX, &mut reads);
        let count = reads.len();
        let mut transferred = 0u64;
        let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);

        for pr in reads {
            let res = Self::slice_bytes_read(file_bytes, total_len, &pr.read);
            if let Ok(ref r) = res {
                transferred = transferred.saturating_add(u64::try_from(r.bytes.len()).unwrap_or(0));
            }
            scheduler.complete(pr.id, res);
        }
        (count, transferred)
    }

    fn slice_bytes_read(
        file_bytes: &Bytes,
        total_len: u64,
        read: &ByteRead,
    ) -> Result<ReadResult, Arc<VortexError>> {
        let (start, end, align) = match *read {
            ByteRead::Range {
                offset,
                len,
                alignment,
            } => (offset, offset.saturating_add(u64::from(len)), alignment),
            ByteRead::Suffix { len } => {
                let actual = u64::from(len).min(total_len);
                (total_len - actual, total_len, read.alignment())
            }
        };
        let s = usize::try_from(start).map_err(|e| Arc::new(vortex_error::vortex_err!("{e}")))?;
        let e = usize::try_from(end).map_err(|e| Arc::new(vortex_error::vortex_err!("{e}")))?;
        if e > file_bytes.len() || s > e {
            return Err(Arc::new(vortex_error::vortex_err!(
                "Out-of-bounds Parquet read {s}..{e} (len = {})",
                file_bytes.len()
            )));
        }
        let slice = file_bytes.slice(s..e);
        let bb = ByteBuffer::from(slice).aligned(align);
        Ok(ReadResult::new(BufferHandle::new_host(bb), Some(total_len)))
    }

    /// Executes up to `max_in_flight` queued `PhysicalRead`s concurrently against `store`.
    pub async fn pump_object_store_once(
        scheduler: &IoScheduler,
        store: &Arc<dyn ObjectStore>,
        max_in_flight: usize,
    ) -> usize {
        let mut reads = Vec::new();
        scheduler.take_reads(max_in_flight, &mut reads);
        if reads.is_empty() {
            return 0;
        }
        let mut futs = FuturesUnordered::new();
        for pr in reads {
            let store = Arc::clone(store);
            futs.push(async move {
                let res = Self::exec_store_read(&store, &pr).await;
                (pr.id, res)
            });
        }
        let mut done = 0usize;
        while let Some((id, res)) = futs.next().await {
            scheduler.complete(id, res);
            done += 1;
        }
        done
    }

    async fn exec_store_read(
        store: &Arc<dyn ObjectStore>,
        pr: &PhysicalRead,
    ) -> Result<ReadResult, Arc<VortexError>> {
        let path = ObjectPath::parse(pr.identity.location.as_ref())
            .map_err(|e| Arc::new(vortex_err!("{e}")))?;
        match pr.read {
            ByteRead::Range {
                offset,
                len,
                alignment,
            } => {
                let end = offset.saturating_add(u64::from(len));
                let bytes = store
                    .get_range(&path, offset..end)
                    .await
                    .map_err(|e| Arc::new(vortex_err!("{e}")))?;
                let bb = ByteBuffer::from(bytes).aligned(alignment);
                Ok(ReadResult::new(BufferHandle::new_host(bb), None))
            }
            ByteRead::Suffix { len } => {
                let meta = store
                    .head(&path)
                    .await
                    .map_err(|e| Arc::new(vortex_err!("{e}")))?;
                let actual = u64::from(len).min(meta.size);
                let start = meta.size - actual;
                let bytes = store
                    .get_range(&path, start..meta.size)
                    .await
                    .map_err(|e| Arc::new(vortex_err!("{e}")))?;
                let bb = ByteBuffer::from(bytes).aligned(pr.read.alignment());
                Ok(ReadResult::new(BufferHandle::new_host(bb), Some(meta.size)))
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::task::{Context, Poll, Waker};

    use arrow_array::{
        ArrayRef as ArrowArrayRef, Decimal128Array, FixedSizeBinaryArray, FixedSizeListArray,
        Float64Array, Int8Array, Int32Array, ListArray, RecordBatch, StringArray, StructArray,
    };
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::extension::{Json, Uuid};
    use arrow_schema::{DataType, Field, Fields, Schema};
    use bytes::Bytes;
    use parquet::arrow::ArrowWriter;
    use parquet::basic::{ColumnOrder, Compression, Encoding};
    use parquet::data_type::Int96;
    use parquet::file::metadata::ParquetMetaDataReader;
    use parquet::file::page_index::offset_index::OffsetIndexMetaData;
    use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
    use parquet::file::statistics::Statistics;
    use parquet::file::writer::SerializedFileWriter;
    use parquet::schema::parser::parse_message_type;
    use parquet::variant::{VariantArrayBuilder, VariantBuilderExt};
    use vortex_array::VortexSessionExecute;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::scalar::Scalar;
    use vortex_arrow::ArrowSessionExt;
    use vortex_error::{VortexResult, vortex_err};

    use scandal::compile::Blueprint;
    use scandal::io::{CoalesceConfig, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
    use scandal::morsel::{CanonicalSlots, ColumnCache};
    use scandal::plan::{
        ColMask, CompareOperator, EvalCx, FieldId, FloatOrder, LeafNode, NestedNode, Plan,
        ReadBuffers, RowSet, ScalarCompareMode, SeekGranularity, bound,
    };
    use scandal::scan::{OrderMode, Progress, Scan};

    use super::{
        ParquetBloomStore, ParquetIoPump, ParquetMetadataLoader, ParquetPlanBuilder,
        ParquetSchemaMap, ParquetSession, ParquetStatsExtractor, ParquetZoneSource, ShreddedPack,
        is_all_dictionary_encoded,
    };

    /// Drives an async sans-IO future to completion against an in-memory `Bytes` buffer via `ParquetIoPump`.
    fn run_sans_io<T, F: std::future::Future<Output = VortexResult<T>>>(
        scheduler: &IoScheduler,
        file_bytes: &Bytes,
        fut: F,
    ) -> VortexResult<(T, usize, u64)> {
        let mut pinned = Box::pin(fut);
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        let mut total_gets = 0usize;
        let mut total_bytes = 0u64;
        for _ in 0..1024 {
            match pinned.as_mut().poll(&mut cx) {
                Poll::Ready(res) => return Ok((res?, total_gets, total_bytes)),
                Poll::Pending => {
                    let (g, b) = ParquetIoPump::pump_in_memory(scheduler, file_bytes);
                    total_gets += g;
                    total_bytes += b;
                }
            }
        }
        vortex_error::vortex_bail!("Sans-IO future did not resolve within 1024 pump steps")
    }

    #[test]
    fn two_phase_metadata_prunes_row_groups_and_skips_unneeded_page_indexes() -> VortexResult<()> {
        // Build 3 row groups of 100 rows each: RG0=[0..100), RG1=[1000..1100), RG2=[2000..2100),
        // with 3 columns (c0 filter, c1 projected, c2 unprojected heavy string).
        let schema = Arc::new(Schema::new(vec![
            Field::new("k", DataType::Int32, false),
            Field::new("v", DataType::Int32, false),
            Field::new("unused_heavy", DataType::Utf8, false),
        ]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(100))
            .set_data_page_row_count_limit(25)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props))
            .map_err(super::metadata::pq_err)?;
        for base in [0_i32, 1000, 2000] {
            let k = Int32Array::from_iter_values(base..base + 100);
            let v = Int32Array::from_iter_values((base..base + 100).map(|x| x * 2));
            let s =
                StringArray::from_iter_values((0..100).map(|i| format!("payload_{base}_{i:064}")));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(k), Arc::new(v), Arc::new(s)],
            )
            .map_err(|e| vortex_err!("{e}"))?;
            writer.write(&batch).map_err(super::metadata::pq_err)?;
        }
        writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(out);
        let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-two-phase"),
            16,
            Some(CoalesceConfig::nvme()),
            Some(file_len),
        ));
        let scope = scheduler.scope();
        let mut io_sess = scheduler.session(&scope);
        let session = ParquetSession::new();

        // Filter: k >= 950 && k <= 1200 -> ONLY RowGroup 1 survives! Project ONLY col 1 (`v`).
        let root_dt = vortex_array::dtype::DType::struct_(
            [
                (
                    "k",
                    vortex_array::dtype::DType::Primitive(
                        vortex_array::dtype::PType::I32,
                        vortex_array::dtype::Nullability::NonNullable,
                    ),
                ),
                (
                    "v",
                    vortex_array::dtype::DType::Primitive(
                        vortex_array::dtype::PType::I32,
                        vortex_array::dtype::Nullability::NonNullable,
                    ),
                ),
                (
                    "unused_heavy",
                    vortex_array::dtype::DType::Utf8(vortex_array::dtype::Nullability::NonNullable),
                ),
            ],
            vortex_array::dtype::Nullability::NonNullable,
        );
        let pred = bound::and(
            bound::gt_eq(bound::col("k", root_dt.clone()), bound::lit(950_i32)),
            bound::lt_eq(bound::col("k", root_dt.clone()), bound::lit(1200_i32)),
        );
        let proj_cols = ColMask::from_indices(vec![FieldId(1)]);
        let bp = Blueprint::compile(&root_dt, Some(pred), proj_cols.clone())?;

        let loader = ParquetMetadataLoader::new(obj_id, file_len).with_tail_prefetch(0);
        let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_sess, Some(&scope));
        let ((meta, _map, surviving), _gets, _bytes) = run_sans_io(
            &scheduler,
            &file_bytes,
            loader.load_pruned(&proj_cols, &bp.conjuncts, &session, &mut io_cx),
        )?;

        assert_eq!(
            surviving,
            vec![1],
            "Only RowGroup 1 should survive min/max pruning"
        );
        let pi = meta
            .page_index()
            .ok_or_else(|| vortex_error::vortex_err!("Expected selective PageIndex"))?;

        // RG 0 & RG 2 must NOT have any loaded ColumnIndex or OffsetIndex!
        assert!(pi.column_index(0, 0).is_none());
        assert!(pi.offset_index(0, 1).is_none());
        assert!(pi.column_index(2, 0).is_none());
        // Unprojected col 2 (`unused_heavy`) in surviving RG 1 must NOT have ColumnIndex or OffsetIndex!
        assert!(pi.column_index(1, 2).is_none());
        assert!(pi.offset_index(1, 2).is_none());
        // Surviving RG 1 has ColumnIndex for filter col 0 and OffsetIndex for cols 0 & 1!
        assert!(pi.column_index(1, 0).is_some());
        assert!(pi.offset_index(1, 0).is_some());
        assert!(pi.offset_index(1, 1).is_some());
        Ok(())
    }

    #[test]
    fn statistics_converter_gotchas_and_ieee754_float_pruning_without_nan_count() -> VortexResult<()>
    {
        // 1. Guard 4: Empty `OffsetIndex` must return `None` without panicking (`last().unwrap()`).
        let empty_oi = OffsetIndexMetaData {
            page_locations: Vec::new(),
            unencoded_byte_array_data_bytes: None,
        };
        assert!(ParquetStatsExtractor::compute_page_row_ranges(&empty_oi, 100).is_none());

        // 2. Write a Parquet file with:
        //    - col 0 (`f_pos_zero`): [+0.0, 5.0] (no nan_count / or omitted null_count if disabled)
        //    - col 1 (`f_with_nan`): [1.0, f64::NAN, 3.0]
        //    - col 2 (`f_clean`): [10.0, 20.0]
        let schema = Arc::new(Schema::new(vec![
            Field::new("f_pos_zero", DataType::Float64, true),
            Field::new("f_with_nan", DataType::Float64, true),
            Field::new("f_clean", DataType::Float64, false),
        ]));
        let props = WriterProperties::builder()
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props))
            .map_err(super::metadata::pq_err)?;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Float64Array::from(vec![
                    Some(0.0_f64),
                    Some(2.5_f64),
                    Some(5.0_f64),
                ])),
                Arc::new(Float64Array::from(vec![
                    Some(1.0_f64),
                    Some(f64::NAN),
                    Some(3.0_f64),
                ])),
                Arc::new(Float64Array::from(vec![10.0_f64, 20.0_f64, 15.0_f64])),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(super::metadata::pq_err)?;
        writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(buf);

        let raw_meta = ParquetMetaDataReader::new()
            .parse_and_finish(&file_bytes)
            .map_err(super::metadata::pq_err)?;

        // Craft custom metadata testing:
        // - omitted `null_count` (`None` -> must stay `None`, NOT `Some(0)`!),
        // - omitted `nan_count` (`None` -> `CompareMode::Float` STILL prunes `f_clean < 5.0`!),
        // - `is_min_max_deprecated() == true` (`old_format = true` -> suppressed!),
        // - `NaN` min bound -> suppressed!
        let mut rg_builder = raw_meta.row_group(0).clone().into_builder();
        // Col 0: `+0.0` min, omitted null_count, omitted nan_count
        let c0_descr = raw_meta.row_group(0).column(0).column_descr_ptr();
        let c0_stats = Statistics::double(Some(0.0_f64), Some(5.0_f64), None, None, false);
        let c0_meta = raw_meta
            .row_group(0)
            .column(0)
            .clone()
            .into_builder()
            .set_statistics(c0_stats)
            .build()
            .map_err(super::metadata::pq_err)?;

        // Col 1: corrupt `NaN` min bound
        let c1_stats = Statistics::double(Some(f64::NAN), Some(3.0_f64), None, Some(0), false);
        let c1_meta = raw_meta
            .row_group(0)
            .column(1)
            .clone()
            .into_builder()
            .set_statistics(c1_stats)
            .build()
            .map_err(super::metadata::pq_err)?;

        // Col 2: `[10.0, 20.0]` with `nan_count = None` (simulating writers omitting `nan_count`)
        let c2_stats = Statistics::double(Some(10.0_f64), Some(20.0_f64), None, Some(0), false);
        let c2_meta = raw_meta
            .row_group(0)
            .column(2)
            .clone()
            .into_builder()
            .set_statistics(c2_stats)
            .build()
            .map_err(super::metadata::pq_err)?;
        let _ = c0_descr;

        rg_builder = rg_builder.set_column_metadata(vec![c0_meta, c1_meta, c2_meta]);
        let patched_rg = rg_builder.build().map_err(super::metadata::pq_err)?;
        let patched_meta = Arc::new(
            raw_meta
                .clone()
                .into_builder()
                .set_row_groups(vec![patched_rg])
                .build(),
        );

        let session = ParquetSession::new();
        let schema_map = ParquetSchemaMap::try_new(
            &patched_meta,
            parquet::arrow::arrow_reader::ArrowReaderOptions::new(),
            &session,
        )?;

        let st0 = ParquetStatsExtractor::extract_row_group_stats(
            &patched_meta,
            &schema_map,
            FieldId(0),
            &session,
        )?
        .ok_or_else(|| vortex_error::vortex_err!("missing st0"))?;
        // Gotcha 1 verified: missing null_count stays `None`, NOT `Some(0)`!
        assert_eq!(st0[0].null_count, None);
        // Signed-zero widening verified: `+0.0` min widened to `-0.0`!
        let min_bits = st0[0]
            .min
            .as_ref()
            .and_then(|s| s.as_primitive_opt()?.pvalue())
            .and_then(|p| match p {
                vortex_array::scalar::PValue::F64(v) => Some(v.to_bits()),
                _ => None,
            });
        assert_eq!(min_bits, Some((-0.0_f64).to_bits()));

        // NaN bound rejection verified:
        let st1 = ParquetStatsExtractor::extract_row_group_stats(
            &patched_meta,
            &schema_map,
            FieldId(1),
            &session,
        )?
        .ok_or_else(|| vortex_error::vortex_err!("missing st1"))?;
        assert!(st1[0].min.is_none() && st1[0].max.is_none());

        // IEEE-754 `FloatOrder::Ieee754` pruning WITHOUT `NanCount` verified (`f_clean < 5.0` falsifies `[10.0, 20.0]`)!
        let st2 = ParquetStatsExtractor::extract_row_group_stats(
            &patched_meta,
            &schema_map,
            FieldId(2),
            &session,
        )?
        .ok_or_else(|| vortex_error::vortex_err!("missing st2"))?;
        assert_eq!(st2[0].nan_count, None);
        let root_dt = schema_map.vortex_dtype().clone();
        let float_lt_pred = bound::compare_with_mode(
            CompareOperator::Lt,
            ScalarCompareMode::new(FloatOrder::Ieee754),
            bound::col("f_clean", root_dt.clone()),
            bound::lit(5.0_f64),
        );
        let bp_flt = Blueprint::compile(&root_dt, Some(float_lt_pred), ColMask::all())?;
        let surv = ParquetStatsExtractor::prune_row_groups(
            &patched_meta,
            &schema_map,
            &bp_flt.conjuncts,
            &session,
        )?;
        assert!(
            surv.is_empty(),
            "IEEE-754 FloatOrder::Ieee754 must prune [10.0, 20.0] on < 5.0 even without NanCount!"
        );

        // Deprecated v1 stats (`old_format = true`) and `ColumnOrder::UNDEFINED` on BYTE_ARRAY must be suppressed!
        let dep_stats = Statistics::double(Some(10.0), Some(20.0), None, Some(0), true);
        let dep_c2 = raw_meta
            .row_group(0)
            .column(2)
            .clone()
            .into_builder()
            .set_statistics(dep_stats)
            .build()
            .map_err(super::metadata::pq_err)?;
        let dep_rg = raw_meta
            .row_group(0)
            .clone()
            .into_builder()
            .set_column_metadata(vec![
                raw_meta.row_group(0).column(0).clone(),
                raw_meta.row_group(0).column(1).clone(),
                dep_c2,
            ])
            .build()
            .map_err(super::metadata::pq_err)?;
        let dep_meta = Arc::new(raw_meta.into_builder().set_row_groups(vec![dep_rg]).build());
        let st_dep = ParquetStatsExtractor::extract_row_group_stats(
            &dep_meta,
            &schema_map,
            FieldId(2),
            &session,
        )?
        .ok_or_else(|| vortex_error::vortex_err!("missing st_dep"))?;
        assert!(st_dep[0].min.is_none() && !st_dep[0].is_exact);

        let ba_schema = parse_message_type("message m { OPTIONAL BYTE_ARRAY s (UTF8); }")
            .map_err(super::metadata::pq_err)?;
        let ba_descr = parquet::schema::types::SchemaDescriptor::new(Arc::new(ba_schema));
        assert!(
            !ParquetStatsExtractor::is_column_order_sound(
                ba_descr.column(0).as_ref(),
                Some(ColumnOrder::UNDEFINED)
            ),
            "BYTE_ARRAY with ColumnOrder::UNDEFINED must be rejected"
        );
        Ok(())
    }

    #[test]
    fn bloom_filter_1rtt_and_2rtt_arrow_sbbf_and_signed_zero_pruning() -> VortexResult<()> {
        // Test logical `Int8` stored physically as `INT32` + `Float64` `-0.0` signed-zero safety!
        let schema = Arc::new(Schema::new(vec![
            Field::new("tiny", DataType::Int8, false),
            Field::new("flt", DataType::Float64, false),
        ]));
        let props = WriterProperties::builder()
            .set_bloom_filter_enabled(true)
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props))
            .map_err(super::metadata::pq_err)?;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int8Array::from(vec![10_i8, 20_i8, 30_i8])),
                Arc::new(Float64Array::from(vec![-0.0_f64, 42.0_f64, 99.0_f64])),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(super::metadata::pq_err)?;
        writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(out);

        let meta_1rtt = Arc::new(
            ParquetMetaDataReader::new()
                .parse_and_finish(&file_bytes)
                .map_err(super::metadata::pq_err)?,
        );
        // Build a 2-RTT variant with `bloom_filter_length = None` to exercise `SbbfPushDecoder` header->bitset!
        let c0_no_len = meta_1rtt
            .row_group(0)
            .column(0)
            .clone()
            .into_builder()
            .set_bloom_filter_length(None)
            .build()
            .map_err(super::metadata::pq_err)?;
        let rg_2rtt = meta_1rtt
            .row_group(0)
            .clone()
            .into_builder()
            .set_column_metadata(vec![c0_no_len, meta_1rtt.row_group(0).column(1).clone()])
            .build()
            .map_err(super::metadata::pq_err)?;
        let meta_2rtt = Arc::new(
            (*meta_1rtt)
                .clone()
                .into_builder()
                .set_row_groups(vec![rg_2rtt])
                .build(),
        );

        let session = ParquetSession::new();
        let schema_map = ParquetSchemaMap::try_new(
            &meta_2rtt,
            parquet::arrow::arrow_reader::ArrowReaderOptions::new(),
            &session,
        )?;
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-bloom"),
            16,
            None,
            Some(u64::try_from(file_bytes.len()).unwrap_or(0)),
        ));
        let scope = scheduler.scope();
        let mut io_sess = scheduler.session(&scope);
        let bloom_store = Arc::new(ParquetBloomStore::new(obj_id, Arc::clone(&meta_2rtt)));
        let root_dt = schema_map.vortex_dtype().clone();
        let zone_src =
            ParquetZoneSource::new(0, Arc::clone(&meta_2rtt), schema_map, session, bloom_store);

        // `tiny == 25` sits INSIDE min..max `[10, 30]`, so min/max CANNOT prune it — ONLY 2-RTT `ArrowSbbf` prunes it!
        let eq_absent = bound::eq(bound::col("tiny", root_dt.clone()), bound::lit(25_i8));
        let bp_absent = Blueprint::compile(&root_dt, Some(eq_absent), ColMask::all())?;
        let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_sess, Some(&scope));
        let ((falsified, _), gets, _) = run_sans_io(
            &scheduler,
            &file_bytes,
            zone_src.eval_conjunct_row_sets(&bp_absent.conjuncts[0], &mut io_cx),
        )?;
        assert_eq!(
            falsified,
            RowSet::from_range(0..3),
            "Bloom filter must prune in-range missing value 25"
        );
        assert_eq!(
            gets, 2,
            "Missing bloom_filter_length must complete in 2-RTT header+bitset reads"
        );

        // `flt == +0.0` (FloatOrder::Ieee754) MUST NOT prune a chunk containing `-0.0`!
        let eq_pos_zero = bound::compare_with_mode(
            CompareOperator::Eq,
            ScalarCompareMode::new(FloatOrder::Ieee754),
            bound::col("flt", root_dt.clone()),
            bound::lit(0.0_f64),
        );
        let bp_zero = Blueprint::compile(&root_dt, Some(eq_pos_zero), ColMask::all())?;
        let mut io_cx2 = scandal::plan::IoCx::new(&scheduler, &mut io_sess, Some(&scope));
        let ((falsified_zero, _), _, _) = run_sans_io(
            &scheduler,
            &file_bytes,
            zone_src.eval_conjunct_row_sets(&bp_zero.conjuncts[0], &mut io_cx2),
        )?;
        assert!(
            falsified_zero.is_empty(),
            "Bloom filter must check both +0.0 and -0.0 under FloatOrder::Ieee754!"
        );
        Ok(())
    }

    #[test]
    fn r18_dict_gate_zero_codes_io_and_eager_special_encodings() -> VortexResult<()> {
        // Test:
        // - col 0 (`pure_dict`): low-cardinality strings -> 100% dict pages -> `Plan::Dict` (`0` data-page I/O on `values`!)
        // - col 1 (`mixed_dict_fallback`): tiny 64B dict cap -> switches dict->PLAIN mid-chunk -> MUST NOT lower to `Plan::Dict`!
        // - col 2 (`delta_i32`): `DELTA_BINARY_PACKED`
        // - col 3 (`bss_f64`): `BYTE_STREAM_SPLIT`
        // - col 4 (`be_dec`): BE `FIXED_LEN_BYTE_ARRAY` Decimal128(18, 4)
        // - col 5 (`nullable_plain`): nullable `PLAIN` Int32
        // Also disable page index (`EnabledStatistics::Chunk`) to verify `SeekGranularity::RowGroup`!
        let schema = Arc::new(Schema::new(vec![
            Field::new("pure_dict", DataType::Utf8, false),
            Field::new("mixed_dict_fallback", DataType::Utf8, false),
            Field::new("delta_i32", DataType::Int32, false),
            Field::new("bss_f64", DataType::Float64, false),
            Field::new("be_dec", DataType::Decimal128(18, 4), false),
            Field::new("nullable_plain", DataType::Int32, true),
        ]));

        let props = WriterProperties::builder()
            .set_writer_version(WriterVersion::PARQUET_2_0)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_data_page_row_count_limit(32)
            .set_column_dictionary_enabled("pure_dict".into(), true)
            .set_column_dictionary_enabled("mixed_dict_fallback".into(), true)
            .set_dictionary_page_size_limit(64)
            .set_column_dictionary_enabled("delta_i32".into(), false)
            .set_column_encoding("delta_i32".into(), Encoding::DELTA_BINARY_PACKED)
            .set_column_dictionary_enabled("bss_f64".into(), false)
            .set_column_encoding("bss_f64".into(), Encoding::BYTE_STREAM_SPLIT)
            .set_column_dictionary_enabled("be_dec".into(), false)
            .set_column_dictionary_enabled("nullable_plain".into(), false)
            .set_column_encoding("nullable_plain".into(), Encoding::PLAIN)
            .build();

        let n = 128usize;
        let pure_dict =
            StringArray::from_iter_values((0..n).map(|i| if i % 2 == 0 { "A" } else { "B" }));
        let mixed_dict = StringArray::from_iter_values(
            (0..n).map(|i| format!("unique_long_string_entry_{i:032}")),
        );
        let delta_i32 = Int32Array::from_iter_values((0..128_i32).map(|i| i * 3 - 50));
        let bss_f64 = Float64Array::from_iter_values(
            (0..n).map(|i| f64::from(u32::try_from(i).unwrap_or(0)) * 1.25),
        );
        let be_dec = Decimal128Array::from_iter_values((0..128_i128).map(|i| i * 10_005))
            .with_precision_and_scale(18, 4)
            .map_err(|e| vortex_err!("{e}"))?;
        let nullable_plain = Int32Array::from_iter((0..128_i32).map(|i| (i % 3 != 0).then_some(i)));

        let mut buf = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut buf, Arc::clone(&schema), Some(props))
            .map_err(super::metadata::pq_err)?;
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(pure_dict),
                Arc::new(mixed_dict),
                Arc::new(delta_i32),
                Arc::new(bss_f64),
                Arc::new(be_dec),
                Arc::new(nullable_plain),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(super::metadata::pq_err)?;
        writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(buf);

        // Decode metadata with `PageIndexPolicy::Skip` so `OffsetIndex` is absent -> `SeekGranularity::RowGroup`!
        let mut meta_dec = parquet::file::metadata::ParquetMetaDataPushDecoder::try_new(
            u64::try_from(file_bytes.len()).unwrap_or(0),
        )
        .map_err(super::metadata::pq_err)?
        .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Skip);
        meta_dec
            .push_range(
                0..u64::try_from(file_bytes.len()).unwrap_or(0),
                file_bytes.clone(),
            )
            .map_err(super::metadata::pq_err)?;
        let parquet::DecodeResult::Data(raw_meta) =
            meta_dec.try_decode().map_err(super::metadata::pq_err)?
        else {
            vortex_error::vortex_bail!("Expected metadata");
        };
        let meta = Arc::new(raw_meta);

        assert!(is_all_dictionary_encoded(meta.row_group(0).column(0)));
        assert!(
            !is_all_dictionary_encoded(meta.row_group(0).column(1)),
            "Dict->PLAIN fallback chunk MUST NOT report 100% dict!"
        );

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-r18"),
            16,
            Some(CoalesceConfig::nvme()),
            Some(u64::try_from(file_bytes.len()).unwrap_or(0)),
        ));
        let plan = ParquetPlanBuilder::with_default_session(obj_id).build(Arc::clone(&meta))?;

        // Inspect lowered fields in `Plan::Indexed -> Plan::Struct`:
        let Plan::Indexed { data, .. } = plan.as_ref() else {
            vortex_error::vortex_bail!("Expected Plan::Indexed");
        };
        let Plan::Struct { fields, .. } = data.as_ref() else {
            vortex_error::vortex_bail!("Expected Plan::Struct");
        };
        let all_fields = fields.fields(&[scandal::plan::FieldMask::All])?;

        // Field 0 (`pure_dict`) MUST be `Plan::Dict`, and decoding `values` alone reads ONLY the dict page (< data_page_offset)!
        let Plan::Dict { values, codes, .. } = all_fields[0].1.as_ref() else {
            vortex_error::vortex_bail!("Expected Plan::Dict for pure_dict");
        };
        let Plan::Leaf(val_leaf) = values.as_ref() else {
            vortex_error::vortex_bail!("Expected values Leaf");
        };
        let Plan::Leaf(codes_leaf) = codes.as_ref() else {
            vortex_error::vortex_bail!("Expected codes Leaf");
        };
        assert_eq!(codes_leaf.seekable_granularity(), SeekGranularity::RowGroup);
        let mut dict_reqs = Vec::new();
        val_leaf.reads(&RowSet::from_range(0..1), &mut dict_reqs);
        assert_eq!(dict_reqs.len(), 1);
        let data_off = u64::try_from(meta.row_group(0).column(0).data_page_offset()).unwrap_or(0);
        if let scandal::io::ByteRead::Range { offset, len, .. } = dict_reqs[0].target.read {
            assert_eq!(
                offset + u64::from(len),
                data_off,
                "Values leaf must read ZERO data-page bytes!"
            );
        }

        // Field 1..5 MUST be `Plan::Leaf` with `SeekGranularity::RowGroup` (no OffsetIndex).
        for (idx, (_, field_plan)) in all_fields.iter().enumerate().take(6).skip(1) {
            let Plan::Leaf(leaf) = field_plan.as_ref() else {
                vortex_error::vortex_bail!("Expected Plan::Leaf for col {idx}");
            };
            assert_eq!(leaf.seekable_granularity(), SeekGranularity::RowGroup);
        }

        // Run full 4-worker `Scan` over all 6 columns and verify all 128 rows emit cleanly!
        let bp = Arc::new(Blueprint::project_all(plan.dtype(), None));
        let scan =
            Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::RowOrdered);
        let mut workers: Vec<_> = (0..4).map(|_| scan.worker()).collect();
        let mut emitted_rows = 0usize;
        loop {
            let mut all_done = true;
            for w in &mut workers {
                match w.step()? {
                    Progress::Batch(arr) => {
                        emitted_rows += arr.len();
                        all_done = false;
                    }
                    Progress::Blocked(_) | Progress::Yield => {
                        all_done = false;
                    }
                    Progress::Done => {}
                }
            }
            let _ = ParquetIoPump::pump_in_memory(&scheduler, &file_bytes);
            if all_done {
                break;
            }
        }
        assert_eq!(emitted_rows, 128);
        Ok(())
    }

    #[test]
    fn eager_int96_timestamp_decode() -> VortexResult<()> {
        // Write a genuine legacy Parquet INT96 column via `SerializedFileWriter` and verify eager decode!
        let msg = "message schema { REQUIRED INT96 ts; }";
        let schema_type = Arc::new(parse_message_type(msg).map_err(super::metadata::pq_err)?);
        let props = Arc::new(WriterProperties::builder().build());
        let mut out = Vec::new();
        let mut file_writer = SerializedFileWriter::new(&mut out, schema_type, props)
            .map_err(super::metadata::pq_err)?;
        {
            let mut rg = file_writer
                .next_row_group()
                .map_err(super::metadata::pq_err)?;
            if let Some(mut col) = rg.next_column().map_err(super::metadata::pq_err)? {
                // Julian day 2440588 = 1970-01-01 + nanos
                let mut v1 = Int96::new();
                v1.set_data(1_000_000, 0, 2_440_588);
                let mut v2 = Int96::new();
                v2.set_data(2_000_000, 0, 2_440_588);
                col.typed::<parquet::data_type::Int96Type>()
                    .write_batch(&[v1, v2], None, None)
                    .map_err(super::metadata::pq_err)?;
                col.close().map_err(super::metadata::pq_err)?;
            }
            rg.close().map_err(super::metadata::pq_err)?;
        }
        file_writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(out);

        let meta = Arc::new(
            ParquetMetaDataReader::new()
                .parse_and_finish(&file_bytes)
                .map_err(super::metadata::pq_err)?,
        );
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-int96"),
            4,
            None,
            Some(u64::try_from(file_bytes.len()).unwrap_or(0)),
        ));
        let plan = ParquetPlanBuilder::with_default_session(obj_id).build(meta)?;
        let bp = Arc::new(Blueprint::project_all(plan.dtype(), None));
        let scan =
            Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::Unordered);
        let mut worker = scan.worker();
        let mut total = 0usize;
        for _ in 0..16 {
            match worker.step()? {
                Progress::Batch(arr) => total += arr.len(),
                Progress::Done => break,
                Progress::Blocked(_) | Progress::Yield => {
                    let _ = ParquetIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            }
        }
        assert_eq!(total, 2);
        Ok(())
    }

    #[test]
    fn s4_shredded_pack_50_struct_leaves_shares_dremel_cache_and_s5_fsl_skip() -> VortexResult<()> {
        // S4: `List<Struct<f_0 .. f_49>>` (50 leaves!) + S5: `FixedSizeList<f32, 64>` across multiple pages.
        let mut sub_fields = Vec::with_capacity(50);
        for c in 0..50 {
            sub_fields.push(Field::new(format!("f_{c}"), DataType::Int32, true));
        }
        let item_struct_type = DataType::Struct(Fields::from(sub_fields));
        let item_field = Arc::new(Field::new("item", item_struct_type, true));

        let fsl_item = Arc::new(Field::new("item", DataType::Float32, false));
        let schema = Arc::new(Schema::new(vec![
            Field::new("nested_50", DataType::List(Arc::clone(&item_field)), true),
            Field::new(
                "vec_fsl",
                DataType::FixedSizeList(Arc::clone(&fsl_item), 64),
                false,
            ),
        ]));

        let num_parents = 200usize;
        let elems_per_parent = 3usize;
        let total_elems = num_parents * elems_per_parent;
        let mut struct_cols: Vec<ArrowArrayRef> = Vec::with_capacity(50);
        let mut struct_fields_vec = Vec::with_capacity(50);
        for c in 0..50_i32 {
            struct_fields_vec.push(Field::new(format!("f_{c}"), DataType::Int32, true));
            struct_cols.push(Arc::new(Int32Array::from_iter_values(
                (0..i32::try_from(total_elems).unwrap_or(0)).map(|i| i + c * 1000),
            )));
        }
        let inner_struct = StructArray::new(Fields::from(struct_fields_vec), struct_cols, None);
        let offsets =
            OffsetBuffer::from_lengths(std::iter::repeat_n(elems_per_parent, num_parents));
        let list_50 = ListArray::new(item_field, offsets, Arc::new(inner_struct), None);

        let fsl_vals = arrow_array::Float32Array::from_iter_values(
            (0..u16::try_from(num_parents * 64).unwrap_or(0)).map(|i| f32::from(i) * 0.5),
        );
        let vec_fsl = FixedSizeListArray::new(fsl_item, 64, Arc::new(fsl_vals), None);

        let props = WriterProperties::builder()
            .set_compression(Compression::UNCOMPRESSED)
            .set_dictionary_enabled(false)
            .set_data_page_row_count_limit(20)
            .set_write_batch_size(20)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props))
            .map_err(super::metadata::pq_err)?;
        let full_batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(list_50), Arc::new(vec_fsl)],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        for start in (0..num_parents).step_by(20) {
            writer
                .write(&full_batch.slice(start, 20))
                .map_err(super::metadata::pq_err)?;
        }
        writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(out);
        let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

        let mut meta_dec = parquet::file::metadata::ParquetMetaDataPushDecoder::try_new(file_len)
            .map_err(super::metadata::pq_err)?;
        meta_dec
            .push_range(0..file_len, file_bytes.clone())
            .map_err(super::metadata::pq_err)?;
        let parquet::DecodeResult::Data(raw_meta) =
            meta_dec.try_decode().map_err(super::metadata::pq_err)?
        else {
            vortex_error::vortex_bail!("Expected metadata with page index");
        };
        let meta = Arc::new(raw_meta);

        let session = ParquetSession::new();
        let schema_map = ParquetSchemaMap::try_new(
            &meta,
            parquet::arrow::arrow_reader::ArrowReaderOptions::new(),
            &session,
        )?;
        let arrow_meta = parquet::arrow::arrow_reader::ArrowReaderMetadata::try_new(
            Arc::clone(&meta),
            parquet::arrow::arrow_reader::ArrowReaderOptions::new(),
        )
        .map_err(super::metadata::pq_err)?;

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-s4-s5"),
            16,
            None,
            Some(file_len),
        ));

        // 1. Verify `S4`: Decode all 50 struct sub-leaves sequentially across one `EvalCx` (`ColumnCache`),
        //    confirming Dremel offsets/sizes decode ONCE (`misses == 1`) and hit cache 49 times (`hits == 49`)!
        let nested_dtype = session
            .arrow()
            .from_arrow_field(schema_map.arrow_schema().field(0))?;
        let pack_50 = ShreddedPack::new(
            obj_id,
            0,
            200,
            0..200,
            FieldId(0),
            0..50,
            arrow_meta.clone(),
            Arc::new(schema_map.arrow_schema().field(0).clone()),
            nested_dtype,
            true,
            session.clone(),
        );

        let canonical_slots = CanonicalSlots::new();
        let mut col_cache = ColumnCache::new();
        let mut eval_cx = EvalCx::new(&canonical_slots, &mut col_cache);
        let sel_rows = RowSet::from_ranges([10..25, 140..155]);

        let mut sub_decoded = Vec::with_capacity(50);
        for sub_idx in 0..50 {
            let sub_leaf = pack_50.subfield_leaf(sub_idx)?;
            let mut reqs = Vec::new();
            sub_leaf.reads(&sel_rows, &mut reqs);
            let mut entries = Vec::with_capacity(reqs.len());
            for r in reqs {
                if let scandal::io::ByteRead::Range { offset, len, .. } = r.target.read {
                    let s = usize::try_from(offset).unwrap_or(0);
                    let e = s + usize::try_from(len).unwrap_or(0);
                    let bb = vortex_buffer::ByteBuffer::from(file_bytes.slice(s..e));
                    entries.push((r.target, vortex_array::buffer::BufferHandle::new_host(bb)));
                }
            }
            let bufs = ReadBuffers::from_entries(entries);
            let arr = sub_leaf.decode(&sel_rows, &bufs, &mut eval_cx)?;
            assert_eq!(arr.len(), 30);
            sub_decoded.push((format!("f_{sub_idx}"), arr));
        }

        assert_eq!(
            pack_50.cache_stats().misses(),
            1,
            "Dremel list shell must be cached on leaf 0"
        );
        assert_eq!(
            pack_50.cache_stats().hits(),
            49,
            "All 49 remaining struct leaves must reuse cached Dremel offsets!"
        );
        let reassembled = ShreddedPack::reassemble_shared_list_struct(sub_decoded)?;
        assert_eq!(reassembled.len(), 30);

        // Also test `NestedNode::execute` projecting ONLY K=2 of 50 sub-fields via `IoCx`!
        let scope = scheduler.scope();
        let mut io_sess = scheduler.session(&scope);
        let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_sess, Some(&scope));
        let sub_masks = ColMask::from_indices(vec![FieldId(0), FieldId(49)])
            .to_field_masks(NestedNode::dtype(&pack_50));
        let (proj_arr, _, bytes_2_of_50) = run_sans_io(
            &scheduler,
            &file_bytes,
            pack_50.execute(&sel_rows, &sub_masks, &mut io_cx),
        )?;
        assert_eq!(proj_arr.len(), 30);
        assert!(
            bytes_2_of_50 * 5 < file_len,
            "Projecting 2 of 50 sub-fields must read a tiny fraction of file bytes ({bytes_2_of_50} vs {file_len})"
        );

        // 2. Verify `S5`: `FixedSizeList<f32, 64>` with sparse `RowSet::Indices` skips unselected vector pages!
        let fsl_dtype = session
            .arrow()
            .from_arrow_field(schema_map.arrow_schema().field(1))?;
        let pack_fsl = ShreddedPack::new(
            obj_id,
            0,
            200,
            0..200,
            FieldId(1),
            50..51,
            arrow_meta,
            Arc::new(schema_map.arrow_schema().field(1).clone()),
            fsl_dtype,
            true,
            session,
        );
        let sparse_rows = RowSet::from_indices(vec![5, 185]); // Only 2 of 10 pages!
        let full_fsl_bytes =
            u64::try_from(meta.row_group(0).column(50).compressed_size()).unwrap_or(1);
        let planned = pack_fsl.planned_ranges(&sparse_rows, &[50])?;
        let fetched_fsl_bytes: u64 = planned.iter().map(|r| r.end - r.start).sum();
        assert!(
            fetched_fsl_bytes * 2 <= full_fsl_bytes,
            "S5: FixedSizeList OffsetIndex skip must read <= 50% of column bytes ({fetched_fsl_bytes} vs {full_fsl_bytes})"
        );
        Ok(())
    }

    #[test]
    fn s1_variant_and_canonical_extension_types_uuid_json() -> VortexResult<()> {
        // Build a 2-RowGroup Parquet file containing:
        // - `v` (`arrow.parquet.variant` via `VariantArrayBuilder`),
        // - `id` (`arrow.uuid` FixedSizeBinary(16)),
        // - `doc` (`arrow.json` Utf8).
        let mut vb0 = VariantArrayBuilder::new(2);
        vb0.new_object().with_field("k", 42_i32).finish();
        vb0.append_value("hello");
        let var0 = vb0.build();
        let var_field = var0.field("v").with_nullable(true);

        let mut uuid_field = Field::new("id", DataType::FixedSizeBinary(16), false);
        uuid_field
            .try_with_extension_type(Uuid)
            .map_err(|e| vortex_err!("{e}"))?;

        let mut json_field = Field::new("doc", DataType::Utf8, false);
        json_field
            .try_with_extension_type(Json::default())
            .map_err(|e| vortex_err!("{e}"))?;

        let schema = Arc::new(Schema::new(vec![var_field, uuid_field, json_field]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(2))
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props))
            .map_err(super::metadata::pq_err)?;

        let uuids0 = FixedSizeBinaryArray::try_from_iter([[1_u8; 16], [2_u8; 16]].into_iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let jsons0 = StringArray::from(vec![r#"{"a":1}"#, r#"{"a":2}"#]);
        let batch0 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                ArrowArrayRef::from(var0),
                Arc::new(uuids0),
                Arc::new(jsons0),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch0).map_err(super::metadata::pq_err)?;

        let mut vb1 = VariantArrayBuilder::new(2);
        vb1.new_object().with_field("k", 99_i32).finish();
        vb1.append_null();
        let var1 = vb1.build();
        let uuids1 = FixedSizeBinaryArray::try_from_iter([[3_u8; 16], [4_u8; 16]].into_iter())
            .map_err(|e| vortex_err!("{e}"))?;
        let jsons1 = StringArray::from(vec![r#"{"b":true}"#, r#"null"#]);
        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                ArrowArrayRef::from(var1),
                Arc::new(uuids1),
                Arc::new(jsons1),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch1).map_err(super::metadata::pq_err)?;
        writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(out);

        let meta = Arc::new(
            ParquetMetaDataReader::new()
                .parse_and_finish(&file_bytes)
                .map_err(super::metadata::pq_err)?,
        );
        let session = ParquetSession::new();
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-variant-ext"),
            16,
            Some(CoalesceConfig::object_storage()),
            Some(u64::try_from(file_bytes.len()).unwrap_or(0)),
        ));
        let plan = ParquetPlanBuilder::new(session.clone(), obj_id).build(meta)?;

        let bp = Arc::new(Blueprint::project_all(plan.dtype(), None));
        let scan =
            Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::RowOrdered);
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        for _ in 0..32 {
            match worker.step()? {
                Progress::Batch(arr) => batches.push(arr),
                Progress::Done => break,
                Progress::Blocked(_) | Progress::Yield => {
                    let _ = ParquetIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            }
        }
        let total_rows: usize = batches.iter().map(|b| b.len()).sum();
        assert_eq!(
            total_rows, 4,
            "Both Variant+UUID+JSON row groups must decode independently"
        );

        // Verify extension DTypes survived: field 0 is `DType::Variant`, fields 1 & 2 are `DType::Extension`!
        let first_st = batches[0]
            .as_opt::<vortex_array::arrays::Struct>()
            .ok_or_else(|| vortex_error::vortex_err!("Expected StructArray"))?;
        assert!(matches!(
            first_st.unmasked_field(0).dtype(),
            vortex_array::dtype::DType::Variant(_)
        ));
        assert!(matches!(
            first_st.unmasked_field(1).dtype(),
            vortex_array::dtype::DType::Extension(_)
        ));
        assert!(matches!(
            first_st.unmasked_field(2).dtype(),
            vortex_array::dtype::DType::Extension(_)
        ));

        let mut exec_ctx = session.create_execution_ctx();
        let json_val = first_st
            .unmasked_field(2)
            .execute_scalar(0, &mut exec_ctx)?;
        assert!(!json_val.is_null());
        Ok(())
    }

    #[test]
    fn selective_dict_multi_conjunct_float_and_int_filter_scan() -> VortexResult<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("l_shipdate", DataType::Int32, false),
            Field::new("l_discount", DataType::Float64, false),
            Field::new("l_quantity", DataType::Float64, false),
        ]));
        let rows = 5_000_i32;
        let shipdate =
            Int32Array::from_iter_values((0..rows).map(|i| 8000 + ((i * 2500) / rows) + (i % 7)));
        let discount = arrow_array::Float64Array::from_iter_values(
            (0..rows).map(|i| f64::from(u32::try_from(i % 11).unwrap_or(0)) * 0.01),
        );
        let quantity = arrow_array::Float64Array::from_iter_values(
            (0..rows).map(|i| 1.0 + f64::from(u32::try_from(i % 50).unwrap_or(0))),
        );
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(shipdate.clone()),
                Arc::new(discount.clone()),
                Arc::new(quantity),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;

        let mut expected = 0usize;
        for i in 0..usize::try_from(rows).unwrap_or(0) {
            if shipdate.value(i) >= 10_400 && discount.value(i) < 0.03 {
                expected += 1;
            }
        }

        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(500)
            .set_dictionary_page_size_limit(64 * 1024)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props))
            .map_err(super::metadata::pq_err)?;
        writer.write(&batch).map_err(super::metadata::pq_err)?;
        writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(out);
        let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-flt-dict"),
            16,
            Some(CoalesceConfig::nvme()),
            Some(file_len),
        ));
        let scope = scheduler.scope();
        let mut io_sess = scheduler.session(&scope);
        let session = ParquetSession::new();

        let root_dt = vortex_array::dtype::DType::struct_(
            [
                (
                    "l_shipdate",
                    vortex_array::dtype::DType::Primitive(
                        vortex_array::dtype::PType::I32,
                        vortex_array::dtype::Nullability::NonNullable,
                    ),
                ),
                (
                    "l_discount",
                    vortex_array::dtype::DType::Primitive(
                        vortex_array::dtype::PType::F64,
                        vortex_array::dtype::Nullability::NonNullable,
                    ),
                ),
                (
                    "l_quantity",
                    vortex_array::dtype::DType::Primitive(
                        vortex_array::dtype::PType::F64,
                        vortex_array::dtype::Nullability::NonNullable,
                    ),
                ),
            ],
            vortex_array::dtype::Nullability::NonNullable,
        );
        let filter = bound::and(
            bound::gt_eq(
                bound::col("l_shipdate", root_dt.clone()),
                bound::lit(10_400_i32),
            ),
            bound::compare_with_mode(
                CompareOperator::Lt,
                ScalarCompareMode::new(FloatOrder::Ieee754),
                bound::col("l_discount", root_dt.clone()),
                bound::lit(0.03_f64),
            ),
        );
        let bp = Arc::new(Blueprint::compile(
            &root_dt,
            Some(filter),
            ColMask::from_indices(vec![FieldId(0), FieldId(1), FieldId(2)]),
        )?);
        let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_sess, Some(&scope));
        let (plan, _, _) = run_sans_io(
            &scheduler,
            &file_bytes,
            ParquetPlanBuilder::new(session, obj_id)
                .with_target_morsel_rows(Some(1_000))
                .open_pruned(file_len, &bp.masks.total_cols, &bp.conjuncts, &mut io_cx),
        )?;

        let scan =
            Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::Unordered);
        let mut worker = scan.worker();
        let mut total = 0usize;
        for _ in 0..256 {
            match worker.step()? {
                Progress::Batch(arr) => total += arr.len(),
                Progress::Done => break,
                Progress::Blocked(_) | Progress::Yield => {
                    let _ = ParquetIoPump::pump_in_memory(&scheduler, &file_bytes);
                }
            }
        }
        assert_eq!(total, expected);
        Ok(())
    }

    #[test]
    fn three_tier_bloom_waterfall_skips_page_index_and_handles_u64_high_bit() -> VortexResult<()> {
        let schema = Arc::new(Schema::new(vec![
            Field::new("u64_id", DataType::UInt64, false),
            Field::new("payload", DataType::Utf8, false),
        ]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(64))
            .set_data_page_row_count_limit(16)
            .set_bloom_filter_enabled(true)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props))
            .map_err(super::metadata::pq_err)?;
        // Span `[1, u64::MAX - 1]` so min/max CANNOT prune any probe in `(1..u64::MAX - 1)` — ONLY SBBF can!
        let high_base: u64 = (1_u64 << 63) + 10_000;
        let ids: Vec<u64> = (0..64_u64)
            .map(|i| {
                if i == 0 {
                    1
                } else if i == 63 {
                    u64::MAX - 1
                } else {
                    high_base + i * 2
                }
            })
            .collect();
        let payload = StringArray::from_iter_values((0..64).map(|i| format!("row_{i:032}")));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(arrow_array::UInt64Array::from(ids)),
                Arc::new(payload),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        writer.write(&batch).map_err(super::metadata::pq_err)?;
        writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(out);
        let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-u64-bloom-waterfall"),
            16,
            Some(CoalesceConfig::nvme()),
            Some(file_len),
        ));
        let scope = scheduler.scope();
        let mut io_sess = scheduler.session(&scope);
        let session = ParquetSession::new();

        // Probe an absent odd upper-half `u64` (`>= 2^63`) inside `[min, max]`:
        // Tier-2 SBBF must reinterpret `u64 -> i64` bits, reject the RowGroup, and skip Tier-3 PageIndex!
        let absent_high_u64 = high_base + 5;
        let root_dt = vortex_array::dtype::DType::struct_(
            [
                (
                    "u64_id",
                    vortex_array::dtype::DType::Primitive(
                        vortex_array::dtype::PType::U64,
                        vortex_array::dtype::Nullability::NonNullable,
                    ),
                ),
                (
                    "payload",
                    vortex_array::dtype::DType::Utf8(vortex_array::dtype::Nullability::NonNullable),
                ),
            ],
            vortex_array::dtype::Nullability::NonNullable,
        );
        let pred = bound::eq(
            bound::col("u64_id", root_dt.clone()),
            bound::lit(absent_high_u64),
        );
        let bp = Blueprint::compile(
            &root_dt,
            Some(pred),
            ColMask::from_indices(vec![FieldId(1)]),
        )?;
        let loader = ParquetMetadataLoader::new(obj_id, file_len).with_tail_prefetch(0);
        let mut io_cx = scandal::plan::IoCx::new(&scheduler, &mut io_sess, Some(&scope));
        let ((meta, _map, surviving), _gets, _bytes) = run_sans_io(
            &scheduler,
            &file_bytes,
            loader.load_pruned(&bp.masks.project_cols, &bp.conjuncts, &session, &mut io_cx),
        )?;
        assert!(
            surviving.is_empty(),
            "Upper-half u64 SBBF probe must prune RowGroup at Tier 2!"
        );
        assert!(
            meta.page_index().is_none(),
            "Tier-2 SBBF miss must skip Tier-3 ColumnIndex/OffsetIndex I/O completely!"
        );
        Ok(())
    }

    /// Slice 2 E2E Proof #2: Deep nested Parquet `Struct` + shredded `Variant` leaf pruning via `&[FieldMask]`
    /// AND nested `FieldPath` 0-I/O `EvidenceSource::bind_zone_stat` lookup!
    #[test]
    fn nested_field_mask_prunes_parquet_struct_and_shredded_variant_leaves_with_zero_io()
    -> VortexResult<()> {
        let n = 256_usize;

        // Build `Struct { user: Struct { address: Struct { zip: Int32, street: Utf8, city: Utf8 }, bio: Utf8 }, payload: Int64 }`:
        let zip_arr = Int32Array::from_iter_values(
            (0..n).map(|i| 10_000 + i32::try_from(i).unwrap_or(0) * 3),
        );
        let street_arr =
            StringArray::from_iter_values((0..n).map(|i| format!("street_heavy_leaf_{i:064}")));
        let city_arr =
            StringArray::from_iter_values((0..n).map(|i| format!("city_heavy_leaf_{i:064}")));
        let addr_fields: arrow_schema::Fields = vec![
            Field::new("zip", DataType::Int32, false),
            Field::new("street", DataType::Utf8, false),
            Field::new("city", DataType::Utf8, false),
        ]
        .into();
        let addr_struct = arrow_array::StructArray::try_new(
            addr_fields.clone(),
            vec![Arc::new(zip_arr), Arc::new(street_arr), Arc::new(city_arr)],
            None,
        )
        .map_err(|e| vortex_err!("{e}"))?;

        let bio_arr =
            StringArray::from_iter_values((0..n).map(|i| format!("bio_heavy_leaf_{i:064}")));
        let user_fields: arrow_schema::Fields = vec![
            Field::new("address", DataType::Struct(addr_fields), false),
            Field::new("bio", DataType::Utf8, false),
        ]
        .into();
        let user_struct = arrow_array::StructArray::try_new(
            user_fields.clone(),
            vec![Arc::new(addr_struct), Arc::new(bio_arr)],
            None,
        )
        .map_err(|e| vortex_err!("{e}"))?;

        let payload_arr =
            arrow_array::Int64Array::from_iter_values((0..n).map(|i| (i as i64) * 99));

        // Also include a shredded `Variant` column (`metadata`, `value`, `typed_value: Struct { kept: Int64, dropped: Utf8 }`)!
        let var_meta_arr = arrow_array::BinaryArray::from_iter_values((0..n).map(|_| [1_u8, 0_u8]));
        let var_val_arr = arrow_array::BinaryArray::from_iter(
            (0..n).map(|i| (i % 4 == 0).then_some([0_u8, 0_u8])),
        );
        let tv_kept = arrow_array::Int64Array::from_iter_values((0..n).map(|i| (i as i64) + 500));
        let tv_dropped = StringArray::from_iter_values(
            (0..n).map(|i| format!("shredded_variant_dropped_leaf_{i:064}")),
        );
        let tv_fields: arrow_schema::Fields = vec![
            Field::new("kept", DataType::Int64, true),
            Field::new("dropped", DataType::Utf8, true),
        ]
        .into();
        let tv_struct = arrow_array::StructArray::try_new(
            tv_fields.clone(),
            vec![Arc::new(tv_kept), Arc::new(tv_dropped)],
            None,
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let var_fields: arrow_schema::Fields = vec![
            Field::new("metadata", DataType::Binary, false),
            Field::new("value", DataType::Binary, true),
            Field::new("typed_value", DataType::Struct(tv_fields), true),
        ]
        .into();
        let var_struct = arrow_array::StructArray::try_new(
            var_fields.clone(),
            vec![
                Arc::new(var_meta_arr),
                Arc::new(var_val_arr),
                Arc::new(tv_struct),
            ],
            None,
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let mut var_field = Field::new("ev", DataType::Struct(var_fields), false);
        #[allow(clippy::disallowed_types)]
        let ext_meta: std::collections::HashMap<_, _> = [(
            "ARROW:extension:name".to_string(),
            "arrow.parquet.variant".to_string(),
        )]
        .into_iter()
        .collect();
        var_field.set_metadata(ext_meta);

        let schema = Arc::new(Schema::new(vec![
            Field::new("user", DataType::Struct(user_fields), false),
            Field::new("payload", DataType::Int64, false),
            var_field,
        ]));

        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(64)
            .set_statistics_enabled(EnabledStatistics::Page)
            .build();
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(user_struct),
                Arc::new(payload_arr),
                Arc::new(var_struct),
            ],
        )
        .map_err(|e| vortex_err!("{e}"))?;
        let mut out = Vec::new();
        let mut writer = ArrowWriter::try_new(&mut out, Arc::clone(&schema), Some(props))
            .map_err(super::metadata::pq_err)?;
        writer.write(&batch).map_err(super::metadata::pq_err)?;
        writer.close().map_err(super::metadata::pq_err)?;
        let file_bytes = Bytes::from(out);
        let file_len = u64::try_from(file_bytes.len()).unwrap_or(0);

        let mut dec = parquet::file::metadata::ParquetMetaDataPushDecoder::try_new(file_len)
            .map_err(super::metadata::pq_err)?
            .with_page_index_policy(parquet::file::metadata::PageIndexPolicy::Optional);
        dec.push_range(0..file_len, file_bytes.clone())
            .map_err(super::metadata::pq_err)?;
        let parquet::DecodeResult::Data(raw_meta) =
            dec.try_decode().map_err(super::metadata::pq_err)?
        else {
            vortex_error::vortex_bail!("expected decoded ParquetMetaData");
        };
        let meta = Arc::new(raw_meta);

        // Physical leaf layout in RowGroup 0:
        // 0: user.address.zip (ALLOWED)
        // 1: user.address.street (FORBIDDEN)
        // 2: user.address.city (FORBIDDEN)
        // 3: user.bio (FORBIDDEN)
        // 4: payload (FORBIDDEN)
        // 5: ev.metadata (ALLOWED when projecting ev.kept)
        // 6: ev.value (ALLOWED when projecting ev.kept)
        // 7: ev.typed_value.kept (ALLOWED when projecting ev.kept)
        // 8: ev.typed_value.dropped (FORBIDDEN!)
        let chunk_bounds = |leaf_idx: usize| -> VortexResult<std::ops::Range<u64>> {
            let cm = meta.row_group(0).column(leaf_idx);
            let (start, len) = cm.byte_range();
            Ok(start..(start + len))
        };
        let forbidden_leaves = [1_usize, 2, 3, 4, 8];
        let mut forbidden_ranges = Vec::new();
        for &leaf_idx in &forbidden_leaves {
            forbidden_ranges.push((leaf_idx, chunk_bounds(leaf_idx)?));
        }

        let session = ParquetSession::new();

        // 1. Verify `ParquetZoneSource::zone_stats_for_path` resolves `user.address.zip` in 0 I/O!
        let schema_map = ParquetSchemaMap::try_new(
            &meta,
            parquet::arrow::arrow_reader::ArrowReaderOptions::new(),
            &session,
        )?;
        let dummy_sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let dummy_obj = dummy_sched.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-nested-zones"),
            16,
            None,
            Some(file_len),
        ));
        let bloom_store = Arc::new(ParquetBloomStore::new(dummy_obj, Arc::clone(&meta)));
        let zone_src = ParquetZoneSource::new(
            0,
            Arc::clone(&meta),
            schema_map,
            session.clone(),
            bloom_store,
        );
        let zip_path = scandal::plan::FieldPath::from_name("user")
            .push("address")
            .push("zip");
        let z0_stats = zone_src
            .zone_stats_for_path(0, &zip_path, None)
            .ok_or_else(|| vortex_err!("expected zone_stats_for_path on user.address.zip"))?;
        assert_eq!(z0_stats.min, Some(Scalar::from(10_000_i32)));
        assert_eq!(z0_stats.null_count, Some(0));

        // 2. Scan projecting `[user.address.zip, ev.kept]` with `coalesce: None` and assert 0 I/O on leaves 1, 2, 3, 4, 8!
        let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj_id = scheduler.register(ObjectSpec::new(
            ObjectIdentity::unique("pq-nested-mask-scan"),
            16,
            None,
            Some(file_len),
        ));
        let plan = ParquetPlanBuilder::new(session.clone(), obj_id)
            .with_file_len(file_len)
            .with_target_morsel_rows(Some(64))
            .build(Arc::clone(&meta))?;

        let ev_kept_path = scandal::plan::FieldPath::from_name("ev").push("kept");
        let masks = vec![
            scandal::plan::FieldMask::Exact(zip_path),
            scandal::plan::FieldMask::Exact(ev_kept_path),
        ];
        let bp = Arc::new(Blueprint::compile_masks(plan.dtype(), None, &masks)?);
        let scan =
            Scan::open_with_scheduler(plan, bp, Arc::clone(&scheduler), OrderMode::RowOrdered);
        let mut worker = scan.worker();
        let mut read_ranges = Vec::new();
        let mut batches = Vec::new();

        for _ in 0..1024_u64 {
            match worker.step()? {
                Progress::Batch(arr) => batches.push(arr),
                Progress::Yield => {}
                Progress::Blocked(_) => {
                    let mut reads = Vec::new();
                    scheduler.take_reads(64, &mut reads);
                    for rd in reads {
                        if let scandal::io::ByteRead::Range { offset, len, .. } = rd.read {
                            read_ranges.push(offset..offset + u64::from(len));
                            let s = usize::try_from(offset).unwrap_or(0);
                            let e = s + usize::try_from(len).unwrap_or(0);
                            let sliced = vortex_buffer::ByteBuffer::copy_from(&file_bytes[s..e])
                                .aligned(rd.read.alignment());
                            scheduler.complete(
                                rd.id,
                                Ok(scandal::io::ReadResult::new(
                                    vortex_array::buffer::BufferHandle::new_host(sliced),
                                    Some(file_len),
                                )),
                            );
                        }
                    }
                }
                Progress::Done => break,
            }
        }

        assert!(!read_ranges.is_empty());
        for rd in &read_ranges {
            for (leaf_idx, forb) in &forbidden_ranges {
                let overlaps = rd.start < forb.end && forb.start < rd.end;
                assert!(
                    !overlaps,
                    "Projected [user.address.zip, ev.kept] MUST issue 0 I/O on unreferenced Parquet leaf {leaf_idx}! read={rd:?} overlapped forbidden={forb:?}"
                );
            }
        }

        // Verify pruned nested Struct & Variant output values across all 256 rows:
        let total_rows: usize = batches.iter().map(|b| b.len()).sum();
        assert_eq!(total_rows, n);

        let mut actual_zips = Vec::with_capacity(n);
        let mut exec_ctx = session.create_execution_ctx();
        for b in &batches {
            let root_st = b
                .as_opt::<vortex_array::arrays::Struct>()
                .ok_or_else(|| vortex_err!("expected root StructArray"))?;
            assert_eq!(root_st.struct_fields().nfields(), 2);
            assert_eq!(
                root_st.struct_fields().field_name(0).map(AsRef::as_ref),
                Some("user")
            );
            assert_eq!(
                root_st.struct_fields().field_name(1).map(AsRef::as_ref),
                Some("ev")
            );

            let user_st = root_st
                .unmasked_field(0)
                .as_opt::<vortex_array::arrays::Struct>()
                .ok_or_else(|| vortex_err!("expected user StructArray"))?;
            assert_eq!(user_st.struct_fields().nfields(), 1);
            let addr_st = user_st
                .unmasked_field(0)
                .as_opt::<vortex_array::arrays::Struct>()
                .ok_or_else(|| vortex_err!("expected address StructArray"))?;
            assert_eq!(addr_st.struct_fields().nfields(), 1);
            assert_eq!(
                addr_st.struct_fields().field_name(0).map(AsRef::as_ref),
                Some("zip")
            );
            let zip_col = addr_st.unmasked_field(0);
            for r in 0..zip_col.len() {
                let s = zip_col.execute_scalar(r, &mut exec_ctx)?;
                actual_zips.push(i32::try_from(&s)?);
            }

            let ev_col = root_st.unmasked_field(1);
            assert!(matches!(
                ev_col.dtype(),
                vortex_array::dtype::DType::Variant(_)
            ));
            assert_eq!(ev_col.len(), b.len());
        }
        let expected_zips: Vec<i32> = (0..n)
            .map(|i| 10_000 + i32::try_from(i).unwrap_or(0) * 3)
            .collect();
        assert_eq!(actual_zips, expected_zips);
        Ok(())
    }
}
