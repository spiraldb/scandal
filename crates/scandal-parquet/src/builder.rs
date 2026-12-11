//! `ParquetSession`, `ParquetPlanBuilder`, and `ParquetIoPump` entry points for sans-IO Parquet lowering.

use std::ops::Range;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use futures::future::BoxFuture;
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
use vortex_expr::initialize as init_expr;
use vortex_expr::stats::StatsSession;
use vortex_functions::initialize as init_functions;
use vortex_parquet_variant::initialize as init_parquet_variant;
use vortex_session::VortexSession;
use vortex_temporal::initialize as init_temporal;
use vortex_uuid::initialize as init_uuid;

use scandal::ScanQuery;
use scandal::compile::CompiledConjunct;
use scandal::io::{
    ByteRead, IoRequest, IoScheduler, ObjectId, ObjectIdentity, PhysicalRead, ReadResult,
};
#[cfg(feature = "probe")]
use scandal::kernel::{ProbeKey, SortOrder};
use scandal::plan::{
    ColMask, DeleteSource, EvalCx, FieldId, FieldMask, FieldMaskOps, FieldTable, IoCx, LeafNode,
    Plan, PlanSequence, ReadBuffers, RowSet, SeekGranularity,
};
#[cfg(feature = "probe")]
use scandal::probe::sorted::{SemiJoin, SemiJoinOrderMode};

use crate::bloom::ParquetBloomStore;
use crate::chunk::{ParquetRowGroupFieldTable, ParquetRowGroupShared, SharedRowGroupDictCache};
use crate::metadata::{ParquetMetadataLoader, ParquetSchemaMap};
use crate::stats::{ParquetStatsExtractor, ParquetZoneSource, RowGroupZoneCache};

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

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let DType::Struct(sf, _) = &self.dtype else {
            return Ok(Vec::new());
        };
        let ids = FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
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
        init_expr(&session);
        init_functions(&session);
        init_temporal(&session);
        init_parquet_variant(&session);
        init_uuid(&session);
        session
    }
}

/// Ergonomic public builder lowering `ParquetMetaData` (or lazy unopened Parquet files) into `scandal::Plan`.
#[derive(Clone, Debug)]
pub struct ParquetPlanBuilder {
    session: VortexSession,
    object_id: ObjectId,
    object_identity: Option<ObjectIdentity>,
    file_len: Option<u64>,
    surviving_row_groups: Option<Vec<usize>>,
    conjuncts: Vec<CompiledConjunct>,
    has_explicit_conjuncts: bool,
    target_morsel_rows: Option<u64>,
    custom_morsel_rows: bool,
    expected_workers: usize,
    skip_offset_index: bool,
    tail_prefetch_bytes: Option<u64>,
    sorted_key_col: Option<FieldId>,
    page_granular_key_zones: bool,
    dict_pushdown_cols: Option<ColMask>,
    projected_cols: Option<ColMask>,
    dynamic_zone_cols: Vec<FieldId>,
    skip_runtime_zone_index: bool,
}

impl ParquetPlanBuilder {
    /// Default intra-row-group morsel target (`20,000` rows, matching `parquet-rs` default page row limit)
    /// when `OffsetIndex` enables row-level seeking, scaling 1..16 threads cleanly across single-RowGroup files!
    pub const DEFAULT_MORSEL_ROWS: u64 = 20_000;

    /// Default expected worker concurrency (`P`) used when scaling RowGroup sub-splitting.
    pub const DEFAULT_EXPECTED_WORKERS: usize = 16;

    /// Returns `true` when `OffsetIndex` loading can be skipped because either the query is an
    /// aggregate or there are at least `expected_workers.clamp(16, 64)` row groups and every row
    /// group's projected uncompressed size fits within `TARGET_MORSEL_UNCOMPRESSED_BYTES` (8 MiB).
    #[must_use]
    pub fn can_skip_offset_index(
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        referenced_cols: &[FieldId],
        expected_workers: usize,
        is_aggregate: bool,
    ) -> bool {
        const TARGET_MORSEL_UNCOMPRESSED_BYTES: i64 = 8 * 1024 * 1024;
        if is_aggregate {
            return true;
        }
        let target_rgs = expected_workers.clamp(16, 64);
        if metadata.num_row_groups() < target_rgs {
            return false;
        }
        let col_mask = ColMask::from_indices(referenced_cols.to_vec());
        let parquet_schema = metadata.file_metadata().schema_descr();
        let leaves = schema_map.expand_leaf_columns(&col_mask, parquet_schema);
        !(0..metadata.num_row_groups()).any(|rg_idx| {
            let rg = metadata.row_group(rg_idx);
            let proj_bytes: i64 = leaves
                .iter()
                .filter(|&&c| c < rg.num_columns())
                .map(|&c| rg.column(c).uncompressed_size())
                .sum();
            proj_bytes > TARGET_MORSEL_UNCOMPRESSED_BYTES
        })
    }

    /// Creates a new `ParquetPlanBuilder` for `object_id`.
    #[must_use]
    pub fn new(session: VortexSession, object_id: ObjectId) -> Self {
        Self {
            session,
            object_id,
            object_identity: None,
            file_len: None,
            surviving_row_groups: None,
            conjuncts: Vec::new(),
            has_explicit_conjuncts: false,
            target_morsel_rows: Some(Self::DEFAULT_MORSEL_ROWS),
            custom_morsel_rows: false,
            expected_workers: Self::DEFAULT_EXPECTED_WORKERS,
            skip_offset_index: false,
            tail_prefetch_bytes: None,
            sorted_key_col: None,
            page_granular_key_zones: false,
            dict_pushdown_cols: None,
            projected_cols: None,
            dynamic_zone_cols: Vec::new(),
            skip_runtime_zone_index: false,
        }
    }

    /// Creates a `ParquetPlanBuilder` using [`ParquetSession::new()`].
    #[must_use]
    pub fn with_default_session(object_id: ObjectId) -> Self {
        Self::new(ParquetSession::new(), object_id)
    }

    /// Attaches a physical storage [`ObjectIdentity`] propagated into lowered
    /// [`ParquetRowGroupFieldTable`] nodes for KV caching.
    #[must_use]
    pub fn with_object_identity(mut self, identity: ObjectIdentity) -> Self {
        self.object_identity = Some(identity);
        self
    }

    /// Attaches an optional physical storage [`ObjectIdentity`] for KV caching.
    #[must_use]
    pub fn with_object_identity_opt(mut self, identity: Option<ObjectIdentity>) -> Self {
        self.object_identity = identity;
        self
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
        self.has_explicit_conjuncts = true;
        self
    }

    /// Sets the expected worker concurrency (`P`) used to scale RowGroup sub-splitting.
    #[must_use]
    pub const fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.expected_workers = if expected_workers == 0 {
            1
        } else {
            expected_workers
        };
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

    /// Wraps listed top-level columns with a per-column [`crate::stats::ParquetColumnZoneSource`] inside
    /// `Plan::Struct` so mid-scan dynamic filters prune leaves in 0 I/O even under worker lookahead.
    #[must_use]
    pub fn with_dynamic_zone_cols(mut self, cols: Vec<FieldId>) -> Self {
        self.dynamic_zone_cols = cols;
        self
    }

    /// Skips wrapping lowered RowGroup/morsel `Plan::Struct`s in an outer `Plan::Indexed` when static
    /// page pruning has already been applied at open time and no runtime zone evidence is needed.
    #[must_use]
    pub const fn with_skip_runtime_zone_index(mut self, skip: bool) -> Self {
        self.skip_runtime_zone_index = skip;
        self
    }

    fn compute_relevant_zone_leaves(
        &self,
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
    ) -> Option<Arc<[usize]>> {
        if !self.has_explicit_conjuncts
            && self.conjuncts.is_empty()
            && self.dynamic_zone_cols.is_empty()
        {
            return None;
        }
        let mut extra = self.dynamic_zone_cols.clone();
        if let Some(k) = self.sorted_key_col
            && !extra.contains(&k)
        {
            extra.push(k);
        }
        Some(ParquetZoneSource::collect_relevant_leaves(
            schema_map,
            metadata,
            &self.conjuncts,
            &extra,
        ))
    }

    /// Hints which root columns are projected by the scan so byte-volume RowGroup windowing
    /// accounts for the true projected column footprint rather than only filter/zone columns.
    #[must_use]
    pub fn with_projected_cols(mut self, cols: ColMask) -> Self {
        self.projected_cols = Some(cols);
        self
    }

    /// Computes the set of Parquet leaf column indices whose uncompressed byte sizes should drive
    /// byte-volume RowGroup windowing (`projected_cols ∪ relevant_leaves`), returning `None` when
    /// all columns are projected.
    fn compute_projected_leaves(
        &self,
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        relevant_leaves: Option<&[usize]>,
    ) -> Option<Arc<[usize]>> {
        let proj = self.projected_cols.as_ref()?;
        if proj.is_all() {
            return None;
        }
        let parquet_schema = metadata.file_metadata().schema_descr();
        let mut leaves = schema_map.expand_leaf_columns(proj, parquet_schema);
        if let Some(rel) = relevant_leaves {
            leaves.extend_from_slice(rel);
        }
        leaves.sort_unstable();
        leaves.dedup();
        Some(Arc::from(leaves))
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
    /// - Lowers `key_col` directly to [`crate::ParquetColumnChunk`] so [`LeafNode::probe_sorted`] probes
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
        let resolved_identity = self.object_identity.clone().or_else(|| {
            io.scheduler()
                .registration(self.object_id)
                .map(|spec| spec.identity)
        });
        let (meta, schema_map, surviving_rgs) = loader
            .load_pruned_with_options(cols, conjuncts, !self.skip_offset_index, &self.session, io)
            .await?;
        self.with_file_len(file_len)
            .with_object_identity_opt(resolved_identity)
            .with_surviving_row_groups(surviving_rgs)
            .with_conjuncts(conjuncts.to_vec())
            .with_projected_cols(cols.clone())
            .build_pruned_with_schema_map(meta, schema_map, io)
            .await
    }

    /// Lowers `metadata` + `schema_map` after evaluating async Bloom + `ColumnIndex` page pruning via `IoCx`.
    pub async fn build_pruned_with_schema_map(
        mut self,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Arc<Plan>> {
        self.has_explicit_conjuncts = true;
        if self.conjuncts.is_empty() {
            return self.build_with_schema_map(metadata, schema_map);
        }
        let rg_indices: Vec<usize> = match self.surviving_row_groups {
            Some(ref rgs) => rgs.clone(),
            None => (0..metadata.num_row_groups()).collect(),
        };
        let relevant_leaves = self.compute_relevant_zone_leaves(&metadata, &schema_map);
        let needs_bloom_io = rg_indices.iter().any(|&rg_idx| {
            if rg_idx >= metadata.num_row_groups() {
                return false;
            }
            let rg_meta = metadata.row_group(rg_idx);
            match relevant_leaves.as_deref() {
                Some(leaves) => leaves
                    .iter()
                    .any(|&leaf_idx| rg_meta.column(leaf_idx).bloom_filter_offset().is_some()),
                None => rg_meta
                    .columns()
                    .iter()
                    .any(|col| col.bloom_filter_offset().is_some()),
            }
        });
        if !needs_bloom_io {
            return self.build_with_schema_map(metadata, schema_map);
        }
        let bloom_store = Arc::new(ParquetBloomStore::new(
            self.object_id,
            Arc::clone(&metadata),
        ));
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
            )
            .with_relevant_leaves(relevant_leaves.clone());
            let live = zones.prune(&self.conjuncts, io).await?;
            if !live.is_empty() {
                live_per_rg.push((rg_idx, Some(live), Some(zones.shared_cache())));
            }
        }
        self.build_from_live_rgs(
            metadata,
            schema_map,
            bloom_store,
            live_per_rg,
            relevant_leaves,
        )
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
            Some(ref rgs) => rgs
                .iter()
                .copied()
                .filter(|&rg_idx| {
                    rg_idx < metadata.num_row_groups() && metadata.row_group(rg_idx).num_rows() > 0
                })
                .collect(),
            None => (0..metadata.num_row_groups())
                .filter(|&rg_idx| metadata.row_group(rg_idx).num_rows() > 0)
                .collect(),
        };
        let relevant_leaves = self.compute_relevant_zone_leaves(&metadata, &schema_map);
        let projected_leaves =
            self.compute_projected_leaves(&metadata, &schema_map, relevant_leaves.as_deref());
        if rg_indices.len() > 1 {
            let mut rg_row_offsets = Vec::with_capacity(rg_indices.len());
            let mut total_rows = 0u64;
            for &rg_idx in &rg_indices {
                rg_row_offsets.push(total_rows);
                let rg_rows = u64::try_from(metadata.row_group(rg_idx).num_rows()).unwrap_or(0);
                total_rows = total_rows.saturating_add(rg_rows);
            }
            return Ok(Arc::new(Plan::Sequence(Arc::new(
                ParquetRowGroupSequence {
                    builder: self,
                    metadata,
                    schema_map: Arc::new(schema_map),
                    bloom_store,
                    rg_indices: rg_indices.into(),
                    rg_row_offsets: rg_row_offsets.into(),
                    total_rows,
                    relevant_leaves,
                    projected_leaves,
                    next_share_id: Arc::new(AtomicU64::new(1)),
                },
            ))));
        }

        let mut live_per_rg = Vec::with_capacity(rg_indices.len());
        for rg_idx in rg_indices {
            if self.conjuncts.is_empty() {
                live_per_rg.push((rg_idx, None, None));
            } else {
                let zones = ParquetZoneSource::new(
                    rg_idx,
                    Arc::clone(&metadata),
                    schema_map.clone(),
                    self.session.clone(),
                    Arc::clone(&bloom_store),
                )
                .with_relevant_leaves(relevant_leaves.clone());
                let live = zones.prune_pages_sync(&self.conjuncts)?;
                if !live.is_empty() {
                    live_per_rg.push((rg_idx, Some(live), Some(zones.shared_cache())));
                }
            }
        }
        self.build_from_live_rgs(
            metadata,
            schema_map,
            bloom_store,
            live_per_rg,
            relevant_leaves,
        )
    }

    fn build_from_live_rgs(
        self,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
        bloom_store: Arc<ParquetBloomStore>,
        live_per_rg: Vec<(usize, Option<RowSet>, Option<RowGroupZoneCache>)>,
        relevant_leaves: Option<Arc<[usize]>>,
    ) -> VortexResult<Arc<Plan>> {
        let arrow_meta = schema_map.arrow_metadata().clone();
        let effective_file_len = self.file_len.unwrap_or(u64::MAX);
        let next_share_id = Arc::new(AtomicU64::new(1));

        let num_surviving_rgs = live_per_rg.len();
        let total_surviving_rows: u64 = live_per_rg
            .iter()
            .map(|(rg_idx, _, _)| {
                u64::try_from(metadata.row_group(*rg_idx).num_rows()).unwrap_or(0)
            })
            .sum();
        let projected_leaves =
            self.compute_projected_leaves(&metadata, &schema_map, relevant_leaves.as_deref());
        let shared_schema_map = Arc::new(schema_map);
        let mut rg_plans = Vec::with_capacity(num_surviving_rgs);
        let mut total_rows = 0u64;

        for (rg_idx, live_opt, cache_opt) in live_per_rg {
            let rg_rows = u64::try_from(metadata.row_group(rg_idx).num_rows()).unwrap_or(0);
            if rg_rows == 0 {
                continue;
            }

            let rg_zone_cache = cache_opt.unwrap_or_default();
            let shared_dicts = Arc::new(SharedRowGroupDictCache::new());
            let shared_rg = Arc::new(ParquetRowGroupShared {
                object_id: self.object_id,
                object_identity: self.object_identity.clone(),
                file_len: effective_file_len,
                row_group_idx: rg_idx,
                rg_rows,
                metadata: Arc::clone(&metadata),
                arrow_meta: arrow_meta.clone(),
                schema_map: Arc::clone(&shared_schema_map),
                session: self.session.clone(),
                next_share_id: Arc::clone(&next_share_id),
                shared_dicts,
            });
            let windows = self.compute_row_group_windows(
                &metadata,
                &shared_schema_map,
                rg_idx,
                rg_rows,
                live_opt.as_ref(),
                num_surviving_rgs,
                total_surviving_rows,
                projected_leaves.as_deref(),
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

                let need_zones =
                    !self.skip_runtime_zone_index || !self.dynamic_zone_cols.is_empty();
                let zones = need_zones.then(|| {
                    Arc::new(
                        ParquetZoneSource::new_for_windows_with_cache(
                            rg_idx,
                            slice::from_ref(&win),
                            Arc::clone(&metadata),
                            (*shared_schema_map).clone(),
                            self.session.clone(),
                            Arc::clone(&bloom_store),
                            rg_zone_cache.clone(),
                        )
                        .with_relevant_leaves(relevant_leaves.clone()),
                    )
                });

                let table = ParquetRowGroupFieldTable::from_shared(Arc::clone(&shared_rg), win)
                    .with_sorted_key_col(self.sorted_key_col)
                    .with_dict_pushdown_cols(self.dict_pushdown_cols.clone())
                    .with_dynamic_zone_source(
                        zones
                            .as_ref()
                            .filter(|_| !self.dynamic_zone_cols.is_empty())
                            .map(Arc::clone),
                        self.dynamic_zone_cols.clone(),
                    );

                let data_plan = Arc::new(Plan::Struct {
                    row_count: win_len,
                    fields: Arc::new(table),
                });

                if let Some(evidence) = zones.filter(|_| !self.skip_runtime_zone_index) {
                    rg_plans.push(Arc::new(Plan::Indexed {
                        data: data_plan,
                        evidence,
                    }));
                } else {
                    rg_plans.push(data_plan);
                }
            }
        }

        if rg_plans.is_empty() {
            return Ok(Arc::new(Plan::Struct {
                row_count: 0,
                fields: Arc::new(EmptyFieldTable {
                    dtype: shared_schema_map.vortex_dtype().clone(),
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
            dtype: shared_schema_map.vortex_dtype().clone(),
            children: rg_plans,
        }))
    }

    /// Partitions a seekable RowGroup (`OffsetIndex` present) into parallel morsel windows over
    /// `live_rows` so 1..16 workers scale across single-RowGroup files while skipping pruned pages!
    /// Never splits a RowGroup lacking `OffsetIndex` (`SeekGranularity::RowGroup`, `R15`).
    #[allow(clippy::single_range_in_vec_init)]
    #[allow(clippy::too_many_arguments)]
    fn compute_row_group_windows(
        &self,
        metadata: &ParquetMetaData,
        schema_map: &ParquetSchemaMap,
        rg_idx: usize,
        rg_rows: u64,
        live_rows: Option<&RowSet>,
        num_surviving_rgs: usize,
        total_surviving_rows: u64,
        relevant_leaves: Option<&[usize]>,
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

        let Some(configured_target) = self.target_morsel_rows else {
            return base_runs;
        };
        let target = if self.custom_morsel_rows {
            configured_target
        } else {
            let total_uncompressed_bytes: u64 = (0..num_cols)
                .map(|c| u64::try_from(rg.column(c).uncompressed_size().max(0)).unwrap_or(0))
                .sum();
            if total_uncompressed_bytes > 0 && rg_rows > 0 {
                const TARGET_MORSEL_BYTES: u64 = 8 * 1024 * 1024;
                let bytes_per_row = (total_uncompressed_bytes / rg_rows).max(1);
                (TARGET_MORSEL_BYTES / bytes_per_row).clamp(
                    Self::DEFAULT_MORSEL_ROWS,
                    rg_rows.max(Self::DEFAULT_MORSEL_ROWS),
                )
            } else {
                configured_target
            }
        };
        if target == 0 || pages.len() <= 1 {
            return base_runs;
        }
        const TARGET_MORSEL_UNCOMPRESSED_BYTES: u64 = 8 * 1024 * 1024;
        let projected_uncompressed_bytes: u64 = match relevant_leaves {
            Some(leaves) => leaves
                .iter()
                .filter(|&&c| c < num_cols)
                .map(|&c| u64::try_from(rg.column(c).uncompressed_size()).unwrap_or(0))
                .sum(),
            None => (0..num_cols)
                .map(|c| u64::try_from(rg.column(c).uncompressed_size()).unwrap_or(0))
                .sum(),
        };
        let fanout = (max_col_values / rg_rows.max(1)).max(1);
        let target_rgs = self.expected_workers.clamp(16, 64);
        // When a Parquet file already has >= `target_rgs` surviving RowGroups, no nested list
        // fanout, and projected uncompressed bytes fit within 2 MiB, preserve whole RowGroup runs
        // instead of splitting small RowGroups into sub-RG windows (which re-decompress dict pages).
        if !self.custom_morsel_rows
            && num_surviving_rgs >= target_rgs
            && fanout == 1
            && projected_uncompressed_bytes <= TARGET_MORSEL_UNCOMPRESSED_BYTES
        {
            return base_runs;
        }
        let min_parent_rows = (65_536 / fanout).clamp(1, 256);
        let effective_target = if self.custom_morsel_rows {
            (target / fanout).max(min_parent_rows)
        } else {
            let workers_4x =
                u64::try_from(self.expected_workers.saturating_mul(4).max(1)).unwrap_or(u64::MAX);
            let row_target = ((total_surviving_rows / workers_4x).clamp(16_384, 131_072) / fanout)
                .max(min_parent_rows);
            if projected_uncompressed_bytes > TARGET_MORSEL_UNCOMPRESSED_BYTES {
                let num_byte_chunks = projected_uncompressed_bytes
                    .div_ceil(TARGET_MORSEL_UNCOMPRESSED_BYTES)
                    .max(1);
                let byte_target = (rg_rows / num_byte_chunks).max(min_parent_rows);
                if num_surviving_rgs >= target_rgs && fanout == 1 {
                    byte_target
                } else {
                    row_target.min(byte_target)
                }
            } else {
                row_target
            }
        };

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

/// On-demand synchronous [`PlanSequence`] over surviving RowGroups of a Parquet file.
///
/// Materializes per-RowGroup `ColumnIndex` page pruning, `OffsetIndex` window splitting, and
/// `ParquetRowGroupShared` / `ParquetZoneSource` construction lazily when a worker claims `idx`.
#[derive(Debug)]
struct ParquetRowGroupSequence {
    builder: ParquetPlanBuilder,
    metadata: Arc<ParquetMetaData>,
    schema_map: Arc<ParquetSchemaMap>,
    bloom_store: Arc<ParquetBloomStore>,
    rg_indices: Arc<[usize]>,
    rg_row_offsets: Arc<[u64]>,
    total_rows: u64,
    relevant_leaves: Option<Arc<[usize]>>,
    projected_leaves: Option<Arc<[usize]>>,
    next_share_id: Arc<AtomicU64>,
}

#[derive(Debug)]
struct EmptyPlanSequence {
    dtype: DType,
}

impl PlanSequence for EmptyPlanSequence {
    fn len(&self) -> usize {
        0
    }

    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn child_row_range(&self, _idx: usize) -> Range<u64> {
        0..0
    }

    fn materialize(
        &self,
        idx: usize,
        _runtime_query: Option<&ScanQuery>,
    ) -> VortexResult<Arc<Plan>> {
        Err(vortex_err!("EmptyPlanSequence index {idx} out of bounds"))
    }
}

#[derive(Debug)]
struct StaticLiveRowsDeleteSource {
    live: RowSet,
}

impl DeleteSource for StaticLiveRowsDeleteSource {
    fn preloaded(&self) -> scandal::plan::PreloadedDeletes<'_> {
        scandal::plan::PreloadedDeletes::Included(&self.live)
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let deleted = surviving.difference(&self.live);
        Box::pin(async move { Ok(deleted) })
    }
}

impl PlanSequence for ParquetRowGroupSequence {
    fn len(&self) -> usize {
        self.rg_indices.len()
    }

    fn row_count(&self) -> u64 {
        self.total_rows
    }

    fn dtype(&self) -> &DType {
        self.schema_map.vortex_dtype()
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        let start = self.rg_row_offsets[idx];
        let rg_rows =
            u64::try_from(self.metadata.row_group(self.rg_indices[idx]).num_rows()).unwrap_or(0);
        start..start.saturating_add(rg_rows)
    }

    fn materialize(
        &self,
        idx: usize,
        _runtime_query: Option<&ScanQuery>,
    ) -> VortexResult<Arc<Plan>> {
        let Some(&rg_idx) = self.rg_indices.get(idx) else {
            return Err(vortex_err!(
                "ParquetRowGroupSequence index {idx} out of bounds (len={})",
                self.rg_indices.len()
            ));
        };
        let rg_rows = u64::try_from(self.metadata.row_group(rg_idx).num_rows()).unwrap_or(0);
        if rg_rows == 0 {
            return Ok(Arc::new(Plan::Sequence(Arc::new(EmptyPlanSequence {
                dtype: self.schema_map.vortex_dtype().clone(),
            }))));
        }

        let (partial_live_opt, cache_opt) = if self.builder.conjuncts.is_empty() {
            (None, None)
        } else {
            let zones = ParquetZoneSource::new(
                rg_idx,
                Arc::clone(&self.metadata),
                (*self.schema_map).clone(),
                self.builder.session.clone(),
                Arc::clone(&self.bloom_store),
            )
            .with_relevant_leaves(self.relevant_leaves.clone());
            let live = zones.prune_pages_sync(&self.builder.conjuncts)?;
            if live.is_empty() {
                return Ok(Arc::new(Plan::Sequence(Arc::new(EmptyPlanSequence {
                    dtype: self.schema_map.vortex_dtype().clone(),
                }))));
            }
            let partial = if live.len() < rg_rows {
                Some(live)
            } else {
                None
            };
            (partial, Some(zones.shared_cache()))
        };

        let windows = self.builder.compute_row_group_windows(
            &self.metadata,
            &self.schema_map,
            rg_idx,
            rg_rows,
            None,
            self.rg_indices.len(),
            self.total_rows,
            self.projected_leaves.as_deref(),
        );
        if windows.is_empty() {
            return Ok(Arc::new(Plan::Sequence(Arc::new(EmptyPlanSequence {
                dtype: self.schema_map.vortex_dtype().clone(),
            }))));
        }

        let effective_file_len = self.builder.file_len.unwrap_or(u64::MAX);
        let shared_rg = Arc::new(ParquetRowGroupShared {
            object_id: self.builder.object_id,
            object_identity: self.builder.object_identity.clone(),
            file_len: effective_file_len,
            row_group_idx: rg_idx,
            rg_rows,
            metadata: Arc::clone(&self.metadata),
            arrow_meta: self.schema_map.arrow_metadata().clone(),
            schema_map: Arc::clone(&self.schema_map),
            session: self.builder.session.clone(),
            next_share_id: Arc::clone(&self.next_share_id),
            shared_dicts: Arc::new(SharedRowGroupDictCache::new()),
        });

        let rg_zone_cache = cache_opt.unwrap_or_default();
        let need_zones =
            !self.builder.skip_runtime_zone_index || !self.builder.dynamic_zone_cols.is_empty();
        let mut win_plans = Vec::with_capacity(windows.len());
        let mut win_total_rows = 0u64;

        for win in windows {
            let win_len = win.end.saturating_sub(win.start);
            if win_len == 0 {
                continue;
            }
            win_total_rows = win_total_rows.saturating_add(win_len);

            let zones = need_zones.then(|| {
                Arc::new(
                    ParquetZoneSource::new_for_windows_with_cache(
                        rg_idx,
                        slice::from_ref(&win),
                        Arc::clone(&self.metadata),
                        (*self.schema_map).clone(),
                        self.builder.session.clone(),
                        Arc::clone(&self.bloom_store),
                        rg_zone_cache.clone(),
                    )
                    .with_relevant_leaves(self.relevant_leaves.clone()),
                )
            });

            let table = ParquetRowGroupFieldTable::from_shared(Arc::clone(&shared_rg), win)
                .with_sorted_key_col(self.builder.sorted_key_col)
                .with_dict_pushdown_cols(self.builder.dict_pushdown_cols.clone())
                .with_dynamic_zone_source(
                    zones
                        .as_ref()
                        .filter(|_| !self.builder.dynamic_zone_cols.is_empty())
                        .map(Arc::clone),
                    self.builder.dynamic_zone_cols.clone(),
                );

            let data_plan = Arc::new(Plan::Struct {
                row_count: win_len,
                fields: Arc::new(table),
            });

            if let Some(evidence) = zones.filter(|_| !self.builder.skip_runtime_zone_index) {
                win_plans.push(Arc::new(Plan::Indexed {
                    data: data_plan,
                    evidence,
                }));
            } else {
                win_plans.push(data_plan);
            }
        }

        if win_plans.is_empty() {
            return Ok(Arc::new(Plan::Sequence(Arc::new(EmptyPlanSequence {
                dtype: self.schema_map.vortex_dtype().clone(),
            }))));
        }
        let rg_plan = if win_plans.len() == 1
            && let Some(only) = win_plans.pop()
        {
            only
        } else {
            Arc::new(Plan::Concat {
                row_count: win_total_rows,
                dtype: self.schema_map.vortex_dtype().clone(),
                children: win_plans,
            })
        };
        if let Some(live) = partial_live_opt {
            return Ok(Arc::new(Plan::Deleted {
                data: rg_plan,
                deletes: Arc::new(StaticLiveRowsDeleteSource { live }),
            }));
        }
        Ok(rg_plan)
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
        let s = usize::try_from(start).map_err(|e| Arc::new(vortex_err!("{e}")))?;
        let e = usize::try_from(end).map_err(|e| Arc::new(vortex_err!("{e}")))?;
        if e > file_bytes.len() || s > e {
            return Err(Arc::new(vortex_err!(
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
