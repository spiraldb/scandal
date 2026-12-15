//! `ParquetSession`, `ParquetPlanBuilder`, and `ParquetIoPump` entry points for sans-IO Parquet lowering.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use bytes::Bytes;
use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
#[cfg(test)]
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::page_index::offset_index::PageLocation;
use scandal::kernel::ZoneGallop;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexError, VortexResult, vortex_err};
use vortex_expr::initialize as init_expr;
use vortex_expr::stats::StatsSession;
use vortex_functions::initialize as init_functions;
use vortex_parquet_variant::initialize as init_parquet_variant;
use vortex_session::VortexSession;
use vortex_temporal::initialize as init_temporal;
use vortex_uuid::initialize as init_uuid;

mod groups;
use groups::RowGroups;
use scandal::compile::CompiledConjunct;
use scandal::io::{
    ByteRead, IoScheduler, ObjectId, ObjectIdentity, PhysicalRead, PhysicalReadResult,
};
use scandal::plan::{ColMask, DeleteSource, FieldId, Plan, RowSet};

use crate::bloom::ParquetBloomStore;
use crate::format::PageRefinement;
#[cfg(test)]
use crate::metadata::ParquetMetadataLoader;
use crate::metadata::ParquetSchemaMap;
use crate::stats::{ParquetStatsExtractor, ParquetZoneSource};
use scandal::format::IndexProbeCounters;
#[cfg(test)]
use scandal::plan::IoCx;

#[cfg(test)]
mod tests;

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

/// Lowers `ParquetMetaData` into a `scandal::Plan` for [`crate::ParquetFile`]'s plans. Hosts open
/// files through [`crate::ParquetFormat`] instead.
#[derive(Clone, Debug)]
pub(crate) struct ParquetPlanBuilder {
    session: VortexSession,
    object_id: ObjectId,
    object_identity: Option<ObjectIdentity>,
    file_len: Option<u64>,
    surviving_row_groups: Option<Vec<usize>>,
    page_filters: Option<Vec<CompiledConjunct>>,
    prune_pages: bool,
    target_morsel_rows: Option<u64>,
    custom_morsel_rows: bool,
    expected_workers: usize,
    #[cfg(test)]
    tail_prefetch_bytes: Option<u64>,
    sorted_key_col: Option<FieldId>,
    page_granular_key_zones: bool,
    dict_pushdown_cols: Option<ColMask>,
    projected_cols: Option<ColMask>,
    dynamic_zone_cols: Vec<FieldId>,
    skip_runtime_zone_index: bool,
    file_deletes: Option<Arc<dyn DeleteSource>>,
    counters: Option<Arc<IndexProbeCounters>>,
    pages: Option<Arc<PageRefinement>>,
    pub(crate) membership_leaves: Vec<usize>,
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
            page_filters: None,
            prune_pages: false,
            target_morsel_rows: Some(Self::DEFAULT_MORSEL_ROWS),
            custom_morsel_rows: false,
            expected_workers: Self::DEFAULT_EXPECTED_WORKERS,
            #[cfg(test)]
            tail_prefetch_bytes: None,
            sorted_key_col: None,
            page_granular_key_zones: false,
            dict_pushdown_cols: None,
            projected_cols: None,
            dynamic_zone_cols: Vec::new(),
            skip_runtime_zone_index: false,
            file_deletes: None,
            counters: None,
            pages: None,
            membership_leaves: Vec::new(),
        }
    }

    #[cfg(test)]
    /// Creates a `ParquetPlanBuilder` using [`ParquetSession::new()`].
    #[must_use]
    pub fn with_default_session(object_id: ObjectId) -> Self {
        Self::new(ParquetSession::new(), object_id)
    }

    #[cfg(test)]
    /// Attaches a physical storage [`ObjectIdentity`] propagated into lowered
    /// [`ParquetRowGroupFieldSource`] nodes for KV caching.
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

    /// Deletes `deletes`, in file row ordinals, from every window the plan keeps.
    #[must_use]
    pub fn with_file_deletes(mut self, deletes: Option<Arc<dyn DeleteSource>>) -> Self {
        self.file_deletes = deletes;
        self
    }

    pub(crate) fn with_probe_counters(mut self, counters: Option<Arc<IndexProbeCounters>>) -> Self {
        self.counters = counters;
        self
    }

    pub(crate) fn with_membership_leaves(mut self, leaves: Vec<usize>) -> Self {
        self.membership_leaves = leaves;
        self
    }

    pub(super) fn has_membership(&self, metadata: &ParquetMetaData, group: usize) -> bool {
        let cols = metadata.row_group(group).columns();
        self.membership_leaves.iter().any(|&leaf| {
            cols.get(leaf)
                .and_then(ParquetBloomStore::filter_bytes)
                .is_some()
        })
    }

    pub(crate) fn with_page_refinement(mut self, pages: PageRefinement) -> Self {
        self.pages = Some(Arc::new(pages));
        self
    }

    /// File deletes address physical rows, including groups removed by pruning. Sequence
    /// offsets instead count only surviving groups and cannot be used to slice deletes.
    fn file_row_offsets(&self, metadata: &ParquetMetaData) -> Option<Vec<u64>> {
        self.file_deletes.as_ref()?;
        let mut offsets = Vec::with_capacity(metadata.num_row_groups());
        let mut first_row = 0u64;
        for group in metadata.row_groups() {
            offsets.push(first_row);
            first_row = first_row.saturating_add(u64::try_from(group.num_rows()).unwrap_or(0));
        }
        Some(offsets)
    }

    /// Restricts lowering to pre-pruned `surviving_row_groups`.
    #[must_use]
    pub fn with_surviving_row_groups(mut self, row_groups: Vec<usize>) -> Self {
        self.surviving_row_groups = Some(row_groups);
        self
    }

    /// Bind predicates for open-time pruning and byte estimates. Only compact during
    /// lowering when the caller can discard physical positions.
    #[must_use]
    pub(crate) fn with_page_filters(mut self, filters: &[CompiledConjunct], prune: bool) -> Self {
        self.page_filters = Some(filters.to_vec());
        self.prune_pages = prune;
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

    /// Include future dynamic inputs in the row-group byte estimate.
    #[must_use]
    pub fn with_dynamic_zone_cols(mut self, cols: Vec<FieldId>) -> Self {
        self.dynamic_zone_cols = cols;
        self
    }

    /// Skips wrapping lowered RowGroup/morsel `Plan::Struct`s in an outer `Plan::Zoned` when static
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
        if self.page_filters.is_none() && self.dynamic_zone_cols.is_empty() {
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
            self.page_filters.as_deref().unwrap_or_default(),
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

    /// Scheduling uses the union of projected and predicate leaves. An unknown or
    /// unrestricted projection (`None`) conservatively includes every leaf.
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

    #[cfg(test)]
    /// Overrides the speculative footer tail prefetch window (`0` disables speculative tail read).
    #[must_use]
    pub const fn with_tail_prefetch(mut self, tail_prefetch_bytes: u64) -> Self {
        self.tail_prefetch_bytes = Some(tail_prefetch_bytes);
        self
    }

    /// Configures lowering for sorted `SortedProbe` over `key_col`:
    /// - Cuts intra-RowGroup `Plan::Struct` windows on `key_col`'s exact `OffsetIndex` page
    ///   boundaries so `ZoneGallop` skips unmatched data pages in $O(K \log P)$ with zero page I/O.
    /// - Lowers `key_col` directly to [`crate::ParquetColumnChunk`] so [`scandal::plan::LeafNode::probe_sorted`] probes
    ///   both `PLAIN` and `RLE_DICTIONARY` pages via `CompressedProbe`.
    #[must_use]
    pub const fn with_sorted_key_col(mut self, key_col: FieldId) -> Self {
        self.sorted_key_col = Some(key_col);
        self.page_granular_key_zones = true;
        self
    }

    #[cfg(test)]
    /// Runs two-phase sans-IO metadata + selective page-index pruning via `IoCx`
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
            .load_pruned_with_options(cols, conjuncts, true, &self.session, io)
            .await?;
        self.with_file_len(file_len)
            .with_object_identity_opt(resolved_identity)
            .with_surviving_row_groups(surviving_rgs)
            .with_page_filters(conjuncts, true)
            .with_projected_cols(cols.clone())
            .build_with_schema_map(meta, schema_map)
    }

    #[cfg(test)]
    /// Lowers an already-decoded `Arc<ParquetMetaData>` into `scandal::Plan`.
    pub fn build(self, metadata: Arc<ParquetMetaData>) -> VortexResult<Arc<Plan>> {
        let schema_map =
            ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &self.session)?;
        self.build_with_schema_map(metadata, schema_map)
    }

    /// Lowers `metadata` with a precomputed `ParquetSchemaMap` into `scandal::Plan`.
    pub fn build_with_schema_map(
        mut self,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
    ) -> VortexResult<Arc<Plan>> {
        let groups = self
            .surviving_row_groups
            .take()
            .unwrap_or_else(|| (0..metadata.num_row_groups()).collect());
        let mut positions = Vec::with_capacity(groups.len());
        let mut total_rows = 0u64;
        for id in groups {
            let group = metadata
                .row_groups()
                .get(id)
                .ok_or_else(|| vortex_err!("unknown row group {id}"))?;
            let rows = u64::try_from(group.num_rows())?;
            if rows > 0 {
                positions.push((id, total_rows));
                total_rows = total_rows
                    .checked_add(rows)
                    .ok_or_else(|| vortex_err!("Parquet row count overflow"))?;
            }
        }
        if positions.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: schema_map.vortex_dtype().clone(),
            }));
        }
        let relevant_leaves = self.compute_relevant_zone_leaves(&metadata, &schema_map);
        if !self.prune_pages {
            self.page_filters = None;
        }
        let projected_leaves =
            self.compute_projected_leaves(&metadata, &schema_map, relevant_leaves.as_deref());
        let layout = RowGroups {
            file_row_offsets: self.file_row_offsets(&metadata),
            bloom_store: Arc::new(
                ParquetBloomStore::new(self.object_id, Arc::clone(&metadata))
                    .with_counters(self.counters.take()),
            ),
            metadata,
            schema_map: Arc::new(schema_map),
            positions,
            total_rows,
            projected_leaves,
            next_share_id: Arc::new(AtomicU64::new(1)),
            builder: self,
        };
        layout.into_plan()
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
        projected_leaves: Option<&[usize]>,
    ) -> Vec<Range<u64>> {
        // The absence of an anchor cannot widen an already pruned group.
        let base_runs = || live_rows.map_or_else(|| vec![0..rg_rows], RowSet::to_runs_vec);
        let Some(pi) = metadata.page_index() else {
            return base_runs();
        };
        let rg = metadata.row_group(rg_idx);
        let num_cols = rg.num_columns();
        if num_cols == 0 {
            return base_runs();
        }

        // For sorted `SortedProbe`, cut RowGroup windows at `sorted_key_col`'s exact `OffsetIndex`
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

        let Some(configured_target) = self.target_morsel_rows.filter(|&rows| rows > 0) else {
            return base_runs();
        };

        // Align cuts to the heaviest demanded multi-page leaf to avoid decoding
        // its pages twice. Resident indexes for unused leaves must not affect
        // the anchor, nested fanout or byte budget.
        let count = projected_leaves.map_or(num_cols, <[usize]>::len);
        let mut projected_uncompressed_bytes = 0_u64;
        let mut best_multi: Option<(u64, &[PageLocation])> = None;
        let mut max_col_values = rg_rows;
        for i in 0..count {
            let c = projected_leaves.map_or(i, |leaves| leaves[i]);
            if c >= num_cols {
                continue;
            }
            let column = rg.column(c);
            projected_uncompressed_bytes = projected_uncompressed_bytes
                .saturating_add(u64::try_from(column.uncompressed_size()).unwrap_or(0));
            if let Some(oi) = pi.offset_index(rg_idx, c) {
                if oi.page_locations().is_empty() {
                    return base_runs();
                }
                let col_vals = u64::try_from(column.num_values()).unwrap_or(0);
                if col_vals > max_col_values {
                    max_col_values = col_vals;
                }
                let weight = column_anchor_weight(column);
                if oi.page_locations().len() > 1
                    && best_multi.is_none_or(|(best, _)| weight > best)
                    && let Some(starts) = ParquetStatsExtractor::page_starts(oi, rg_rows)
                {
                    best_multi = Some((weight, starts));
                }
            }
        }
        let base_runs = base_runs();
        let Some((_, pages)) = best_multi else {
            return base_runs;
        };

        const TARGET_MORSEL_UNCOMPRESSED_BYTES: u64 = 8 * 1024 * 1024;
        let fanout = (max_col_values / rg_rows.max(1)).max(1);
        let target_rgs = self.expected_workers.clamp(16, 64);
        // When a Parquet file already has >= `target_rgs` surviving RowGroups, no nested list
        // fanout, and projected uncompressed bytes fit within 8 MiB, preserve whole RowGroup runs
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
            (configured_target / fanout).max(min_parent_rows)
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

        Self::split_runs(base_runs, pages, effective_target)
    }

    fn split_runs(
        base_runs: Vec<Range<u64>>,
        pages: &[PageLocation],
        effective_target: u64,
    ) -> Vec<Range<u64>> {
        if base_runs
            .iter()
            .all(|r| r.end.saturating_sub(r.start) <= effective_target)
        {
            return base_runs;
        }
        let mut windows = Vec::with_capacity(base_runs.len());
        let mut first = 0;
        for run in base_runs {
            if run.end.saturating_sub(run.start) <= effective_target {
                windows.push(run);
                continue;
            }
            let mut cur_start = run.start;
            // Each internal page start is the preceding page's end.
            // Skip pruned gaps without scanning the whole index per run.
            first = ZoneGallop::partition_point_from(first, pages.len(), |i| {
                pages[i].first_row_index.cast_unsigned() <= run.start
            });
            for page in &pages[first..] {
                let cut = page.first_row_index.cast_unsigned();
                if cut >= run.end {
                    break;
                }
                if cut - cur_start >= effective_target {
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
        let reads = scheduler.issue_reads(None, usize::MAX);
        let count = reads.len();
        let mut transferred = 0u64;
        let total_len = u64::try_from(file_bytes.len()).unwrap_or(u64::MAX);

        for (pr, ack) in reads {
            let res = Self::slice_bytes_read(file_bytes, total_len, &pr.read);
            if let Ok(ref r) = res {
                transferred = transferred.saturating_add(u64::try_from(r.bytes.len()).unwrap_or(0));
            }
            ack.complete(res);
        }
        (count, transferred)
    }

    fn slice_bytes_read(
        file_bytes: &Bytes,
        total_len: u64,
        read: &ByteRead,
    ) -> Result<PhysicalReadResult, Arc<VortexError>> {
        let (start, end, align) = match *read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                alignment,
            } => (offset, offset.saturating_add(u64::from(len)), alignment),
            ByteRead::Suffix { len_bytes: len } => {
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
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(bb),
            Some(total_len),
        ))
    }

    /// Executes up to `max_in_flight` queued `PhysicalRead`s concurrently against `store`.
    pub async fn pump_object_store_once(
        scheduler: &IoScheduler,
        store: &Arc<dyn ObjectStore>,
        max_in_flight: usize,
    ) -> usize {
        scheduler
            .drive_reads(max_in_flight, |read| async move {
                Self::exec_store_read(store, &read).await
            })
            .await
    }

    async fn exec_store_read(
        store: &Arc<dyn ObjectStore>,
        pr: &PhysicalRead,
    ) -> Result<PhysicalReadResult, Arc<VortexError>> {
        let path = ObjectPath::parse(pr.identity.location.as_ref())
            .map_err(|e| Arc::new(vortex_err!("{e}")))?;
        match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                alignment,
            } => {
                let end = offset.saturating_add(u64::from(len));
                let bytes = store
                    .get_range(&path, offset..end)
                    .await
                    .map_err(|e| Arc::new(vortex_err!("{e}")))?;
                let bb = ByteBuffer::from(bytes).aligned(alignment);
                Ok(PhysicalReadResult::new(BufferHandle::new_host(bb), None))
            }
            ByteRead::Suffix { len_bytes: len } => {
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
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(bb),
                    Some(meta.size),
                ))
            }
        }
    }
}

fn column_anchor_weight(column: &parquet::file::metadata::ColumnChunkMetaData) -> u64 {
    use parquet::basic::{Compression, Type as PhysicalType};

    let compressed = u64::try_from(column.compressed_size()).unwrap_or(0);
    let uncompressed = u64::try_from(column.uncompressed_size()).unwrap_or(0);

    let codec_factor: u64 = match column.compression() {
        Compression::ZSTD(_) | Compression::GZIP(_) | Compression::BROTLI(_) => 8,
        Compression::SNAPPY | Compression::LZ4 | Compression::LZ4_RAW => 2,
        _ => 1,
    };
    let decode_factor: u64 = match column.column_type() {
        PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY => 2,
        _ => 1,
    };

    compressed
        .saturating_mul(codec_factor)
        .saturating_add(uncompressed.saturating_mul(decode_factor))
}

#[cfg(test)]
mod anchor_weight_tests {
    use std::sync::Arc;

    use parquet::basic::{Compression, Type as PhysicalType};
    use parquet::file::metadata::ColumnChunkMetaData;
    use parquet::schema::types::{ColumnDescriptor, ColumnPath, Type as SchemaType};
    use vortex_error::VortexResult;

    use super::column_anchor_weight;

    #[test]
    fn zstd_column_beats_equal_size_uncompressed_anchor() -> VortexResult<()> {
        let primitive = Arc::new(
            SchemaType::primitive_type_builder("col", PhysicalType::INT64)
                .build()
                .map_err(|e| vortex_error::vortex_err!("schema build failed: {e}"))?,
        );
        let descr = Arc::new(ColumnDescriptor::new(
            primitive,
            0,
            0,
            ColumnPath::from("col"),
        ));

        let zstd_col = ColumnChunkMetaData::builder(Arc::clone(&descr))
            .set_compression(Compression::ZSTD(Default::default()))
            .set_total_compressed_size(10_000)
            .set_total_uncompressed_size(10_000)
            .build()
            .map_err(|e| vortex_error::vortex_err!("zstd col build failed: {e}"))?;

        let uncompressed_col = ColumnChunkMetaData::builder(descr)
            .set_compression(Compression::UNCOMPRESSED)
            .set_total_compressed_size(10_000)
            .set_total_uncompressed_size(10_000)
            .build()
            .map_err(|e| vortex_error::vortex_err!("uncompressed col build failed: {e}"))?;

        assert!(column_anchor_weight(&zstd_col) > column_anchor_weight(&uncompressed_col));
        Ok(())
    }
}
