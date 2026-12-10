//! Sans-IO Vortex footer opener and [`VortexPlanBuilder`] entry point.

use std::future::poll_fn;
use std::ops::Range;
use std::sync::Arc;
use std::task::Poll;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, Canonical, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::{DeserializeStep, EOF_SIZE, Footer, MAX_POSTSCRIPT_SIZE, SegmentSpec};
use vortex_layout::LayoutRef;
use vortex_layout::segments::{SegmentFuture, SegmentId, SegmentSource};
use vortex_session::VortexSession;

use scandal::ScanQuery;
use scandal::budget::DetachPolicy;
use scandal::compile::{Blueprint, CompiledConjunct};
use scandal::io::{
    ByteRead, IoIntent, IoRequest, IoScheduler, IoScope, IoSession, ObjectId, ObjectIdentity,
    Priority, ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use scandal::kernel::RowSet;
use scandal::plan::{
    ColMask, EvalCx, Field, FieldMask, FieldMaskOps, IoCx, KeySlice, LeafNode, Plan, ReadBuffers,
    SeekGranularity, SortOrder,
};

use crate::query_plan::global_next_share_id;
use crate::registry::{
    DecodedSegmentCache, DecodedZoneStatsCache, VortexLayoutLowerer, VortexLowerCx,
    VortexLowererRegistry, VortexSharedState,
};
use crate::splits::inspect_field_splits;
use crate::stats::{VortexFileZoneSource, VortexZonePruner};
use crate::{DEFAULT_VORTEX_MORSEL_ROWS, OBJECT_STORE_INITIAL_READ_SIZE};

/// Ergonomic public entry point for lowering a Vortex `LayoutRef` into a `scandal::Plan`.
#[derive(Debug, Clone)]
pub struct VortexPlanBuilder {
    registry: VortexLowererRegistry,
    session: VortexSession,
    object_id: ObjectId,
    target_morsel_rows: Option<u64>,
    initial_read_size: Option<u32>,
    scan_query: Option<Arc<ScanQuery>>,
    object_identity: Option<ObjectIdentity>,
    shared_state: Option<Arc<VortexSharedState>>,
    decoded_cache: Option<Arc<DecodedSegmentCache>>,
    expected_workers: usize,
}

impl VortexPlanBuilder {
    /// Preserves natural `ChunkedLayout` row windows whenever `root` contains `>= 32` natural
    /// chunks or `>= 2` natural chunks on a small table (`full_rows <= 131,072`) with no
    /// high-fanout nested lists (`max_fanout == 1`), so morsel partitioning aligns 1-to-1 with
    /// `FlatLayout` segments without starving 16-partition scans on medium tables.
    pub fn natural_chunk_windows(root: &LayoutRef) -> VortexResult<Option<Vec<Range<u64>>>> {
        Self::natural_chunk_windows_for_cols(root, None)
    }

    /// Preserves natural `ChunkedLayout` row windows like [`Self::natural_chunk_windows`],
    /// inspecting only the active columns selected by `cols` (rather than unconditionally unioning
    /// columns `0..8`, which would mix unprojected variable-width string chunk boundaries into
    /// fixed-width projections).
    pub fn natural_chunk_windows_for_cols(
        root: &LayoutRef,
        cols: Option<&ColMask>,
    ) -> VortexResult<Option<Vec<Range<u64>>>> {
        Self::natural_chunk_windows_for_cols_with_workers(root, cols, 16)
    }

    /// Like [`Self::natural_chunk_windows_for_cols`], scaling the minimum window count
    /// threshold by `expected_workers`.
    pub fn natural_chunk_windows_for_cols_with_workers(
        root: &LayoutRef,
        cols: Option<&ColMask>,
        expected_workers: usize,
    ) -> VortexResult<Option<Vec<Range<u64>>>> {
        const MAX_NATURAL_CHUNK_ROWS: u64 = 131_072;

        let unwrapped = crate::stats::unwrap_file_stats_layout(root)?;
        let root = &unwrapped;
        let full_rows = root.row_count();
        if full_rows == 0 || !root.dtype().is_struct() {
            return Ok(None);
        }
        let num_fields = root.nslots().saturating_sub(1);
        let mut max_fanout = 1_u64;
        let mut has_list_col = false;
        let mut chunk_ends: Vec<u64> = Vec::new();

        match cols.filter(|c| !c.is_all() && !c.is_empty()) {
            Some(mask) => {
                if let Some(indices) = mask.indices() {
                    for &fid in indices.iter().take(16) {
                        if fid.0 < num_fields
                            && let Some(field_layout) = root.slot(fid.0 + 1)?
                        {
                            inspect_field_splits(
                                &field_layout,
                                full_rows,
                                &[FieldMask::All],
                                &mut max_fanout,
                                &mut has_list_col,
                                &mut chunk_ends,
                            )?;
                        }
                    }
                } else {
                    let field_masks = mask.to_field_masks(root.dtype());
                    let top_indices =
                        FieldMaskOps::resolve_struct_indices(root.dtype(), &field_masks);
                    let sf_opt = match root.dtype() {
                        DType::Struct(sf, _) => Some(sf),
                        _ => None,
                    };
                    for idx in top_indices.into_iter().take(16) {
                        if idx < num_fields
                            && let Some(field_layout) = root.slot(idx + 1)?
                        {
                            let sub_masks = sf_opt
                                .and_then(|sf| sf.field_name(idx))
                                .map(|name| {
                                    FieldMaskOps::step(&field_masks, &Field::Name(name.clone()))
                                })
                                .filter(|m| !m.is_empty())
                                .unwrap_or_else(|| vec![FieldMask::All]);
                            inspect_field_splits(
                                &field_layout,
                                full_rows,
                                &sub_masks,
                                &mut max_fanout,
                                &mut has_list_col,
                                &mut chunk_ends,
                            )?;
                        }
                    }
                }
            }
            None => {
                let sample_fields = num_fields.min(8);
                for idx in 0..sample_fields {
                    if let Some(field_layout) = root.slot(idx + 1)? {
                        inspect_field_splits(
                            &field_layout,
                            full_rows,
                            &[FieldMask::All],
                            &mut max_fanout,
                            &mut has_list_col,
                            &mut chunk_ends,
                        )?;
                    }
                }
            }
        }

        if max_fanout != 1 || chunk_ends.is_empty() {
            return Ok(None);
        }
        chunk_ends.sort_unstable();
        chunk_ends.dedup();
        let mut windows = Vec::with_capacity(chunk_ends.len() + 1);
        let mut cur = 0_u64;
        for &end in &chunk_ends {
            if end > cur && end <= full_rows {
                windows.push(cur..end);
                cur = end;
            }
        }
        if cur < full_rows {
            windows.push(cur..full_rows);
        }
        let effective_workers = expected_workers
            .min(usize::try_from((full_rows / 65_536).max(1)).unwrap_or(usize::MAX))
            .max(1);
        let min_windows = effective_workers.saturating_mul(2).clamp(16, 64);
        if windows.len() >= min_windows
            || (windows.len() >= 2 && full_rows <= MAX_NATURAL_CHUNK_ROWS)
        {
            return Ok(Some(windows));
        }

        let target_rows = (full_rows / min_windows as u64).max(65_536);
        let mut subdivided = Vec::with_capacity(windows.len().max(min_windows));
        for w in windows {
            let len = w.end - w.start;
            if len <= target_rows {
                subdivided.push(w);
            } else {
                let parts = len.div_ceil(target_rows);
                let step = len.div_ceil(parts);
                let mut pos = w.start;
                while pos < w.end {
                    let next = (pos + step).min(w.end);
                    subdivided.push(pos..next);
                    pos = next;
                }
            }
        }
        Ok(Some(subdivided))
    }

    /// Creates a new `VortexPlanBuilder` with built-in Vortex layout lowerers.
    #[must_use]
    pub fn new(session: VortexSession, object_id: ObjectId) -> Self {
        Self {
            registry: VortexLowererRegistry::with_builtins(),
            session,
            object_id,
            target_morsel_rows: Some(DEFAULT_VORTEX_MORSEL_ROWS),
            initial_read_size: None,
            scan_query: None,
            object_identity: None,
            shared_state: None,
            decoded_cache: None,
            expected_workers: 16,
        }
    }

    /// Attaches a physical storage [`ObjectIdentity`] propagated into lowered [`crate::VortexFieldTable`]
    /// and [`crate::VortexFlatLeaf`] nodes for KV caching.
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

    /// Shares an existing [`Arc<VortexSharedState>`] across multiple files or partitions instead
    /// of allocating a fresh `64 MiB` [`DecodedSegmentCache`] per file.
    #[must_use]
    pub fn with_shared_state(mut self, shared_state: Arc<VortexSharedState>) -> Self {
        self.shared_state = Some(shared_state);
        self
    }

    /// Sets the expected worker count used for natural chunk window splitting.
    #[must_use]
    pub fn with_expected_workers(mut self, expected_workers: usize) -> Self {
        self.expected_workers = expected_workers.max(1);
        self
    }

    /// Shares an existing bounded [`Arc<DecodedSegmentCache>`] across multiple files.
    #[must_use]
    pub fn with_decoded_cache(mut self, decoded_cache: Arc<DecodedSegmentCache>) -> Self {
        self.decoded_cache = Some(decoded_cache);
        self
    }

    /// Attaches a root [`ScanQuery`] forwarded and narrowed recursively into nested layouts.
    #[must_use]
    pub fn with_scan_query(mut self, scan_query: Option<Arc<ScanQuery>>) -> Self {
        self.scan_query = scan_query;
        self
    }

    /// Derives and attaches a root [`ScanQuery`] from a compiled [`Blueprint`].
    #[must_use]
    pub fn with_blueprint(mut self, blueprint: &Blueprint, root_dtype: &DType) -> Self {
        self.scan_query = Some(Arc::new(ScanQuery::from_blueprint(blueprint, root_dtype)));
        self
    }

    /// Configures intra-chunk morsel target rows (`None` aligns morsels strictly to natural
    /// `ChunkedLayout` boundaries — ideal for high-latency cloud object storage so zero chunks
    /// are split across separate round-trips!).
    #[must_use]
    pub const fn with_target_morsel_rows(mut self, target_morsel_rows: Option<u64>) -> Self {
        self.target_morsel_rows = target_morsel_rows;
        self
    }

    /// Overrides the initial footer tail read size (`None` selects `64 KiB` on local NVMe
    /// and `1 MiB` [`OBJECT_STORE_INITIAL_READ_SIZE`] on high-TTFB cloud object storage).
    #[must_use]
    pub const fn with_initial_read_size(mut self, bytes: u32) -> Self {
        self.initial_read_size = Some(bytes);
        self
    }

    /// Replaces or extends the [`VortexLowererRegistry`] with custom layout lowerers.
    #[must_use]
    pub fn with_registry(mut self, registry: VortexLowererRegistry) -> Self {
        self.registry = registry;
        self
    }

    /// Registers a single custom [`VortexLayoutLowerer`].
    pub fn register_lowerer(&mut self, lowerer: Arc<dyn VortexLayoutLowerer>) -> &mut Self {
        self.registry.register(lowerer);
        self
    }

    /// Lowers `layout` into a `scandal::Plan` using `segments` and `segment_map`.
    pub fn build(
        &self,
        layout: &LayoutRef,
        segments: Arc<dyn SegmentSource>,
        segment_map: Arc<[SegmentSpec]>,
    ) -> VortexResult<Arc<Plan>> {
        let next_share_id = global_next_share_id();
        let mut cx = VortexLowerCx::new(
            &self.registry,
            segments,
            segment_map,
            &self.session,
            self.object_id,
            next_share_id,
        )
        .with_target_morsel_rows(self.target_morsel_rows)
        .with_scan_query(self.scan_query.clone())
        .with_object_identity(self.object_identity.clone());
        if let Some(shared) = &self.shared_state {
            cx = cx.with_window_and_state(None, Arc::clone(shared));
        } else if let Some(cache) = &self.decoded_cache {
            let state = Arc::new(
                VortexSharedState::new()
                    .with_decoded_segment_cache(Arc::clone(cache))
                    .with_expected_workers(self.expected_workers),
            );
            cx = cx.with_window_and_state(None, state);
        } else {
            let state =
                Arc::new(VortexSharedState::new().with_expected_workers(self.expected_workers));
            cx = cx.with_window_and_state(None, state);
        }
        self.registry.lower(layout, &cx)
    }

    /// Lowers an already-parsed [`Footer`] into a sans-IO `scandal::Plan` (all I/O goes through
    /// `IoScheduler` on `self.object_id`).
    pub fn build_footer(&self, footer: &Footer) -> VortexResult<Arc<Plan>> {
        self.build(
            footer.layout(),
            Arc::new(UnreachableSegmentSource),
            Arc::clone(footer.segment_map()),
        )
    }

    /// Announces non-preloaded segment [`ReadTarget`]s of `cols` in `plan` via `IoIntent::Announce`
    /// onto `session` (retained by `scope`).
    ///
    /// Zero physical I/O is initiated by `Announce` (`seed_priority == None`), so pruned zones or
    /// early `LIMIT` termination never fetch unreached regions. When the first worker fetches a
    /// live chunk on a cloud object store, `IoScheduler` coalesces adjacent announced chunks
    /// within `CoalesceConfig::distance` into a single `PhysicalRead` wave and caches detached
    /// slices in `EntryState::Held` (`R4`, `S9`) for synchronous 0-RTT hits across morsels!
    pub fn announce_plan_reads(
        plan: &Plan,
        cols: &ColMask,
        scheduler: &IoScheduler,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        Self::stage_plan_reads(plan, cols, IoIntent::Announce, scheduler, session, scope)
    }

    /// Prefetches non-preloaded segment [`ReadTarget`]s of `cols` in `plan` via `IoIntent::Prefetch`
    /// (`Priority::Prefetch` — strictly below `Pioneer` and `Demand`, governed by `SegmentBudget`)
    /// so an NVMe I/O pump overlaps `pread` ahead of compute workers (`~0%` worker `io_wait_pct`)!
    pub fn prefetch_plan_reads(
        plan: &Plan,
        cols: &ColMask,
        scheduler: &IoScheduler,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        Self::stage_plan_reads(plan, cols, IoIntent::Prefetch, scheduler, session, scope)
    }

    fn stage_plan_reads(
        plan: &Plan,
        cols: &ColMask,
        intent: IoIntent,
        scheduler: &IoScheduler,
        session: &mut IoSession,
        scope: &IoScope,
    ) -> VortexResult<usize> {
        let mut reqs = Vec::new();
        let masks = root_plan_dtype(plan)
            .map_or_else(|| vec![FieldMask::All], |dt| cols.to_field_masks(dt));
        collect_plan_targets(plan, &masks, &mut reqs)?;
        if reqs.is_empty() {
            return Ok(0);
        }
        let mut seen = FxHashSet::default();
        let mut staged = 0usize;
        for req in reqs {
            if seen.insert(req.target) {
                let _ = session.submit(req.target, intent);
                staged += 1;
            }
        }
        scheduler.flush(session, Some(scope));
        Ok(staged)
    }

    /// Sans-IO Vortex footer opener through `IoCx` / `IoScheduler`:
    ///
    /// 1. Issues a single `Suffix` read (`64 KiB` on NVMe or `1 MiB` on cloud object storage,
    ///    or `Range` when `known_file_size` is provided) through `IoScheduler` (`Priority::Pioneer`).
    /// 2. Drives `Footer::deserializer` (fetching at most one prefix extension if footer metadata
    ///    exceeds the initial tail read).
    /// 3. Pre-populates `VortexSharedState` with detached slices of every segment already covered
    ///    by the initial tail read so sub-1-MiB files and trailing columns resolve in **0 extra GETs**!
    pub async fn open_sans_io(
        &self,
        known_file_size: Option<u64>,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Footer, Arc<Plan>)> {
        self.open_pruned_sans_io(known_file_size, &[], io).await
    }

    /// Sans-IO Vortex footer opener with file-level & per-zone `ZonedLayout` statistics pruning:
    ///
    /// - Evaluates `conjuncts` against `Footer::statistics()` (Tier 1, 0 I/O) and per-column
    ///   `ZonedLayout` zone maps (Tier 2, resolved from `preloaded` tail buffers in 0 extra GETs),
    ///   lowering **only** surviving row windows so pruned column chunks are never fetched or decoded!
    /// - When `conjuncts` is empty, wraps the root `Plan` in [`VortexFileZoneSource`] so 0-I/O
    ///   pushdown aggregates (`COUNT(*)`, `MIN`, `MAX`, `SUM`) resolve directly from footer stats!
    pub async fn open_pruned_sans_io(
        &self,
        known_file_size: Option<u64>,
        conjuncts: &[CompiledConjunct],
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Footer, Arc<Plan>)> {
        let (footer, preloaded) = open_footer_sans_io(
            self.object_id,
            known_file_size,
            self.initial_read_size,
            &self.session,
            io,
        )
        .await?;

        let full_rows = footer.layout().row_count();
        let zone_stats_cache = match &self.shared_state {
            Some(shared) => Arc::clone(shared.decoded_zone_stats()),
            None => Arc::new(DecodedZoneStatsCache::new()),
        };
        #[expect(clippy::single_range_in_vec_init)]
        let surviving_windows = if conjuncts.is_empty() {
            vec![0..full_rows]
        } else {
            let (wins, _) = VortexZonePruner::prune_windows_cached(
                &footer,
                conjuncts,
                &preloaded,
                Some(&zone_stats_cache),
                self.object_id,
                &self.session,
                io,
            )
            .await?;
            wins
        };

        if surviving_windows.is_empty() {
            let empty_plan = Arc::new(Plan::Leaf(Arc::new(EmptyVortexLeaf {
                dtype: footer.layout().dtype().clone(),
            })));
            return Ok((footer, empty_plan));
        }

        let shared_state = if let Some(shared) = &self.shared_state {
            shared.insert_preloaded_for_object(self.object_id, preloaded);
            Arc::clone(shared)
        } else {
            let mut st = VortexSharedState::with_preloaded_segments(preloaded)
                .with_expected_workers(self.expected_workers)
                .with_zone_stats_cache(zone_stats_cache);
            if let Some(cache) = &self.decoded_cache {
                st = st.with_decoded_segment_cache(Arc::clone(cache));
            }
            Arc::new(st)
        };
        let segments: Arc<dyn SegmentSource> = Arc::new(UnreachableSegmentSource);
        let next_share_id = global_next_share_id();
        let resolved_identity = self.object_identity.clone().or_else(|| {
            io.scheduler()
                .registration(self.object_id)
                .map(|spec| spec.identity)
        });
        let base_cx = VortexLowerCx::new(
            &self.registry,
            segments,
            Arc::clone(footer.segment_map()),
            &self.session,
            self.object_id,
            next_share_id,
        )
        .with_target_morsel_rows(self.target_morsel_rows)
        .with_scan_query(self.scan_query.clone())
        .with_object_identity(resolved_identity)
        .with_window_and_state(None, shared_state);

        if surviving_windows.len() == 1 && surviving_windows[0] == (0..full_rows) {
            let data_plan = self.registry.lower(footer.layout(), &base_cx)?;
            let plan = if conjuncts.is_empty()
                && (footer.statistics().is_some()
                    || footer.layout().encoding_id() != crate::layout_ids::file_stats())
            {
                Arc::new(Plan::Indexed {
                    data: data_plan,
                    evidence: Arc::new(VortexFileZoneSource::new(
                        full_rows,
                        footer.statistics().cloned().map(Arc::new),
                        footer.layout().dtype().clone(),
                    )),
                })
            } else {
                data_plan
            };
            return Ok((footer, plan));
        }

        // Partition surviving pruned windows (sub-splitting by `target_morsel_rows` on NVMe only
        // when total surviving rows exceed `65,536`, keeping selective pruned tails inline!).
        let raw_surv_rows: u64 = surviving_windows
            .iter()
            .map(|w| w.end.saturating_sub(w.start))
            .sum();
        let mut morsel_windows = Vec::new();
        for win in surviving_windows {
            if let Some(target) = self.target_morsel_rows
                && target > 0
                && raw_surv_rows > 65_536
            {
                let mut pos = win.start;
                while pos < win.end {
                    let next = (pos + target).min(win.end);
                    morsel_windows.push(pos..next);
                    pos = next;
                }
            } else {
                morsel_windows.push(win);
            }
        }

        let mut children = Vec::with_capacity(morsel_windows.len());
        let mut total_surv_rows = 0u64;
        for win in morsel_windows {
            total_surv_rows = total_surv_rows.saturating_add(win.end.saturating_sub(win.start));
            children.push(base_cx.with_row_window(Some(win)).lower(footer.layout())?);
        }
        let plan = if children.len() == 1
            && let Some(only) = children.pop()
        {
            only
        } else {
            Arc::new(Plan::Concat {
                row_count: total_surv_rows,
                dtype: footer.layout().dtype().clone(),
                children,
            })
        };
        Ok((footer, plan))
    }
}

/// Opens a Vortex file's [`Footer`] and extracts any tail-covered segments **100% sans-IO**
/// through `io`.
pub async fn open_footer_sans_io(
    object_id: ObjectId,
    known_file_size: Option<u64>,
    initial_read_size: Option<u32>,
    session: &VortexSession,
    io: &mut IoCx<'_>,
) -> VortexResult<(Footer, FxHashMap<u32, BufferHandle>)> {
    let local_default_tail =
        u32::try_from(usize::from(MAX_POSTSCRIPT_SIZE) + EOF_SIZE).unwrap_or(65_536);
    let default_tail = if let Some(explicit) = initial_read_size {
        explicit.max(u32::try_from(EOF_SIZE).unwrap_or(8))
    } else if known_file_size.is_none()
        && io
            .scheduler()
            .registration(object_id)
            .and_then(|spec| spec.coalesce)
            .is_some_and(|c| c.distance >= 512 * 1024)
    {
        OBJECT_STORE_INITIAL_READ_SIZE
    } else {
        local_default_tail
    };
    let initial_target = match known_file_size {
        Some(sz) => {
            let tail_len = u64::from(default_tail).min(sz);
            let tail_u32 = u32::try_from(tail_len).unwrap_or(default_tail);
            ReadTarget::new(object_id, ByteRead::range(sz - tail_len, tail_u32))
        }
        None => ReadTarget::new(object_id, ByteRead::suffix(default_tail)),
    };

    let tail_handle = fetch_single_target(io, initial_target).await?;
    let tail_host = tail_handle
        .as_host_opt()
        .cloned()
        .ok_or_else(|| vortex_err!("expected host buffer for Vortex footer read"))?;

    let file_size = known_file_size
        .or_else(|| io.scheduler().object_len(object_id))
        .ok_or_else(|| {
            vortex_err!("IoScheduler did not resolve Vortex object_len on Suffix read")
        })?;

    let mut deserializer = Footer::deserializer(tail_host, session.clone()).with_size(file_size);
    let footer = loop {
        match deserializer.deserialize()? {
            DeserializeStep::NeedMoreData { offset, len } => {
                let len_u32 = u32::try_from(len)
                    .map_err(|e| vortex_err!("footer prefix len overflow: {e}"))?;
                let more_target = ReadTarget::new(object_id, ByteRead::range(offset, len_u32));
                let more_handle = fetch_single_target(io, more_target).await?;
                let more_host = more_handle
                    .as_host_opt()
                    .cloned()
                    .ok_or_else(|| vortex_err!("expected host buffer for footer prefix"))?;
                deserializer.prefix_data(more_host);
            }
            DeserializeStep::NeedFileSize => {
                vortex_bail!("FooterDeserializer requested file_size after with_size")
            }
            DeserializeStep::Done(footer) => break footer,
        }
    };
    for (idx, spec) in footer.segment_map().iter().enumerate() {
        let end = spec
            .offset
            .checked_add(u64::from(spec.length))
            .ok_or_else(|| vortex_err!("SegmentId({idx}) range overflowed u64"))?;
        if end > file_size {
            vortex_bail!(
                "SegmentId({idx}) range {}..{end} exceeds Vortex file size {file_size}",
                spec.offset
            );
        }
    }

    let full_tail = deserializer.buffer();
    let tail_start = file_size.saturating_sub(full_tail.len() as u64);
    let preloaded = extract_covered_segments(tail_start, full_tail, footer.segment_map())?;
    Ok((footer, preloaded))
}

#[derive(Debug)]
struct EmptyVortexLeaf {
    dtype: DType,
}

impl LeafNode for EmptyVortexLeaf {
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
        Canonical::try_empty(&self.dtype).map(IntoArray::into_array)
    }

    fn probe_sorted(
        &self,
        _keys: &KeySlice<'_>,
        _order: &SortOrder,
        _bufs: &ReadBuffers,
    ) -> Option<VortexResult<RowSet>> {
        None
    }
}

async fn fetch_single_target(io: &mut IoCx<'_>, target: ReadTarget) -> VortexResult<BufferHandle> {
    let mut b = ReadBatchBuilder::with_capacity(1);
    b.add_fetch(target);
    let batch = io.session_mut().submit_batch(b, Priority::Pioneer);
    let scheduler = Arc::clone(io.scheduler());
    scheduler.flush(io.session_mut(), None);
    poll_fn(|cx| {
        loop {
            match batch.poll() {
                ReadBatchStep::Ready(Ok(mut bufs)) => {
                    if let Some(h) = bufs.pop() {
                        return Poll::Ready(Ok(h));
                    }
                    return Poll::Ready(Err(vortex_err!("empty ReadBatch result")));
                }
                ReadBatchStep::Ready(Err(err)) => {
                    return Poll::Ready(Err(vortex_err!("{err}")));
                }
                ReadBatchStep::Blocked(waiter) => {
                    if waiter.register(cx.waker().clone()) {
                        continue;
                    }
                    return Poll::Pending;
                }
            }
        }
    })
    .await
}

fn extract_covered_segments(
    tail_start: u64,
    tail_buf: &ByteBuffer,
    segment_map: &[SegmentSpec],
) -> VortexResult<FxHashMap<u32, BufferHandle>> {
    let mut out = FxHashMap::default();
    if tail_buf.is_empty() {
        return Ok(out);
    }
    let tail_end = tail_start.saturating_add(tail_buf.len() as u64);
    for (idx, spec) in segment_map.iter().enumerate() {
        if spec.offset < tail_start {
            continue;
        }
        let seg_end = spec.offset.saturating_add(u64::from(spec.length));
        if seg_end > tail_end {
            continue;
        }
        let Ok(seg_id) = u32::try_from(idx) else {
            continue;
        };
        let s = usize::try_from(spec.offset - tail_start)
            .map_err(|e| vortex_err!("segment start overflow: {e}"))?;
        let e = s
            .checked_add(usize::try_from(spec.length).unwrap_or(usize::MAX))
            .filter(|&end| end <= tail_buf.len())
            .ok_or_else(|| vortex_err!("covered segment slice out of bounds"))?;
        let sliced = DetachPolicy::slice_host(tail_buf, s..e, spec.alignment, true);
        out.insert(seg_id, BufferHandle::new_host(sliced));
    }
    Ok(out)
}

fn root_plan_dtype(plan: &Plan) -> Option<&DType> {
    match plan {
        Plan::Leaf(leaf) => Some(leaf.dtype()),
        Plan::Struct { fields, .. } => Some(fields.dtype()),
        Plan::Nested(nested) => Some(nested.dtype()),
        Plan::Lazy(lazy) => Some(lazy.dtype()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => root_plan_dtype(data),
        Plan::Concat { dtype, .. } | Plan::List { dtype, .. } => Some(dtype),
        Plan::Sequence(seq) => Some(seq.dtype()),
        Plan::Dict { values, .. } => root_plan_dtype(values),
    }
}

pub(crate) fn collect_plan_targets(
    plan: &Plan,
    masks: &[FieldMask],
    reqs: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let all = RowSet::from_range(0..leaf.row_count());
            leaf.reads(&all, reqs);
        }
        Plan::Struct { fields, .. } => {
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in fields.fields(masks)? {
                let sub_masks = if let Some(sf) = sf_opt
                    && let Some(fname) = sf.field_name(idx)
                {
                    let step_field = Field::Name(fname.clone());
                    FieldMaskOps::step(masks, &step_field)
                } else {
                    vec![FieldMask::All]
                };
                collect_plan_targets(&child, &sub_masks, reqs)?;
            }
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_plan_targets(data, masks, reqs)?;
        }
        Plan::Sequence(seq) => {
            for i in 0..seq.len() {
                let child = seq.materialize(i, None)?;
                collect_plan_targets(&child, masks, reqs)?;
            }
        }
        Plan::Concat { children, .. } => {
            for child in children {
                collect_plan_targets(child, masks, reqs)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            let all_masks = [FieldMask::All];
            collect_plan_targets(codes, &all_masks, reqs)?;
            collect_plan_targets(values, &all_masks, reqs)?;
        }
        Plan::List {
            offsets,
            elements,
            validity,
            ..
        } => {
            let all_masks = [FieldMask::All];
            collect_plan_targets(offsets, &all_masks, reqs)?;
            collect_plan_targets(elements, &all_masks, reqs)?;
            if let Some(val_plan) = validity {
                collect_plan_targets(val_plan, &all_masks, reqs)?;
            }
        }
        _ => {}
    }
    Ok(())
}

pub(crate) struct UnreachableSegmentSource;

impl SegmentSource for UnreachableSegmentSource {
    fn request(&self, id: SegmentId) -> SegmentFuture {
        let raw = *id;
        Box::pin(async move {
            vortex_bail!("SegmentSource::request({raw}) called directly instead of IoScheduler")
        })
    }
}
