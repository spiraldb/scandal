//! Sorted key-stream `SortedProbe` (`SemiJoin`) over `Plan` through `IoScheduler` (`R9`, `R10`).

#![allow(clippy::type_complexity)]

use std::collections::VecDeque;
use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, PrimitiveArray, Struct, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::io::{
    IoLimits, IoScheduler, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use crate::kernel::{
    CompositeKeySpec, ProbeKey, RowKey, SortDirection, SortOrder, ZoneGallop, ZoneKeySpan,
};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{
    ColMask, EvalCx, FieldId, FieldMaskOps, IoRequest, KeySlice, Plan, ReadBuffers, RowSet,
};

use super::file_cursor::{FileCursor, SortedFileState};
use super::key_stream::KeyStream;
use super::state::{
    MatchMode, SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats,
};

const DEFAULT_KEY_ORDERED_WAVE_KEYS: usize = 64;

/// Format-agnostic callback decoding a fetched zone-metadata `BufferHandle` into per-zone [`ZoneKeySpan`]s.
pub type ZoneSpanDecoder<K> = Box<
    dyn FnOnce(BufferHandle, SortOrder) -> VortexResult<Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>>
        + Send,
>;

struct LazyZoneMetaFetch<K> {
    batch: ReadBatch,
    decode: ZoneSpanDecoder<K>,
}

impl<K> fmt::Debug for LazyZoneMetaFetch<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LazyZoneMetaFetch")
            .field("batch", &self.batch)
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
struct ChunkProbeTask {
    file_idx: usize,
    chunk_idx: usize,
    key_bytes: Vec<u8>,
    key_count: usize,
}

#[derive(Debug)]
struct MatchedChunk {
    file_idx: usize,
    chunk_idx: usize,
    matched: RowSet,
}

#[derive(Debug)]
enum ActiveWave<K> {
    Idle,
    LazyZoneMeta(LazyZoneMetaFetch<K>),
    FetchingKeys {
        tasks: Vec<ChunkProbeTask>,
        batch: ReadBatch,
        targets: Vec<ReadTarget>,
        carried: ReadBuffers,
    },
    FetchingPayload {
        matches: Vec<MatchedChunk>,
        batch: ReadBatch,
        targets: Vec<ReadTarget>,
        carried: ReadBuffers,
    },
    DecodingMatches {
        remaining: VecDeque<MatchedChunk>,
        bufs: ReadBuffers,
    },
    DrainingBatches(VecDeque<ArrayRef>),
}

/// Sorted key-stream probe driver (`MatchMode::Include` semi-join & `MatchMode::Exclude` anti-join)
/// over one or more sorted `Plan` runs (`F12`, `R9`, `R10`).
#[derive(Debug)]
pub struct SortedProbe<K = i64> {
    plan: Arc<Plan>,
    files: Vec<SortedFileState<K>>,
    key_col: FieldId,
    composite_spec: Option<CompositeKeySpec>,
    proj_cols: ColMask,
    order: SortOrder,
    order_mode: SortedProbeOrderMode,
    match_mode: MatchMode,
    max_wave_keys: usize,
    keys: KeyStream<K>,
    state: SortedProbeState,
    wave: ActiveWave<K>,
    exclude_emitted_upto: Vec<usize>,
    exclude_matched: Vec<Vec<RowSet>>,
    scheduler: Arc<IoScheduler>,
    io_scope: IoScope,
    io_session: IoSession,
    canonical_slots: CanonicalSlots,
    col_cache: ColumnCache,
    hot_buffers: FxHashMap<ReadTarget, BufferHandle>,
    key_io_requests: usize,
    payload_io_requests: usize,
    key_runs_probed: usize,
    rows_matched: u64,
}

/// Backwards-compatible alias for [`SortedProbe`].
pub type SemiJoin<K = i64> = SortedProbe<K>;

impl SortedProbe<RowKey> {
    /// Opens a `SortedProbe<RowKey>` over a single sorted `Plan` ordered by `key_spec` (`vortex-row`).
    #[must_use]
    pub fn open_composite(
        plan: Arc<Plan>,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let runs = vec![(Arc::clone(&plan), None)];
        Self::open_composite_runs_inner(plan, runs, key_spec, proj_cols, order_mode, scheduler)
    }

    /// Opens a `SortedProbe<RowKey>` over multiple sorted `Plan` runs ordered by `key_spec`.
    #[must_use]
    pub fn open_composite_runs(
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<RowKey>)>>)>,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let root_plan = runs.first().map(|(p, _)| Arc::clone(p)).unwrap_or_else(|| {
            Arc::new(Plan::Concat {
                row_count: 0,
                dtype: DType::Null,
                children: Vec::new(),
            })
        });
        Self::open_composite_runs_inner(
            root_plan, runs, key_spec, proj_cols, order_mode, scheduler,
        )
    }

    fn open_composite_runs_inner(
        root_plan: Arc<Plan>,
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<RowKey>)>>)>,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let leading = key_spec.leading();
        let zone_order = SortOrder {
            direction: SortDirection::Ascending,
            nulls: leading.order.nulls,
            null_eq: leading.order.null_eq,
            nan_eq: leading.order.nan_eq,
        };
        let mut probe = Self::open_runs_inner(
            root_plan,
            runs,
            leading.field,
            proj_cols,
            zone_order,
            order_mode,
            scheduler,
        );
        probe.composite_spec = Some(key_spec);
        probe
    }

    /// Borrows the active [`CompositeKeySpec`] when opened in composite / `vortex-row` mode.
    #[must_use]
    pub const fn composite_key_spec(&self) -> Option<&CompositeKeySpec> {
        self.composite_spec.as_ref()
    }
}

impl<K: ProbeKey> SortedProbe<K> {
    /// Creates an in-memory / default-scheduler `SortedProbe` over `plan` on `FieldId(0)`.
    #[must_use]
    pub fn new(plan: Arc<Plan>) -> Self {
        Self::open(
            plan,
            FieldId(0),
            ColMask::all(),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::Unordered,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        )
    }

    /// Opens a `SortedProbe` driver over a single sorted `Plan` using `scheduler`.
    #[must_use]
    pub fn open(
        plan: Arc<Plan>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let runs = vec![(Arc::clone(&plan), None)];
        Self::open_runs_inner(plan, runs, key_col, proj_cols, order, order_mode, scheduler)
    }

    /// Opens a `SortedProbe` driver over multiple sorted `Plan` runs (e.g. LSM / Iceberg runs).
    #[must_use]
    pub fn open_runs(
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>)>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let root_plan = runs.first().map(|(p, _)| Arc::clone(p)).unwrap_or_else(|| {
            Arc::new(Plan::Concat {
                row_count: 0,
                dtype: DType::Null,
                children: Vec::new(),
            })
        });
        Self::open_runs_inner(
            root_plan, runs, key_col, proj_cols, order, order_mode, scheduler,
        )
    }

    fn open_runs_inner(
        root_plan: Arc<Plan>,
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>)>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let io_scope = scheduler.scope();
        let io_session = scheduler.session(&io_scope);
        let files: Vec<SortedFileState<K>> = runs
            .into_iter()
            .map(|(p, spans)| SortedFileState::from_plan(&p, spans, order))
            .collect();
        let exclude_emitted_upto = vec![0; files.len()];
        let exclude_matched = files
            .iter()
            .map(|f| vec![RowSet::empty(); f.num_zones()])
            .collect();
        let max_wave_keys = match order_mode {
            SortedProbeOrderMode::Unordered => usize::MAX,
            SortedProbeOrderMode::KeyOrdered => DEFAULT_KEY_ORDERED_WAVE_KEYS,
        };
        Self {
            plan: root_plan,
            files,
            key_col,
            composite_spec: None,
            proj_cols,
            order,
            order_mode,
            match_mode: MatchMode::Include,
            max_wave_keys,
            keys: KeyStream::with_order(order),
            state: SortedProbeState::NeedKeys,
            wave: ActiveWave::Idle,
            exclude_emitted_upto,
            exclude_matched,
            scheduler,
            io_scope,
            io_session,
            canonical_slots: CanonicalSlots::new(),
            col_cache: ColumnCache::new(),
            hot_buffers: FxHashMap::default(),
            key_io_requests: 0,
            payload_io_requests: 0,
            key_runs_probed: 0,
            rows_matched: 0,
        }
    }

    /// Queues a sans-IO `Priority::Pioneer` fetch of `target` through `scheduler` and decodes
    /// per-zone [`ZoneKeySpan`]s on run `0` before probing begins.
    #[must_use]
    pub fn with_pending_zone_fetch(
        mut self,
        target: ReadTarget,
        decode: ZoneSpanDecoder<K>,
    ) -> Self {
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        let batch = self.io_session.submit_batch(builder, Priority::Pioneer);
        self.scheduler
            .flush(&mut self.io_session, Some(&self.io_scope));
        self.key_io_requests += 1;
        self.state = SortedProbeState::LoadingZones;
        self.wave = ActiveWave::LazyZoneMeta(LazyZoneMetaFetch { batch, decode });
        self
    }

    /// Sets [`MatchMode`] (`MatchMode::Include` semi-join vs `MatchMode::Exclude` anti-join complement).
    #[must_use]
    pub const fn with_match_mode(mut self, mode: MatchMode) -> Self {
        self.match_mode = mode;
        self
    }

    /// Returns the configured [`MatchMode`].
    #[must_use]
    pub const fn match_mode(&self) -> MatchMode {
        self.match_mode
    }

    /// Attaches explicit `(row_range, ZoneKeySpan<K>)` zone bounds to run `0`.
    #[must_use]
    pub fn with_zone_spans(mut self, spans: Vec<(Range<u64>, ZoneKeySpan<K>)>) -> Self {
        let order = self.order;
        if let Some(first) = self.files.first_mut() {
            first.install_zone_spans(&spans, order);
        }
        self
    }

    /// Overrides the maximum number of deduplicated key runs processed per wave.
    #[must_use]
    pub const fn with_max_wave_keys(mut self, max_wave_keys: usize) -> Self {
        self.max_wave_keys = if max_wave_keys == 0 { 1 } else { max_wave_keys };
        self
    }

    /// Pushes a sorted batch of probe keys into the RLE `KeyStream`.
    pub fn push_keys(&mut self, keys: &[K]) -> VortexResult<()> {
        self.keys.push_keys(keys)?;
        if self.state == SortedProbeState::NeedKeys {
            self.state = SortedProbeState::Probing;
        }
        Ok(())
    }

    /// Marks the probe key stream as exhausted, flushing the final held key run.
    pub fn finish_keys(&mut self) {
        self.keys.finish_keys();
        if self.state == SortedProbeState::NeedKeys {
            self.state = SortedProbeState::Probing;
        }
    }

    /// Returns the current [`SortedProbeState`].
    #[must_use]
    pub const fn state(&self) -> SortedProbeState {
        self.state
    }

    /// Returns the global `FileCursor` (`min` `seek_hint` across all sorted runs).
    #[must_use]
    pub fn cursor(&self) -> FileCursor {
        if self.files.is_empty() {
            return FileCursor::new();
        }
        let mut min_hint = u64::MAX;
        let mut zone_idx = 0usize;
        for (i, f) in self.files.iter().enumerate() {
            let c = f.cursor();
            if c.seek_hint < min_hint {
                min_hint = c.seek_hint;
                if i == 0 {
                    zone_idx = c.zone_idx;
                }
            }
        }
        FileCursor {
            zone_idx,
            seek_hint: if min_hint == u64::MAX { 0 } else { min_hint },
        }
    }

    /// Global minimum unscanned zone `min` key across all active `FileCursor`s (`R9`).
    #[must_use]
    pub fn seek_hint_key(&self) -> Option<&K> {
        let mut best: Option<&K> = None;
        for f in &self.files {
            let k = f.next_unscanned_min_key()?;
            best = Some(match best {
                None => k,
                Some(cur) => {
                    if k.cmp_order(cur, self.order).is_lt() {
                        k
                    } else {
                        cur
                    }
                }
            });
        }
        best
    }

    /// Returns the root `Plan`.
    #[must_use]
    pub const fn plan(&self) -> &Arc<Plan> {
        &self.plan
    }

    /// Returns the backing `IoScheduler`.
    #[must_use]
    pub const fn scheduler(&self) -> &Arc<IoScheduler> {
        &self.scheduler
    }

    /// Snapshot of `SortedProbe` zone-skip, RLE key deduplication, and 2-phase I/O telemetry.
    #[must_use]
    pub fn stats(&self) -> SortedProbeStats {
        let done = self.state == SortedProbeState::Done;
        let mut total_zones = 0usize;
        let mut zones_probed = 0usize;
        let mut zones_skipped = 0usize;
        for f in &self.files {
            total_zones += f.num_zones();
            let (p, s) = f.zone_counts(done);
            zones_probed += p;
            zones_skipped += s;
        }
        SortedProbeStats {
            total_zones,
            zones_probed,
            zones_skipped,
            key_io_requests: self.key_io_requests,
            payload_io_requests: self.payload_io_requests,
            key_runs_probed: self.key_runs_probed,
            duplicate_keys_collapsed: self.keys.duplicates_collapsed(),
            rows_matched: self.rows_matched,
        }
    }

    fn has_unsealed_exclude_chunks(&self) -> bool {
        self.match_mode == MatchMode::Exclude
            && self
                .files
                .iter()
                .enumerate()
                .any(|(fi, f)| self.exclude_emitted_upto[fi] < f.num_zones())
    }

    /// Advances the `SortedProbe` state machine by one sans-IO step.
    pub fn step(&mut self) -> VortexResult<SortedProbeProgress> {
        loop {
            match self.state {
                SortedProbeState::LoadingZones => {
                    match std::mem::replace(&mut self.wave, ActiveWave::Idle) {
                        ActiveWave::LazyZoneMeta(meta) => match meta.batch.poll() {
                            ReadBatchStep::Ready(res) => {
                                let mut handles = res.map_err(|e| vortex_err!("{e}"))?;
                                let order = self.order;
                                if let Some(handle) = handles.pop()
                                    && let Some(spans) = (meta.decode)(handle, order)?
                                    && let Some(first_file) = self.files.first_mut()
                                {
                                    first_file.install_zone_spans(&spans, order);
                                }
                                self.state = if self.keys.has_pending() || self.keys.is_done() {
                                    SortedProbeState::Probing
                                } else {
                                    SortedProbeState::NeedKeys
                                };
                            }
                            ReadBatchStep::Blocked(waiter) => {
                                self.wave = ActiveWave::LazyZoneMeta(meta);
                                return Ok(SortedProbeProgress::Blocked(waiter));
                            }
                        },
                        other => {
                            self.wave = other;
                            self.state = SortedProbeState::NeedKeys;
                        }
                    }
                }
                SortedProbeState::NeedKeys => {
                    if self.keys.is_done() {
                        if self.has_unsealed_exclude_chunks() {
                            self.state = SortedProbeState::Probing;
                            continue;
                        }
                        self.state = SortedProbeState::Done;
                        return Ok(SortedProbeProgress::Done);
                    }
                    if self.keys.has_pending() {
                        self.state = SortedProbeState::Probing;
                        continue;
                    }
                    return Ok(SortedProbeProgress::NeedKeys {
                        seek_hint: self.cursor().seek_hint,
                    });
                }
                SortedProbeState::Probing => {
                    return self.step_probing();
                }
                SortedProbeState::Done => return Ok(SortedProbeProgress::Done),
            }
        }
    }

    fn step_probing(&mut self) -> VortexResult<SortedProbeProgress> {
        loop {
            match std::mem::replace(&mut self.wave, ActiveWave::Idle) {
                ActiveWave::DecodingMatches {
                    mut remaining,
                    bufs,
                } => {
                    while let Some(m) = remaining.pop_front() {
                        self.col_cache.clear();
                        let chunk_plan =
                            Arc::clone(&self.files[m.file_idx].chunks()[m.chunk_idx].plan);
                        let arr = self.decode_chunk_plan(&chunk_plan, &m.matched, &bufs)?;
                        let n = u64::try_from(arr.len()).unwrap_or(0);
                        if n > 0 {
                            self.rows_matched = self.rows_matched.saturating_add(n);
                            if !remaining.is_empty() {
                                self.wave = ActiveWave::DecodingMatches { remaining, bufs };
                            } else if !self.keys.has_pending() {
                                self.state =
                                    if self.keys.is_done() && !self.has_unsealed_exclude_chunks() {
                                        SortedProbeState::Done
                                    } else if self.keys.is_done() {
                                        SortedProbeState::Probing
                                    } else {
                                        SortedProbeState::NeedKeys
                                    };
                            }
                            return Ok(SortedProbeProgress::Batch(arr));
                        }
                    }
                    if !self.keys.has_pending() {
                        self.state = if self.keys.is_done() && !self.has_unsealed_exclude_chunks() {
                            SortedProbeState::Done
                        } else if self.keys.is_done() {
                            SortedProbeState::Probing
                        } else {
                            SortedProbeState::NeedKeys
                        };
                    }
                }
                ActiveWave::DrainingBatches(mut queue) => {
                    if let Some(batch) = queue.pop_front() {
                        if !queue.is_empty() {
                            self.wave = ActiveWave::DrainingBatches(queue);
                        } else if !self.keys.has_pending() {
                            self.state =
                                if self.keys.is_done() && !self.has_unsealed_exclude_chunks() {
                                    SortedProbeState::Done
                                } else if self.keys.is_done() {
                                    SortedProbeState::Probing
                                } else {
                                    SortedProbeState::NeedKeys
                                };
                        }
                        return Ok(SortedProbeProgress::Batch(batch));
                    }
                }
                ActiveWave::Idle => {
                    let wave_runs = self.keys.drain_wave(self.max_wave_keys);
                    if wave_runs.is_empty() {
                        if self.keys.is_done() {
                            if self.has_unsealed_exclude_chunks() {
                                self.evaluate_key_tasks(Vec::new(), ReadBuffers::empty())?;
                                continue;
                            }
                            self.state = SortedProbeState::Done;
                            return Ok(SortedProbeProgress::Done);
                        }
                        self.state = SortedProbeState::NeedKeys;
                        return Ok(SortedProbeProgress::NeedKeys {
                            seek_hint: self.cursor().seek_hint,
                        });
                    }
                    self.key_runs_probed += wave_runs.len();

                    let key_col_mask = match &self.composite_spec {
                        Some(spec) => spec.col_mask(),
                        None => ColMask::from_indices(vec![self.key_col]),
                    };
                    let is_composite = self.composite_spec.is_some();
                    let order = self.order;
                    let mut tasks = Vec::new();
                    let mut unique_targets = Vec::new();
                    let mut carried_entries = Vec::new();
                    let mut seen_targets = FxHashSet::default();

                    for (file_idx, file_state) in self.files.iter_mut().enumerate() {
                        let candidate_chunks = if is_composite {
                            file_state.probe_wave_with_cmp(&wave_runs, order, |bound, probe_k| {
                                cmp_composite_prefix_encoded(bound, probe_k, order)
                            })
                        } else {
                            file_state.probe_wave(&wave_runs, order)
                        };
                        for (chunk_idx, key_indices) in candidate_chunks {
                            let mut key_bytes = Vec::with_capacity(key_indices.len() * 8);
                            for &ki in &key_indices {
                                wave_runs[ki].key.encode_le(&mut key_bytes);
                            }
                            let chunk_plan = &file_state.chunks()[chunk_idx].plan;
                            let all_rows = RowSet::from_range(0..chunk_plan.row_count());
                            let mut reqs = Vec::new();
                            collect_plan_reads(
                                chunk_plan,
                                &all_rows,
                                &key_col_mask,
                                false,
                                &mut reqs,
                            )?;
                            for req in reqs {
                                if seen_targets.insert(req.target) {
                                    if let Some(h) = self.hot_buffers.get(&req.target) {
                                        carried_entries.push((req.target, h.clone()));
                                    } else {
                                        unique_targets.push(req.target);
                                    }
                                }
                            }
                            tasks.push(ChunkProbeTask {
                                file_idx,
                                chunk_idx,
                                key_bytes,
                                key_count: key_indices.len(),
                            });
                        }
                    }

                    if tasks.is_empty() {
                        if self.match_mode == MatchMode::Exclude {
                            self.evaluate_key_tasks(Vec::new(), ReadBuffers::empty())?;
                        }
                        continue;
                    }
                    let carried_key_bufs = ReadBuffers::from_entries(carried_entries);
                    if unique_targets.is_empty() {
                        self.evaluate_key_tasks(tasks, carried_key_bufs)?;
                        continue;
                    }

                    let mut builder = ReadBatchBuilder::with_capacity(unique_targets.len());
                    for &t in &unique_targets {
                        builder.add_fetch(t);
                    }
                    self.key_io_requests += unique_targets.len();
                    let batch = self.io_session.submit_batch(builder, Priority::Demand);
                    self.scheduler
                        .flush(&mut self.io_session, Some(&self.io_scope));
                    self.wave = ActiveWave::FetchingKeys {
                        tasks,
                        batch,
                        targets: unique_targets,
                        carried: carried_key_bufs,
                    };
                }
                ActiveWave::FetchingKeys {
                    tasks,
                    batch,
                    targets,
                    carried,
                } => match batch.poll() {
                    ReadBatchStep::Ready(res) => {
                        let handles = res.map_err(|e| vortex_err!("{e}"))?;
                        if self.hot_buffers.len() > 16 {
                            self.hot_buffers.clear();
                        }
                        let mut entries = carried.into_entries();
                        for (t, h) in targets.into_iter().zip(handles) {
                            self.hot_buffers.insert(t, h.clone());
                            entries.push((t, h));
                        }
                        let key_bufs = ReadBuffers::from_entries(entries);
                        self.evaluate_key_tasks(tasks, key_bufs)?;
                    }
                    ReadBatchStep::Blocked(waiter) => {
                        self.wave = ActiveWave::FetchingKeys {
                            tasks,
                            batch,
                            targets,
                            carried,
                        };
                        return Ok(SortedProbeProgress::Blocked(waiter));
                    }
                },
                ActiveWave::FetchingPayload {
                    matches,
                    batch,
                    targets,
                    carried,
                } => match batch.poll() {
                    ReadBatchStep::Ready(res) => {
                        let handles = res.map_err(|e| vortex_err!("{e}"))?;
                        if self.hot_buffers.len() > 16 {
                            self.hot_buffers.clear();
                        }
                        let mut entries = carried.into_entries();
                        for (t, h) in targets.into_iter().zip(handles) {
                            self.hot_buffers.insert(t, h.clone());
                            entries.push((t, h));
                        }
                        let all_bufs = ReadBuffers::from_entries(entries);
                        self.materialize_matches(matches, all_bufs)?;
                    }
                    ReadBatchStep::Blocked(waiter) => {
                        self.wave = ActiveWave::FetchingPayload {
                            matches,
                            batch,
                            targets,
                            carried,
                        };
                        return Ok(SortedProbeProgress::Blocked(waiter));
                    }
                },
                ActiveWave::LazyZoneMeta(meta) => {
                    self.wave = ActiveWave::LazyZoneMeta(meta);
                    self.state = SortedProbeState::LoadingZones;
                    return self.step();
                }
            }
        }
    }

    fn required_key_fids(&self) -> Vec<FieldId> {
        match &self.composite_spec {
            Some(spec) => {
                let mut ids = Vec::with_capacity(spec.len());
                for c in spec.columns() {
                    if !ids.contains(&c.field) {
                        ids.push(c.field);
                    }
                }
                ids
            }
            None => vec![self.key_col],
        }
    }

    fn missing_key_fids_for_merge(&self, chunk_plan: &Plan) -> Vec<FieldId> {
        if self.order_mode != SortedProbeOrderMode::KeyOrdered || self.files.len() <= 1 {
            return Vec::new();
        }
        let Some(dt) = chunk_struct_dtype(chunk_plan) else {
            return Vec::new();
        };
        self.required_key_fids()
            .into_iter()
            .filter(|&fid| !self.proj_cols.contains_in_dtype(fid, dt))
            .collect()
    }

    fn effective_payload_cols(&self, chunk_plan: &Plan) -> (ColMask, bool) {
        let missing = self.missing_key_fids_for_merge(chunk_plan);
        if missing.is_empty() {
            return (self.proj_cols.clone(), false);
        }
        let Some(dt) = chunk_struct_dtype(chunk_plan) else {
            return (self.proj_cols.clone(), false);
        };
        if let Some(ids) = self.proj_cols.indices() {
            let mut with_keys = ids.to_vec();
            for fid in missing {
                if !with_keys.contains(&fid) {
                    with_keys.push(fid);
                }
            }
            return (ColMask::from_indices(with_keys), true);
        }
        let mut masks = self.proj_cols.to_field_masks(dt);
        let raw_indices: Vec<usize> = missing.into_iter().map(|f| f.0).collect();
        masks.extend(FieldMaskOps::from_field_indices(dt, &raw_indices));
        (ColMask::from_masks(masks), true)
    }

    fn evaluate_key_tasks(
        &mut self,
        tasks: Vec<ChunkProbeTask>,
        key_bufs: ReadBuffers,
    ) -> VortexResult<()> {
        let mut matches = Vec::new();
        let mut payload_targets = Vec::new();
        let mut extra_carried = Vec::new();
        let mut seen_targets = FxHashSet::default();

        match self.match_mode {
            MatchMode::Include => {
                for task in tasks {
                    let chunk_plan =
                        Arc::clone(&self.files[task.file_idx].chunks()[task.chunk_idx].plan);
                    let preloaded_del = self.files[task.file_idx].chunks()[task.chunk_idx]
                        .preloaded_deleted
                        .clone();
                    let key_slice = KeySlice {
                        data: &task.key_bytes,
                        len: task.key_count,
                    };
                    let mut matched = self.probe_chunk_plan(&chunk_plan, &key_slice, &key_bufs)?;
                    if !preloaded_del.is_empty() {
                        matched = matched.difference(&preloaded_del);
                    }
                    if matched.is_empty() {
                        continue;
                    }
                    if matches!(chunk_plan.as_ref(), Plan::Leaf(_)) {
                        self.files[task.file_idx].advance_leaf_hint(matched.len());
                    }

                    let (read_cols, _) = self.effective_payload_cols(&chunk_plan);
                    let mut reqs = Vec::new();
                    collect_plan_reads(&chunk_plan, &matched, &read_cols, true, &mut reqs)?;
                    for req in reqs {
                        if key_bufs.get(&req.target).is_none() && seen_targets.insert(req.target) {
                            if let Some(h) = self.hot_buffers.get(&req.target) {
                                extra_carried.push((req.target, h.clone()));
                            } else {
                                payload_targets.push(req.target);
                            }
                        }
                    }
                    matches.push(MatchedChunk {
                        file_idx: task.file_idx,
                        chunk_idx: task.chunk_idx,
                        matched,
                    });
                }
            }
            MatchMode::Exclude => {
                for task in tasks {
                    let chunk_plan =
                        Arc::clone(&self.files[task.file_idx].chunks()[task.chunk_idx].plan);
                    let key_slice = KeySlice {
                        data: &task.key_bytes,
                        len: task.key_count,
                    };
                    let matched = self.probe_chunk_plan(&chunk_plan, &key_slice, &key_bufs)?;
                    if !matched.is_empty() {
                        if matches!(chunk_plan.as_ref(), Plan::Leaf(_)) {
                            self.files[task.file_idx].advance_leaf_hint(matched.len());
                        }
                        let cur = &mut self.exclude_matched[task.file_idx][task.chunk_idx];
                        *cur = cur.union(&matched);
                    }
                }

                let stream_done = self.keys.is_done();
                for file_idx in 0..self.files.len() {
                    let num_zones = self.files[file_idx].num_zones();
                    let seal_end = if stream_done {
                        num_zones
                    } else if self.files[file_idx].has_dense_spans() {
                        self.files[file_idx].cursor().zone_idx.min(num_zones)
                    } else {
                        0
                    };
                    let start = self.exclude_emitted_upto[file_idx];
                    if seal_end <= start {
                        continue;
                    }
                    for chunk_idx in start..seal_end {
                        let chunk_plan = Arc::clone(&self.files[file_idx].chunks()[chunk_idx].plan);
                        let preloaded_del = self.files[file_idx].chunks()[chunk_idx]
                            .preloaded_deleted
                            .clone();
                        let chunk_rows = chunk_plan.row_count();
                        let excluded =
                            std::mem::take(&mut self.exclude_matched[file_idx][chunk_idx]);
                        let mut surviving =
                            RowSet::from_range(0..chunk_rows).difference(&excluded);
                        if !preloaded_del.is_empty() {
                            surviving = surviving.difference(&preloaded_del);
                        }
                        if surviving.is_empty() {
                            continue;
                        }
                        let (read_cols, _) = self.effective_payload_cols(&chunk_plan);
                        let mut reqs = Vec::new();
                        collect_plan_reads(
                            &chunk_plan,
                            &surviving,
                            &read_cols,
                            true,
                            &mut reqs,
                        )?;
                        for req in reqs {
                            if key_bufs.get(&req.target).is_none()
                                && seen_targets.insert(req.target)
                            {
                                if let Some(h) = self.hot_buffers.get(&req.target) {
                                    extra_carried.push((req.target, h.clone()));
                                } else {
                                    payload_targets.push(req.target);
                                }
                            }
                        }
                        matches.push(MatchedChunk {
                            file_idx,
                            chunk_idx,
                            matched: surviving,
                        });
                    }
                    self.exclude_emitted_upto[file_idx] = seal_end;
                }
            }
        }

        if matches.is_empty() {
            return Ok(());
        }
        let mut base_entries = key_bufs.into_entries();
        base_entries.extend(extra_carried);
        let merged_bufs = ReadBuffers::from_entries(base_entries);
        if payload_targets.is_empty() {
            return self.materialize_matches(matches, merged_bufs);
        }

        let mut builder = ReadBatchBuilder::with_capacity(payload_targets.len());
        for &t in &payload_targets {
            builder.add_fetch(t);
        }
        self.payload_io_requests += payload_targets.len();
        let batch = self.io_session.submit_batch(builder, Priority::Demand);
        self.scheduler
            .flush(&mut self.io_session, Some(&self.io_scope));
        self.wave = ActiveWave::FetchingPayload {
            matches,
            batch,
            targets: payload_targets,
            carried: merged_bufs,
        };
        Ok(())
    }

    fn materialize_matches(
        &mut self,
        matches: Vec<MatchedChunk>,
        bufs: ReadBuffers,
    ) -> VortexResult<()> {
        // When `KeyOrdered` runs over > 1 overlapping sorted runs in the same wave, merge batches
        // stably by `(key_col, self.order)` so output strictly honors `SortOrder` (`R9`)!
        if self.order_mode == SortedProbeOrderMode::KeyOrdered
            && self.files.len() > 1
            && matches.len() > 1
        {
            let mut batches = Vec::with_capacity(matches.len());
            let mut merge_cols = self.proj_cols.clone();
            let mut strip_synthetic_key = false;
            let mut root_struct_dt: Option<DType> = None;
            for m in matches {
                self.col_cache.clear();
                let chunk_plan = Arc::clone(&self.files[m.file_idx].chunks()[m.chunk_idx].plan);
                if root_struct_dt.is_none() {
                    root_struct_dt = chunk_struct_dtype(&chunk_plan).cloned();
                }
                let (eff_cols, added_key) = self.effective_payload_cols(&chunk_plan);
                merge_cols = eff_cols;
                strip_synthetic_key |= added_key;
                let arr = self.decode_chunk_plan_with_cols(&chunk_plan, &m.matched, &bufs, &merge_cols)?;
                let n = u64::try_from(arr.len()).unwrap_or(0);
                if n > 0 {
                    self.rows_matched = self.rows_matched.saturating_add(n);
                    batches.push(arr);
                }
            }
            if batches.len() > 1 {
                let merged = self.merge_key_ordered_wave(
                    batches,
                    &merge_cols,
                    strip_synthetic_key,
                    root_struct_dt.as_ref(),
                )?;
                let mut single = VecDeque::with_capacity(1);
                single.push_back(merged);
                self.wave = ActiveWave::DrainingBatches(single);
            } else if let Some(only) = batches.pop() {
                let out = if strip_synthetic_key {
                    self.strip_synthetic_key_column(only, &merge_cols, root_struct_dt.as_ref())?
                } else {
                    only
                };
                let mut single = VecDeque::with_capacity(1);
                single.push_back(out);
                self.wave = ActiveWave::DrainingBatches(single);
            }
            return Ok(());
        }

        if !matches.is_empty() {
            self.wave = ActiveWave::DecodingMatches {
                remaining: VecDeque::from(matches),
                bufs,
            };
        }
        Ok(())
    }

    fn resolve_field_pos_in_decoded_struct(
        field_id: FieldId,
        merge_cols: &ColMask,
        root_struct_dt: Option<&DType>,
        st: &vortex_array::ArrayView<'_, Struct>,
    ) -> usize {
        if let Some(ids) = merge_cols.indices()
            && let Some(pos) = ids.iter().position(|&id| id == field_id)
        {
            return pos;
        }
        if let Some(dt) = root_struct_dt {
            let masks = merge_cols.to_field_masks(dt);
            let resolved = FieldMaskOps::resolve_struct_indices(dt, &masks);
            if let Some(pos) = resolved.iter().position(|&idx| idx == field_id.0) {
                return pos;
            }
            if let Some(sf) = dt.as_struct_fields_opt()
                && let Some(key_name) = sf.field_name(field_id.0)
                && let Some(pos) = st.names().iter().position(|n| n == key_name)
            {
                return pos;
            }
        }
        field_id.0.min(st.struct_fields().nfields().saturating_sub(1))
    }

    fn strip_synthetic_key_column(
        &self,
        arr: ArrayRef,
        merge_cols: &ColMask,
        root_struct_dt: Option<&DType>,
    ) -> VortexResult<ArrayRef> {
        let Some(st) = arr.as_opt::<Struct>() else {
            return Ok(arr);
        };
        let mut strip_positions = Vec::new();
        if let Some(dt) = root_struct_dt {
            for fid in self.required_key_fids() {
                if !self.proj_cols.contains_in_dtype(fid, dt) {
                    strip_positions.push(Self::resolve_field_pos_in_decoded_struct(
                        fid,
                        merge_cols,
                        root_struct_dt,
                        &st,
                    ));
                }
            }
        } else {
            strip_positions.push(Self::resolve_field_pos_in_decoded_struct(
                self.key_col,
                merge_cols,
                root_struct_dt,
                &st,
            ));
        }
        let nfields = st.struct_fields().nfields();
        let len = arr.len();
        let validity = st.struct_validity();
        let mut names = Vec::with_capacity(nfields.saturating_sub(strip_positions.len()));
        let mut fields = Vec::with_capacity(nfields.saturating_sub(strip_positions.len()));
        for idx in 0..nfields {
            if strip_positions.contains(&idx) {
                continue;
            }
            if let Some(name) = st.names().get(idx) {
                names.push(name.clone());
                fields.push(st.unmasked_field(idx).clone());
            }
        }
        Ok(StructArray::try_new(FieldNames::from(names), fields, len, validity)?.into_array())
    }

    fn merge_key_ordered_wave(
        &self,
        batches: Vec<ArrayRef>,
        merge_cols: &ColMask,
        strip_synthetic_key: bool,
        root_struct_dt: Option<&DType>,
    ) -> VortexResult<ArrayRef> {
        let mut exec_ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let first_dtype = batches[0].dtype().clone();
        let concatenated = ChunkedArray::try_new(batches, first_dtype)?
            .into_array()
            .execute::<Canonical>(&mut exec_ctx)?
            .into_array();
        let total = concatenated.len();
        if total <= 1 {
            return if strip_synthetic_key {
                self.strip_synthetic_key_column(concatenated, merge_cols, root_struct_dt)
            } else {
                Ok(concatenated)
            };
        }

        let indices: Vec<u64> = if let Some(spec) = &self.composite_spec {
            let mut encode_cols = Vec::with_capacity(spec.len());
            if let Some(st) = concatenated.as_opt::<Struct>() {
                for skc in spec.columns() {
                    let pos = Self::resolve_field_pos_in_decoded_struct(
                        skc.field,
                        merge_cols,
                        root_struct_dt,
                        &st,
                    );
                    encode_cols.push(st.unmasked_field(pos).clone());
                }
            } else {
                encode_cols.push(concatenated.clone());
            }
            let table = spec.encode_columns(&encode_cols, &mut exec_ctx)?;
            let mut order_perm: Vec<usize> = (0..total).collect();
            order_perm.sort_by(|&a, &b| table.bytes_at(a).cmp(table.bytes_at(b)));
            order_perm
                .into_iter()
                .map(|idx| u64::try_from(idx).unwrap_or(0))
                .collect()
        } else {
            let key_arr = if let Some(st) = concatenated.as_opt::<Struct>() {
                let key_pos = Self::resolve_field_pos_in_decoded_struct(
                    self.key_col,
                    merge_cols,
                    root_struct_dt,
                    &st,
                );
                st.unmasked_field(key_pos).clone()
            } else {
                concatenated.clone()
            };

            let mut keyed_rows: Vec<(usize, K)> = Vec::with_capacity(total);
            for row_idx in 0..total {
                let s = key_arr.execute_scalar(row_idx, &mut exec_ctx)?;
                let k = K::from_scalar(&s).ok_or_else(|| {
                    vortex_err!("unable to extract ProbeKey during KeyOrdered merge")
                })?;
                keyed_rows.push((row_idx, k));
            }
            keyed_rows.sort_by(|(_, a), (_, b)| a.cmp_order(b, self.order));
            keyed_rows
                .into_iter()
                .map(|(idx, _)| u64::try_from(idx).unwrap_or(0))
                .collect()
        };

        let idx_arr = PrimitiveArray::from_iter(indices).into_array();
        let sorted = concatenated
            .take(idx_arr)?
            .execute::<Canonical>(&mut exec_ctx)
            .map(IntoArray::into_array)?;
        if strip_synthetic_key {
            self.strip_synthetic_key_column(sorted, merge_cols, root_struct_dt)
        } else {
            Ok(sorted)
        }
    }

    fn probe_composite_chunk_plan(
        &mut self,
        plan: &Plan,
        keys: &KeySlice<'_>,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        let Some(spec) = self.composite_spec.clone() else {
            vortex_bail!("probe_composite_chunk_plan called without CompositeKeySpec");
        };
        let row_count = plan.row_count();
        if row_count == 0 || keys.len == 0 {
            return Ok(RowSet::empty());
        }
        let probe_bytes = decode_length_prefixed_keys(keys)?;
        let all_rows = RowSet::from_range(0..row_count);
        let key_mask = spec.col_mask();
        let decoded = self.decode_chunk_plan_with_cols(plan, &all_rows, bufs, &key_mask)?;
        let mut exec_ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let canon = decoded.execute::<Canonical>(&mut exec_ctx)?.into_array();

        let mut encode_cols = Vec::with_capacity(spec.len());
        if let Some(st) = canon.as_opt::<Struct>() {
            let root_dt = chunk_struct_dtype(plan);
            for skc in spec.columns() {
                let pos = Self::resolve_field_pos_in_decoded_struct(
                    skc.field, &key_mask, root_dt, &st,
                );
                encode_cols.push(st.unmasked_field(pos).clone());
            }
        } else {
            encode_cols.push(canon);
        }

        let table = spec.encode_columns(&encode_cols, &mut exec_ctx)?;
        let n = table.len();
        let mut runs: Vec<Range<u64>> = Vec::with_capacity(probe_bytes.len());
        let mut cursor = 0usize;

        for &target_key in &probe_bytes {
            if cursor >= n {
                break;
            }
            let lo = ZoneGallop::partition_point_from(cursor, n, |idx| {
                table.bytes_at(idx) < target_key
            });
            cursor = lo;
            if lo < n && table.bytes_at(lo) == target_key {
                let hi = ZoneGallop::partition_point_from(lo, n, |idx| {
                    table.bytes_at(idx) == target_key
                });
                runs.push(lo as u64..hi as u64);
                cursor = hi;
            }
        }
        Ok(RowSet::from_ranges(runs))
    }

    fn probe_chunk_plan(
        &mut self,
        plan: &Plan,
        keys: &KeySlice<'_>,
        bufs: &ReadBuffers,
    ) -> VortexResult<RowSet> {
        if self.composite_spec.is_some() {
            return self.probe_composite_chunk_plan(plan, keys, bufs);
        }
        match plan {
            Plan::Leaf(leaf) => {
                if let Some(res) = leaf.probe_sorted(keys, &self.order, bufs) {
                    return res;
                }
                vortex_bail!(
                    "LeafNode {:?} does not implement probe_sorted",
                    leaf.dtype()
                )
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.probe_chunk_plan(data, keys, bufs)
            }
            Plan::Struct { fields, .. } => {
                let key_mask = FieldMaskOps::from_field_indices(fields.dtype(), &[self.key_col.0]);
                let mut key_fields = fields.fields(&key_mask)?;
                let Some((_, key_plan)) = key_fields.pop() else {
                    vortex_bail!(
                        "SortedProbe key FieldId({}) missing in FieldTable",
                        self.key_col.0
                    );
                };
                self.probe_chunk_plan(&key_plan, keys, bufs)
            }
            Plan::Dict { codes, values, .. } => {
                let all_codes = RowSet::from_range(0..codes.row_count());
                let all_vals = RowSet::from_range(0..values.row_count());
                let codes_arr = self.decode_chunk_plan(codes, &all_codes, bufs)?;
                let vals_arr = self.decode_chunk_plan(values, &all_vals, bufs)?;
                let dict_arr = DictArray::try_new(codes_arr, vals_arr)?.into_array();
                let mut exec_ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
                let canon = dict_arr.execute::<Canonical>(&mut exec_ctx)?.into_array();
                let mut matched = Vec::new();
                for idx in 0..canon.len() {
                    let s = canon.execute_scalar(idx, &mut exec_ctx)?;
                    if let Some(k) = K::from_scalar(&s) {
                        let mut enc = Vec::new();
                        k.encode_le(&mut enc);
                        if keys_contains_encoded(keys, &enc) {
                            matched.push(u64::try_from(idx).unwrap_or(0));
                        }
                    }
                }
                Ok(RowSet::from_indices(matched))
            }
            Plan::Sequence(seq) => {
                let mut combined = RowSet::empty();
                for i in 0..seq.len() {
                    let cr = seq.child_row_range(i);
                    let child = seq.materialize(i, None)?;
                    let sub = self.probe_chunk_plan(&child, keys, bufs)?;
                    if !sub.is_empty() {
                        let shifted = if cr.start == 0 {
                            sub
                        } else {
                            let runs: Vec<Range<u64>> = sub
                                .to_runs_vec()
                                .into_iter()
                                .map(|r| (r.start + cr.start)..(r.end + cr.start))
                                .collect();
                            RowSet::from_sorted_disjoint_runs(runs)
                        };
                        combined = combined.union(&shifted);
                    }
                }
                Ok(combined)
            }
            Plan::Concat { children, .. } => {
                let mut offset = 0u64;
                let mut combined = RowSet::empty();
                for child in children {
                    let sub = self.probe_chunk_plan(child, keys, bufs)?;
                    if !sub.is_empty() {
                        let shifted = if offset == 0 {
                            sub
                        } else {
                            let runs: Vec<Range<u64>> = sub
                                .to_runs_vec()
                                .into_iter()
                                .map(|r| (r.start + offset)..(r.end + offset))
                                .collect();
                            RowSet::from_sorted_disjoint_runs(runs)
                        };
                        combined = combined.union(&shifted);
                    }
                    offset = offset.saturating_add(child.row_count());
                }
                Ok(combined)
            }
            _ => vortex_bail!("unsupported Plan variant in SortedProbe::probe_chunk_plan"),
        }
    }

    fn decode_chunk_plan(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        let proj_cols = self.proj_cols.clone();
        self.decode_chunk_plan_with_cols(plan, rows, bufs, &proj_cols)
    }

    fn decode_chunk_plan_with_cols(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cols_mask: &ColMask,
    ) -> VortexResult<ArrayRef> {
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = EvalCx::new(&self.canonical_slots, &mut self.col_cache);
                leaf.decode(rows, bufs, &mut cx)
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.decode_chunk_plan_with_cols(data, rows, bufs, cols_mask)
            }
            Plan::Struct { fields, .. } => {
                let masks = cols_mask.to_field_masks(fields.dtype());
                let projected = fields.fields(&masks)?;
                let mut names = Vec::with_capacity(projected.len());
                let mut cols = Vec::with_capacity(projected.len());
                let sf_opt = fields.dtype().as_struct_fields_opt();
                let all_cols = ColMask::all();
                for (idx, child) in projected {
                    let name = sf_opt
                        .and_then(|sf| sf.field_name(idx).cloned())
                        .unwrap_or_else(|| format!("c_{idx}").into());
                    names.push(name);
                    let arr = self.decode_chunk_plan_with_cols(&child, rows, bufs, &all_cols)?;
                    cols.push(arr);
                }
                let len = cols
                    .first()
                    .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
                let validity = if let Some(val_plan) = fields.validity()? {
                    let val_arr = self.decode_chunk_plan_with_cols(&val_plan, rows, bufs, &all_cols)?;
                    let mut exec_ctx =
                        ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
                    let bool_arr = val_arr.execute::<BoolArray>(&mut exec_ctx)?;
                    Validity::from(bool_arr.to_bit_buffer())
                } else if fields.dtype().is_nullable() {
                    Validity::AllValid
                } else {
                    Validity::NonNullable
                };
                let field_names: FieldNames = names.into_iter().collect();
                Ok(StructArray::try_new(field_names, cols, len, validity)?.into_array())
            }
            Plan::Dict { codes, values, .. } => {
                let all_cols = ColMask::all();
                let codes_arr = self.decode_chunk_plan_with_cols(codes, rows, bufs, &all_cols)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let vals_arr = self.decode_chunk_plan_with_cols(values, &val_rows, bufs, cols_mask)?;
                Ok(DictArray::try_new(codes_arr, vals_arr)?.into_array())
            }
            Plan::Sequence(seq) => {
                let mut chunks = Vec::new();
                if let Some(bounds) = rows.bounds() {
                    let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                    for i in start_idx..seq.len() {
                        let cr = seq.child_row_range(i);
                        if cr.start >= bounds.end {
                            break;
                        }
                        let local = rows.intersect(&RowSet::from_range(cr.clone()));
                        if !local.is_empty() {
                            let shifted = if cr.start == 0 {
                                local
                            } else {
                                let runs: Vec<_> = local
                                    .to_runs_vec()
                                    .into_iter()
                                    .map(|r| (r.start - cr.start)..(r.end - cr.start))
                                    .collect();
                                RowSet::from_sorted_disjoint_runs(runs)
                            };
                            let child = seq.materialize(i, None)?;
                            chunks.push(self.decode_chunk_plan_with_cols(
                                &child,
                                &shifted,
                                bufs,
                                cols_mask,
                            )?);
                        }
                    }
                }
                if chunks.len() == 1 {
                    return Ok(chunks.remove(0));
                }
                let out_dt = match chunks.first() {
                    Some(first) => first.dtype().clone(),
                    None => FieldMaskOps::project_dtype(
                        seq.dtype(),
                        &cols_mask.to_field_masks(seq.dtype()),
                    ),
                };
                Ok(ChunkedArray::try_new(chunks, out_dt)?.into_array())
            }
            Plan::Concat {
                children, dtype, ..
            } => {
                if children.len() == 1 {
                    return self.decode_chunk_plan_with_cols(&children[0], rows, bufs, cols_mask);
                }
                let mut chunks = Vec::new();
                let mut offset = 0u64;
                for child in children {
                    let c_len = child.row_count();
                    let end = offset.saturating_add(c_len);
                    let local = rows.intersect(&RowSet::from_range(offset..end));
                    if !local.is_empty() {
                        let shifted = if offset == 0 {
                            local
                        } else {
                            let runs: Vec<_> = local
                                .to_runs_vec()
                                .into_iter()
                                .map(|r| (r.start - offset)..(r.end - offset))
                                .collect();
                            RowSet::from_sorted_disjoint_runs(runs)
                        };
                        chunks.push(self.decode_chunk_plan_with_cols(
                            child,
                            &shifted,
                            bufs,
                            cols_mask,
                        )?);
                    }
                    offset = end;
                }
                if chunks.len() == 1 {
                    return Ok(chunks.remove(0));
                }
                let out_dt = match chunks.first() {
                    Some(first) => first.dtype().clone(),
                    None => FieldMaskOps::project_dtype(dtype, &cols_mask.to_field_masks(dtype)),
                };
                Ok(ChunkedArray::try_new(chunks, out_dt)?.into_array())
            }
            _ => vortex_bail!("unsupported Plan variant in SortedProbe::decode_chunk_plan"),
        }
    }
}

fn chunk_struct_dtype(plan: &Plan) -> Option<&DType> {
    match plan {
        Plan::Struct { fields, .. } => Some(fields.dtype()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => chunk_struct_dtype(data),
        Plan::Sequence(seq) if matches!(seq.dtype(), DType::Struct(..)) => Some(seq.dtype()),
        Plan::Concat { dtype, .. } if matches!(dtype, DType::Struct(..)) => Some(dtype),
        _ => None,
    }
}

fn collect_plan_reads(
    plan: &Plan,
    rows: &RowSet,
    cols: &ColMask,
    include_struct_validity: bool,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => leaf.reads(rows, out),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_plan_reads(data, rows, cols, include_struct_validity, out)?;
        }
        Plan::Struct { fields, .. } => {
            let all = ColMask::all();
            if include_struct_validity && let Some(val_plan) = fields.validity()? {
                collect_plan_reads(&val_plan, rows, &all, true, out)?;
            }
            let masks = cols.to_field_masks(fields.dtype());
            for (_, child) in fields.fields(&masks)? {
                collect_plan_reads(&child, rows, &all, true, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            collect_plan_reads(codes, rows, cols, include_struct_validity, out)?;
            let val_rows = RowSet::from_range(0..values.row_count());
            collect_plan_reads(values, &val_rows, cols, include_struct_validity, out)?;
        }
        Plan::Sequence(seq) => {
            if let Some(bounds) = rows.bounds() {
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let local = rows.intersect(&RowSet::from_range(cr.clone()));
                    if !local.is_empty() {
                        let shifted = if cr.start == 0 {
                            local
                        } else {
                            let runs: Vec<_> = local
                                .to_runs_vec()
                                .into_iter()
                                .map(|r| (r.start - cr.start)..(r.end - cr.start))
                                .collect();
                            RowSet::from_sorted_disjoint_runs(runs)
                        };
                        let child = seq.materialize(i, None)?;
                        collect_plan_reads(&child, &shifted, cols, include_struct_validity, out)?;
                    }
                }
            }
        }
        Plan::Concat { children, .. } => {
            let mut offset = 0u64;
            for child in children {
                let c_len = child.row_count();
                let end = offset.saturating_add(c_len);
                let local = rows.intersect(&RowSet::from_range(offset..end));
                if !local.is_empty() {
                    let shifted = if offset == 0 {
                        local
                    } else {
                        let runs: Vec<_> = local
                            .to_runs_vec()
                            .into_iter()
                            .map(|r| (r.start - offset)..(r.end - offset))
                            .collect();
                        RowSet::from_sorted_disjoint_runs(runs)
                    };
                    collect_plan_reads(child, &shifted, cols, include_struct_validity, out)?;
                }
                offset = end;
            }
        }
        _ => {}
    }
    Ok(())
}

fn decode_length_prefixed_keys<'a>(keys: &'a KeySlice<'a>) -> VortexResult<Vec<&'a [u8]>> {
    let mut out = Vec::with_capacity(keys.len);
    let mut pos = 0usize;
    let data = keys.data;
    for _ in 0..keys.len {
        let Some(lb) = data.get(pos..pos + 4) else {
            vortex_bail!("truncated composite KeySlice length at byte {pos}");
        };
        let slen = u32::from_le_bytes([lb[0], lb[1], lb[2], lb[3]]) as usize;
        pos += 4;
        let Some(slice) = data.get(pos..pos + slen) else {
            vortex_bail!("truncated composite KeySlice payload ({slen}B) at byte {pos}");
        };
        out.push(slice);
        pos += slen;
    }
    Ok(out)
}

/// Compares a composite zone boundary `bound` (which may be a 1-column leading `vortex-row` prefix
/// of length `B` or a full composite `RowKey`) against a full composite `probe_key` (`len >= B`):
/// - Because `vortex-row` concatenates each column's self-delimiting byte encoding left-to-right,
///   the first `bound_bytes.len()` bytes of `probe_bytes` are **byte-for-byte identical** to the
///   leading column(s) of `probe_key`!
/// - Comparing `bound_bytes` against `&probe_bytes[..bound_bytes.len()]` therefore yields
///   `Ordering::Equal` whenever `probe_key.k0 == bound.k0`, ensuring `ZoneGallop` NEVER falsely
///   skips a zone whose leading key ties `probe_key.k0`!
fn cmp_composite_prefix_encoded<K: ProbeKey>(
    bound: &K,
    probe_key: &K,
    order: SortOrder,
) -> std::cmp::Ordering {
    let mut b_enc = Vec::new();
    let mut p_enc = Vec::new();
    bound.encode_le(&mut b_enc);
    probe_key.encode_le(&mut p_enc);
    if b_enc.len() >= 4 && p_enc.len() >= 4 {
        let b_len = u32::from_le_bytes([b_enc[0], b_enc[1], b_enc[2], b_enc[3]]) as usize;
        let p_len = u32::from_le_bytes([p_enc[0], p_enc[1], p_enc[2], p_enc[3]]) as usize;
        if b_enc.len() == 4 + b_len
            && p_enc.len() == 4 + p_len
            && b_len <= p_len
        {
            let b_raw = &b_enc[4..];
            let p_prefix = &p_enc[4..4 + b_len];
            return match order.direction {
                SortDirection::Ascending => b_raw.cmp(p_prefix),
                SortDirection::Descending => p_prefix.cmp(b_raw),
            };
        }
    }
    bound.cmp_order(probe_key, order)
}

fn keys_contains_encoded(keys: &KeySlice<'_>, needle: &[u8]) -> bool {
    if needle.is_empty() || keys.len == 0 {
        return false;
    }
    if keys.data.len() == keys.len.saturating_mul(needle.len()) {
        return keys.data.chunks_exact(needle.len()).any(|c| c == needle);
    }
    let mut pos = 0usize;
    for _ in 0..keys.len {
        let Some(lb) = keys.data.get(pos..pos + 4) else {
            return false;
        };
        let slen = u32::from_le_bytes([lb[0], lb[1], lb[2], lb[3]]) as usize;
        if keys.data.get(pos..pos + 4 + slen) == Some(needle) {
            return true;
        }
        pos += 4 + slen;
    }
    false
}
