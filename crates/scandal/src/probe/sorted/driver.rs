//! Sorted key-stream `SortedProbe` (`SemiJoin`) over `Plan` through `IoScheduler` (`R9`, `R10`).

#![allow(clippy::type_complexity)]

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use rustc_hash::{FxHashMap, FxHashSet};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::builtins::ArrayBuiltins;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};

use crate::io::{
    IoLimits, IoScheduler, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use crate::kernel::{
    CompositeKeySpec, CompressedProbe, ProbeKey, RowKey, SortDirection, SortOrder, SortedNullSpan,
    ZoneKeySpan,
};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{
    ColMask, EvalCx, Field, FieldId, FieldMaskOps, IoRequest, KeySlice, Plan, ReadBuffers, RowSet,
};
use crate::probe::sorted::key_spans::{KeySpanFetch, KeySpanWave};

use super::file_cursor::{FileCursor, SortedFileState};
use super::key_stream::KeyStream;
use super::state::{
    MatchMode, SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats,
};
use super::wave_keys::WaveKeys;

const DEFAULT_KEY_ORDERED_WAVE_KEYS: usize = 64;

#[derive(Debug)]
struct ChunkProbeTask {
    file_idx: usize,
    chunk_idx: usize,
    key_bytes: Bytes,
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
    LazyZoneMeta(KeySpanWave<K>),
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
    OrderedBatch(ArrayRef),
}

/// Sorted key-stream probe driver (`MatchMode::Include` semi-join & `MatchMode::Exclude` anti-join)
/// over one or more sorted `Plan` runs (`F12`, `R9`, `R10`).
#[derive(Debug)]
pub struct SortedProbe<K = i64> {
    plan: Arc<Plan>,
    files: Vec<SortedFileState<K>>,
    open_error: Option<VortexError>,
    metadata_locked: bool,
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
    ///
    /// Composite keys require byte identity, including signed zeros and NaN payloads.
    /// Each column can further exclude nulls and NaNs via its `null_eq` and `nan_eq` flags.
    #[must_use]
    pub fn open_composite(
        plan: Arc<Plan>,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        Self::open_composite_runs(
            vec![(plan, None)],
            key_spec,
            proj_cols,
            order_mode,
            scheduler,
        )
    }

    /// Opens a probe over multiple sorted runs with the same encoded equality contract as
    /// [`Self::open_composite`].
    #[must_use]
    pub fn open_composite_runs(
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
        let null_prefix = key_spec.bind_probe_runs(
            runs.iter().map(|(plan, _)| plan.dtype()),
            &mut ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone()),
        );
        let mut probe = Self::open_runs_inner(
            null_prefix,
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
        Self::open_runs(
            vec![(plan, None)],
            key_col,
            proj_cols,
            order,
            order_mode,
            scheduler,
        )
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
        Self::open_runs_inner(
            Ok(None),
            runs,
            key_col,
            proj_cols,
            order,
            order_mode,
            scheduler,
        )
    }

    fn open_runs_inner(
        null_prefix: VortexResult<Option<K>>,
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>)>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let root_plan = runs
            .first()
            .map(|(p, _)| Arc::clone(p))
            .unwrap_or_else(|| Arc::new(Plan::Empty { dtype: DType::Null }));
        let io_scope = scheduler.scope();
        let io_session = io_scope.session();
        let files = null_prefix.and_then(|prefix| {
            runs.into_iter()
                .map(|(p, spans)| {
                    FieldMaskOps::check_names(p.dtype())?;
                    SortedFileState::from_plan(&p, spans, order, prefix.clone())
                })
                .collect::<VortexResult<Vec<_>>>()
        });
        let (files, open_error) = match files {
            Ok(files) => (files, None),
            Err(error) => (Vec::new(), Some(error)),
        };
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
            open_error,
            metadata_locked: false,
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

    /// Loads physical groups for the first run in one metadata wave.
    /// Metadata cannot replace an outstanding wave or change an active cursor.
    #[must_use]
    pub fn with_pending_zone_fetches(mut self, fetch: KeySpanFetch<K>) -> Self {
        if self.metadata_locked || self.open_error.is_some() || self.files.is_empty() {
            return self;
        }
        match KeySpanWave::submit(
            vec![(0, fetch)],
            |_| Some(&self.plan),
            self.key_col,
            self.composite_spec.as_ref(),
            &self.io_scope,
            &mut self.io_session,
            &mut self.key_io_requests,
        ) {
            Ok(Some(wave)) => {
                self.metadata_locked = true;
                self.state = SortedProbeState::LoadingZones;
                self.wave = ActiveWave::LazyZoneMeta(wave);
            }
            Ok(None) => {}
            Err(error) => self.open_error = Some(error),
        }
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
        if !self.metadata_locked
            && let Some(first) = self.files.first_mut()
        {
            first.install_zone_spans(&spans);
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
        self.files
            .iter()
            .map(SortedFileState::cursor)
            .min_by_key(|cursor| cursor.seek_hint)
            .unwrap_or_default()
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
                    if k.cmp_lower(cur, self.order).is_lt() {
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
    /// The first step reports any failure to materialize the sorted runs.
    pub fn step(&mut self) -> VortexResult<SortedProbeProgress> {
        self.metadata_locked = true;
        if let Some(error) = self.open_error.take() {
            self.state = SortedProbeState::Done;
            return Err(error);
        }
        loop {
            match self.state {
                SortedProbeState::LoadingZones => {
                    let ActiveWave::LazyZoneMeta(meta) = &mut self.wave else {
                        vortex_bail!("Missing sorted probe metadata wave");
                    };
                    if let Some(waiter) = meta.poll(self.order, |index, spans| {
                        self.files[index].install_zone_spans(&spans);
                        Ok(())
                    })? {
                        return Ok(SortedProbeProgress::Blocked(waiter));
                    }
                    self.wave = ActiveWave::Idle;
                    self.state = if self.keys.has_pending() || self.keys.is_done() {
                        SortedProbeState::Probing
                    } else {
                        SortedProbeState::NeedKeys
                    };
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
                ActiveWave::OrderedBatch(batch) => {
                    if !self.keys.has_pending()
                        && self.keys.is_done()
                        && !self.has_unsealed_exclude_chunks()
                    {
                        self.state = SortedProbeState::Done;
                    }
                    return Ok(SortedProbeProgress::Batch(batch));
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

                    let key_col_mask = self.key_mask();
                    let is_composite = self.composite_spec.is_some();
                    let mut encoding = WaveKeys::new(&wave_runs);
                    let mut tasks = Vec::new();
                    let mut unique_targets = Vec::new();
                    let mut carried_entries = Vec::new();
                    let mut seen_targets = FxHashSet::default();

                    for (file_idx, file_state) in self.files.iter_mut().enumerate() {
                        let candidate_chunks = file_state.probe_wave(&wave_runs);
                        for (chunk_idx, key_indices) in candidate_chunks {
                            let chunk_plan = &file_state.chunks()[chunk_idx].plan;
                            let field;
                            let dtype = if !is_composite
                                && let Some(root) = chunk_struct_dtype(chunk_plan)
                            {
                                field = root
                                    .as_struct_fields_opt()
                                    .and_then(|fields| fields.field_by_index(self.key_col.0))
                                    .ok_or_else(|| {
                                        vortex_err!("missing sorted key column {}", self.key_col.0)
                                    })?;
                                &field
                            } else {
                                chunk_plan.dtype()
                            };
                            let (key_bytes, key_count) = encoding.encode(key_indices, dtype)?;
                            if key_count == 0 {
                                continue;
                            }
                            let all_rows = RowSet::from_range(0..chunk_plan.row_count());
                            let mut reqs = Vec::new();
                            collect_plan_reads(chunk_plan, &all_rows, &key_col_mask, &mut reqs)?;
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
                                key_count,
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
                    self.io_scope.flush(&mut self.io_session);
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

    fn key_mask(&self) -> ColMask {
        self.composite_spec.as_ref().map_or_else(
            || ColMask::from_indices(vec![self.key_col]),
            CompositeKeySpec::col_mask,
        )
    }

    fn ordering_mask(&self, matches: &[MatchedChunk]) -> Option<ColMask> {
        let first = matches.first()?;
        (self.order_mode == SortedProbeOrderMode::KeyOrdered
            && matches.iter().any(|m| m.file_idx != first.file_idx))
        .then(|| self.key_mask())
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
                    self.files[task.file_idx].record_matches(task.chunk_idx, &matched);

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
                        self.files[task.file_idx].record_matches(task.chunk_idx, &matched);
                        let cur = &mut self.exclude_matched[task.file_idx][task.chunk_idx];
                        *cur = cur.union(&matched);
                    }
                }

                let stream_done = self.keys.is_done();
                // A sealed zone can still follow survivors in another run's
                // open zone. Until we have a cross-run frontier, merge these
                // complements together once the final probe wave completes.
                if !stream_done
                    && self.order_mode == SortedProbeOrderMode::KeyOrdered
                    && self.files.len() > 1
                {
                    return Ok(());
                }
                for file_idx in 0..self.files.len() {
                    let num_zones = self.files[file_idx].num_zones();
                    let seal_end = if stream_done {
                        num_zones
                    } else {
                        self.files[file_idx].cursor().zone_idx.min(num_zones)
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
                        let mut surviving = RowSet::from_range(0..chunk_rows).difference(&excluded);
                        if !preloaded_del.is_empty() {
                            surviving = surviving.difference(&preloaded_del);
                        }
                        if surviving.is_empty() {
                            continue;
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
        // Ordering consumes whole keys even if the projection names only
        // one nested child of a key. Share targets, never partial values.
        let order_keys = self
            .ordering_mask(&matches)
            .filter(|mask| !self.proj_cols.is_all() && *mask != self.proj_cols);
        let mut reqs = Vec::new();
        for m in &matches {
            let plan = &self.files[m.file_idx].chunks()[m.chunk_idx].plan;
            collect_plan_reads(plan, &m.matched, &self.proj_cols, &mut reqs)?;
            if let Some(keys) = &order_keys {
                collect_plan_reads(plan, &m.matched, keys, &mut reqs)?;
            }
            for req in reqs.drain(..) {
                if key_bufs.get(&req.target).is_none() && seen_targets.insert(req.target) {
                    if let Some(h) = self.hot_buffers.get(&req.target) {
                        extra_carried.push((req.target, h.clone()));
                    } else {
                        payload_targets.push(req.target);
                    }
                }
            }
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
        self.io_scope.flush(&mut self.io_session);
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
        let Some(key_mask) = self.ordering_mask(&matches) else {
            self.wave = ActiveWave::DecodingMatches {
                remaining: VecDeque::from(matches),
                bufs,
            };
            return Ok(());
        };

        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let mut keys = Vec::with_capacity(matches.len());
        let mut batches = Vec::with_capacity(matches.len());
        for m in matches {
            self.col_cache.clear();
            let plan = Arc::clone(&self.files[m.file_idx].chunks()[m.chunk_idx].plan);
            let payload = self.decode_chunk_plan(&plan, &m.matched, &bufs)?;
            let key_batch = if self.proj_cols.is_all() || self.proj_cols == key_mask {
                payload.clone()
            } else {
                self.decode_chunk_plan_with_cols(&plan, &m.matched, &bufs, &key_mask)?
            };
            if payload.len() != key_batch.len() || payload.len() as u64 != m.matched.len() {
                vortex_bail!("ordered key and payload selection differ");
            }
            keys.push(self.key_columns(key_batch, &plan, &mut ctx)?);
            batches.push(payload);
        }

        let indices = crate::kernel::ordered_rows::merge_positions::<K>(
            &keys,
            self.composite_spec.as_ref(),
            self.order,
            &mut ctx,
        )?;
        let dtype = batches[0].dtype().clone();
        let sorted = ChunkedArray::try_new(batches, dtype)?
            .into_array()
            .take(PrimitiveArray::from_iter(indices).into_array())?
            .execute::<Canonical>(&mut ctx)?
            .into_array();
        self.rows_matched += sorted.len() as u64;
        self.wave = ActiveWave::OrderedBatch(sorted);
        Ok(())
    }

    fn key_columns(
        &self,
        batch: ArrayRef,
        plan: &Plan,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<ArrayRef>> {
        let Some(fields) = plan.dtype().as_struct_fields_opt() else {
            return Ok(vec![batch]);
        };
        let st = batch.execute::<StructArray>(ctx)?;
        let validity = st.struct_validity();
        let parent = (!validity.definitely_no_nulls()).then(|| validity.to_array(st.len()));
        let logical = |field: FieldId| {
            let name = fields
                .field_name(field.0)
                .ok_or_else(|| vortex_err!("missing key field {}", field.0))?;
            let column = st.unmasked_field_by_name(name)?.clone();
            match &parent {
                Some(valid) => column.mask(valid.clone()),
                None => Ok(column),
            }
        };
        match &self.composite_spec {
            Some(spec) => spec
                .columns()
                .iter()
                .map(|key| logical(key.field))
                .collect(),
            None => Ok(vec![logical(self.key_col)?]),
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
        let probe_bytes = keys.decode_bytes()?;
        let all_rows = RowSet::from_range(0..row_count);
        let key_mask = spec.col_mask();
        let decoded = self.decode_chunk_plan_with_cols(plan, &all_rows, bufs, &key_mask)?;
        let mut exec_ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let encode_cols = self.key_columns(decoded, plan, &mut exec_ctx)?;
        spec.probe_sorted(&encode_cols, &probe_bytes, &mut exec_ctx)
    }

    fn probe_values(&self, values: ArrayRef, keys: &KeySlice<'_>) -> VortexResult<RowSet> {
        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let nulls = SortedNullSpan {
            row_count: values.len(),
            null_count: values
                .validity()?
                .execute_mask(values.len(), &mut ctx)?
                .false_count(),
        };
        let array = values.execute::<Canonical>(&mut ctx)?;
        CompressedProbe::probe_array(&array, nulls, keys, self.order, &mut ctx)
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
            Plan::Leaf(_) | Plan::Dict { .. } => {
                if let Plan::Leaf(leaf) = plan
                    && let Some(result) = leaf.probe_sorted(keys, &self.order, bufs)
                {
                    return result;
                }
                let rows = RowSet::from_range(0..plan.row_count());
                let values =
                    self.decode_chunk_plan_with_cols(plan, &rows, bufs, &ColMask::all())?;
                self.probe_values(values, keys)
            }
            Plan::Indexed { data, .. } => self.probe_chunk_plan(data, keys, bufs),
            Plan::Struct { fields, .. } => {
                let key_mask = FieldMaskOps::from_field_indices(fields.dtype(), &[self.key_col.0]);
                let mut key_fields = fields.fields(&key_mask)?;
                let Some((_, key_plan)) = key_fields.pop() else {
                    vortex_bail!(
                        "SortedProbe key FieldId({}) missing in FieldTable",
                        self.key_col.0
                    );
                };
                if let Some(validity) = fields.validity()? {
                    // Values under null parents need not be ordered. The
                    // physical search is valid only after applying the mask.
                    let rows = RowSet::from_range(0..plan.row_count());
                    let all = ColMask::all();
                    let valid = self.decode_chunk_plan_with_cols(&validity, &rows, bufs, &all)?;
                    let column = self.decode_chunk_plan_with_cols(&key_plan, &rows, bufs, &all)?;
                    return self.probe_values(column.mask(valid)?, keys);
                }
                self.probe_chunk_plan(&key_plan, keys, bufs)
            }
            Plan::RowSequence(seq) => {
                let mut combined = Vec::new();
                for i in 0..seq.region_count() {
                    let span = seq.partition_span(i)?;
                    if span.row_count() == 0 {
                        continue;
                    }
                    let child = seq.materialize(i, None)?;
                    if child.is_proven_empty() {
                        // A missing key cannot establish either match or non-match
                        // for the corresponding rows of a sibling payload.
                        vortex_bail!("cannot probe a pruned key partition at index {i}")
                    }
                    let matched = self.probe_chunk_plan(&child, keys, bufs)?;
                    combined.extend(span.parent_selection(&matched).to_runs_vec());
                }
                Ok(RowSet::from_ranges(combined))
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
                let arr = leaf.decode(rows, bufs, &mut cx)?;
                if cols_mask.is_all() || !arr.dtype().is_struct() {
                    return Ok(arr);
                }
                let masks = cols_mask.to_field_masks(arr.dtype());
                let projected = FieldMaskOps::project_dtype(arr.dtype(), &masks);
                if arr.dtype() == &projected {
                    return Ok(arr);
                }
                let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
                FieldMaskOps::project_struct(arr, &projected, &mut ctx)
            }
            Plan::Indexed { data, .. } => {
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
                    let nested = child_mask(cols_mask, fields.dtype(), idx)?;
                    names.push(name);
                    let arr = self.decode_chunk_plan_with_cols(&child, rows, bufs, &nested)?;
                    cols.push(arr);
                }
                let len = cols
                    .first()
                    .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
                let validity = if let Some(val_plan) = fields.validity()? {
                    let val_arr =
                        self.decode_chunk_plan_with_cols(&val_plan, rows, bufs, &all_cols)?;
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
                let val_rows = values.dictionary_value_rows()?;
                let vals_arr =
                    self.decode_chunk_plan_with_cols(values, &val_rows, bufs, cols_mask)?;
                Ok(DictArray::try_new(codes_arr, vals_arr)?.into_array())
            }
            Plan::RowSequence(seq) => {
                let mut chunks = Vec::new();
                for part in seq.selected(rows) {
                    let part = part?;
                    let child = part.materialize(None)?;
                    if child.is_proven_empty() {
                        vortex_bail!("selected payload rows belong to a pruned partition")
                    }
                    chunks.push(
                        self.decode_chunk_plan_with_cols(&child, &part.rows, bufs, cols_mask)?,
                    );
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
            _ => vortex_bail!("unsupported Plan variant in SortedProbe::decode_chunk_plan"),
        }
    }
}

fn chunk_struct_dtype(plan: &Plan) -> Option<&DType> {
    match plan {
        Plan::Struct { fields, .. } => Some(fields.dtype()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => chunk_struct_dtype(data),
        Plan::RowSequence(seq) if matches!(seq.dtype(), DType::Struct(..)) => Some(seq.dtype()),
        _ => None,
    }
}

fn child_mask(cols: &ColMask, dtype: &DType, idx: usize) -> VortexResult<ColMask> {
    let Some(paths) = cols.field_masks() else {
        return Ok(ColMask::all());
    };
    let name = dtype
        .as_struct_fields_opt()
        .and_then(|fields| fields.field_name(idx))
        .ok_or_else(|| vortex_err!("missing projected field {idx}"))?;
    Ok(ColMask::from_masks(FieldMaskOps::step(
        paths,
        &Field::Name(name.clone()),
    )))
}

fn collect_plan_reads(
    plan: &Plan,
    rows: &RowSet,
    cols: &ColMask,
    out: &mut Vec<IoRequest>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => leaf.reads(rows, out),
        Plan::Deleted { .. } => {
            vortex_bail!("sorted probes cannot apply deletes inside a column")
        }
        Plan::Indexed { data, .. } => {
            collect_plan_reads(data, rows, cols, out)?;
        }
        Plan::Struct { fields, .. } => {
            let all = ColMask::all();
            if let Some(val_plan) = fields.validity()? {
                collect_plan_reads(&val_plan, rows, &all, out)?;
            }
            let masks = cols.to_field_masks(fields.dtype());
            for (idx, child) in fields.fields(&masks)? {
                let nested = child_mask(cols, fields.dtype(), idx)?;
                collect_plan_reads(&child, rows, &nested, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            collect_plan_reads(codes, rows, cols, out)?;
            let val_rows = values.dictionary_value_rows()?;
            collect_plan_reads(values, &val_rows, cols, out)?;
        }
        Plan::RowSequence(seq) => {
            for part in seq.selected(rows) {
                let part = part?;
                let child = part.materialize(None)?;
                collect_plan_reads(&child, &part.rows, cols, out)?;
            }
        }
        _ => {}
    }
    Ok(())
}
