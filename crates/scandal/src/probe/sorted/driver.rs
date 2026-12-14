//! Sorted key-stream `SortedProbe` (`SemiJoin`) over `Plan` through `IoScheduler` (`R9`, `R10`).

#![allow(clippy::type_complexity)]

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use vortex_array::arrays::{ChunkedArray, PrimitiveArray};
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};

use crate::io::{IoLimits, IoScheduler, IoScope, IoSession};
use crate::kernel::{
    CompositeKeySpec, CompressedProbe, ProbeKey, RowKey, SortDirection, SortOrder, SortedNullSpan,
    ZoneKeySpan,
};
use crate::morsel::CanonicalSlots;
use crate::plan::{ColMask, FieldId, FieldMaskOps, KeySlice, Plan, RowSet};
use crate::probe::ProbeCache;
use crate::probe::projection::{Projection, Projections, logical_keys};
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
    projection: Projection,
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
struct Payload {
    projection: Projection,
    order_key: Option<Projection>,
    plan: Arc<Plan>,
}

#[derive(Debug)]
enum ActiveWave<K> {
    Idle,
    LazyZoneMeta(KeySpanWave<K>),
    FetchingKeys {
        tasks: Vec<ChunkProbeTask>,
        wave: Projections,
    },
    FetchingPayload {
        matches: Vec<Payload>,
        wave: Projections,
    },
    DecodingMatches {
        remaining: VecDeque<Payload>,
        wave: Projections,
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
    exec_ctx: ExecutionCtx,
    cache: ProbeCache,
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
                    let nfields = p
                        .dtype()
                        .as_struct_fields_opt()
                        .map_or(1, |fields| fields.nfields());
                    if key_col.0 >= nfields {
                        vortex_bail!("missing sorted key column {}", key_col.0);
                    }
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
            cache: ProbeCache::for_scheduler(&scheduler),
            scheduler,
            io_scope,
            io_session,
            canonical_slots: CanonicalSlots::new(),
            exec_ctx: ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone()),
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
        if self.state == SortedProbeState::Done {
            vortex_bail!("cannot push keys after sorted probe ended");
        }
        self.keys.push_keys(keys).inspect_err(|_| self.abort())?;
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
    /// An error ends the stream. A failed key wave cannot establish which
    /// rows are safe to emit as an anti-join complement.
    pub fn step(&mut self) -> VortexResult<SortedProbeProgress> {
        self.advance().inspect_err(|_| self.abort())
    }

    fn abort(&mut self) {
        self.wave = ActiveWave::Idle;
        self.state = SortedProbeState::Done;
        self.metadata_locked = true;
        self.keys.abort();
        self.io_scope.clear();
        debug_assert!(self.keys.is_done());
    }

    fn advance(&mut self) -> VortexResult<SortedProbeProgress> {
        self.metadata_locked = true;
        if let Some(error) = self.open_error.take() {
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
                    mut wave,
                } => {
                    while let Some(m) = remaining.pop_front() {
                        let arr =
                            wave.decode(m.projection, &self.canonical_slots, &mut self.exec_ctx)?;
                        let n = u64::try_from(arr.len()).unwrap_or(0);
                        if n > 0 {
                            self.rows_matched = self.rows_matched.saturating_add(n);
                            if !remaining.is_empty() {
                                self.wave = ActiveWave::DecodingMatches { remaining, wave };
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
                                self.evaluate_key_tasks(Vec::new(), Projections::default())?;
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
                    let mut wave = Projections::default();
                    for (file_idx, file_state) in self.files.iter_mut().enumerate() {
                        let candidate_chunks = file_state.probe_wave(&wave_runs);
                        for (chunk_idx, key_indices) in candidate_chunks {
                            let chunk_plan = &file_state.chunks()[chunk_idx].plan;
                            let field;
                            let dtype = if !is_composite && chunk_plan.dtype().is_struct() {
                                field = chunk_plan
                                    .dtype()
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
                            let projection =
                                wave.bind(chunk_plan, &all_rows, &key_col_mask, &self.io_scope)?;
                            tasks.push(ChunkProbeTask {
                                projection,
                                file_idx,
                                chunk_idx,
                                key_bytes,
                                key_count,
                            });
                        }
                    }

                    if tasks.is_empty() {
                        if self.match_mode == MatchMode::Exclude {
                            self.evaluate_key_tasks(Vec::new(), Projections::default())?;
                        }
                        continue;
                    }
                    self.wave = ActiveWave::FetchingKeys { tasks, wave };
                }
                ActiveWave::FetchingKeys { tasks, mut wave } => {
                    if let Some(waiter) = wave.poll(
                        &self.cache,
                        &self.io_scope,
                        &mut self.io_session,
                        &mut self.key_io_requests,
                        &self.canonical_slots,
                        &mut self.exec_ctx,
                    )? {
                        self.wave = ActiveWave::FetchingKeys { tasks, wave };
                        return Ok(SortedProbeProgress::Blocked(waiter));
                    }
                    self.evaluate_key_tasks(tasks, wave)?;
                }
                ActiveWave::FetchingPayload { matches, mut wave } => {
                    if let Some(waiter) = wave.poll(
                        &self.cache,
                        &self.io_scope,
                        &mut self.io_session,
                        &mut self.payload_io_requests,
                        &self.canonical_slots,
                        &mut self.exec_ctx,
                    )? {
                        self.wave = ActiveWave::FetchingPayload { matches, wave };
                        return Ok(SortedProbeProgress::Blocked(waiter));
                    }
                    self.materialize_matches(matches, wave)?;
                }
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
        mut wave: Projections,
    ) -> VortexResult<()> {
        let mut matches = Vec::new();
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
                    let mut matched =
                        self.probe_chunk_plan(&chunk_plan, &key_slice, &mut wave, task.projection)?;
                    if let Some(rows) =
                        &self.files[task.file_idx].chunks()[task.chunk_idx].candidates
                    {
                        matched = matched.intersect(rows);
                    }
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
                    let matched =
                        self.probe_chunk_plan(&chunk_plan, &key_slice, &mut wave, task.projection)?;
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
                        let candidates = self.files[file_idx].chunks()[chunk_idx]
                            .candidates
                            .clone()
                            .unwrap_or_else(|| RowSet::from_range(0..chunk_rows));
                        let mut surviving = candidates.difference(&excluded);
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
        let ordering = self.ordering_mask(&matches);
        let ordered = ordering.is_some();
        let order_keys =
            ordering.filter(|mask| !self.proj_cols.is_all() && *mask != self.proj_cols);
        let keys = wave.into_buffers();
        let mut wave = Projections::default();
        let mut payloads = Vec::with_capacity(matches.len());
        for m in matches {
            let plan = &self.files[m.file_idx].chunks()[m.chunk_idx].plan;
            let projection = wave.bind(plan, &m.matched, &self.proj_cols, &self.io_scope)?;
            let order_key = if let Some(keys) = &order_keys {
                Some(wave.bind(plan, &m.matched, keys, &self.io_scope)?)
            } else {
                ordered.then_some(projection)
            };
            payloads.push(Payload {
                projection,
                order_key,
                plan: Arc::clone(plan),
            });
        }
        wave.reuse(keys);
        self.wave = ActiveWave::FetchingPayload {
            matches: payloads,
            wave,
        };
        Ok(())
    }

    fn materialize_matches(
        &mut self,
        matches: Vec<Payload>,
        mut wave: Projections,
    ) -> VortexResult<()> {
        if matches.first().is_none_or(|m| m.order_key.is_none()) {
            self.wave = ActiveWave::DecodingMatches {
                remaining: VecDeque::from(matches),
                wave,
            };
            return Ok(());
        }
        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let mut keys = Vec::with_capacity(matches.len());
        let mut batches = Vec::with_capacity(matches.len());
        for m in matches {
            let payload = wave.decode(m.projection, &self.canonical_slots, &mut ctx)?;
            let key_batch = match m.order_key {
                Some(key) if key != m.projection => {
                    wave.decode(key, &self.canonical_slots, &mut ctx)?
                }
                _ => payload.clone(),
            };
            keys.push(self.key_columns(key_batch, &m.plan, &mut ctx)?);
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
        match &self.composite_spec {
            Some(spec) => logical_keys(batch, plan, spec.columns().iter().map(|k| k.field), ctx),
            None => logical_keys(batch, plan, [self.key_col], ctx),
        }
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
        &self,
        plan: &Plan,
        keys: &KeySlice<'_>,
        wave: &mut Projections,
        projection: Projection,
    ) -> VortexResult<RowSet> {
        if self.composite_spec.is_none()
            && let Some(search) = wave.search(projection, self.key_col)?
            && let Some(result) = search.probe(keys, &self.order)?
        {
            return Ok(result);
        }
        let mut ctx = ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone());
        let batch = wave.decode(projection, &self.canonical_slots, &mut ctx)?;
        let mut columns = self.key_columns(batch, plan, &mut ctx)?;
        if let Some(spec) = &self.composite_spec {
            spec.probe_sorted(&columns, &keys.decode_bytes()?, &mut ctx)
        } else {
            let values = columns
                .pop()
                .ok_or_else(|| vortex_err!("missing sorted key"))?;
            self.probe_values(values, keys)
        }
    }
}
