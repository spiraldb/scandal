//! Sorted key-stream `SortedProbe` over `Plan` through `IoScheduler` (`R9`, `R10`).

#![allow(clippy::type_complexity)]

mod compute;

use std::collections::VecDeque;
use std::mem;
use std::ops::ControlFlow;
use std::sync::Arc;

use bytes::Bytes;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use crate::io::{IoLimits, IoScheduler, IoScope, IoSession};
use crate::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortOrder};
use crate::operator::ordered::{KeySpanReadPlan, OrderedRun, PendingKeySpanReads, ZoneKeySpans};
use crate::plan::{ColumnSelection, FieldOrdinal, Plan, RowSet};
use crate::probe::ProbeCache;
use crate::probe::projection::{
    ProbeOutput, ProjectionBatch, ProjectionId, ProjectionPoll, ReadyProjection,
};

use self::compute::{SortedKeys, SortedRuns};
use super::file_cursor::{FileCursor, SortedFileState};
use super::key_stream::KeyStream;
use super::state::{
    MatchMode, SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats,
};

const DEFAULT_KEY_ORDERED_WAVE_KEYS: usize = 64;

#[derive(Debug)]
struct ChunkProbeTask {
    projection_id: Option<ProjectionId>,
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
struct SortedPayloadProjection {
    projection_id: ProjectionId,
    order_key: Option<ProjectionId>,
}

#[derive(Debug)]
struct Remaining {
    chunks: VecDeque<SortedPayloadProjection>,
    wave: ReadyProjection,
}

#[derive(Debug)]
enum SortedProbePhase<K> {
    NeedInput,
    Done,
    Probing,
    LoadingKeySpans(PendingKeySpanReads<K>),
    FetchingKeys {
        tasks: Vec<ChunkProbeTask>,
        wave: ProjectionBatch,
    },
    FetchingPayload {
        matches: Vec<SortedPayloadProjection>,
        wave: ProjectionBatch,
    },
    DecodingMatches(Remaining),
    WaveComplete,
}

/// Sorted key-stream probe driver (`MatchMode::Include` semi-join & `MatchMode::Exclude` anti-join)
/// over one or more sorted `Plan` runs (`F12`, `R9`, `R10`).
///
/// Configuration is fixed by [SortedProbeBuilder::start].
///
/// ```compile_fail,E0599
/// use scandal::operator::probe::{SortedProbe, MatchMode};
/// fn reconfigure(running: SortedProbe) {
///     running.with_match_mode(MatchMode::Exclude);
/// }
/// ```
#[derive(Debug)]
pub struct SortedProbe<K = i64> {
    first_run: Option<Arc<Plan>>,
    runs: SortedRuns<K>,
    key_col: FieldOrdinal,
    composite_spec: Option<CompositeKeySpec>,
    output: Arc<ProbeOutput>,
    order: SortOrder,
    order_mode: SortedProbeOrderMode,
    match_mode: MatchMode,
    max_wave_keys: usize,
    keys: KeyStream<K>,
    phase: SortedProbePhase<K>,
    clean_eof: bool,
    io_scope: IoScope,
    io_session: IoSession,
    cache: ProbeCache,
    key_io_requests: usize,
    payload_io_requests: usize,
    key_runs_probed: usize,
    rows_emitted: u64,
}

/// Run bindings and matching policy for one sorted key stream.
pub struct SortedProbeBuilder<K = i64> {
    null_prefix: VortexResult<Option<K>>,
    runs: Vec<OrderedRun<K>>,
    key_col: FieldOrdinal,
    proj_cols: ColumnSelection,
    order: SortOrder,
    order_mode: SortedProbeOrderMode,
    scheduler: Arc<IoScheduler>,

    composite_spec: Option<CompositeKeySpec>,
    match_mode: MatchMode,
    max_wave_keys: usize,
    read_plan: Option<KeySpanReadPlan<K>>,
}
impl<K: ProbeKey> SortedProbeBuilder<K> {
    fn new(
        null_prefix: VortexResult<Option<K>>,
        runs: Vec<OrderedRun<K>>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let max_wave_keys = match order_mode {
            SortedProbeOrderMode::Unordered => usize::MAX,
            SortedProbeOrderMode::KeyOrdered => DEFAULT_KEY_ORDERED_WAVE_KEYS,
        };

        Self {
            null_prefix,
            runs,
            key_col,
            proj_cols,
            order,
            order_mode,
            scheduler,
            composite_spec: None,
            match_mode: MatchMode::Include,
            max_wave_keys,
            read_plan: None,
        }
    }
    /// Configure the metadata wave for the first run.
    #[must_use]
    pub fn with_key_span_read_plan(mut self, read_plan: KeySpanReadPlan<K>) -> Self {
        self.read_plan = Some(read_plan);
        self
    }
    /// Select a semi-join or anti-join for the entire input stream.
    #[must_use]
    pub const fn with_match_mode(mut self, mode: MatchMode) -> Self {
        self.match_mode = mode;
        self
    }
    /// Supply resident bounds for run zero.
    #[must_use]
    pub fn with_zone_spans(mut self, spans: ZoneKeySpans<K>) -> Self {
        if let Some((_, bounds)) = self.runs.first_mut() {
            *bounds = Some(spans);
        } else {
            self.null_prefix = Err(vortex_err!("zone spans require a sorted run"));
        }
        self
    }
    /// Overrides the maximum number of deduplicated key runs processed per wave.
    /// If a wave produces no output and another is ready, step returns
    /// [SortedProbeProgress::Yield] before starting the next wave.
    #[must_use]
    pub const fn with_max_wave_keys(mut self, max_wave_keys: usize) -> Self {
        self.max_wave_keys = if max_wave_keys == 0 { 1 } else { max_wave_keys };
        self
    }

    /// Open the sorted cursor and submit configured metadata reads.
    pub fn start(self) -> VortexResult<SortedProbe<K>> {
        let Self {
            null_prefix,
            runs,
            key_col,
            proj_cols,
            order,
            order_mode,
            scheduler,
            composite_spec,
            match_mode,
            max_wave_keys,
            read_plan,
        } = self;
        let first_run = runs.first().map(|(p, _)| Arc::clone(p));
        let io_scope = scheduler.scope();
        let io_session = io_scope.session();
        let prefix = null_prefix?;
        let output = ProbeOutput::bind(&proj_cols, runs.iter().map(|(plan, _)| plan.dtype()))?;
        let files = runs
            .into_iter()
            .map(|(p, spans)| {
                if composite_spec.is_none() {
                    let dtype = key_col.dtype_in(p.dtype())?;
                    K::encode_batch(std::iter::empty(), &dtype, &mut Vec::new())?;
                }
                SortedFileState::from_plan(&p, spans, order, prefix.clone())
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let exclude_emitted_upto = vec![0; files.len()];
        let exclude_matched = files
            .iter()
            .map(|f| vec![RowSet::empty(); f.num_zones()])
            .collect();
        let mut probe = SortedProbe {
            first_run,
            runs: SortedRuns {
                files,
                exclude_emitted_upto,
                exclude_matched,
            },
            key_col,
            composite_spec,
            output,
            order,
            order_mode,
            match_mode,
            max_wave_keys,
            keys: KeyStream::with_order(order),
            phase: SortedProbePhase::NeedInput,
            clean_eof: false,
            cache: ProbeCache::for_scheduler(&scheduler),
            io_scope,
            io_session,
            key_io_requests: 0,
            payload_io_requests: 0,
            key_runs_probed: 0,
            rows_emitted: 0,
        };
        let Some(read_plan) = read_plan else {
            return Ok(probe);
        };
        if let Some(wave) = PendingKeySpanReads::submit(
            vec![(0, read_plan)],
            |_| probe.first_run.as_ref(),
            probe.key_col,
            probe.composite_spec.as_ref(),
            &probe.io_scope,
            &mut probe.io_session,
            &mut probe.key_io_requests,
        )? {
            probe.phase = SortedProbePhase::LoadingKeySpans(wave);
        }
        Ok(probe)
    }
}

impl SortedProbe<RowKey> {
    /// Opens a `SortedProbe<RowKey>` over a single sorted `Plan` ordered by `key_spec` (`vortex-row`).
    ///
    /// Composite keys require byte identity, including signed zeros and NaN payloads.
    /// Each column can further exclude nulls and NaNs via its `null_eq` and `nan_eq` flags.
    pub fn open_composite(
        plan: Arc<Plan>,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        Self::builder_composite(plan, key_spec, proj_cols, order_mode, scheduler).start()
    }

    /// Configures [Self::open_composite] before starting execution.
    #[must_use]
    pub fn builder_composite(
        plan: Arc<Plan>,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> SortedProbeBuilder<RowKey> {
        Self::builder_composite_runs(
            vec![(plan, None)],
            key_spec,
            proj_cols,
            order_mode,
            scheduler,
        )
    }

    /// Opens a probe over multiple sorted runs with the same encoded equality contract as
    /// [`Self::open_composite`].
    pub fn open_composite_runs(
        runs: Vec<OrderedRun<RowKey>>,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        Self::builder_composite_runs(runs, key_spec, proj_cols, order_mode, scheduler).start()
    }

    /// Configures [Self::open_composite_runs] before starting execution.
    #[must_use]
    pub fn builder_composite_runs(
        runs: Vec<OrderedRun<RowKey>>,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> SortedProbeBuilder<RowKey> {
        let leading = key_spec.leading();
        let zone_order = key_spec.encoded_order();
        let null_prefix = key_spec.bind_probe_runs(
            runs.iter().map(|(plan, _)| plan.dtype()),
            &mut ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone()),
        );
        let mut probe = SortedProbeBuilder::new(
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
    /// Creates an in-memory / default-scheduler `SortedProbe` over `plan` on `FieldOrdinal(0)`.
    pub fn new(plan: Arc<Plan>) -> VortexResult<Self> {
        Self::builder_default(plan).start()
    }

    /// Configures [Self::new] before starting execution.
    #[must_use]
    pub fn builder_default(plan: Arc<Plan>) -> SortedProbeBuilder<K> {
        Self::builder(
            plan,
            FieldOrdinal(0),
            ColumnSelection::all(),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::Unordered,
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        )
    }

    /// Opens a `SortedProbe` driver over a single sorted `Plan` using `scheduler`.
    pub fn open(
        plan: Arc<Plan>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        Self::builder(plan, key_col, proj_cols, order, order_mode, scheduler).start()
    }

    /// Configures [Self::open] before starting execution.
    #[must_use]
    pub fn builder(
        plan: Arc<Plan>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> SortedProbeBuilder<K> {
        Self::builder_runs(
            vec![(plan, None)],
            key_col,
            proj_cols,
            order,
            order_mode,
            scheduler,
        )
    }

    /// Opens a `SortedProbe` driver over multiple sorted `Plan` runs (e.g. LSM / Iceberg runs).
    pub fn open_runs(
        runs: Vec<OrderedRun<K>>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        Self::builder_runs(runs, key_col, proj_cols, order, order_mode, scheduler).start()
    }

    /// Configures [Self::open_runs] before starting execution.
    #[must_use]
    pub fn builder_runs(
        runs: Vec<OrderedRun<K>>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> SortedProbeBuilder<K> {
        SortedProbeBuilder::new(
            Ok(None),
            runs,
            key_col,
            proj_cols,
            order,
            order_mode,
            scheduler,
        )
    }

    /// Returns the configured [`MatchMode`].
    #[must_use]
    pub const fn match_mode(&self) -> MatchMode {
        self.match_mode
    }

    /// Pushes a sorted batch of probe keys into the RLE `KeyStream`.
    pub fn push_input(&mut self, keys: &[K]) -> VortexResult<()> {
        if self.keys.is_closed() {
            vortex_bail!("cannot push keys after sorted probe ended");
        }
        self.keys.push_keys(keys).inspect_err(|_| self.abort())?;
        if matches!(self.phase, SortedProbePhase::NeedInput) {
            self.phase = SortedProbePhase::Probing;
        }
        Ok(())
    }

    /// Marks the probe key stream as exhausted, flushing the final held key run.
    pub fn finish_input(&mut self) {
        self.keys.finish_keys();
        if matches!(self.phase, SortedProbePhase::NeedInput) {
            self.phase = SortedProbePhase::Probing;
        }
    }

    /// Returns the current [`SortedProbeState`].
    #[must_use]
    pub const fn state(&self) -> SortedProbeState {
        match self.phase {
            SortedProbePhase::LoadingKeySpans(_) => SortedProbeState::LoadingZones,
            SortedProbePhase::NeedInput => SortedProbeState::NeedInput,
            SortedProbePhase::Done => SortedProbeState::Done,
            SortedProbePhase::Probing
            | SortedProbePhase::FetchingKeys { .. }
            | SortedProbePhase::FetchingPayload { .. }
            | SortedProbePhase::DecodingMatches(_)
            | SortedProbePhase::WaveComplete => SortedProbeState::Probing,
        }
    }

    /// Returns the run-local `FileCursor` (`min` `seek_row_hint` across all sorted runs).
    #[must_use]
    pub fn earliest_run_cursor(&self) -> FileCursor {
        let mut cursor = FileCursor::default();
        for (index, file) in self.runs.files.iter().enumerate() {
            if index == 0 || file.cursor().seek_row_hint < cursor.seek_row_hint {
                cursor = file.cursor();
            }
        }
        cursor
    }

    /// Global minimum unscanned zone `min` key across all active `FileCursor`s (`R9`).
    #[must_use]
    pub fn seek_key_hint(&self) -> Option<&K> {
        let mut key: Option<&K> = None;
        for (index, file) in self.runs.files.iter().enumerate() {
            if index == 0 {
                key = file.next_unscanned_min_key();
            } else if let Some(best) = key {
                key = file.next_unscanned_min_key().map(|next| {
                    if next.cmp_lower(best, self.order).is_lt() {
                        next
                    } else {
                        best
                    }
                });
            }
        }
        key
    }

    /// Returns the first run’s root plan, if supplied.
    #[must_use]
    pub const fn first_run_plan(&self) -> Option<&Arc<Plan>> {
        self.first_run.as_ref()
    }

    /// Returns the backing `IoScheduler`.
    #[must_use]
    pub const fn scheduler(&self) -> &Arc<IoScheduler> {
        self.io_scope.scheduler()
    }

    /// Snapshot of `SortedProbe` zone-skip, RLE key deduplication, and 2-phase I/O telemetry.
    #[must_use]
    pub fn stats(&self) -> SortedProbeStats {
        let mut total_zones = 0;
        let mut zones_probed = 0;
        let mut zones_skipped = 0;
        for file in &self.runs.files {
            total_zones += file.num_zones();
            let (probed, skipped) = file.zone_counts(self.clean_eof);
            zones_probed += probed;
            zones_skipped += skipped;
        }
        SortedProbeStats {
            total_zones,
            zones_probed,
            zones_skipped,
            key_io_requests: self.key_io_requests,
            payload_io_requests: self.payload_io_requests,
            key_runs_probed: self.key_runs_probed,
            duplicate_keys_collapsed: self.keys.duplicates_collapsed(),
            rows_emitted: self.rows_emitted,
        }
    }

    fn has_unsealed_exclude_chunks(&self) -> bool {
        self.match_mode == MatchMode::Exclude
            && self
                .runs
                .files
                .iter()
                .enumerate()
                .any(|(fi, f)| self.runs.exclude_emitted_upto[fi] < f.num_zones())
    }

    /// Advances the `SortedProbe` state machine by one sans-IO step.
    /// An error ends the stream. A failed key wave cannot establish which
    /// rows are safe to emit as an anti-join complement.
    pub fn step(&mut self, ctx: &mut ExecutionCtx) -> VortexResult<SortedProbeProgress> {
        self.step_with(ctx, || {})
    }

    /// Like [`Self::step`], invoking `on_io` whenever reads are queued before synchronous CPU work.
    pub fn step_with(
        &mut self,
        ctx: &mut ExecutionCtx,
        on_io: impl FnMut(),
    ) -> VortexResult<SortedProbeProgress> {
        self.advance(ctx, on_io).inspect_err(|_| self.abort())
    }

    fn abort(&mut self) {
        self.phase = SortedProbePhase::Done;
        self.clean_eof = false;
        self.keys.abort();
        self.io_scope.clear();
        debug_assert!(self.keys.is_done());
    }

    fn poll_wave(
        &mut self,
        wave: &mut ProjectionBatch,
        keys: bool,
        ctx: &mut ExecutionCtx,
        on_io: &mut impl FnMut(),
    ) -> VortexResult<Option<SortedProbeProgress>> {
        loop {
            let submitted = if keys {
                &mut self.key_io_requests
            } else {
                &mut self.payload_io_requests
            };
            match wave.poll(&self.cache, &self.io_scope, &mut self.io_session, submitted)? {
                ProjectionPoll::Ready => return Ok(None),
                ProjectionPoll::Format(job) => {
                    on_io();
                    job.run(ctx).deliver();
                }
                ProjectionPoll::Blocked(waiter) => {
                    return Ok(Some(SortedProbeProgress::Blocked(waiter)));
                }
                ProjectionPoll::Lists(lists) => {
                    on_io();
                    let resolved = lists.resolve(ctx)?;
                    wave.resume_lists(resolved)?;
                }
            }
        }
    }

    fn advance(
        &mut self,
        ctx: &mut ExecutionCtx,
        mut on_io: impl FnMut(),
    ) -> VortexResult<SortedProbeProgress> {
        loop {
            match mem::replace(&mut self.phase, SortedProbePhase::Probing) {
                SortedProbePhase::Done => {
                    self.phase = SortedProbePhase::Done;
                    return Ok(SortedProbeProgress::Done);
                }
                SortedProbePhase::NeedInput => {
                    self.phase = SortedProbePhase::NeedInput;
                    return Ok(SortedProbeProgress::NeedInput);
                }
                SortedProbePhase::LoadingKeySpans(mut meta) => {
                    let inputs = match meta.poll()? {
                        ControlFlow::Break(waiter) => {
                            self.phase = SortedProbePhase::LoadingKeySpans(meta);
                            return Ok(SortedProbeProgress::Blocked(waiter));
                        }
                        ControlFlow::Continue(inputs) => inputs,
                    };
                    for (index, spans) in inputs.decode(self.order)? {
                        self.runs.files[index].install_zone_spans(&spans);
                    }
                    self.phase = SortedProbePhase::Probing;
                }
                SortedProbePhase::WaveComplete => {
                    if self.keys.has_pending() {
                        return Ok(SortedProbeProgress::Yield);
                    }
                }
                SortedProbePhase::Probing => {
                    let wave = self.keys.drain_wave(self.max_wave_keys);
                    if wave.is_empty() {
                        if self.keys.is_done() {
                            if self.has_unsealed_exclude_chunks() {
                                self.match_keys(Vec::new(), ReadyProjection::default(), ctx)?;
                                continue;
                            }
                            self.phase = SortedProbePhase::Done;
                            self.clean_eof = true;
                            return Ok(SortedProbeProgress::Done);
                        }
                        self.phase = SortedProbePhase::NeedInput;
                        return Ok(SortedProbeProgress::NeedInput);
                    }
                    self.key_runs_probed += wave.len();
                    let keys = self.sorted_keys();
                    let (tasks, projection) = self.runs.candidates(&wave, &keys)?;
                    self.phase = if tasks.is_empty() && self.match_mode == MatchMode::Include {
                        SortedProbePhase::WaveComplete
                    } else {
                        SortedProbePhase::FetchingKeys {
                            tasks,
                            wave: projection,
                        }
                    };
                }
                SortedProbePhase::FetchingKeys { tasks, mut wave } => {
                    if let Some(progress) = self.poll_wave(&mut wave, true, ctx, &mut on_io)? {
                        self.phase = SortedProbePhase::FetchingKeys { tasks, wave };
                        return Ok(progress);
                    }
                    self.match_keys(tasks, wave.into_ready(), ctx)?;
                }
                SortedProbePhase::FetchingPayload { matches, mut wave } => {
                    if let Some(progress) = self.poll_wave(&mut wave, false, ctx, &mut on_io)? {
                        self.phase = SortedProbePhase::FetchingPayload { matches, wave };
                        return Ok(progress);
                    }
                    let wave = wave.into_ready();
                    if matches.first().is_some_and(|m| m.order_key.is_some()) {
                        let keys = self.sorted_keys();
                        let batch =
                            keys.materialize_matches::<K>(matches, wave, &self.output, ctx)?;
                        self.finish_wave();
                        if !batch.is_empty() {
                            self.rows_emitted =
                                self.rows_emitted.saturating_add(batch.len() as u64);
                            return Ok(SortedProbeProgress::Batch(batch));
                        }
                    } else {
                        self.phase = SortedProbePhase::DecodingMatches(Remaining {
                            chunks: matches.into(),
                            wave,
                        });
                    }
                }
                SortedProbePhase::DecodingMatches(mut remaining) => {
                    let next = remaining
                        .chunks
                        .pop_front()
                        .ok_or_else(|| vortex_err!("missing sorted projection"))?;
                    let batch = remaining.wave.decode(next.projection_id, ctx)?;
                    if !remaining.chunks.is_empty() {
                        self.phase = SortedProbePhase::DecodingMatches(remaining);
                    } else {
                        self.finish_wave();
                    }
                    if !batch.is_empty() {
                        self.rows_emitted = self.rows_emitted.saturating_add(batch.len() as u64);
                        return Ok(SortedProbeProgress::Batch(batch));
                    }
                }
            }
        }
    }

    fn sorted_keys(&self) -> SortedKeys {
        SortedKeys {
            key_col: self.key_col,
            composite_spec: self.composite_spec.clone(),
            order: self.order,
        }
    }

    fn match_keys(
        &mut self,
        tasks: Vec<ChunkProbeTask>,
        wave: ReadyProjection,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let keys = self.sorted_keys();
        let mode = self.match_mode;
        let ordered = self.order_mode == SortedProbeOrderMode::KeyOrdered;
        let done = self.keys.is_done();
        let (matches, payload) = self.runs.evaluate_key_tasks(
            tasks,
            wave,
            keys,
            &self.output,
            mode,
            ordered,
            done,
            ctx,
        )?;
        self.phase = if matches.is_empty() {
            SortedProbePhase::WaveComplete
        } else {
            SortedProbePhase::FetchingPayload {
                matches,
                wave: payload,
            }
        };
        Ok(())
    }

    /// The encoder may still hold the last equal-key run. A closed anti-join
    /// can also have unvisited chunks to drain after the last key.
    fn finish_wave(&mut self) {
        if self.keys.is_done() {
            if !self.has_unsealed_exclude_chunks() {
                self.phase = SortedProbePhase::Done;
                self.clean_eof = true;
            }
        } else if !self.keys.has_pending() {
            self.phase = SortedProbePhase::NeedInput;
        }
    }
}
