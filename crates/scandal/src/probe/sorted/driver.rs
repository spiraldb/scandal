//! Sorted key-stream `SortedProbe` over `Plan` through `IoScheduler` (`R9`, `R10`).

#![allow(clippy::type_complexity)]

mod compute;

use std::collections::VecDeque;
use std::mem;
use std::ops::ControlFlow;
use std::ops::Range;
use std::sync::Arc;

use bytes::Bytes;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};

use crate::io::{IoLimits, IoScheduler, IoScope, IoSession};
use crate::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortDirection, SortOrder, ZoneKeySpan};
use crate::morsel::CanonicalSlots;
use crate::operator::{ComputeResult, SerialCompute};
use crate::plan::{ColMask, FieldId, FieldMaskOps, Plan, ReadBuffers, RowSet};
use crate::probe::ProbeCache;
use crate::probe::projection::{
    ListResolution, ProjectionBatch, ProjectionId, ProjectionPoll, ReadyProjection,
};
use crate::probe::sorted::key_spans::{KeySpanReadPlan, PendingKeySpanReads};

use self::compute::{SortedKeys, SortedRuns};
use super::file_cursor::{FileCursor, SortedFileState};
use super::key_stream::KeyStream;
use super::state::{
    MatchMode, SortedProbeOrderMode, SortedProbeProgress, SortedProbeState, SortedProbeStats,
};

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
struct SortedPayloadProjection {
    projection_id: ProjectionId,
    order_key: Option<ProjectionId>,
    plan: Arc<Plan>,
}

enum SortedOutput<K> {
    Spans(UpdatedRuns<K>),
    Candidates(UpdatedRuns<K>, Vec<ChunkProbeTask>),
    Matches(UpdatedRuns<K>, Vec<MatchedChunk>, ReadBuffers),
    Format(crate::plan::FormatReply),
    Lists(ListResolution),
    Batch(ArrayRef, Option<Remaining>),
}

#[derive(Debug)]
struct Remaining {
    chunks: VecDeque<SortedPayloadProjection>,
    wave: ReadyProjection,
}

/// Cursor and counters remain observable while the next wave updates
/// its owned gallop state. Only accepting that result advances them.
#[derive(Debug)]
struct Published<K> {
    cursor: FileCursor,
    key: Option<K>,
    total_zones: usize,
    zones_probed: usize,
    zones_skipped: usize,
}

struct UpdatedRuns<K> {
    runs: SortedRuns<K>,
    published: Published<K>,
}

impl<K: ProbeKey> SortedRuns<K> {
    fn updated(self, order: SortOrder) -> UpdatedRuns<K> {
        UpdatedRuns {
            published: Published::capture(&self.files, order),
            runs: self,
        }
    }
}

impl<K: ProbeKey> Published<K> {
    fn capture(files: &[SortedFileState<K>], order: SortOrder) -> Self {
        let mut cursor = FileCursor::default();
        // One exhausted or unbounded run invalidates the global key hint.
        let mut key: Option<&K> = None;
        let mut total_zones = 0;
        let mut zones_probed = 0;
        let mut zones_skipped = 0;
        for (index, file) in files.iter().enumerate() {
            if index == 0 || file.cursor().seek_row_hint < cursor.seek_row_hint {
                cursor = file.cursor();
            }
            if index == 0 {
                key = file.next_unscanned_min_key();
            } else if let Some(best) = key {
                key = file.next_unscanned_min_key().map(|next| {
                    if next.cmp_lower(best, order).is_lt() {
                        next
                    } else {
                        best
                    }
                });
            }
            total_zones += file.num_zones();
            let (probed, skipped) = file.zone_counts(false);
            zones_probed += probed;
            zones_skipped += skipped;
        }
        Self {
            cursor,
            key: key.cloned(),
            total_zones,
            zones_probed,
            zones_skipped,
        }
    }
}

#[derive(Debug)]
enum SortedProbePhase<K> {
    NeedInput,
    Done,
    // Only successful exhaustion proves that the untouched suffix was skipped.
    Aborted,
    Probing,
    LoadingKeySpans(PendingKeySpanReads<K>),
    FetchingKeys {
        tasks: Vec<(ProjectionId, ChunkProbeTask)>,
        wave: ProjectionBatch,
    },
    FetchingPayload {
        matches: Vec<SortedPayloadProjection>,
        wave: ProjectionBatch,
    },
    DecodingMatches(Remaining),
    Batch(ArrayRef, Option<Remaining>),
    DecodingSpans,
    Computing,
    WaveComplete,
}

#[derive(Debug, PartialEq)]
enum Setup {
    Configurable,
    ReadingSpans,
    Locked,
}

/// Sorted key-stream probe driver (`MatchMode::Include` semi-join & `MatchMode::Exclude` anti-join)
/// over one or more sorted `Plan` runs (`F12`, `R9`, `R10`).
#[derive(Debug)]
pub struct SortedProbe<K = i64> {
    plan: Arc<Plan>,
    runs: SortedRuns<K>,
    published: Published<K>,
    compute: SerialCompute<SortedOutput<K>>,
    open_error: Option<VortexError>,
    setup: Setup,
    key_col: FieldId,
    composite_spec: Option<CompositeKeySpec>,
    proj_cols: ColMask,
    order: SortOrder,
    order_mode: SortedProbeOrderMode,
    match_mode: MatchMode,
    max_wave_keys: usize,
    keys: KeyStream<K>,
    phase: SortedProbePhase<K>,
    io_scope: IoScope,
    io_session: IoSession,
    canonical_slots: Arc<CanonicalSlots>,
    cache: ProbeCache,
    key_io_requests: usize,
    payload_io_requests: usize,
    key_runs_probed: usize,
    rows_matched: u64,
}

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
            published: Published::capture(&files, order),
            runs: SortedRuns {
                files,
                exclude_emitted_upto,
                exclude_matched,
            },
            compute: SerialCompute::default(),
            open_error,
            setup: Setup::Configurable,
            key_col,
            composite_spec: None,
            proj_cols,
            order,
            order_mode,
            match_mode: MatchMode::Include,
            max_wave_keys,
            keys: KeyStream::with_order(order),
            phase: SortedProbePhase::NeedInput,
            cache: ProbeCache::for_scheduler(&scheduler),
            io_scope,
            io_session,
            canonical_slots: Arc::default(),
            key_io_requests: 0,
            payload_io_requests: 0,
            key_runs_probed: 0,
            rows_matched: 0,
        }
    }

    /// Loads physical groups for the first run in one metadata wave.
    /// Metadata cannot replace an outstanding wave or change an active cursor.
    #[must_use]
    pub fn with_key_span_read_plan(mut self, read_plan: KeySpanReadPlan<K>) -> Self {
        if self.setup != Setup::Configurable
            || self.open_error.is_some()
            || self.runs.files.is_empty()
        {
            return self;
        }
        match PendingKeySpanReads::submit(
            vec![(0, read_plan)],
            |_| Some(&self.plan),
            self.key_col,
            self.composite_spec.as_ref(),
            &self.io_scope,
            &mut self.io_session,
            &mut self.key_io_requests,
        ) {
            Ok(Some(wave)) => {
                self.setup = Setup::ReadingSpans;
                self.phase = SortedProbePhase::LoadingKeySpans(wave);
            }
            Ok(None) => {}
            Err(error) => self.open_error = Some(error),
        }
        self
    }

    /// Sets [`MatchMode`] (`MatchMode::Include` semi-join vs `MatchMode::Exclude` anti-join complement).
    /// The first step freezes this choice for all outstanding and future waves.
    /// Later calls leave it unchanged.
    #[must_use]
    pub const fn with_match_mode(mut self, mode: MatchMode) -> Self {
        if !matches!(self.setup, Setup::Locked) {
            self.match_mode = mode;
        }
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
        if self.setup == Setup::Configurable
            && let Some(first) = self.runs.files.first_mut()
        {
            first.install_zone_spans(&spans);
            self.published = Published::capture(&self.runs.files, self.order);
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
            SortedProbePhase::LoadingKeySpans(_) | SortedProbePhase::DecodingSpans => {
                SortedProbeState::LoadingZones
            }
            SortedProbePhase::NeedInput => SortedProbeState::NeedInput,
            SortedProbePhase::Done | SortedProbePhase::Aborted => SortedProbeState::Done,
            SortedProbePhase::Probing
            | SortedProbePhase::FetchingKeys { .. }
            | SortedProbePhase::FetchingPayload { .. }
            | SortedProbePhase::DecodingMatches(_)
            | SortedProbePhase::Computing
            | SortedProbePhase::WaveComplete
            | SortedProbePhase::Batch(..) => SortedProbeState::Probing,
        }
    }

    /// Returns the global `FileCursor` (`min` `seek_row_hint` across all sorted runs).
    #[must_use]
    pub const fn cursor(&self) -> FileCursor {
        self.published.cursor
    }

    /// Global minimum unscanned zone `min` key across all active `FileCursor`s (`R9`).
    #[must_use]
    pub const fn seek_key_hint(&self) -> Option<&K> {
        self.published.key.as_ref()
    }

    /// Returns the root `Plan`.
    #[must_use]
    pub const fn plan(&self) -> &Arc<Plan> {
        &self.plan
    }

    /// Returns the backing `IoScheduler`.
    #[must_use]
    pub const fn scheduler(&self) -> &Arc<IoScheduler> {
        self.io_scope.scheduler()
    }

    /// Snapshot of `SortedProbe` zone-skip, RLE key deduplication, and 2-phase I/O telemetry.
    #[must_use]
    pub fn stats(&self) -> SortedProbeStats {
        let published = &self.published;
        SortedProbeStats {
            total_zones: published.total_zones,
            zones_probed: published.zones_probed,
            zones_skipped: if matches!(self.phase, SortedProbePhase::Done) {
                published.total_zones - published.zones_probed
            } else {
                published.zones_skipped
            },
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
                .runs
                .files
                .iter()
                .enumerate()
                .any(|(fi, f)| self.runs.exclude_emitted_upto[fi] < f.num_zones())
    }

    /// Advances the `SortedProbe` state machine by one sans-IO step.
    /// The first step reports any failure to materialize the sorted runs.
    /// An error ends the stream. A failed key wave cannot establish which
    /// rows are safe to emit as an anti-join complement.
    pub fn step(&mut self) -> VortexResult<SortedProbeProgress> {
        self.advance().inspect_err(|_| self.abort())
    }

    fn abort(&mut self) {
        self.phase = SortedProbePhase::Aborted;
        self.setup = Setup::Locked;
        self.keys.abort();
        self.compute.wake_on_abort();
        self.io_scope.clear();
        debug_assert!(self.keys.is_done());
    }

    /// Return one result to its issuer. Batches are published on the next step.
    pub fn complete(&mut self, result: ComputeResult) -> VortexResult<()> {
        let _callbacks = crate::sync::CallbackPanicGuard::enter();
        let output = self.compute.accept(result)?;
        if matches!(self.phase, SortedProbePhase::Aborted) {
            vortex_bail!("sorted probe aborted during computation");
        }
        self.resume(output).inspect_err(|_| self.abort())
    }

    fn publish(&mut self, updated: UpdatedRuns<K>) {
        self.published = updated.published;
        self.runs = updated.runs;
    }

    fn resume(&mut self, output: SortedOutput<K>) -> VortexResult<()> {
        match output {
            SortedOutput::Spans(runs) => {
                self.publish(runs);
                self.phase = SortedProbePhase::Probing;
            }
            SortedOutput::Candidates(runs, candidates) => {
                self.publish(runs);
                if candidates.is_empty() && self.match_mode == MatchMode::Include {
                    self.phase = SortedProbePhase::WaveComplete;
                    return Ok(());
                }
                let mask = self.key_mask();
                let mut tasks = Vec::with_capacity(candidates.len());
                let mut wave = ProjectionBatch::default();
                for task in candidates {
                    let chunk = &self.runs.files[task.file_idx].chunks()[task.chunk_idx];
                    let rows = RowSet::from_range(0..chunk.row_count());
                    let projection_id = wave.bind(&chunk.plan, &rows, &mask, &self.io_scope)?;
                    tasks.push((projection_id, task));
                }
                self.phase = SortedProbePhase::FetchingKeys { tasks, wave };
            }
            SortedOutput::Matches(runs, matches, keys) => {
                self.publish(runs);
                self.phase = SortedProbePhase::WaveComplete;
                self.bind_payload(matches, keys)?;
            }
            SortedOutput::Format(reply) => {
                reply.deliver();
                return Ok(());
            }
            SortedOutput::Lists(lists) => {
                let wave = match &mut self.phase {
                    SortedProbePhase::FetchingKeys { wave, .. }
                    | SortedProbePhase::FetchingPayload { wave, .. } => wave,
                    _ => vortex_bail!("missing sorted probe projection"),
                };
                wave.resume_lists(lists, &self.io_scope)?;
            }
            SortedOutput::Batch(batch, rest) => self.phase = SortedProbePhase::Batch(batch, rest),
        }
        Ok(())
    }

    fn poll_wave(
        &mut self,
        wave: &mut ProjectionBatch,
        keys: bool,
    ) -> VortexResult<Option<SortedProbeProgress>> {
        let submitted = if keys {
            &mut self.key_io_requests
        } else {
            &mut self.payload_io_requests
        };
        Ok(
            match wave.poll(&self.cache, &self.io_scope, &mut self.io_session, submitted)? {
                ProjectionPoll::Ready => None,
                ProjectionPoll::Format(job) => Some(SortedProbeProgress::Compute(
                    self.compute
                        .issue(move |ctx| Ok(SortedOutput::Format(job.run(ctx)))),
                )),
                ProjectionPoll::Blocked(waiter) => Some(SortedProbeProgress::Blocked(waiter)),
                ProjectionPoll::Lists(lists) => {
                    let slots = Arc::clone(&self.canonical_slots);
                    Some(SortedProbeProgress::Compute(self.compute.issue(
                        move |ctx| lists.resolve(&slots, ctx).map(SortedOutput::Lists),
                    )))
                }
            },
        )
    }

    fn advance(&mut self) -> VortexResult<SortedProbeProgress> {
        self.setup = Setup::Locked;
        if let Some(error) = self.open_error.take() {
            return Err(error);
        }
        if !matches!(self.phase, SortedProbePhase::Aborted)
            && let Some(waiter) = self.compute.blocked()?
        {
            return Ok(SortedProbeProgress::Blocked(waiter));
        }
        loop {
            match mem::replace(&mut self.phase, SortedProbePhase::Probing) {
                end @ (SortedProbePhase::Done | SortedProbePhase::Aborted) => {
                    self.phase = end;
                    return Ok(SortedProbeProgress::Done);
                }
                SortedProbePhase::NeedInput => {
                    self.phase = SortedProbePhase::NeedInput;
                    return Ok(SortedProbeProgress::NeedInput);
                }
                SortedProbePhase::Computing | SortedProbePhase::DecodingSpans => {
                    vortex_bail!("missing sorted probe computation")
                }
                SortedProbePhase::LoadingKeySpans(mut meta) => {
                    let inputs = match meta.poll()? {
                        ControlFlow::Break(waiter) => {
                            self.phase = SortedProbePhase::LoadingKeySpans(meta);
                            return Ok(SortedProbeProgress::Blocked(waiter));
                        }
                        ControlFlow::Continue(inputs) => inputs,
                    };
                    let mut runs = mem::take(&mut self.runs);
                    let order = self.order;
                    self.phase = SortedProbePhase::DecodingSpans;
                    return Ok(SortedProbeProgress::Compute(self.compute.issue(
                        move |_| {
                            for (index, spans) in inputs.decode(order)? {
                                runs.files[index].install_zone_spans(&spans);
                            }
                            Ok(SortedOutput::Spans(runs.updated(order)))
                        },
                    )));
                }
                SortedProbePhase::WaveComplete => {
                    if self.keys.has_pending() {
                        return Ok(SortedProbeProgress::Yield);
                    }
                }
                SortedProbePhase::Batch(batch, rest) => {
                    if let Some(rest) = rest {
                        self.phase = SortedProbePhase::DecodingMatches(rest);
                    } else {
                        self.finish_wave();
                    }
                    if !batch.is_empty() {
                        self.rows_matched = self.rows_matched.saturating_add(batch.len() as u64);
                        return Ok(SortedProbeProgress::Batch(batch));
                    }
                }
                SortedProbePhase::Probing => {
                    let wave = self.keys.drain_wave(self.max_wave_keys);
                    if wave.is_empty() {
                        if self.keys.is_done() {
                            if self.has_unsealed_exclude_chunks() {
                                return Ok(self.match_keys(Vec::new(), ReadyProjection::default()));
                            }
                            self.phase = SortedProbePhase::Done;
                            return Ok(SortedProbeProgress::Done);
                        }
                        self.phase = SortedProbePhase::NeedInput;
                        return Ok(SortedProbeProgress::NeedInput);
                    }
                    self.key_runs_probed += wave.len();
                    let mut runs = mem::take(&mut self.runs);
                    let order = self.order;
                    let key_col = self.key_col;
                    let composite = self.composite_spec.is_some();
                    self.phase = SortedProbePhase::Computing;
                    return Ok(SortedProbeProgress::Compute(self.compute.issue(
                        move |_| {
                            let tasks = runs.candidates(&wave, key_col, composite)?;
                            Ok(SortedOutput::Candidates(runs.updated(order), tasks))
                        },
                    )));
                }
                SortedProbePhase::FetchingKeys { tasks, mut wave } => {
                    if let Some(progress) = self.poll_wave(&mut wave, true)? {
                        self.phase = SortedProbePhase::FetchingKeys { tasks, wave };
                        return Ok(progress);
                    }
                    return Ok(self.match_keys(tasks, wave.into_ready()));
                }
                SortedProbePhase::FetchingPayload { matches, mut wave } => {
                    if let Some(progress) = self.poll_wave(&mut wave, false)? {
                        self.phase = SortedProbePhase::FetchingPayload { matches, wave };
                        return Ok(progress);
                    }
                    let wave = wave.into_ready();
                    if matches.first().is_some_and(|m| m.order_key.is_some()) {
                        let keys = self.sorted_keys();
                        self.phase = SortedProbePhase::Computing;
                        return Ok(SortedProbeProgress::Compute(self.compute.issue(
                            move |ctx| {
                                let batch = keys.materialize_matches::<K>(matches, wave, ctx)?;
                                Ok(SortedOutput::Batch(batch, None))
                            },
                        )));
                    }
                    self.phase = SortedProbePhase::DecodingMatches(Remaining {
                        chunks: matches.into(),
                        wave,
                    });
                }
                SortedProbePhase::DecodingMatches(mut remaining) => {
                    let slots = Arc::clone(&self.canonical_slots);
                    self.phase = SortedProbePhase::Computing;
                    return Ok(SortedProbeProgress::Compute(self.compute.issue(
                        move |ctx| {
                            let next = remaining
                                .chunks
                                .pop_front()
                                .ok_or_else(|| vortex_err!("missing sorted projection"))?;
                            let batch = remaining.wave.decode(next.projection_id, &slots, ctx)?;
                            let rest = (!remaining.chunks.is_empty()).then_some(remaining);
                            Ok(SortedOutput::Batch(batch, rest))
                        },
                    )));
                }
            }
        }
    }

    fn sorted_keys(&self) -> SortedKeys {
        SortedKeys {
            key_col: self.key_col,
            composite_spec: self.composite_spec.clone(),
            order: self.order,
            canonical_slots: Arc::clone(&self.canonical_slots),
        }
    }

    fn match_keys(
        &mut self,
        tasks: Vec<(ProjectionId, ChunkProbeTask)>,
        wave: ReadyProjection,
    ) -> SortedProbeProgress {
        let mut runs = mem::take(&mut self.runs);
        let keys = self.sorted_keys();
        let order = self.order;
        let mode = self.match_mode;
        let ordered = self.order_mode == SortedProbeOrderMode::KeyOrdered;
        let done = self.keys.is_done();
        self.phase = SortedProbePhase::Computing;
        SortedProbeProgress::Compute(self.compute.issue(move |ctx| {
            let (matches, buffers) =
                runs.evaluate_key_tasks(tasks, wave, keys, mode, ordered, done, ctx)?;
            Ok(SortedOutput::Matches(runs.updated(order), matches, buffers))
        }))
    }

    /// The encoder may still hold the last equal-key run. A closed anti-join
    /// can also have unvisited chunks to drain after the last key.
    fn finish_wave(&mut self) {
        if self.keys.is_done() {
            if !self.has_unsealed_exclude_chunks() {
                self.phase = SortedProbePhase::Done;
            }
        } else if !self.keys.has_pending() {
            self.phase = SortedProbePhase::NeedInput;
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

    fn bind_payload(&mut self, matches: Vec<MatchedChunk>, keys: ReadBuffers) -> VortexResult<()> {
        if matches.is_empty() {
            return Ok(());
        }
        // Ordering consumes whole keys even if the projection names only
        // one nested child of a key. Share targets, never partial values.
        let ordering = self.ordering_mask(&matches);
        let ordered = ordering.is_some();
        let order_keys =
            ordering.filter(|mask| !self.proj_cols.is_all() && *mask != self.proj_cols);
        let mut wave = ProjectionBatch::default();
        let mut payloads = Vec::with_capacity(matches.len());
        for m in matches {
            let plan = &self.runs.files[m.file_idx].chunks()[m.chunk_idx].plan;
            let projection_id = wave.bind(plan, &m.matched, &self.proj_cols, &self.io_scope)?;
            let order_key = if let Some(keys) = &order_keys {
                Some(wave.bind(plan, &m.matched, keys, &self.io_scope)?)
            } else {
                ordered.then_some(projection_id)
            };
            payloads.push(SortedPayloadProjection {
                projection_id,
                order_key,
                plan: Arc::clone(plan),
            });
        }
        wave.reuse(keys);
        self.phase = SortedProbePhase::FetchingPayload {
            matches: payloads,
            wave,
        };
        Ok(())
    }
}
