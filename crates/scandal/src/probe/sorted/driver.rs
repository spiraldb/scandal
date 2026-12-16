//! Sorted key-stream `SortedProbe` over `Plan` through `IoScheduler` (`R9`, `R10`).

#![allow(clippy::type_complexity)]

mod compute;

use std::collections::VecDeque;
use std::mem;
use std::ops::ControlFlow;

use std::sync::Arc;

use bytes::Bytes;
use vortex_array::dtype::DType;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};

use crate::io::{IoLimits, IoScheduler, IoScope, IoSession};
use crate::kernel::{CompositeKeySpec, ProbeKey, RowKey, SortOrder};
use crate::morsel::CanonicalSlots;
use crate::operator::ordered::{KeySpanReadPlan, OrderedRun, PendingKeySpanReads, ZoneKeySpans};
use crate::operator::{ComputeResult, SerialCompute};
use crate::plan::{ColumnSelection, FieldMaskOps, FieldOrdinal, Plan, RowSet};
use crate::probe::ProbeCache;
use crate::probe::projection::{
    ListResolution, ProjectionBatch, ProjectionId, ProjectionPoll, ReadyProjection,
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
    projection_id: ProjectionId,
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

enum SortedOutput<K> {
    Spans(UpdatedRuns<K>),
    Candidates(UpdatedRuns<K>, Vec<ChunkProbeTask>, ProjectionBatch),
    Matches(
        UpdatedRuns<K>,
        Vec<SortedPayloadProjection>,
        ProjectionBatch,
    ),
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
        tasks: Vec<ChunkProbeTask>,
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
    plan: Arc<Plan>,
    runs: SortedRuns<K>,
    published: Published<K>,
    compute: SerialCompute<SortedOutput<K>>,
    open_error: Option<VortexError>,
    key_col: FieldOrdinal,
    composite_spec: Option<CompositeKeySpec>,
    proj_cols: Arc<ColumnSelection>,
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
    #[must_use]
    pub fn start(self) -> SortedProbe<K> {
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
        let mut probe = SortedProbe {
            plan: root_plan,
            published: Published::capture(&files, order),
            runs: SortedRuns {
                files,
                exclude_emitted_upto,
                exclude_matched,
            },
            compute: SerialCompute::default(),
            open_error,
            key_col,
            composite_spec,
            proj_cols: Arc::new(proj_cols),
            order,
            order_mode,
            match_mode,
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
            rows_emitted: 0,
        };
        let Some(read_plan) = read_plan else {
            return probe;
        };
        if probe.open_error.is_some() {
            return probe;
        }
        match PendingKeySpanReads::submit(
            vec![(0, read_plan)],
            |_| probe.runs.files.first().map(|_| &probe.plan),
            probe.key_col,
            probe.composite_spec.as_ref(),
            &probe.io_scope,
            &mut probe.io_session,
            &mut probe.key_io_requests,
        ) {
            Ok(Some(wave)) => {
                probe.phase = SortedProbePhase::LoadingKeySpans(wave);
            }
            Ok(None) => {}
            Err(error) => probe.open_error = Some(error),
        }
        probe
    }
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
        proj_cols: ColumnSelection,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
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
    #[must_use]
    pub fn open_composite_runs(
        runs: Vec<OrderedRun<RowKey>>,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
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
    #[must_use]
    pub fn new(plan: Arc<Plan>) -> Self {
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
    #[must_use]
    pub fn open(
        plan: Arc<Plan>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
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
    #[must_use]
    pub fn open_runs(
        runs: Vec<OrderedRun<K>>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        order_mode: SortedProbeOrderMode,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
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
    /// The first step reports any failure to materialize the sorted runs.
    /// An error ends the stream. A failed key wave cannot establish which
    /// rows are safe to emit as an anti-join complement.
    pub fn step(&mut self) -> VortexResult<SortedProbeProgress> {
        self.advance().inspect_err(|_| self.abort())
    }

    fn abort(&mut self) {
        self.phase = SortedProbePhase::Aborted;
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
        output
            .and_then(|value| self.resume(value))
            .inspect_err(|_| self.abort())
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
            SortedOutput::Candidates(runs, tasks, wave) => {
                self.publish(runs);
                self.phase = if tasks.is_empty() && self.match_mode == MatchMode::Include {
                    SortedProbePhase::WaveComplete
                } else {
                    SortedProbePhase::FetchingKeys { tasks, wave }
                };
            }
            SortedOutput::Matches(runs, matches, wave) => {
                self.publish(runs);
                self.phase = if matches.is_empty() {
                    SortedProbePhase::WaveComplete
                } else {
                    SortedProbePhase::FetchingPayload { matches, wave }
                };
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
                wave.resume_lists(lists)?;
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
                        self.rows_emitted = self.rows_emitted.saturating_add(batch.len() as u64);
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
                    let keys = self.sorted_keys();
                    self.phase = SortedProbePhase::Computing;
                    return Ok(SortedProbeProgress::Compute(self.compute.issue(
                        move |_| {
                            let (tasks, projection) = runs.candidates(&wave, &keys)?;
                            Ok(SortedOutput::Candidates(
                                runs.updated(order),
                                tasks,
                                projection,
                            ))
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
        tasks: Vec<ChunkProbeTask>,
        wave: ReadyProjection,
    ) -> SortedProbeProgress {
        let mut runs = mem::take(&mut self.runs);
        let keys = self.sorted_keys();
        let order = self.order;
        let mode = self.match_mode;
        let ordered = self.order_mode == SortedProbeOrderMode::KeyOrdered;
        let done = self.keys.is_done();
        let columns = Arc::clone(&self.proj_cols);
        self.phase = SortedProbePhase::Computing;
        SortedProbeProgress::Compute(self.compute.issue(move |ctx| {
            let (matches, payload) =
                runs.evaluate_key_tasks(tasks, wave, keys, &columns, mode, ordered, done, ctx)?;
            Ok(SortedOutput::Matches(runs.updated(order), matches, payload))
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
}
