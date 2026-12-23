//! Merge sorted physical runs without owning an executor.
//!
//! Disjoint regions can pass through as immutable source references. When
//! regions overlap, keep one key page per source and hydrate only winners
//! whose order is proven against all unread rows.

#![allow(clippy::type_complexity)]

use std::ops::ControlFlow::{Break, Continue};
use std::sync::Arc;

use vortex_error::{VortexResult, vortex_err};

use crate::io::IoScheduler;
use crate::kernel::{CompositeKeySpec, DuplicateKeyPolicy, RowKey, SortOrder};
use crate::morsel::CanonicalSlots;
use crate::operator::ordered::{KeySpanInputs, KeySpanReadPlan, OrderedRun, PendingKeySpanReads};
use crate::operator::{ComputeResult, SerialCompute};
use crate::plan::ordered::OrderedWindow;
use crate::plan::{ColumnSelection, FieldOrdinal, Plan, ReadBuffers};

use super::ahead::Lookahead;
use super::cluster::MergeRunCursor;
use super::compute::{KeyInputs, MergeOutput};
use super::key::MergeKey;
use super::overlap::Overlap;
use super::plan_io::{MergeListCache, MergePlanIo};
use super::projection::MergeProjection;
use super::reads::{PageReads, Pending, ReadScope};
use super::state::{MergeProgress, MergeState, MergeStats, PayloadCombineMode};
use super::window::{Window, WindowPlanner};
use super::winners::MergeSelection;

#[derive(Debug)]
enum MergeWave<K> {
    Idle,
    LoadingKeySpans(PendingKeySpanReads<K>),
    Keys(
        Pending<(
            Overlap<K>,
            Vec<Option<OrderedWindow>>,
            MergeListCache,
            ReadBuffers,
        )>,
    ),
    Payloads(Pending<(MergeSelection, MergeListCache, ReadBuffers)>),
    Computing,
    Ready(MergeOutput<K>),
    Done,
}

/// An incremental K-way merge over sorted physical inputs.
///
/// Streams are ordered `0..K` from **oldest** (`0`) to **newest** (`K - 1`), so `LastWriteWins`
/// resolves ties in favor of higher `stream_idx` and `Combine` folds `0 -> K - 1`.
/// Both policies require unique keys within each run, including across zone cuts.
///
/// Configuration is fixed by [MergeBuilder::start].
///
/// ```compile_fail,E0599
/// use scandal::operator::merge::{Merge, PayloadCombineMode};
/// fn reconfigure(running: Merge) {
///     running.with_payload_combine_mode(PayloadCombineMode::LatestNonNull);
/// }
/// ```
#[derive(Debug)]
pub struct Merge<K = i64> {
    // Expose stable source identities to the writer even while cursors
    // and their tournament are on the CPU executor.
    sources: Vec<Arc<Plan>>,
    planner: Option<Box<WindowPlanner<K>>>,
    overlap: Option<Overlap<K>>,
    page_rows: usize,
    started: bool,
    key_col: FieldOrdinal,
    composite_spec: Option<CompositeKeySpec>,
    projection: Arc<MergeProjection>,
    order: SortOrder,
    duplicate_key_policy: DuplicateKeyPolicy,
    payload_combine_mode: PayloadCombineMode,
    ahead: Lookahead,
    keys: PageReads,
    payloads: PageReads,
    wave: MergeWave<K>,
    next: Box<ReadScope>,
    canonical_slots: Arc<CanonicalSlots>,
    compute: SerialCompute<MergeOutput<K>>,
    stats: MergeStats,
}

/// Immutable inputs and policies for one merge. No reads start until [Self::start].
pub struct MergeBuilder<K = i64> {
    runs: Vec<OrderedRun<K>>,
    key_col: FieldOrdinal,
    composite_spec: Option<CompositeKeySpec>,
    proj_cols: ColumnSelection,
    order: SortOrder,
    duplicate_key_policy: DuplicateKeyPolicy,
    scheduler: Arc<IoScheduler>,

    page_rows: usize,
    payload_combine_mode: PayloadCombineMode,
    read_plans: Vec<(usize, KeySpanReadPlan<K>)>,
}
impl<K: MergeKey> MergeBuilder<K> {
    fn new(
        runs: Vec<OrderedRun<K>>,
        key_col: FieldOrdinal,
        composite_spec: Option<CompositeKeySpec>,
        proj_cols: ColumnSelection,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        Self {
            runs,
            key_col,
            composite_spec,
            proj_cols,
            order,
            duplicate_key_policy,
            scheduler,
            page_rows: 64 * 1024,
            payload_combine_mode: PayloadCombineMode::SumNumeric,
            read_plans: Vec::new(),
        }
    }
    /// Bound the physical rows admitted per source in each overlapping
    /// key page. The default is 65,536. Large fan-ins also share a target of
    /// 524,288 rows, allowing at least one key per active source. The limit
    /// applies on refill and does not shrink already admitted pages.
    ///
    /// This bounds logical input rows, not bytes. Encoded segments, complete
    /// dictionaries and list children may be larger. Passthrough zones are
    /// references and are never split.
    #[must_use]
    pub fn with_window_rows(mut self, max_rows: usize) -> Self {
        self.page_rows = max_rows.max(1);
        self
    }

    /// Configures [`PayloadCombineMode`] for [`DuplicateKeyPolicy::Combine`] runs.
    #[must_use]
    pub const fn with_payload_combine_mode(mut self, mode: PayloadCombineMode) -> Self {
        self.payload_combine_mode = mode;
        self
    }

    /// Submit the supplied per-run metadata descriptions together at startup.
    #[must_use]
    pub fn with_key_span_read_plans(
        mut self,
        read_plans: Vec<(usize, KeySpanReadPlan<K>)>,
    ) -> Self {
        self.read_plans = read_plans;
        self
    }

    /// Bind source projections and submit optional metadata.
    pub fn start(self) -> VortexResult<Merge<K>> {
        let Self {
            runs,
            key_col,
            composite_spec,
            proj_cols,
            order,
            duplicate_key_policy,
            scheduler,
            page_rows,
            payload_combine_mode,
            read_plans,
        } = self;
        let mut projection = MergeProjection::new(key_col, composite_spec.as_ref());
        let schemas = runs.iter().map(|(plan, _)| plan.dtype());
        let mut initial = Vec::new();
        projection.bind::<K>(&proj_cols, schemas)?;
        let run_states = runs
            .into_iter()
            .enumerate()
            .map(|(index, (plan, opt_spans))| {
                if let Some(spans) = opt_spans {
                    initial.push((index, spans));
                }
                let zones = MergePlanIo::build_run_zones(&plan, None, order)?;
                MergePlanIo::check_root(&plan)?;
                Ok(MergeRunCursor {
                    plan,
                    zones,
                    zone_cursor: 0,
                })
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let sources = run_states.iter().map(|run| Arc::clone(&run.plan)).collect();
        let planner = Box::new(WindowPlanner::new(run_states, initial, order));
        let has_live = !planner.exhausted();
        let mut merge = Merge {
            sources,
            planner: Some(planner),
            overlap: None,
            page_rows,
            started: false,
            key_col,
            composite_spec,
            projection: Arc::new(projection),
            order,
            duplicate_key_policy,
            payload_combine_mode,
            ahead: Lookahead::default(),
            keys: PageReads::default(),
            payloads: PageReads::default(),
            wave: if has_live {
                MergeWave::Idle
            } else {
                MergeWave::Done
            },
            next: Box::new(ReadScope::new(&scheduler)),
            canonical_slots: Arc::new(CanonicalSlots::new()),
            compute: SerialCompute::default(),
            stats: MergeStats::default(),
        };
        if merge.state() != MergeState::Active || read_plans.is_empty() {
            return Ok(merge);
        }
        if let Some(wave) = PendingKeySpanReads::submit(
            read_plans,
            |index| merge.sources.get(index),
            merge.key_col,
            merge.composite_spec.as_ref(),
            &merge.next.scope,
            &mut merge.next.session,
            &mut merge.stats.zone_meta_io_requests,
        )? {
            merge.wave = MergeWave::LoadingKeySpans(wave);
        }
        Ok(merge)
    }
}

impl Merge<RowKey> {
    /// Opens a sans-IO $K$-way `Merge` over sorted `(Plan, optional_zone_spans)` runs (`0..K`, oldest -> newest)
    /// ordered by a multi-column (or general complex-type) [`CompositeKeySpec`] powered by `vortex-row`!
    ///
    /// `LastWriteWins` and `Combine` require unique full keys within each run.
    /// Bounds may cover different prefix lengths. All must use this spec's encoding
    /// and report leading-column nulls, regardless of prefix length.
    ///
    /// - Each column in `key_spec` carries an independent [`SortOrder`] (`ASC`/`DESC` and `NULLS FIRST`/`LAST`).
    /// - Zone spans (`ZoneKeySpan<RowKey>`) use the encoded leading-column order (`key_spec.leading().order.nulls`)
    ///   for sound zero-decode `PassthroughZone` and connected-overlap cluster detection!
    pub fn open_composite_runs(
        runs: Vec<OrderedRun<RowKey>>,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        Self::builder_composite_runs(runs, key_spec, proj_cols, duplicate_key_policy, scheduler)
            .start()
    }

    /// Configures [Self::open_composite_runs] before starting execution.
    #[must_use]
    pub fn builder_composite_runs(
        runs: Vec<OrderedRun<RowKey>>,
        key_spec: CompositeKeySpec,
        proj_cols: ColumnSelection,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> MergeBuilder<RowKey> {
        let leading = key_spec.leading();
        let zone_order = key_spec.encoded_order();
        MergeBuilder::new(
            runs,
            leading.field,
            Some(key_spec),
            proj_cols,
            zone_order,
            duplicate_key_policy,
            scheduler,
        )
    }

    /// Borrows the active [`CompositeKeySpec`] when opened in multi-column / `vortex-row` mode.
    #[must_use]
    pub const fn composite_key_spec(&self) -> Option<&CompositeKeySpec> {
        self.composite_spec.as_ref()
    }
}

impl<K: MergeKey> Merge<K> {
    /// Opens a sans-IO $K$-way `Merge` over sorted `(Plan, optional_zone_spans)` runs (`0..K`, oldest -> newest).
    ///
    /// `LastWriteWins` and `Combine` require unique keys within each run.
    /// Bounds must enclose every non-null key in sort order and flag any nulls.
    ///
    /// Preload deletes before opening. Root schema and visibility errors
    /// surface at open. Child descriptors are checked on demand.
    /// An error ends the merge, even if it already emitted a valid prefix.
    pub fn open_runs(
        runs: Vec<OrderedRun<K>>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> VortexResult<Self> {
        Self::builder(
            runs,
            key_col,
            proj_cols,
            order,
            duplicate_key_policy,
            scheduler,
        )
        .start()
    }

    /// Configures [Self::open_runs] before starting execution.
    #[must_use]
    pub fn builder(
        runs: Vec<OrderedRun<K>>,
        key_col: FieldOrdinal,
        proj_cols: ColumnSelection,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> MergeBuilder<K> {
        MergeBuilder::new(
            runs,
            key_col,
            None,
            proj_cols,
            order,
            duplicate_key_policy,
            scheduler,
        )
    }

    /// Whether a sink can still consume this merge from its first row.
    #[must_use]
    pub const fn is_fresh(&self) -> bool {
        !self.started
    }

    /// Whether every source column is emitted, in physical order. Sinks that
    /// splice whole source regions must check this before consuming progress.
    #[must_use]
    pub fn projects_all_fields(&self) -> bool {
        self.projection.full
    }

    /// Returns the active [`DuplicateKeyPolicy`].
    #[must_use]
    pub const fn duplicate_key_policy(&self) -> DuplicateKeyPolicy {
        self.duplicate_key_policy
    }

    /// Returns the current [`MergeState`].
    #[must_use]
    pub const fn state(&self) -> MergeState {
        match &self.wave {
            MergeWave::Idle | MergeWave::Ready(_) => MergeState::Active,
            MergeWave::Computing => MergeState::Computing,
            MergeWave::LoadingKeySpans(_) => MergeState::LoadingZones,
            MergeWave::Keys(_) => MergeState::FetchingKeys,
            MergeWave::Payloads(_) => MergeState::FetchingPayloads,
            MergeWave::Done => MergeState::Done,
        }
    }

    /// Returns the number of opened runs, or zero if opening failed.
    #[must_use]
    pub const fn num_sources(&self) -> usize {
        self.sources.len()
    }

    /// The scheduler that owns the object IDs in every run.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        self.next.scope.scheduler()
    }

    /// Physical source for sinks that splice disjoint regions without decoding.
    /// A source ordinal by itself is meaningful only within this merge.
    #[must_use]
    pub fn source_plan(&self, source_idx: usize) -> Option<&Arc<Plan>> {
        self.sources.get(source_idx)
    }

    /// Snapshot of compaction telemetry (`passthrough_zones`, `superseded_rows`, `skipped_payload_runs`, I/O counts).
    #[must_use]
    pub const fn stats(&self) -> MergeStats {
        self.stats
    }

    /// Return one issued computation. The next step plans dependent reads
    /// or publishes the batch, keeping output and I/O on the driving thread.
    pub fn complete(&mut self, result: ComputeResult) -> VortexResult<()> {
        let _callbacks = crate::sync::CallbackPanicGuard::enter();
        let output = self
            .compute
            .accept(result)?
            .inspect_err(|_| self.finish())?;
        self.wave = MergeWave::Ready(output);
        Ok(())
    }

    /// Advances the sans-IO $K$-way `Merge` state machine by one step (`0` syscalls, `0` blocking).
    pub fn step(&mut self) -> VortexResult<MergeProgress> {
        self.started = true;
        let result = self.drive();
        if result.is_err() || matches!(result, Ok(MergeProgress::Done)) {
            self.finish();
        }
        result
    }

    fn finish(&mut self) {
        self.wave = MergeWave::Done;
        self.overlap = None;
        self.ahead = Lookahead::default();
        self.keys = PageReads::default();
        self.payloads = PageReads::default();
        self.next.scope.clear();
    }

    #[cfg(test)]
    pub(super) fn step_inline(&mut self) -> VortexResult<MergeProgress> {
        loop {
            match self.step()? {
                MergeProgress::Compute(work) => self.complete(work.execute())?,
                progress => return Ok(progress),
            }
        }
    }

    fn drive(&mut self) -> VortexResult<MergeProgress> {
        loop {
            // Moving the pending work out makes a failed transition terminal.
            // A blocked transition returns the unmodified continuation.
            match std::mem::replace(&mut self.wave, MergeWave::Idle) {
                MergeWave::Done => return Ok(MergeProgress::Done),
                MergeWave::Idle => {
                    return self.plan_next_window(None);
                }
                MergeWave::Computing => {
                    let waiter = self
                        .compute
                        .blocked()?
                        .ok_or_else(|| vortex_err!("missing merge computation"))?;
                    self.wave = MergeWave::Computing;
                    return Ok(MergeProgress::Blocked(waiter));
                }
                MergeWave::Ready(result) => {
                    if let Some(progress) = self.resume(result)? {
                        return Ok(progress);
                    }
                }
                MergeWave::LoadingKeySpans(mut wave) => match wave.poll()? {
                    Break(waiter) => {
                        self.wave = MergeWave::LoadingKeySpans(wave);
                        return Ok(MergeProgress::Blocked(waiter));
                    }
                    Continue(inputs) => {
                        return self.plan_next_window(Some(inputs));
                    }
                },
                MergeWave::Keys(mut pending) => match pending.poll()? {
                    Break(waiter) => {
                        self.wave = MergeWave::Keys(pending);
                        return Ok(MergeProgress::Blocked(waiter));
                    }
                    Continue(buffers) => {
                        let (overlap, windows, lists, carried) = pending.work;
                        let inputs = KeyInputs {
                            overlap,
                            windows,
                            lists,
                            carried,
                            buffers,
                            projection: Arc::clone(&self.projection),
                            canonical_slots: Arc::clone(&self.canonical_slots),
                            composite_spec: self.composite_spec.clone(),
                            order: self.order,
                            policy: self.duplicate_key_policy,
                        };
                        self.wave = MergeWave::Computing;
                        return Ok(MergeProgress::Compute(
                            self.compute.issue(move |ctx| inputs.resolve(ctx)),
                        ));
                    }
                },
                MergeWave::Payloads(mut pending) => match pending.poll()? {
                    Break(waiter) => {
                        self.wave = MergeWave::Payloads(pending);
                        return Ok(MergeProgress::Blocked(waiter));
                    }
                    Continue(new_buffers) => {
                        let projection = Arc::clone(&self.projection);
                        let slots = Arc::clone(&self.canonical_slots);
                        let mode = self.payload_combine_mode;
                        let (selection, mut lists, carried) = pending.work;
                        self.wave = MergeWave::Computing;
                        return Ok(MergeProgress::Compute(self.compute.issue(move |ctx| {
                            let mut buffers = if carried.is_empty() {
                                new_buffers
                            } else {
                                carried.merged(new_buffers)
                            };
                            while lists.has_unresolved() {
                                selection.resolve_lists(
                                    &projection,
                                    &mut lists,
                                    &buffers,
                                    &slots,
                                    ctx,
                                )?;
                                lists.clear_unresolved();
                                let next_reqs = selection.reads(&projection, &mut lists)?;
                                let missing = buffers
                                    .prepare_reads_in_place(next_reqs)
                                    .required()
                                    .to_vec();
                                if !missing.is_empty() {
                                    return Ok(MergeOutput::MorePayloadReads {
                                        selection,
                                        lists,
                                        carried: buffers,
                                        requests: missing,
                                    });
                                }
                            }
                            selection
                                .assemble(&projection, mode, &lists, &buffers, &slots, ctx)
                                .map(MergeOutput::Batch)
                        })));
                    }
                },
            }
        }
    }

    fn resume(&mut self, result: MergeOutput<K>) -> VortexResult<Option<MergeProgress>> {
        match result {
            MergeOutput::Window {
                planner,
                window,
                metadata,
            } => {
                // Metadata, when submitted, used the spare scope. Only
                // retire it after decoding, before submitting the first keys.
                if metadata {
                    self.next.scope.clear();
                }
                self.planner = Some(planner);
                match window {
                    Window::Passthrough {
                        source_idx,
                        source_row_range,
                    } => {
                        self.stats.passthrough_zones += 1;
                        self.stats.passthrough_rows +=
                            source_row_range.end - source_row_range.start;
                        return Ok(Some(MergeProgress::PassthroughZone {
                            source_idx,
                            plan: Arc::clone(&self.sources[source_idx]),
                            source_row_range,
                        }));
                    }
                    Window::Keys {
                        overlap,
                        windows,
                        lists,
                        requests,
                        reuse,
                        offers,
                    } => {
                        self.stats.key_io_requests += requests.len();
                        self.wave = MergeWave::Keys(self.keys.submit(
                            &mut self.next,
                            (overlap, windows, lists, ReadBuffers::empty()),
                            requests,
                            reuse,
                        ));
                        self.ahead.issue(self.next.scope.scheduler(), offers);
                    }
                }
            }
            MergeOutput::MoreKeyReads {
                overlap,
                windows,
                lists,
                carried,
                requests,
            } => {
                let reuse = overlap.needs_refill();
                self.stats.key_io_requests += requests.len();
                self.wave = MergeWave::Keys(self.keys.submit(
                    &mut self.next,
                    (overlap, windows, lists, carried),
                    requests,
                    reuse,
                ));
            }
            MergeOutput::Keys {
                overlap,
                payload,
                stats,
            } => {
                self.overlap = overlap;
                self.stats.record_keys(stats);
                let Some((selection, lists, requests)) = payload else {
                    self.ahead.retire(self.overlap.as_ref());
                    return Ok(Some(MergeProgress::Yield));
                };
                self.stats.payload_io_requests += requests.len();
                self.wave = MergeWave::Payloads(self.payloads.submit(
                    &mut self.next,
                    (selection, lists, ReadBuffers::empty()),
                    requests,
                    self.overlap.is_some(),
                ));
                self.ahead.retire(self.overlap.as_ref());
            }
            MergeOutput::MorePayloadReads {
                selection,
                lists,
                carried,
                requests,
            } => {
                self.stats.payload_io_requests += requests.len();
                self.wave = MergeWave::Payloads(self.payloads.submit(
                    &mut self.next,
                    (selection, lists, carried),
                    requests,
                    self.overlap.is_some(),
                ));
            }
            MergeOutput::Batch(batch) => {
                self.stats.merged_windows += 1;
                self.stats.rows_emitted += batch.len() as u64;
                return Ok(Some(MergeProgress::Batch(batch)));
            }
        }
        Ok(None)
    }

    fn plan_next_window(
        &mut self,
        inputs: Option<KeySpanInputs<K>>,
    ) -> VortexResult<MergeProgress> {
        if self.overlap.is_none() && self.planner.as_ref().is_some_and(|p| p.exhausted()) {
            return Ok(MergeProgress::Done);
        }
        let mut planner = self
            .planner
            .take()
            .ok_or_else(|| vortex_err!("missing merge planner"))?;
        let active = self.overlap.take();
        let scheduler = Arc::clone(self.next.scope.scheduler());
        let policy = self.duplicate_key_policy;
        let order = self.order;
        let page_rows = self.page_rows;
        let projection = Arc::clone(&self.projection);
        self.wave = MergeWave::Computing;
        Ok(MergeProgress::Compute(self.compute.issue(move |_| {
            let metadata = inputs.is_some();
            if let Some(inputs) = inputs {
                planner.install(inputs.decode(order)?);
            }
            let window = planner.prepare(active, page_rows, &projection, &scheduler, policy)?;
            Ok(MergeOutput::Window {
                planner,
                window,
                metadata,
            })
        })))
    }
}
