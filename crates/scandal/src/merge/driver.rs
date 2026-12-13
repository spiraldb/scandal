//! Merge sorted physical runs without owning an executor.
//!
//! Disjoint regions can pass through as immutable source references. When
//! regions overlap, keep one key page per source and hydrate only winners
//! whose order is proven against all unread rows.

#![allow(clippy::type_complexity)]

use std::ops::{
    ControlFlow::{Break, Continue},
    Range,
};
use std::sync::Arc;

use vortex_array::arrays::ChunkedArray;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_err};

use crate::io::IoScheduler;
use crate::kernel::key_span::Endpoint;
use crate::kernel::{
    CompositeKeySpec, DuplicateKeyPolicy, LoserTree, RowKey, SortOrder, ZoneKeySpan,
};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::ordered::OrderedWindow;
use crate::plan::{ColMask, FieldId, Plan, ReadBuffers};
use crate::probe::sorted::key_spans::{KeySpanReadPlan, PendingKeySpanReads};

use super::cluster::{MergeRunCursor, ZoneClusterPlanner};
use super::key::{ExtractedKeys, MergeKey};
use super::overlap::Overlap;
use super::page::KeyPage;
use super::plan_io::MergePlanIo;
use super::projection::MergeProjection;
use super::reads::{PageReads, Pending, ReadScope};
use super::state::{MergeProgress, MergeState, MergeStats, PayloadCombineMode};
use super::winners::MergeSelection;

#[derive(Debug)]
enum MergeWave<K> {
    Idle,
    LoadingKeySpans(PendingKeySpanReads<K>),
    Keys(Pending<Vec<Option<OrderedWindow>>>),
    Payloads(Pending<MergeSelection>),
    Done,
}

/// An incremental K-way merge over sorted physical inputs.
///
/// Streams are ordered `0..K` from **oldest** (`0`) to **newest** (`K - 1`), so `LastWriteWins`
/// resolves ties in favor of higher `stream_idx` and `Combine` folds `0 -> K - 1`.
/// Both policies require unique keys within each run, including across zone cuts.
#[derive(Debug)]
pub struct Merge<K = i64> {
    runs: Vec<MergeRunCursor<K>>,
    overlap: Option<Overlap<K>>,
    page_rows: usize,
    started: bool,
    open_error: Option<VortexError>,
    zone_heads: Option<LoserTree<Endpoint<K>>>,
    key_col: FieldId,
    composite_spec: Option<CompositeKeySpec>,
    projection: MergeProjection,
    order: SortOrder,
    duplicate_key_policy: DuplicateKeyPolicy,
    payload_combine_mode: PayloadCombineMode,
    keys: PageReads,
    payloads: PageReads,
    wave: MergeWave<K>,
    next: Box<ReadScope>,
    canonical_slots: CanonicalSlots,
    col_cache: ColumnCache,
    exec_ctx: ExecutionCtx,
    stats: MergeStats,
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
    #[must_use]
    pub fn open_composite_runs(
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<RowKey>)>>)>,
        key_spec: CompositeKeySpec,
        proj_cols: ColMask,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let leading = key_spec.leading();
        let zone_order = SortOrder {
            direction: crate::kernel::SortDirection::Ascending,
            nulls: leading.order.nulls,
            null_eq: leading.order.null_eq,
            nan_eq: leading.order.nan_eq,
        };
        Self::open(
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
    /// surface on the first step. Child descriptors are checked on demand.
    /// An error ends the merge, even if it already emitted a valid prefix.
    #[must_use]
    pub fn open_runs(
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>)>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        Self::open(
            runs,
            key_col,
            None,
            proj_cols,
            order,
            duplicate_key_policy,
            scheduler,
        )
    }

    fn open(
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>)>,
        key_col: FieldId,
        composite_spec: Option<CompositeKeySpec>,
        proj_cols: ColMask,
        order: SortOrder,
        duplicate_key_policy: DuplicateKeyPolicy,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let mut projection = MergeProjection::new(key_col, composite_spec.as_ref());
        let schemas = runs.iter().map(|(plan, _)| plan.dtype());
        let run_states = projection.bind::<K>(&proj_cols, schemas).and_then(|()| {
            runs.into_iter()
                .map(|(plan, opt_spans)| {
                    let zones = MergePlanIo::build_run_zones(&plan, opt_spans, order)?;
                    MergePlanIo::check_root(&plan)?;
                    Ok(MergeRunCursor {
                        plan,
                        zones,
                        zone_cursor: 0,
                    })
                })
                .collect::<VortexResult<Vec<_>>>()
        });
        let (run_states, open_error) = match run_states {
            Ok(runs) => (runs, None),
            Err(error) => (Vec::new(), Some(error)),
        };
        let has_live = open_error.is_some() || run_states.iter().any(|r| !r.zones.is_empty());
        Self {
            zone_heads: None,
            runs: run_states,
            overlap: None,
            page_rows: 64 * 1024,
            started: false,
            open_error,
            key_col,
            composite_spec,
            projection,
            order,
            duplicate_key_policy,
            payload_combine_mode: PayloadCombineMode::SumNumeric,
            keys: PageReads::default(),
            payloads: PageReads::default(),
            wave: if has_live {
                MergeWave::Idle
            } else {
                MergeWave::Done
            },
            next: Box::new(ReadScope::new(&scheduler)),
            canonical_slots: CanonicalSlots::new(),
            col_cache: ColumnCache::new(),
            exec_ctx: ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone()),
            stats: MergeStats::default(),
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

    /// Whether a sink can still consume this merge from its first row.
    #[must_use]
    pub const fn is_fresh(&self) -> bool {
        !self.started
    }

    /// Whether every source column is emitted, in physical order. Sinks that
    /// splice whole source regions must check this before consuming progress.
    #[must_use]
    pub fn projects_all_fields(&self) -> bool {
        self.open_error.is_none() && self.projection.full
    }

    /// Queues coalesced `FetchPriority::Pioneer` fetches for per-run zone metadata targets before merging begins.
    /// Once a wave is pending or a cursor has advanced, additional requests are
    /// ignored. Repartitioning then would invalidate the physical cursor positions.
    #[must_use]
    pub fn with_key_span_read_plans(
        mut self,
        read_plans: Vec<(usize, KeySpanReadPlan<K>)>,
    ) -> Self {
        if self.open_error.is_some()
            || self.state() != MergeState::Active
            || read_plans.is_empty()
            || self.started
        {
            return self;
        }
        match PendingKeySpanReads::submit(
            read_plans,
            |index| self.runs.get(index).map(|run| &run.plan),
            self.key_col,
            self.composite_spec.as_ref(),
            &self.next.scope,
            &mut self.next.session,
            &mut self.stats.zone_meta_io_requests,
        ) {
            Ok(Some(wave)) => {
                self.wave = MergeWave::LoadingKeySpans(wave);
            }
            Ok(None) => {}
            Err(error) => self.open_error = Some(error),
        }
        self
    }

    /// Configures [`PayloadCombineMode`] for [`DuplicateKeyPolicy::Combine`] runs.
    #[must_use]
    pub const fn with_payload_combine_mode(mut self, mode: PayloadCombineMode) -> Self {
        self.payload_combine_mode = mode;
        self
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
            MergeWave::Idle => MergeState::Active,
            MergeWave::LoadingKeySpans(_) => MergeState::LoadingZones,
            MergeWave::Keys(_) => MergeState::FetchingKeys,
            MergeWave::Payloads(_) => MergeState::FetchingPayloads,
            MergeWave::Done => MergeState::Done,
        }
    }

    /// Returns the number of opened runs, or zero if opening failed.
    #[must_use]
    pub const fn num_sources(&self) -> usize {
        self.runs.len()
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
        self.runs.get(source_idx).map(|run| &run.plan)
    }

    /// Snapshot of compaction telemetry (`passthrough_zones`, `superseded_rows`, `skipped_payload_runs`, I/O counts).
    #[must_use]
    pub const fn stats(&self) -> MergeStats {
        self.stats
    }

    /// Compatibility entry point for callers migrating to [`Self::step`].
    #[deprecated(note = "use step")]
    pub fn step_io(&mut self) -> VortexResult<MergeProgress> {
        self.step()
    }

    /// Advances the sans-IO $K$-way `Merge` state machine by one step (`0` syscalls, `0` blocking).
    pub fn step(&mut self) -> VortexResult<MergeProgress> {
        self.started = true;
        let result = self.drive();
        if result.is_err() || matches!(result, Ok(MergeProgress::Done)) {
            self.wave = MergeWave::Done;
            self.overlap = None;
            self.col_cache.clear();
            self.keys = PageReads::default();
            self.payloads = PageReads::default();
            self.next.scope.clear();
        }
        result
    }

    fn drive(&mut self) -> VortexResult<MergeProgress> {
        if let Some(error) = self.open_error.take() {
            return Err(error);
        }
        loop {
            // Moving the pending work out makes a failed transition terminal.
            // A blocked transition returns the unmodified continuation.
            match std::mem::replace(&mut self.wave, MergeWave::Idle) {
                MergeWave::Done => return Ok(MergeProgress::Done),
                MergeWave::Idle => {
                    if let Some(progress) = self.plan_next_window()? {
                        return Ok(progress);
                    }
                }
                MergeWave::LoadingKeySpans(mut wave) => {
                    if let Some(waiter) = wave.poll(self.order, |index, spans| {
                        let run = &mut self.runs[index];
                        run.zones =
                            MergePlanIo::build_run_zones(&run.plan, Some(spans), self.order)?;
                        Ok(())
                    })? {
                        self.wave = MergeWave::LoadingKeySpans(wave);
                        return Ok(MergeProgress::Blocked(waiter));
                    }
                    self.next.scope.clear();
                }
                MergeWave::Keys(mut pending) => match pending.poll()? {
                    Break(waiter) => {
                        self.wave = MergeWave::Keys(pending);
                        return Ok(MergeProgress::Blocked(waiter));
                    }
                    Continue(buffers) => {
                        if let Some(progress) = self.resolve_keys(pending.work, &buffers)? {
                            return Ok(progress);
                        }
                    }
                },
                MergeWave::Payloads(mut pending) => match pending.poll()? {
                    Break(waiter) => {
                        self.wave = MergeWave::Payloads(pending);
                        return Ok(MergeProgress::Blocked(waiter));
                    }
                    Continue(buffers) => {
                        let batch = pending.work.assemble(
                            &self.projection,
                            self.payload_combine_mode,
                            &buffers,
                            &self.canonical_slots,
                            &mut self.exec_ctx,
                        )?;
                        self.stats.merged_windows += 1;
                        self.stats.rows_emitted += batch.len() as u64;
                        return Ok(MergeProgress::Batch(batch));
                    }
                },
            }
        }
    }

    fn plan_next_window(&mut self) -> VortexResult<Option<MergeProgress>> {
        if self.overlap.is_some() {
            return self.refill();
        }
        let exhausted = match &self.zone_heads {
            Some(tree) => tree.is_exhausted(),
            None => self.runs.iter().all(|r| r.zone_cursor >= r.zones.len()),
        };
        if exhausted {
            return Ok(Some(MergeProgress::Done));
        }

        // A passthrough reference exposes the original source schema.
        if self.projection.full
            && self.projection.uniform
            && let Some((win_s, plan, z_range)) = ZoneClusterPlanner::try_pop_passthrough(
                &mut self.runs,
                &mut self.zone_heads,
                self.order,
            )
        {
            let z_rows = z_range.end.saturating_sub(z_range.start);
            self.stats.passthrough_zones += 1;
            self.stats.passthrough_rows += z_rows;
            return Ok(Some(MergeProgress::PassthroughZone {
                source_idx: win_s,
                plan,
                source_row_range: z_range,
            }));
        }

        let window_ranges =
            ZoneClusterPlanner::pop_connected_overlap_cluster(&mut self.runs, self.order);
        self.overlap = Some(Overlap::new(window_ranges));
        self.refill()
    }

    fn refill(&mut self) -> VortexResult<Option<MergeProgress>> {
        let windows = self
            .overlap
            .as_mut()
            .ok_or_else(|| vortex_err!("missing overlap"))?
            .refill(&self.runs, self.page_rows)?;
        let mut reqs = Vec::new();
        for window in windows.iter().flatten() {
            MergePlanIo::collect_plan_reads(
                &window.plan,
                &window.rows,
                &self.projection.key_mask,
                window.plan.dtype().is_nullable(),
                &mut reqs,
            )?;
        }
        self.stats.key_io_requests += reqs.len();

        let reuse = self.overlap.as_ref().is_some_and(Overlap::needs_refill);
        self.wave = MergeWave::Keys(self.keys.submit(&mut self.next, windows, reqs, reuse));
        Ok(None)
    }

    fn resolve_keys(
        &mut self,
        windows: Vec<Option<OrderedWindow>>,
        key_bufs: &ReadBuffers,
    ) -> VortexResult<Option<MergeProgress>> {
        for (source, window) in windows.into_iter().enumerate() {
            if let Some(window) = window {
                let page = self.decode_page(window, key_bufs)?;
                self.stats.key_pages += 1;
                self.overlap
                    .as_mut()
                    .ok_or_else(|| vortex_err!("missing key overlap"))?
                    .install(source, page);
            }
        }
        let active = self
            .overlap
            .as_mut()
            .ok_or_else(|| vortex_err!("missing overlap"))?;
        self.stats.peak_buffered_rows = self.stats.peak_buffered_rows.max(active.buffered_rows());
        if active.needs_refill() || active.exhausted() {
            if active.exhausted() {
                self.overlap = None;
            }
            return Ok(Some(MergeProgress::Yield));
        }
        let prefixes =
            active.take_prefix(self.duplicate_key_policy, self.order, &mut self.exec_ctx)?;
        if active.exhausted() {
            self.overlap = None;
        }
        let selection = MergeSelection::select(
            prefixes,
            self.duplicate_key_policy,
            self.order,
            &mut self.stats,
            &mut self.exec_ctx,
        )?;
        let requests = selection.reads(&self.projection)?;
        self.stats.payload_io_requests += requests.len();
        self.wave = MergeWave::Payloads(self.payloads.submit(
            &mut self.next,
            selection,
            requests,
            self.overlap.is_some(),
        ));
        Ok(None)
    }

    fn decode_page(
        &mut self,
        window: OrderedWindow,
        key_bufs: &ReadBuffers,
    ) -> VortexResult<KeyPage<K>> {
        let run_plan = window.plan;
        let rows = &window.rows;
        let key_fids = &self.projection.keys;
        let num_key_slots = key_fids.len();
        let mut validity = None;
        self.col_cache.clear();
        let mut col_slots: Vec<Vec<ArrayRef>> = (0..num_key_slots).map(|_| Vec::new()).collect();
        MergePlanIo::decode_projected_col_chunks(
            &run_plan,
            rows,
            key_fids,
            &self.projection.key_mask,
            key_bufs,
            &self.canonical_slots,
            &mut self.col_cache,
            &mut col_slots,
        )?;
        self.projection.validate_keys(&col_slots, rows.len())?;
        // Compare logical fields, but retain the original physical children
        // for assembly under the winning struct validity.
        if run_plan.dtype().is_nullable() && run_plan.dtype().as_struct_fields_opt().is_some() {
            validity = MergePlanIo::decode_struct_validity(
                &run_plan,
                rows,
                key_bufs,
                &self.canonical_slots,
                &mut self.col_cache,
                &mut self.exec_ctx,
            )?;
        }
        let comparison = MergePlanIo::comparison_keys(&col_slots, validity.as_ref())?;
        let keys = if let Some(spec) = &self.composite_spec {
            let mut encode_cols = Vec::with_capacity(spec.len());
            for &slot_idx in &self.projection.encoding_slots {
                let chunks = &comparison[slot_idx];
                let arr = if chunks.len() == 1 {
                    chunks[0].clone()
                } else {
                    let dt = chunks[0].dtype().clone();
                    ChunkedArray::try_new(chunks.clone(), dt)?
                        .into_array()
                        .execute::<Canonical>(&mut self.exec_ctx)?
                        .into_array()
                };
                encode_cols.push(arr);
            }
            let table = spec.encode_columns(&encode_cols, &mut self.exec_ctx)?;
            ExtractedKeys::RowEncoded(table)
        } else {
            let chunks = &comparison[0];
            K::extract_keys_ordered_from_chunks(chunks, self.order, &mut self.exec_ctx)?
        };

        self.col_cache.clear();
        KeyPage::new(run_plan, window.rows, col_slots, validity, keys)
    }
}
