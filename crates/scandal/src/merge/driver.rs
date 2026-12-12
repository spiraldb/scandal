//! Driver 3 (`Merge`): Sans-IO $K$-way LSM compaction / Merge-on-Read over sorted `Plan`s.
//!
//! - **Zero-decode `PassthroughZone`**: Uses zone bounds + [`LoserTree::runner_up_key`]
//!   to emit non-overlapping zones (`has_nulls == false`) with **0 key I/O and 0 payload I/O**.
//! - **Two-stage overlapping merge**: Fetches sort keys and parent validity in Stage 1 (`FetchingKeys`),
//!   resolves winners via slice-specialized [`LoserTree`] (`KeepAll`, `LastWriteWins`, `Combine`),
//!   and in Stage 2 (`FetchingPayloads`) fetches & decodes payload leaf chunks **strictly for
//!   winning rows** (skipping payload I/O completely on runs/chunks whose keys were 100% superseded!).

#![allow(clippy::type_complexity)]

use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::{BoolArray, ChunkedArray};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};

use crate::io::{
    IoScheduler, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder, ReadBatchStep,
    ReadTarget,
};
use crate::kernel::key_span::Endpoint;
use crate::kernel::{
    CompositeKeySpec, LoserTree, MergeOutput, MergePolicy, RowKey, RowKeyTable, SortOrder,
    ZoneKeySpan,
};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{ColMask, FieldId, Plan, ReadBuffers, RowSet};
use crate::probe::sorted::key_spans::{KeySpanFetch, KeySpanWave};

use super::cluster::{RunState, ZoneClusterPlanner};
use super::combine::{MergeBatchAssembler, MergeRecipePlan};
use super::key::{ExtractedKeys, MergeKey, NullableKey};
use super::plan_io::MergePlanIo;
use super::projection::MergeProjection;
use super::slice_merger::SliceMerger;
use super::state::{CombineMode, MergeProgress, MergeState, MergeStats};

#[derive(Debug)]
struct PendingKeyWave {
    window_rows: Vec<RowSet>,
    batch: ReadBatch,
    targets: Vec<ReadTarget>,
}

#[derive(Debug)]
struct PendingPayloadWave {
    abs_winning_rows: Vec<RowSet>,
    /// Per-stream, per-key-column winning chunk lists (`winning_key_chunks[stream_idx][key_slot]`).
    winning_key_chunks: Vec<Vec<Vec<ArrayRef>>>,
    recipe_plan: MergeRecipePlan,
    batch: ReadBatch,
    targets: Vec<ReadTarget>,
    winning_validity: Vec<Option<BoolArray>>,
}

#[derive(Debug)]
enum MergeWave<K> {
    Idle,
    LazyZoneMeta(KeySpanWave<K>),
    Keys(PendingKeyWave),
    Payloads(PendingPayloadWave),
}

/// Driver 3: Sans-IO $K$-way `Merge` over sorted `Plan` runs (`KeepAll`, `LastWriteWins`, `Combine`).
///
/// Streams are ordered `0..K` from **oldest** (`0`) to **newest** (`K - 1`), so `LastWriteWins`
/// resolves ties in favor of higher `stream_idx` and `Combine` folds `0 -> K - 1`.
/// Both policies require unique keys within each run, including across zone cuts.
#[derive(Debug)]
pub struct Merge<K = i64> {
    runs: Vec<RunState<K>>,
    open_error: Option<VortexError>,
    zone_heads: Option<LoserTree<Endpoint<K>>>,
    key_col: FieldId,
    composite_spec: Option<CompositeKeySpec>,
    projection: MergeProjection,
    order: SortOrder,
    policy: MergePolicy,
    combine_mode: CombineMode,
    state: MergeState,
    wave: MergeWave<K>,
    io_scope: IoScope,
    io_session: IoSession,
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
        policy: MergePolicy,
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
            policy,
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
    /// Preload run deletes before opening. Unresolved deletes or failed sequence
    /// materialization surface on the first [`Self::step_io`] before any output.
    #[must_use]
    pub fn open_runs(
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>)>,
        key_col: FieldId,
        proj_cols: ColMask,
        order: SortOrder,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        Self::open(runs, key_col, None, proj_cols, order, policy, scheduler)
    }

    fn open(
        runs: Vec<(Arc<Plan>, Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>)>,
        key_col: FieldId,
        composite_spec: Option<CompositeKeySpec>,
        proj_cols: ColMask,
        order: SortOrder,
        policy: MergePolicy,
        scheduler: Arc<IoScheduler>,
    ) -> Self {
        let io_scope = scheduler.scope();
        let io_session = io_scope.session();
        let mut projection = MergeProjection::new(key_col, composite_spec.as_ref());
        let schemas = runs.iter().map(|(plan, _)| plan.dtype());
        let run_states = projection.bind::<K>(&proj_cols, schemas).and_then(|()| {
            runs.into_iter()
                .map(|(plan, opt_spans)| {
                    let zones = MergePlanIo::build_run_zones(&plan, opt_spans, order)?;
                    let preloaded_deleted = MergePlanIo::extract_preloaded_deletes(&plan)?;
                    Ok(RunState {
                        plan,
                        zones,
                        zone_cursor: 0,
                        preloaded_deleted,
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
            open_error,
            key_col,
            composite_spec,
            projection,
            order,
            policy,
            combine_mode: CombineMode::SumNumeric,
            state: if has_live {
                MergeState::Active
            } else {
                MergeState::Done
            },
            wave: MergeWave::Idle,
            io_scope,
            io_session,
            canonical_slots: CanonicalSlots::new(),
            col_cache: ColumnCache::new(),
            exec_ctx: ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone()),
            stats: MergeStats::default(),
        }
    }

    /// Whether every source column is emitted, in physical order. Sinks that
    /// splice whole source regions must check this before consuming progress.
    #[must_use]
    pub fn projects_all_fields(&self) -> bool {
        self.open_error.is_none() && self.projection.full
    }

    /// Queues coalesced `Priority::Pioneer` fetches for per-run zone metadata targets before merging begins.
    /// Once a wave is pending or a cursor has advanced, additional requests are
    /// ignored. Repartitioning then would invalidate the physical cursor positions.
    #[must_use]
    pub fn with_pending_zone_fetches(mut self, fetches: Vec<(usize, KeySpanFetch<K>)>) -> Self {
        if self.open_error.is_some()
            || self.state != MergeState::Active
            || fetches.is_empty()
            || self.runs.iter().any(|run| run.zone_cursor != 0)
        {
            return self;
        }
        match KeySpanWave::submit(
            fetches,
            |index| self.runs.get(index).map(|run| &run.plan),
            self.key_col,
            self.composite_spec.as_ref(),
            &self.io_scope,
            &mut self.io_session,
            &mut self.stats.zone_meta_io_requests,
        ) {
            Ok(Some(wave)) => {
                self.state = MergeState::LoadingZones;
                self.wave = MergeWave::LazyZoneMeta(wave);
            }
            Ok(None) => {}
            Err(error) => self.open_error = Some(error),
        }
        self
    }

    /// Configures [`CombineMode`] for [`MergePolicy::Combine`] runs.
    #[must_use]
    pub const fn with_combine_mode(mut self, mode: CombineMode) -> Self {
        self.combine_mode = mode;
        self
    }

    /// Returns the active [`MergePolicy`].
    #[must_use]
    pub const fn policy(&self) -> MergePolicy {
        self.policy
    }

    /// Returns the current [`MergeState`].
    #[must_use]
    pub const fn state(&self) -> MergeState {
        self.state
    }

    /// Returns the number of opened runs, or zero if opening failed.
    #[must_use]
    pub const fn num_sources(&self) -> usize {
        self.runs.len()
    }

    /// The scheduler that owns the object IDs in every run.
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        self.io_scope.scheduler()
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

    /// Advances the sans-IO $K$-way `Merge` state machine by one step (`0` syscalls, `0` blocking).
    pub fn step_io(&mut self) -> VortexResult<MergeProgress> {
        if let Some(error) = self.open_error.take() {
            self.state = MergeState::Done;
            return Err(error);
        }
        loop {
            match self.state {
                MergeState::Done => return Ok(MergeProgress::Done),
                MergeState::LoadingZones => {
                    if let Some(prog) = self.poll_zone_meta_wave()? {
                        return Ok(prog);
                    }
                }
                MergeState::Active => {
                    if let Some(prog) = self.plan_next_window()? {
                        return Ok(prog);
                    }
                }
                MergeState::FetchingKeys => {
                    if let Some(prog) = self.poll_key_wave()? {
                        return Ok(prog);
                    }
                }
                MergeState::FetchingPayloads => {
                    if let Some(prog) = self.poll_payload_wave()? {
                        return Ok(prog);
                    }
                }
            }
        }
    }

    fn poll_zone_meta_wave(&mut self) -> VortexResult<Option<MergeProgress>> {
        let MergeWave::LazyZoneMeta(wave) = &mut self.wave else {
            vortex_bail!("Missing merge metadata wave");
        };
        if let Some(waiter) = wave.poll(self.order, |index, spans| {
            let run = &mut self.runs[index];
            run.zones = MergePlanIo::build_run_zones(&run.plan, Some(spans), self.order)?;
            Ok(())
        })? {
            return Ok(Some(MergeProgress::Blocked(waiter)));
        }
        self.wave = MergeWave::Idle;
        self.state = MergeState::Active;
        Ok(None)
    }

    fn plan_next_window(&mut self) -> VortexResult<Option<MergeProgress>> {
        let exhausted = match &self.zone_heads {
            Some(tree) => tree.is_exhausted(),
            None => self.runs.iter().all(|r| r.zone_cursor >= r.zones.len()),
        };
        if exhausted {
            self.state = MergeState::Done;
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
                row_range: z_range,
            }));
        }

        let window_ranges =
            ZoneClusterPlanner::pop_connected_overlap_cluster(&mut self.runs, self.order);
        let mut reqs = Vec::new();
        let mut window_rows = Vec::with_capacity(window_ranges.len());
        for (s, opt_range) in window_ranges.iter().enumerate() {
            if let Some(r) = opt_range {
                let mut rows = RowSet::from_range(r.clone());
                if !self.runs[s].preloaded_deleted.is_empty() {
                    rows = rows.difference(&self.runs[s].preloaded_deleted);
                }
                if !rows.is_empty() {
                    MergePlanIo::collect_plan_reads(
                        &self.runs[s].plan,
                        &rows,
                        &self.projection.key_mask,
                        self.runs[s].plan.dtype().is_nullable(),
                        &mut reqs,
                    )?;
                }
                window_rows.push(rows);
            } else {
                window_rows.push(RowSet::empty());
            }
        }
        self.stats.key_io_requests += reqs.len();

        let mut builder = ReadBatchBuilder::with_capacity(reqs.len());
        let mut targets = Vec::with_capacity(reqs.len());
        for req in reqs {
            builder.add_fetch(req.target);
            targets.push(req.target);
        }
        let batch = self.io_session.submit_batch(builder, Priority::Demand);
        self.io_scope.flush(&mut self.io_session);
        self.state = MergeState::FetchingKeys;
        self.wave = MergeWave::Keys(PendingKeyWave {
            window_rows,
            batch,
            targets,
        });
        Ok(None)
    }

    fn poll_key_wave(&mut self) -> VortexResult<Option<MergeProgress>> {
        let MergeWave::Keys(kw) = std::mem::replace(&mut self.wave, MergeWave::Idle) else {
            self.state = MergeState::Active;
            return Ok(None);
        };
        let handles = match kw.batch.poll() {
            ReadBatchStep::Blocked(waiter) => {
                self.wave = MergeWave::Keys(kw);
                return Ok(Some(MergeProgress::Blocked(waiter)));
            }
            ReadBatchStep::Ready(res) => res.map_err(|e| vortex_err!("{e}"))?,
        };
        let entries: Vec<_> = kw.targets.into_iter().zip(handles).collect();
        let key_bufs = ReadBuffers::from_entries(entries);
        let k = self.runs.len();
        let key_fids = &self.projection.keys;
        let num_key_slots = key_fids.len();

        let mut raw_key_chunks: Vec<Vec<Vec<ArrayRef>>> = (0..k)
            .map(|_| (0..num_key_slots).map(|_| Vec::new()).collect())
            .collect();
        let mut extracted_keys: Vec<Option<ExtractedKeys<K>>> = (0..k).map(|_| None).collect();

        let mut winning_validity = vec![None; k];
        for (s, rows) in kw.window_rows.iter().enumerate() {
            if !rows.is_empty() {
                let run_plan = Arc::clone(&self.runs[s].plan);
                let mut col_slots: Vec<Vec<ArrayRef>> =
                    (0..num_key_slots).map(|_| Vec::new()).collect();
                MergePlanIo::decode_projected_col_chunks(
                    &run_plan,
                    rows,
                    key_fids,
                    &self.projection.key_mask,
                    &key_bufs,
                    &self.canonical_slots,
                    &mut self.col_cache,
                    &mut col_slots,
                )?;
                self.projection.validate_keys(&col_slots, rows.len())?;
                // Compare logical fields, but retain the original physical children
                // for assembly under the winning struct validity.
                if run_plan.dtype().is_nullable()
                    && run_plan.dtype().as_struct_fields_opt().is_some()
                {
                    winning_validity[s] = MergePlanIo::decode_struct_validity(
                        &run_plan,
                        rows,
                        &key_bufs,
                        &self.canonical_slots,
                        &mut self.col_cache,
                        &mut self.exec_ctx,
                    )?;
                }
                let comparison =
                    MergePlanIo::comparison_keys(&col_slots, winning_validity[s].as_ref())?;
                if let Some(spec) = &self.composite_spec {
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
                    extracted_keys[s] = Some(ExtractedKeys::RowEncoded(table));
                } else {
                    let chunks = &comparison[0];
                    extracted_keys[s] = Some(K::extract_keys_ordered_from_chunks(
                        chunks,
                        self.order,
                        &mut self.exec_ctx,
                    )?);
                }
                raw_key_chunks[s] = col_slots;
            }
        }

        let all_non_null_prim = extracted_keys
            .iter()
            .all(|opt| matches!(opt, None | Some(ExtractedKeys::NonNullPrim(_))));
        let all_row_encoded = extracted_keys
            .iter()
            .all(|opt| matches!(opt, None | Some(ExtractedKeys::RowEncoded(_))));
        let order = self.order;
        let policy = self.policy;

        let (recipe_plan, winning_counts, mut winning_local_indices) = if all_non_null_prim {
            let slices: Vec<&[K]> = extracted_keys
                .iter()
                .map(|opt| match opt {
                    Some(ExtractedKeys::NonNullPrim(prim)) => {
                        K::borrow_prim_slice(prim).unwrap_or(&[])
                    }
                    _ => &[],
                })
                .collect();
            let outcome = SliceMerger::merge_slices(&slices, policy, order);
            self.stats.superseded_rows += outcome.superseded_rows;
            self.stats.combined_groups += outcome.combined_groups;
            (
                outcome.plan,
                outcome.winning_counts,
                outcome.winning_local_indices,
            )
        } else if all_row_encoded {
            let tables: Vec<Option<&RowKeyTable>> = extracted_keys
                .iter()
                .map(|opt| match opt {
                    Some(ExtractedKeys::RowEncoded(tbl)) => Some(tbl),
                    _ => None,
                })
                .collect();
            let outcome = SliceMerger::merge_row_tables(&tables, policy, &winning_validity);
            self.stats.superseded_rows += outcome.superseded_rows;
            self.stats.combined_groups += outcome.combined_groups;
            (
                outcome.plan,
                outcome.winning_counts,
                outcome.winning_local_indices,
            )
        } else {
            self.merge_nullable_streams(&mut extracted_keys, &kw.window_rows, &winning_validity)
        };

        let mut abs_winning_rows: Vec<RowSet> = vec![RowSet::empty(); k];
        let mut winning_key_chunks: Vec<Vec<Vec<ArrayRef>>> = (0..k)
            .map(|_| (0..num_key_slots).map(|_| Vec::new()).collect())
            .collect();

        for s in 0..k {
            let win_rows = &kw.window_rows[s];
            if win_rows.is_empty() {
                continue;
            }
            let surv_count = winning_counts[s];
            if surv_count == 0 {
                winning_validity[s] = None;
                self.stats.skipped_payload_runs += 1;
                continue;
            }
            let win_len = win_rows.len();
            if u64::try_from(surv_count).unwrap_or(0) == win_len {
                // Fast O(1) path: 100% of surviving rows in stream `s` won!
                winning_key_chunks[s] = std::mem::take(&mut raw_key_chunks[s]);
                abs_winning_rows[s] = win_rows.clone();
            } else {
                let local_indices = std::mem::take(&mut winning_local_indices[s]);
                let abs_indices = match win_rows {
                    RowSet::Range(r) => local_indices
                        .iter()
                        .map(|&idx| r.start.saturating_add(idx))
                        .collect(),
                    _ => {
                        let surv_ords: Vec<u64> =
                            win_rows.to_runs_vec().into_iter().flatten().collect();
                        local_indices
                            .iter()
                            .filter_map(|&idx| {
                                usize::try_from(idx)
                                    .ok()
                                    .and_then(|i| surv_ords.get(i).copied())
                            })
                            .collect()
                    }
                };
                let local_rs = RowSet::from_sorted_unique_indices(local_indices);
                if let Some(validity) = winning_validity[s].take() {
                    let mask = local_rs
                        .slice_to_mask(0..win_len)
                        .ok_or_else(|| vortex_err!("Missing merge winner mask"))?;
                    winning_validity[s] = Some(
                        validity
                            .filter(mask)?
                            .execute::<BoolArray>(&mut self.exec_ctx)?,
                    );
                }
                for slot in 0..num_key_slots {
                    let mut filtered_chunks = Vec::new();
                    let mut c_off = 0u64;
                    for ch in raw_key_chunks[s][slot].drain(..) {
                        let c_len = u64::try_from(ch.len()).unwrap_or(0);
                        if let Some(m) = local_rs.slice_to_mask(c_off..c_off + c_len)
                            && !m.all_false()
                        {
                            if m.all_true() {
                                filtered_chunks.push(ch);
                            } else {
                                filtered_chunks.push(ch.filter(m)?);
                            }
                        }
                        c_off += c_len;
                    }
                    winning_key_chunks[s][slot] = filtered_chunks;
                }
                abs_winning_rows[s] = RowSet::from_sorted_unique_indices(abs_indices);
            }
        }

        let payload_mask = &self.projection.payload_mask;
        let mut payload_reqs = Vec::new();
        for (s, rs) in abs_winning_rows.iter().enumerate() {
            if !payload_mask.is_empty() && !rs.is_empty() {
                MergePlanIo::collect_plan_reads(
                    &self.runs[s].plan,
                    rs,
                    payload_mask,
                    false,
                    &mut payload_reqs,
                )?;
            }
        }
        self.stats.payload_io_requests += payload_reqs.len();

        let mut builder = ReadBatchBuilder::with_capacity(payload_reqs.len());
        let mut targets = Vec::with_capacity(payload_reqs.len());
        for req in payload_reqs {
            builder.add_fetch(req.target);
            targets.push(req.target);
        }
        let batch = self.io_session.submit_batch(builder, Priority::Demand);
        self.io_scope.flush(&mut self.io_session);
        self.state = MergeState::FetchingPayloads;
        self.wave = MergeWave::Payloads(PendingPayloadWave {
            abs_winning_rows,
            winning_key_chunks,
            recipe_plan,
            batch,
            targets,
            winning_validity,
        });
        Ok(None)
    }

    fn merge_nullable_streams(
        &mut self,
        extracted_keys: &mut [Option<ExtractedKeys<K>>],
        window_rows: &[RowSet],
        validity: &[Option<BoolArray>],
    ) -> (MergeRecipePlan, Vec<usize>, Vec<Vec<u64>>) {
        let k = extracted_keys.len();
        let order = self.order;
        let policy = self.policy;
        let is_keep_all = policy == MergePolicy::KeepAll;
        let mut winning_counts: Vec<usize> = vec![0; k];
        let mut winning_local_indices: Vec<Vec<u64>> = vec![Vec::new(); k];
        if !is_keep_all {
            for (s, rows) in window_rows.iter().enumerate() {
                let len = usize::try_from(rows.len()).unwrap_or(0);
                if len > 0 {
                    winning_local_indices[s].reserve(len);
                }
            }
        }
        let total_in_rows: usize = window_rows
            .iter()
            .map(|r| usize::try_from(r.len()).unwrap_or(0))
            .sum();
        let mut plan = MergeRecipePlan::with_capacity(total_in_rows / 4 + 16);

        let nullable_vecs: Vec<Vec<Option<K>>> = (0..k)
            .map(|s| match extracted_keys[s].take() {
                Some(ExtractedKeys::Nullable(v)) => v,
                Some(ExtractedKeys::NonNullPrim(prim)) => K::borrow_prim_slice(&prim)
                    .map_or_else(Vec::new, |sl| sl.iter().cloned().map(Some).collect()),
                Some(ExtractedKeys::RowEncoded(_)) | None => Vec::new(),
            })
            .collect();
        let mut next_to_load: Vec<usize> = vec![0; k];
        let mut last_popped_row: Vec<usize> = vec![0; k];
        let initial: Vec<Option<NullableKey<K>>> = (0..k)
            .map(|s| {
                if nullable_vecs[s].is_empty() {
                    None
                } else {
                    next_to_load[s] = 1;
                    Some(NullableKey(nullable_vecs[s][0].clone()))
                }
            })
            .collect();
        let mut tree = LoserTree::new(initial, policy, |a, b| a.cmp_with_order(b, order));
        let mut combined_buf: Vec<(u32, u32)> = Vec::with_capacity(k);

        loop {
            let step_out = tree.next_step(
                |s| {
                    let cur = next_to_load[s];
                    last_popped_row[s] = cur.saturating_sub(1);
                    if cur < nullable_vecs[s].len() {
                        next_to_load[s] = cur + 1;
                        Some(NullableKey(nullable_vecs[s][cur].clone()))
                    } else {
                        None
                    }
                },
                |a, b| a.cmp_with_order(b, order),
            );
            match step_out {
                MergeOutput::Single { stream_idx, .. } => {
                    winning_counts[stream_idx] += 1;
                    if !is_keep_all {
                        winning_local_indices[stream_idx].push(last_popped_row[stream_idx] as u64);
                    }
                    plan.push_span(stream_idx, 1);
                }
                MergeOutput::LastWrite {
                    stream_idx,
                    superseded_count,
                    ..
                } => {
                    self.stats.superseded_rows += superseded_count as u64;
                    winning_counts[stream_idx] += 1;
                    winning_local_indices[stream_idx].push(last_popped_row[stream_idx] as u64);
                    plan.push_span(stream_idx, 1);
                }
                MergeOutput::Combined { streams, .. } => {
                    self.stats.combined_groups += u64::from(streams.len() > 1);
                    plan.push_group(
                        streams.into_iter().map(|s| (s, last_popped_row[s])),
                        validity,
                        &mut winning_counts,
                        &mut winning_local_indices,
                        &mut combined_buf,
                    );
                }
                MergeOutput::Done => break,
            }
        }

        (plan, winning_counts, winning_local_indices)
    }

    fn poll_payload_wave(&mut self) -> VortexResult<Option<MergeProgress>> {
        let MergeWave::Payloads(pw) = std::mem::replace(&mut self.wave, MergeWave::Idle) else {
            self.state = MergeState::Active;
            return Ok(None);
        };
        let handles = match pw.batch.poll() {
            ReadBatchStep::Blocked(waiter) => {
                self.wave = MergeWave::Payloads(pw);
                return Ok(Some(MergeProgress::Blocked(waiter)));
            }
            ReadBatchStep::Ready(res) => res.map_err(|e| vortex_err!("{e}"))?,
        };
        let entries = pw.targets.into_iter().zip(handles).collect();
        let bufs = ReadBuffers::from_entries(entries);
        let merged_arr = self.decode_and_assemble_window(
            &pw.abs_winning_rows,
            pw.winning_key_chunks,
            &pw.winning_validity,
            &pw.recipe_plan,
            &bufs,
        )?;
        self.stats.merged_windows += 1;
        self.stats.rows_emitted += u64::try_from(merged_arr.len()).unwrap_or(0);
        self.state = MergeState::Active;
        Ok(Some(MergeProgress::Batch(merged_arr)))
    }

    fn decode_and_assemble_window(
        &mut self,
        abs_winning_rows: &[RowSet],
        mut winning_key_chunks: Vec<Vec<Vec<ArrayRef>>>,
        stream_valid: &[Option<BoolArray>],
        recipe_plan: &MergeRecipePlan,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        let k = self.runs.len();
        let projection = &self.projection;
        let mut stream_col_chunks: Vec<Vec<Vec<ArrayRef>>> = (0..k)
            .map(|_| (0..projection.dtypes.len()).map(|_| Vec::new()).collect())
            .collect();

        for (s, rs) in abs_winning_rows.iter().enumerate() {
            if rs.is_empty() {
                continue;
            }
            for &(slot, pos) in &projection.projected_keys {
                stream_col_chunks[s][pos] = std::mem::take(&mut winning_key_chunks[s][slot]);
            }
            let run_plan = Arc::clone(&self.runs[s].plan);
            if !projection.payload.is_empty() {
                let mut payload_slots: Vec<Vec<ArrayRef>> =
                    (0..projection.payload.len()).map(|_| Vec::new()).collect();
                MergePlanIo::decode_projected_col_chunks(
                    &run_plan,
                    rs,
                    &projection.payload,
                    &projection.payload_mask,
                    bufs,
                    &self.canonical_slots,
                    &mut self.col_cache,
                    &mut payload_slots,
                )?;
                for (slot_idx, chunks) in payload_slots.into_iter().enumerate() {
                    projection.validate_payload(slot_idx, &chunks, rs.len())?;
                    let proj_i = projection.payload_positions[slot_idx];
                    stream_col_chunks[s][proj_i] = chunks;
                }
            }
        }

        MergeBatchAssembler::assemble_from_chunks(
            projection.names.as_ref(),
            &projection.dtypes,
            &projection.key_positions,
            &stream_col_chunks,
            stream_valid,
            projection.struct_nullable,
            recipe_plan,
            self.combine_mode,
            &mut self.exec_ctx,
        )
    }
}
