//! Driver 3 (`Merge`): Sans-IO $K$-way LSM compaction / Merge-on-Read over sorted `Plan`s.
//!
//! - **Zero-decode `PassthroughZone`**: Uses zone bounds + [`LoserTree::check_passthrough_zone`]
//!   to emit non-overlapping zones (`has_nulls == false`) with **0 key I/O and 0 payload I/O**.
//! - **Two-stage overlapping merge**: Fetches ONLY the sort-key column in Stage 1 (`FetchingKeys`),
//!   resolves winners via slice-specialized [`LoserTree`] (`KeepAll`, `LastWriteWins`, `Combine`),
//!   and in Stage 2 (`FetchingPayloads`) fetches & decodes payload leaf chunks **strictly for
//!   winning rows** (skipping payload I/O completely on runs/chunks whose keys were 100% superseded!).

#![allow(clippy::type_complexity)]

use std::fmt;
use std::ops::Range;
use std::sync::Arc;

use vortex_array::arrays::{BoolArray, ChunkedArray, PrimitiveArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};

use crate::io::{
    IoLimits, IoScheduler, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use crate::kernel::{
    CompositeKeySpec, LoserTree, MergeOutput, MergePolicy, RowKey, RowKeyTable, SortOrder,
    ZoneKeySpan,
};
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{ColMask, EvalCx, FieldId, Plan, ReadBuffers, RowSet};

use super::cluster::{RunState, ZoneClusterPlanner};
use super::combine::{MergeBatchAssembler, MergeRecipePlan};
use super::key::{ExtractedKeys, MergeKey, NullableKey};
use super::plan_io::MergePlanIo;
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
    carried: ReadBuffers,
}

/// Format-agnostic callback decoding a fetched zone-metadata `BufferHandle` into per-zone [`ZoneKeySpan`]s.
pub type RunZoneSpanDecoder<K> = Box<
    dyn FnOnce(BufferHandle, SortOrder) -> VortexResult<Option<Vec<(Range<u64>, ZoneKeySpan<K>)>>>
        + Send,
>;

struct LazyZoneMetaWave<K> {
    batch: ReadBatch,
    per_run: Vec<(usize, ReadTarget, RunZoneSpanDecoder<K>)>,
}

impl<K> fmt::Debug for LazyZoneMetaWave<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LazyZoneMetaWave")
            .field("batch", &self.batch)
            .field("runs", &self.per_run.len())
            .finish_non_exhaustive()
    }
}

#[derive(Debug)]
enum MergeWave<K> {
    Idle,
    LazyZoneMeta(LazyZoneMetaWave<K>),
    Keys(PendingKeyWave),
    Payloads(PendingPayloadWave),
}

/// Driver 3: Sans-IO $K$-way `Merge` over sorted `Plan` runs (`KeepAll`, `LastWriteWins`, `Combine`).
///
/// Streams are ordered `0..K` from **oldest** (`0`) to **newest** (`K - 1`), so `LastWriteWins`
/// resolves ties in favor of higher `stream_idx` and `Combine` folds `0 -> K - 1`.
#[derive(Debug)]
pub struct Merge<K = i64> {
    sources: Vec<Arc<Plan>>,
    legacy_zones: Vec<(usize, Range<u64>, ZoneKeySpan<i64>)>,
    overlapping_runs: Vec<Vec<i64>>,

    runs: Vec<RunState<K>>,
    open_error: Option<VortexError>,
    zone_heads: Option<LoserTree<K>>,
    key_col: FieldId,
    composite_spec: Option<CompositeKeySpec>,
    proj_cols: ColMask,
    order: SortOrder,
    policy: MergePolicy,
    combine_mode: CombineMode,
    state: MergeState,
    wave: MergeWave<K>,
    scheduler: Arc<IoScheduler>,
    io_scope: IoScope,
    io_session: IoSession,
    canonical_slots: CanonicalSlots,
    col_cache: ColumnCache,
    exec_ctx: ExecutionCtx,
    stats: MergeStats,
}

impl Merge<i64> {
    /// Creates a synchronous/in-memory `Merge` driver over `sources` with `policy`.
    #[must_use]
    pub fn new(sources: Vec<Arc<Plan>>, policy: MergePolicy) -> Self {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let io_scope = scheduler.scope();
        let io_session = scheduler.session(&io_scope);
        let state = if sources.is_empty() {
            MergeState::Done
        } else {
            MergeState::Active
        };
        Self {
            sources,
            legacy_zones: Vec::new(),
            zone_heads: None,
            overlapping_runs: Vec::new(),
            runs: Vec::new(),
            open_error: None,
            key_col: FieldId(0),
            composite_spec: None,
            proj_cols: ColMask::all(),
            order: SortOrder::ascending_sql(),
            policy,
            combine_mode: CombineMode::SumNumeric,
            state,
            wave: MergeWave::Idle,
            scheduler,
            io_scope,
            io_session,
            canonical_slots: CanonicalSlots::new(),
            col_cache: ColumnCache::new(),
            exec_ctx: ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone()),
            stats: MergeStats::default(),
        }
    }

    /// Attaches sorted zones `(source_idx, row_range, key_span)` for synchronous `step()`.
    #[must_use]
    pub fn with_zones(mut self, mut zones: Vec<(usize, Range<u64>, ZoneKeySpan<i64>)>) -> Self {
        zones.sort_by_key(|(_, _, span)| match span {
            ZoneKeySpan::Bounded { min, .. } => *min,
            ZoneKeySpan::NullOnly => i64::MIN,
        });
        zones.reverse();
        self.legacy_zones = zones;
        self
    }

    /// Attaches overlapping sorted key streams for synchronous `step()`.
    #[must_use]
    pub fn with_overlapping_runs(mut self, runs: Vec<Vec<i64>>) -> Self {
        self.overlapping_runs = runs;
        self
    }

    /// Advances synchronous in-memory `Merge` by one step.
    pub fn step(&mut self) -> MergeProgress {
        match self.state {
            MergeState::Active => {
                if let Some((source_idx, row_range, span)) = self.legacy_zones.pop() {
                    let src_plan = self
                        .sources
                        .get(source_idx)
                        .cloned()
                        .unwrap_or_else(ZoneClusterPlanner::empty_null_plan);
                    if let ZoneKeySpan::Bounded {
                        min,
                        max,
                        has_nulls: false,
                    } = span
                    {
                        let all_other_bounded_non_null =
                            self.legacy_zones.iter().all(|(_, _, other)| {
                                matches!(
                                    other,
                                    ZoneKeySpan::Bounded {
                                        has_nulls: false,
                                        ..
                                    }
                                )
                            });
                        if all_other_bounded_non_null {
                            let mut heads: Vec<Option<i64>> = vec![Some(min)];
                            for (_, _, other) in &self.legacy_zones {
                                if let ZoneKeySpan::Bounded { min: o_min, .. } = other {
                                    heads.push(Some(*o_min));
                                }
                            }
                            if heads.len() == 1 {
                                return MergeProgress::PassthroughZone {
                                    source_idx,
                                    plan: src_plan,
                                    row_range,
                                };
                            }
                            let tree = LoserTree::new(heads, self.policy, Ord::cmp);
                            if tree.check_passthrough_zone(&max, Ord::cmp) == Some(0) {
                                return MergeProgress::PassthroughZone {
                                    source_idx,
                                    plan: src_plan,
                                    row_range,
                                };
                            }
                        }
                    }

                    let mut cluster = vec![(source_idx, row_range)];
                    while let Some((s_idx, r_range, _)) = self.legacy_zones.pop() {
                        cluster.push((s_idx, r_range));
                    }
                    let mut runs = Vec::with_capacity(cluster.len());
                    let bufs = ReadBuffers::empty();
                    for (s_idx, r_range) in cluster {
                        if let Some(src) = self.sources.get(s_idx)
                            && let Plan::Leaf(leaf) = src.as_ref()
                        {
                            let mut cx = EvalCx::new(&self.canonical_slots, &mut self.col_cache);
                            if let Ok(arr) =
                                leaf.decode(&RowSet::from_range(r_range), &bufs, &mut cx)
                                && let Ok(prim) = arr.execute::<PrimitiveArray>(&mut self.exec_ctx)
                            {
                                runs.push(prim.as_slice::<i64>().to_vec());
                            }
                        }
                    }
                    let out = ZoneClusterPlanner::merge_plain_i64_slices(&runs, self.policy);
                    return MergeProgress::Batch(PrimitiveArray::from_iter(out).into_array());
                }

                if !self.overlapping_runs.is_empty() {
                    let runs = std::mem::take(&mut self.overlapping_runs);
                    let out = ZoneClusterPlanner::merge_plain_i64_slices(&runs, self.policy);
                    self.state = MergeState::Done;
                    return MergeProgress::Batch(PrimitiveArray::from_iter(out).into_array());
                }

                self.state = MergeState::Done;
                MergeProgress::Done
            }
            _ => MergeProgress::Done,
        }
    }
}

impl Merge<RowKey> {
    /// Opens a sans-IO $K$-way `Merge` over sorted `(Plan, optional_zone_spans)` runs (`0..K`, oldest -> newest)
    /// ordered by a multi-column (or general complex-type) [`CompositeKeySpec`] powered by `vortex-row`!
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
        let mut merge = Self::open_runs(
            runs,
            leading.field,
            proj_cols,
            zone_order,
            policy,
            scheduler,
        );
        merge.composite_spec = Some(key_spec);
        merge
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
        let io_scope = scheduler.scope();
        let io_session = scheduler.session(&io_scope);
        let sources: Vec<Arc<Plan>> = runs.iter().map(|(p, _)| Arc::clone(p)).collect();
        let run_states = runs
            .into_iter()
            .map(|(plan, opt_spans)| {
                let zones = MergePlanIo::build_run_zones(&plan, opt_spans);
                let preloaded_deleted = MergePlanIo::extract_preloaded_deletes(&plan)?;
                Ok(RunState {
                    plan,
                    zones,
                    zone_cursor: 0,
                    preloaded_deleted,
                })
            })
            .collect::<VortexResult<Vec<_>>>();
        let (run_states, open_error) = match run_states {
            Ok(runs) => (runs, None),
            Err(error) => (Vec::new(), Some(error)),
        };
        let has_live = open_error.is_some() || run_states.iter().any(|r| !r.zones.is_empty());
        Self {
            sources,
            legacy_zones: Vec::new(),
            zone_heads: None,
            overlapping_runs: Vec::new(),
            runs: run_states,
            open_error,
            key_col,
            composite_spec: None,
            proj_cols,
            order,
            policy,
            combine_mode: CombineMode::SumNumeric,
            state: if has_live {
                MergeState::Active
            } else {
                MergeState::Done
            },
            wave: MergeWave::Idle,
            scheduler,
            io_scope,
            io_session,
            canonical_slots: CanonicalSlots::new(),
            col_cache: ColumnCache::new(),
            exec_ctx: ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone()),
            stats: MergeStats::default(),
        }
    }

    /// Queues coalesced `Priority::Pioneer` fetches for per-run zone metadata targets before merging begins.
    #[must_use]
    pub fn with_pending_zone_fetches(
        mut self,
        fetches: Vec<(usize, ReadTarget, RunZoneSpanDecoder<K>)>,
    ) -> Self {
        if self.open_error.is_some() || self.state == MergeState::Done || fetches.is_empty() {
            return self;
        }
        let mut builder = ReadBatchBuilder::with_capacity(fetches.len());
        for (_, target, _) in &fetches {
            builder.add_fetch(*target);
        }
        self.stats.zone_meta_io_requests += fetches.len();
        let batch = self.io_session.submit_batch(builder, Priority::Pioneer);
        self.scheduler
            .flush(&mut self.io_session, Some(&self.io_scope));
        self.state = MergeState::LoadingZones;
        self.wave = MergeWave::LazyZoneMeta(LazyZoneMetaWave {
            batch,
            per_run: fetches,
        });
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

    /// Returns the number of input runs $K$.
    #[must_use]
    pub fn num_sources(&self) -> usize {
        if !self.runs.is_empty() {
            self.runs.len()
        } else {
            self.sources.len()
        }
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
        match std::mem::replace(&mut self.wave, MergeWave::Idle) {
            MergeWave::LazyZoneMeta(meta_wave) => {
                let handles = match meta_wave.batch.poll() {
                    ReadBatchStep::Blocked(waiter) => {
                        self.wave = MergeWave::LazyZoneMeta(meta_wave);
                        return Ok(Some(MergeProgress::Blocked(waiter)));
                    }
                    ReadBatchStep::Ready(res) => res.map_err(|e| vortex_err!("{e}"))?,
                };
                let entries: Vec<(ReadTarget, BufferHandle)> = meta_wave
                    .per_run
                    .iter()
                    .map(|(_, t, _)| *t)
                    .zip(handles)
                    .collect();
                let bufs = ReadBuffers::from_entries(entries);
                for (run_idx, target, decode) in meta_wave.per_run {
                    let Some(handle) = bufs.get(&target).cloned() else {
                        vortex_bail!("Missing ReadBuffer for Merge zone metadata {target:?}");
                    };
                    if let Some(spans) = (decode)(handle, self.order)?
                        && let Some(run) = self.runs.get_mut(run_idx)
                    {
                        self.zone_heads = None;
                        run.zones = MergePlanIo::build_run_zones(&run.plan, Some(spans));
                    }
                }
                self.state = MergeState::Active;
                Ok(None)
            }
            other => {
                self.wave = other;
                self.state = MergeState::Active;
                Ok(None)
            }
        }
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

        if let Some((win_s, plan, z_range)) = ZoneClusterPlanner::try_pop_passthrough(
            &mut self.runs,
            &mut self.zone_heads,
            self.order,
        ) {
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
        let key_mask = self.key_col_mask();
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
                        &key_mask,
                        false,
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
        self.scheduler
            .flush(&mut self.io_session, Some(&self.io_scope));
        self.state = MergeState::FetchingKeys;
        self.wave = MergeWave::Keys(PendingKeyWave {
            window_rows,
            batch,
            targets,
        });
        Ok(None)
    }

    fn unique_key_fids(&self) -> Vec<FieldId> {
        if let Some(spec) = &self.composite_spec {
            let mut ids = Vec::with_capacity(spec.len());
            for col in spec.columns() {
                if !ids.contains(&col.field) {
                    ids.push(col.field);
                }
            }
            ids
        } else {
            vec![self.key_col]
        }
    }

    fn key_col_mask(&self) -> ColMask {
        if let Some(spec) = &self.composite_spec {
            spec.col_mask()
        } else {
            ColMask::from_indices(vec![self.key_col])
        }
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
        let key_fids = self.unique_key_fids();
        let num_key_slots = key_fids.len();
        let key_mask = ColMask::from_indices(key_fids.clone());

        let mut raw_key_chunks: Vec<Vec<Vec<ArrayRef>>> = (0..k)
            .map(|_| (0..num_key_slots).map(|_| Vec::new()).collect())
            .collect();
        let mut extracted_keys: Vec<Option<ExtractedKeys<K>>> = (0..k).map(|_| None).collect();

        for (s, rows) in kw.window_rows.iter().enumerate() {
            if !rows.is_empty() {
                let run_plan = Arc::clone(&self.runs[s].plan);
                let mut col_slots: Vec<Vec<ArrayRef>> =
                    (0..num_key_slots).map(|_| Vec::new()).collect();
                MergePlanIo::decode_projected_col_chunks(
                    &run_plan,
                    rows,
                    &key_fids,
                    &key_mask,
                    &key_bufs,
                    &self.canonical_slots,
                    &mut self.col_cache,
                    &mut col_slots,
                )?;
                if let Some(spec) = &self.composite_spec {
                    let mut encode_cols = Vec::with_capacity(spec.len());
                    for skc in spec.columns() {
                        let slot_idx = key_fids
                            .iter()
                            .position(|&fid| fid == skc.field)
                            .unwrap_or(0);
                        let chunks = &col_slots[slot_idx];
                        let arr = if chunks.is_empty() {
                            vortex_bail!(
                                "Composite Merge decoded empty key column {:?}",
                                skc.field
                            );
                        } else if chunks.len() == 1 {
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
                    let chunks = &col_slots[0];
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
            let outcome = SliceMerger::merge_row_tables(&tables, policy);
            self.stats.superseded_rows += outcome.superseded_rows;
            self.stats.combined_groups += outcome.combined_groups;
            (
                outcome.plan,
                outcome.winning_counts,
                outcome.winning_local_indices,
            )
        } else {
            self.merge_nullable_streams(&mut extracted_keys, &kw.window_rows)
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

        let (payload_mask, struct_nullable) = self.compute_payload_mask();
        let mut payload_reqs = Vec::new();
        for (s, rs) in abs_winning_rows.iter().enumerate() {
            if !rs.is_empty() {
                MergePlanIo::collect_plan_reads(
                    &self.runs[s].plan,
                    rs,
                    &payload_mask,
                    struct_nullable,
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
        self.scheduler
            .flush(&mut self.io_session, Some(&self.io_scope));
        self.state = MergeState::FetchingPayloads;
        self.wave = MergeWave::Payloads(PendingPayloadWave {
            abs_winning_rows,
            winning_key_chunks,
            recipe_plan,
            batch,
            targets,
            carried: key_bufs,
        });
        Ok(None)
    }

    fn merge_nullable_streams(
        &mut self,
        extracted_keys: &mut [Option<ExtractedKeys<K>>],
        window_rows: &[RowSet],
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
                    if streams.len() == 1 {
                        let s = streams[0];
                        winning_counts[s] += 1;
                        winning_local_indices[s].push(last_popped_row[s] as u64);
                        plan.push_span(s, 1);
                    } else {
                        self.stats.combined_groups += 1;
                        combined_buf.clear();
                        for s in streams {
                            let wp = winning_counts[s];
                            winning_counts[s] = wp + 1;
                            winning_local_indices[s].push(last_popped_row[s] as u64);
                            combined_buf.push((
                                u32::try_from(s).unwrap_or(0),
                                u32::try_from(wp).unwrap_or(0),
                            ));
                        }
                        plan.push_combined(&combined_buf);
                    }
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
        let mut entries = pw.carried.into_entries();
        entries.extend(pw.targets.into_iter().zip(handles));
        let bufs = ReadBuffers::from_entries(entries);
        let merged_arr = self.decode_and_assemble_window(
            &pw.abs_winning_rows,
            pw.winning_key_chunks,
            &pw.recipe_plan,
            &bufs,
        )?;
        self.stats.merged_windows += 1;
        self.stats.rows_emitted += u64::try_from(merged_arr.len()).unwrap_or(0);
        self.state = MergeState::Active;
        Ok(Some(MergeProgress::Batch(merged_arr)))
    }

    fn compute_payload_mask(&self) -> (ColMask, bool) {
        let Some(first_run) = self.runs.first() else {
            return (ColMask::from_indices(Vec::new()), false);
        };
        let Some(root_dt) = MergePlanIo::plan_dtype(&first_run.plan) else {
            return (ColMask::from_indices(Vec::new()), false);
        };
        let Some(sf) = root_dt.as_struct_fields_opt() else {
            return (ColMask::from_indices(Vec::new()), false);
        };
        let key_fids = self.unique_key_fids();
        let mut payload_ids = Vec::new();
        for idx in 0..sf.nfields() {
            let fid = FieldId(idx);
            if self.proj_cols.contains(fid) && !key_fids.contains(&fid) {
                payload_ids.push(fid);
            }
        }
        (ColMask::from_indices(payload_ids), root_dt.is_nullable())
    }

    fn decode_and_assemble_window(
        &mut self,
        abs_winning_rows: &[RowSet],
        mut winning_key_chunks: Vec<Vec<Vec<ArrayRef>>>,
        recipe_plan: &MergeRecipePlan,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        let k = self.runs.len();
        let root_dt = MergePlanIo::plan_dtype(&self.runs[0].plan)
            .cloned()
            .unwrap_or(DType::Null);

        let Some(sf) = root_dt.as_struct_fields_opt() else {
            let col_dtypes = vec![root_dt];
            let stream_col_chunks: Vec<Vec<Vec<ArrayRef>>> = winning_key_chunks
                .into_iter()
                .map(|mut slots| vec![slots.drain(..).next().unwrap_or_default()])
                .collect();
            let stream_valid = vec![None; k];
            return MergeBatchAssembler::assemble_from_chunks(
                None,
                &col_dtypes,
                &[0],
                &stream_col_chunks,
                &stream_valid,
                false,
                recipe_plan,
                self.combine_mode,
                &mut self.exec_ctx,
            );
        };

        let key_fids = self.unique_key_fids();
        let mut proj_fids = Vec::new();
        let mut names_vec = Vec::new();
        let mut col_dtypes = Vec::new();
        let mut key_positions_in_proj = Vec::with_capacity(key_fids.len());
        let mut key_slot_to_proj_pos: Vec<Option<usize>> = vec![None; key_fids.len()];
        for idx in 0..sf.nfields() {
            let fid = FieldId(idx);
            if self.proj_cols.contains(fid) {
                if let Some(slot_idx) = key_fids.iter().position(|&kf| kf == fid) {
                    let proj_pos = proj_fids.len();
                    key_positions_in_proj.push(proj_pos);
                    key_slot_to_proj_pos[slot_idx] = Some(proj_pos);
                }
                proj_fids.push(fid);
                names_vec.push(
                    sf.field_name(idx)
                        .cloned()
                        .unwrap_or_else(|| format!("c_{idx}").into()),
                );
                if let Some(dt) = sf.field_by_index(idx) {
                    col_dtypes.push(dt);
                }
            }
        }
        let field_names: FieldNames = names_vec.into_iter().collect();

        let mut stream_col_chunks: Vec<Vec<Vec<ArrayRef>>> = (0..k)
            .map(|_| (0..proj_fids.len()).map(|_| Vec::new()).collect())
            .collect();
        let mut stream_valid: Vec<Option<BoolArray>> = vec![None; k];

        let mut payload_proj_positions = Vec::with_capacity(proj_fids.len());
        let mut payload_fids = Vec::with_capacity(proj_fids.len());
        for (proj_i, &fid) in proj_fids.iter().enumerate() {
            if !key_fids.contains(&fid) {
                payload_proj_positions.push(proj_i);
                payload_fids.push(fid);
            }
        }
        let payload_mask = ColMask::from_indices(payload_fids.clone());

        for (s, rs) in abs_winning_rows.iter().enumerate() {
            if rs.is_empty() {
                continue;
            }
            for (slot_idx, opt_proj_pos) in key_slot_to_proj_pos.iter().enumerate() {
                if let Some(kp) = *opt_proj_pos {
                    stream_col_chunks[s][kp] = std::mem::take(&mut winning_key_chunks[s][slot_idx]);
                }
            }
            let run_plan = Arc::clone(&self.runs[s].plan);
            if !payload_fids.is_empty() {
                let mut payload_slots: Vec<Vec<ArrayRef>> =
                    (0..payload_fids.len()).map(|_| Vec::new()).collect();
                MergePlanIo::decode_projected_col_chunks(
                    &run_plan,
                    rs,
                    &payload_fids,
                    &payload_mask,
                    bufs,
                    &self.canonical_slots,
                    &mut self.col_cache,
                    &mut payload_slots,
                )?;
                for (slot_idx, chunks) in payload_slots.into_iter().enumerate() {
                    let proj_i = payload_proj_positions[slot_idx];
                    stream_col_chunks[s][proj_i] = chunks;
                }
            }
            if root_dt.is_nullable() {
                stream_valid[s] = MergePlanIo::decode_struct_validity(
                    &run_plan,
                    rs,
                    bufs,
                    &self.canonical_slots,
                    &mut self.col_cache,
                    &mut self.exec_ctx,
                )?;
            }
        }

        MergeBatchAssembler::assemble_from_chunks(
            Some(&field_names),
            &col_dtypes,
            &key_positions_in_proj,
            &stream_col_chunks,
            &stream_valid,
            root_dt.is_nullable(),
            recipe_plan,
            self.combine_mode,
            &mut self.exec_ctx,
        )
    }
}
