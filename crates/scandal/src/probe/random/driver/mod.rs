//! Driver 4 (`Probe`): Sans-IO random / streaming point-lookup driver over `Plan` (`_row_id` &
//! composite/scalar keys), backed by [`S3FifoCache`] and tight `CoalesceConfig::point_probe()` I/O.

mod chunks;
mod decode;
mod key_match;
mod prereqs;

use std::collections::VecDeque;
use std::mem;
use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::{ChunkedArray, PrimitiveArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::budget::S3FifoCache;
use crate::io::{IoLimits, IoScheduler, IoScope, IoSession, ReadTarget};
use crate::kernel::SortOrder;
use crate::morsel::CanonicalSlots;
use crate::plan::{
    AggRequest, ColMask, DeleteSource, EvidenceSource, FieldId, FieldMaskOps, NodeTask, Plan,
    ReadBuffers, RowSet, ZoneSelection,
};
use crate::probe::projection::{Projection, Projections};
use crate::probe::reads::Cache;
use crate::scan::worker::WORKER_SESSION;
use crate::sync::{WaitQueue, Waiter};

use self::chunks::FileEntry;
use self::key_match::{expand_row_set_ordinals, prune_chunk_zones_for_keys, shift_row_set_left};
use super::batch::{
    CompositeKey, PointProbeProgress, PointProbeState, PointProbeStats, ProbeBatch, ProbeWave,
    RowAddress,
};

const DEFAULT_DATA_CACHE_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_PINNED_CACHE_BYTES: usize = 8 * 1024 * 1024;

type CachedColBoundsMap = FxHashMap<FieldId, Vec<(Option<Scalar>, Option<Scalar>)>>;
type ZoneBoundsFuture = NodeTask<Vec<Option<Scalar>>>;

#[derive(Clone, Debug)]
pub(super) struct ChunkDesc {
    pub(super) local_range: Range<u64>,
    pub(super) plan: Arc<Plan>,
    /// `(EvidenceSource, delta = chunk.local_range.start - evidence_src_base_offset)`
    pub(super) zones: Vec<(Arc<dyn EvidenceSource>, u64)>,
    /// `(DeleteSource, delta = chunk.local_range.start - delete_src_base_offset)`
    pub(super) deletes: Vec<(Arc<dyn DeleteSource>, u64)>,
    /// Cached per-zone `(min, max)` bounds lazily extracted on first `Keys` wave (`0` recomputation!).
    pub(super) cached_col_bounds: CachedColBoundsMap,
    /// Cached in-memory delete set in chunk-local `0..chunk_rows` coordinates once resolved.
    pub(super) resolved_deleted: Option<RowSet>,
}

/// Specification of logical key columns for `ProbeWave::Keys`.
#[derive(Clone, Debug)]
pub struct KeySchema {
    /// Ordered key `FieldId`s matching `CompositeKey::fields()`.
    pub key_cols: Vec<FieldId>,
    /// Optional `SortOrder` when `key_cols[0]` is physically sorted within chunks (enables
    /// `LeafNode::probe_sorted` compressed binary search). Its null and NaN equality
    /// rules also apply when the physical search is unavailable. Unsorted keys use SQL equality.
    pub primary_sort: Option<SortOrder>,
}

impl KeySchema {
    fn check(&self, files: &[FileEntry]) -> VortexResult<Vec<key_match::KeyType>> {
        if self.key_cols.is_empty() {
            vortex_bail!("point probe requires at least one key column");
        }
        let mut types = vec![key_match::KeyType::Null; self.key_cols.len()];
        for file in files {
            let dtype = file.root.dtype();
            if let Some(fields) = dtype.as_struct_fields_opt() {
                FieldMaskOps::check_names(dtype)?;
                for (kind, id) in types.iter_mut().zip(&self.key_cols) {
                    let Some(field) = fields.field_by_index(id.0) else {
                        vortex_bail!("point key column out of bounds");
                    };
                    *kind = kind.check(&field)?;
                }
            } else if self.key_cols == [FieldId(0)] {
                types[0] = types[0].check(dtype)?;
            } else {
                vortex_bail!("scalar point keys require exactly FieldId(0)");
            }
        }
        Ok(types)
    }

    /// Single-column unsorted key schema (`FieldId`).
    #[must_use]
    pub fn single(col: FieldId) -> Self {
        Self {
            key_cols: vec![col],
            primary_sort: None,
        }
    }

    /// Single-column sorted primary-key schema (enables `LeafNode::probe_sorted` fast path!).
    #[must_use]
    pub fn sorted_primary(col: FieldId, order: SortOrder) -> Self {
        Self {
            key_cols: vec![col],
            primary_sort: Some(order),
        }
    }

    /// Composite multi-column key schema (with optional sorted leading column `primary_sort`).
    #[must_use]
    pub fn composite(key_cols: Vec<FieldId>, primary_sort: Option<SortOrder>) -> Self {
        Self {
            key_cols,
            primary_sort,
        }
    }
}

#[derive(Debug)]
pub(super) struct Payload {
    projection: Projection,
    rows: RowSet,
    mappings: Vec<(u64, u32)>,
}

#[derive(Debug)]
pub(super) struct KeyChunkTask {
    projection: Projection,
    pub(super) file_idx: usize,
    pub(super) chunk_idx: usize,
    pub(super) candidates: Vec<(u32, CompositeKey)>,
    pub(super) candidate_rows: RowSet,
}

#[derive(Debug)]
pub(super) struct MatchedKeyChunk {
    pub(super) file_idx: usize,
    pub(super) chunk_idx: usize,
    pub(super) unique_local_rows: RowSet,
    pub(super) req_mappings: Vec<(u64, u32)>,
}

#[derive(Debug)]
pub(super) enum WaveExecState {
    Idle,
    OpenFailed(VortexError),
    ResolvingDeletes {
        pending_wave: ProbeWave,
        file_idx: usize,
        chunk_idx: usize,
        del_idx: usize,
        surviving: RowSet,
        task: NodeTask<RowSet>,
    },
    ResolvingZoneBounds {
        pending_wave: ProbeWave,
        file_idx: usize,
        chunk_idx: usize,
        zone_src_idx: usize,
        col_pos: usize,
        is_max: bool,
        nzones: usize,
        acc_mins: Vec<Option<Scalar>>,
        task: ZoneBoundsFuture,
    },
    FetchingKeyColumns {
        wave_len: usize,
        tasks: Vec<KeyChunkTask>,
        wave: Projections,
    },
    FetchingPayload {
        wave_len: usize,
        chunks: Vec<Payload>,
        wave: Projections,
    },
}

/// Driver 4: Sans-IO random / streaming point-lookup driver (`_row_id` & composite/scalar keys).
#[derive(Debug)]
pub struct Probe {
    files: Vec<FileEntry>,
    pub(super) total_rows: u64,
    pub(super) proj_cols: ColMask,
    pub(super) key_schema: Option<KeySchema>,
    key_types: Option<Vec<key_match::KeyType>>,
    queued_waves: VecDeque<ProbeWave>,
    finished_input: bool,
    state: PointProbeState,
    exec: WaveExecState,
    prereq_wake: Arc<WaitQueue>,
    pub(super) io_scope: IoScope,
    pub(super) io_session: IoSession,
    cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>,
    pub(super) canonical_slots: CanonicalSlots,
    pub(super) exec_ctx: ExecutionCtx,
    pub(super) stats: PointProbeStats,
}

impl Probe {
    /// Opens a single-file / unified-plan `Probe` driver with a dedicated `S3FifoCache`
    /// (`32 MiB` Small+Main data cache + `8 MiB` pinned metadata/dictionary tier).
    #[must_use]
    pub fn open(plan: Arc<Plan>, proj_cols: ColMask, scheduler: Arc<IoScheduler>) -> Self {
        let cache = Arc::new(S3FifoCache::new(
            DEFAULT_DATA_CACHE_BYTES,
            DEFAULT_PINNED_CACHE_BYTES,
        ));
        Self::open_files_with_cache(vec![plan], proj_cols, None, scheduler, cache)
    }

    /// Opens a multi-file `Probe` driver sharing an explicit [`S3FifoCache`] across files & waves.
    #[must_use]
    pub fn open_files_with_cache(
        file_plans: Vec<Arc<Plan>>,
        proj_cols: ColMask,
        key_schema: Option<KeySchema>,
        scheduler: Arc<IoScheduler>,
        cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>,
    ) -> Self {
        Self::open_files_in_scope(file_plans, proj_cols, key_schema, scheduler.scope(), cache)
    }

    /// Opens a probe in a dedicated host scope. Prerequisite operations inherit its
    /// object binding and have independent cancellation lifetimes. Only share the
    /// cache with probes using the same object IDs.
    #[must_use]
    pub fn open_files_in_scope(
        file_plans: Vec<Arc<Plan>>,
        proj_cols: ColMask,
        key_schema: Option<KeySchema>,
        io_scope: IoScope,
        cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>,
    ) -> Self {
        let mut files = Vec::with_capacity(file_plans.len());
        let mut global_cursor = 0_u64;
        let mut exec = WaveExecState::Idle;
        for plan in file_plans {
            let Some(row_count) = plan.row_domain().exact_count() else {
                exec = WaveExecState::OpenFailed(vortex_err!(
                    "point probes require exact physical row counts"
                ));
                break;
            };
            let Some(end) = global_cursor.checked_add(row_count) else {
                exec = WaveExecState::OpenFailed(vortex_err!("probe file offsets overflow u64"));
                break;
            };
            files.push(FileEntry::new(plan, global_cursor, row_count));
            global_cursor = end;
        }

        let io_session = io_scope.session();
        Self {
            files,
            total_rows: global_cursor,
            proj_cols,
            key_schema,
            key_types: None,
            queued_waves: VecDeque::new(),
            finished_input: false,
            state: PointProbeState::NeedWave,
            exec,
            prereq_wake: Arc::default(),
            io_scope,
            io_session,
            cache,
            canonical_slots: CanonicalSlots::new(),
            exec_ctx: ExecutionCtx::new(WORKER_SESSION.clone()),
            stats: PointProbeStats::default(),
        }
    }

    /// Convenience constructor for in-memory / unit-test plans with default `IoScheduler`.
    #[must_use]
    pub fn new(plan: Arc<Plan>) -> Self {
        Self::open(
            plan,
            ColMask::all(),
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        )
    }

    /// Sets the schema for subsequent key lookups. Changing it while
    /// key evidence or key columns are outstanding invalidates the probe.
    #[must_use]
    pub fn with_key_schema(mut self, key_schema: KeySchema) -> Self {
        match self.exec {
            WaveExecState::Idle
            | WaveExecState::FetchingPayload { .. }
            | WaveExecState::ResolvingDeletes {
                pending_wave: ProbeWave::RowIds(_),
                ..
            } => {
                self.key_types = None;
                self.key_schema = Some(key_schema);
            }
            WaveExecState::OpenFailed(_) => {}
            _ => {
                self.exec = WaveExecState::OpenFailed(vortex_err!(
                    "cannot change point key schema while a wave is blocked"
                ));
                self.io_scope.clear();
            }
        }
        self
    }

    /// Overrides the [`VortexSession`] used to construct `ExecutionCtx` for SIMD array kernels.
    #[must_use]
    pub fn with_session(mut self, session: VortexSession) -> Self {
        self.exec_ctx = ExecutionCtx::new(session);
        self
    }

    /// Overrides the [`S3FifoCache`] instance used by this `Probe` driver.
    #[must_use]
    pub fn with_cache(mut self, cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>) -> Self {
        self.cache = cache;
        self
    }

    /// Enqueues an unsorted [`ProbeWave`] for micro-batched execution.
    pub fn push_wave(&mut self, wave: ProbeWave) -> VortexResult<()> {
        if self.finished_input {
            vortex_bail!("cannot push_wave after Probe::finish() was called");
        }
        self.queued_waves.push_back(wave);
        if self.state == PointProbeState::NeedWave {
            self.state = PointProbeState::ExecutingWave;
        }
        Ok(())
    }

    /// Marks the request stream complete; `Probe::step` transitions to `Done` after draining queued waves.
    pub fn finish(&mut self) {
        self.finished_input = true;
        if self.queued_waves.is_empty() && matches!(self.exec, WaveExecState::Idle) {
            self.state = PointProbeState::Done;
        }
    }

    /// Current explicit state-machine state.
    #[must_use]
    pub const fn state(&self) -> PointProbeState {
        self.state
    }

    /// Snapshot of cumulative point-lookup & cache telemetry.
    #[must_use]
    pub fn stats(&self) -> PointProbeStats {
        let mut st = self.stats;
        let cs = self.cache.stats();
        st.cache_hits = cs.hits;
        st.cache_misses = cs.misses;
        st
    }

    /// Borrowed handle to the underlying [`S3FifoCache`].
    #[must_use]
    pub fn cache(&self) -> &Arc<S3FifoCache<ReadTarget, BufferHandle>> {
        &self.cache
    }

    /// Borrowed handle to the shared [`IoScheduler`].
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        self.io_scope.scheduler()
    }

    /// Advances the sans-IO `Probe` state machine by one non-blocking step (`0` syscalls).
    pub fn step(&mut self) -> VortexResult<PointProbeProgress> {
        self.advance().inspect_err(|_| self.io_scope.clear())
    }

    fn advance(&mut self) -> VortexResult<PointProbeProgress> {
        loop {
            match mem::replace(&mut self.exec, WaveExecState::Idle) {
                WaveExecState::OpenFailed(err) => {
                    self.exec = WaveExecState::OpenFailed(err.clone());
                    return Err(err);
                }
                WaveExecState::Idle => {
                    let Some(wave) = self.queued_waves.pop_front() else {
                        if self.finished_input {
                            self.state = PointProbeState::Done;
                            return Ok(PointProbeProgress::Done);
                        }
                        self.state = PointProbeState::NeedWave;
                        return Ok(PointProbeProgress::NeedWave);
                    };
                    self.state = PointProbeState::ExecutingWave;
                    if wave.is_empty() {
                        let empty_arr = self.build_empty_output()?;
                        self.stats.waves_completed += 1;
                        return Ok(PointProbeProgress::Batch(ProbeBatch {
                            batch: empty_arr,
                            request_indices: Vec::new(),
                            found: Mask::new_false(0),
                            wave_len: 0,
                        }));
                    }
                    if let ProbeWave::Keys(keys) = &wave {
                        let Some(schema) = &self.key_schema else {
                            vortex_bail!("missing KeySchema for point keys");
                        };
                        let types = match &self.key_types {
                            Some(types) => types,
                            None => self.key_types.insert(schema.check(&self.files)?),
                        };
                        for key in keys {
                            if key.fields().len() != types.len() {
                                vortex_bail!("point key arity differs from key schema");
                            }
                            for (expected, field) in types.iter().zip(key.fields()) {
                                if !field.is_null() {
                                    expected.check(field.dtype())?;
                                }
                            }
                        }
                    }
                    if let Err(err) = self.resolve_wave_chunks(&wave) {
                        self.exec = WaveExecState::OpenFailed(err.clone());
                        return Err(err);
                    }
                    if let Some(next_state) = self.prepare_wave_prereqs(wave)? {
                        self.exec = next_state;
                        continue;
                    }
                }

                WaveExecState::ResolvingDeletes {
                    pending_wave,
                    file_idx,
                    chunk_idx,
                    del_idx,
                    surviving,
                    mut task,
                } => {
                    let waiter = self.prereq_wake.waiter();
                    let waker = Waker::from(self.prereq_wake.clone());
                    match task.poll(&mut Context::from_waker(&waker)) {
                        Poll::Ready(Ok(del_rows_in_src)) => {
                            let chunk_rows = self.files[file_idx].chunks[chunk_idx]
                                .local_range
                                .end
                                .saturating_sub(
                                    self.files[file_idx].chunks[chunk_idx].local_range.start,
                                );
                            let cur_delta =
                                self.files[file_idx].chunks[chunk_idx].deletes[del_idx].1;
                            let window_in_src =
                                RowSet::from_range(cur_delta..cur_delta.saturating_add(chunk_rows));
                            let local_del = shift_row_set_left(
                                &del_rows_in_src.intersect(&window_in_src),
                                cur_delta,
                            );
                            let next_surv = surviving.difference(&local_del);
                            if let Some(cont_state) = self.advance_delete_chain(
                                &pending_wave,
                                file_idx,
                                chunk_idx,
                                del_idx + 1,
                                next_surv,
                            ) {
                                self.exec = cont_state;
                                continue;
                            }
                            if let Some(next_state) = self.prepare_wave_prereqs(pending_wave)? {
                                self.exec = next_state;
                                continue;
                            }
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            self.exec = WaveExecState::ResolvingDeletes {
                                pending_wave,
                                file_idx,
                                chunk_idx,
                                del_idx,
                                surviving,
                                task,
                            };
                            return Ok(PointProbeProgress::Blocked(waiter));
                        }
                    }
                }

                WaveExecState::ResolvingZoneBounds {
                    pending_wave,
                    file_idx,
                    chunk_idx,
                    zone_src_idx,
                    col_pos,
                    is_max,
                    nzones,
                    mut acc_mins,
                    mut task,
                } => {
                    let waiter = self.prereq_wake.waiter();
                    let waker = Waker::from(self.prereq_wake.clone());
                    match task.poll(&mut Context::from_waker(&waker)) {
                        Poll::Ready(Ok(summaries)) => {
                            // A short column might omit any zone. Using its prefix
                            // could assign a later bound to the wrong physical rows.
                            let vals = if summaries.len() == nzones {
                                summaries
                                    .into_iter()
                                    .map(|s| s.filter(|v| !v.is_null()))
                                    .collect()
                            } else {
                                vec![None; nzones]
                            };
                            let col_id = self
                                .key_schema
                                .as_ref()
                                .and_then(|ks| ks.key_cols.get(col_pos))
                                .copied()
                                .unwrap_or(FieldId(0));

                            if !is_max {
                                acc_mins = vals;
                                let z_src = Arc::clone(
                                    &self.files[file_idx].chunks[chunk_idx].zones[zone_src_idx].0,
                                );
                                let chunk_dt = self.files[file_idx].chunks[chunk_idx].plan.dtype();
                                let Ok(req) = AggRequest::top_field(
                                    chunk_dt,
                                    col_id,
                                    Max.bind(NumericalAggregateOpts::default()),
                                ) else {
                                    self.files[file_idx].chunks[chunk_idx]
                                        .cached_col_bounds
                                        .insert(col_id, vec![(None, None); nzones]);
                                    self.exec = self
                                        .prepare_wave_prereqs(pending_wave)?
                                        .unwrap_or(WaveExecState::Idle);
                                    continue;
                                };
                                let mask = ZoneSelection::all(nzones);
                                let next_task = NodeTask::new_in_scope(
                                    z_src,
                                    (req, mask),
                                    Arc::new(self.io_scope.child()),
                                    |z, (rq, mk), io_cx| z.eval_aggregate(rq, mk, io_cx),
                                );
                                self.exec = WaveExecState::ResolvingZoneBounds {
                                    pending_wave,
                                    file_idx,
                                    chunk_idx,
                                    zone_src_idx,
                                    col_pos,
                                    is_max: true,
                                    nzones,
                                    acc_mins,
                                    task: next_task,
                                };
                                continue;
                            }

                            let pairs: Vec<(Option<Scalar>, Option<Scalar>)> =
                                acc_mins.into_iter().zip(vals).collect();
                            self.files[file_idx].chunks[chunk_idx]
                                .cached_col_bounds
                                .insert(col_id, pairs);

                            if let Some(next_state) = self.prepare_wave_prereqs(pending_wave)? {
                                self.exec = next_state;
                                continue;
                            }
                        }
                        Poll::Ready(Err(e)) => return Err(e),
                        Poll::Pending => {
                            self.exec = WaveExecState::ResolvingZoneBounds {
                                pending_wave,
                                file_idx,
                                chunk_idx,
                                zone_src_idx,
                                col_pos,
                                is_max,
                                nzones,
                                acc_mins,
                                task,
                            };
                            return Ok(PointProbeProgress::Blocked(waiter));
                        }
                    }
                }

                WaveExecState::FetchingKeyColumns {
                    wave_len,
                    tasks,
                    mut wave,
                } => {
                    if let Some(waiter) = self.poll_wave(&mut wave)? {
                        self.exec = WaveExecState::FetchingKeyColumns {
                            wave_len,
                            tasks,
                            wave,
                        };
                        return Ok(PointProbeProgress::Blocked(waiter));
                    }
                    let matches = self.evaluate_key_tasks(&tasks, &mut wave)?;
                    self.exec = self.payload(wave_len, matches, wave.into_buffers())?;
                }
                WaveExecState::FetchingPayload {
                    wave_len,
                    chunks,
                    mut wave,
                } => {
                    if let Some(waiter) = self.poll_wave(&mut wave)? {
                        self.exec = WaveExecState::FetchingPayload {
                            wave_len,
                            chunks,
                            wave,
                        };
                        return Ok(PointProbeProgress::Blocked(waiter));
                    }
                    let out = self.decode_and_scatter(wave_len, &chunks, &mut wave)?;
                    return Ok(PointProbeProgress::Batch(out));
                }
            }
        }
    }

    fn poll_wave(&mut self, wave: &mut Projections) -> VortexResult<Option<Waiter>> {
        let mut submitted = 0;
        let result = wave.poll(
            Cache::Random(&self.cache),
            &self.io_scope,
            &mut self.io_session,
            &mut submitted,
            &self.canonical_slots,
            &mut self.exec_ctx,
        );
        self.stats.io_targets_fetched += submitted as u64;
        result
    }

    fn payload(
        &self,
        wave_len: usize,
        matches: Vec<MatchedKeyChunk>,
        carried: ReadBuffers,
    ) -> VortexResult<WaveExecState> {
        let mut wave = Projections::default();
        let mut chunks = Vec::with_capacity(matches.len());
        for m in matches {
            let plan = &self.files[m.file_idx].chunks[m.chunk_idx].plan;
            let rows = m.unique_local_rows;
            let projection = wave.bind(plan, &rows, &self.proj_cols, &self.io_scope)?;
            chunks.push(Payload {
                projection,
                rows,
                mappings: m.req_mappings,
            });
        }
        wave.reuse(carried);
        Ok(WaveExecState::FetchingPayload {
            wave_len,
            chunks,
            wave,
        })
    }

    pub(super) fn start_row_id_wave(&mut self, wave: ProbeWave) -> VortexResult<WaveExecState> {
        let ProbeWave::RowIds(addrs) = wave else {
            vortex_bail!("expected ProbeWave::RowIds");
        };
        let wave_len = addrs.len();

        let mut grouped: Vec<(usize, usize, u64, u32)> = Vec::with_capacity(wave_len);
        for (req_i, &addr) in addrs.iter().enumerate() {
            if let Some((fi, ci, local_row)) = self.resolve_row_address(addr) {
                grouped.push((fi, ci, local_row, u32::try_from(req_i).unwrap_or(u32::MAX)));
            }
        }
        grouped.sort_unstable_by_key(|&(fi, ci, r, req_i)| (fi, ci, r, req_i));

        let mut tasks: Vec<MatchedKeyChunk> = Vec::new();

        let mut idx = 0;
        while idx < grouped.len() {
            let (fi, ci, _, _) = grouped[idx];
            let mut end = idx + 1;
            while end < grouped.len() && grouped[end].0 == fi && grouped[end].1 == ci {
                end += 1;
            }
            let slice = &grouped[idx..end];
            let mut unique_rows = Vec::with_capacity(slice.len());
            let mut mappings = Vec::with_capacity(slice.len());
            for &(_, _, local_r, req_i) in slice {
                if unique_rows.last().copied() != Some(local_r) {
                    unique_rows.push(local_r);
                }
                mappings.push((local_r, req_i));
            }
            let row_set = RowSet::from_sorted_unique_indices(unique_rows);
            self.stats.zones_touched += 1;
            tasks.push(MatchedKeyChunk {
                file_idx: fi,
                chunk_idx: ci,
                unique_local_rows: row_set,
                req_mappings: mappings,
            });
            idx = end;
        }

        self.payload(wave_len, tasks, ReadBuffers::empty())
    }

    pub(super) fn start_key_wave(&mut self, wave: ProbeWave) -> VortexResult<WaveExecState> {
        let ProbeWave::Keys(keys) = wave else {
            vortex_bail!("expected ProbeWave::Keys");
        };
        let wave_len = keys.len();
        let Some(ks) = self.key_schema.clone() else {
            vortex_bail!("missing KeySchema");
        };
        let key_col_mask = ColMask::from_indices(ks.key_cols.clone());

        let mut tasks: Vec<KeyChunkTask> = Vec::new();
        let mut wave = Projections::default();

        for fi in 0..self.files.len() {
            for ci in self.files[fi].physical_order() {
                let chunk = &self.files[fi].chunks[ci];
                let chunk_rows = chunk
                    .local_range
                    .end
                    .saturating_sub(chunk.local_range.start);
                if chunk_rows == 0 {
                    continue;
                }

                let (cands, cand_rows, pruned_z, touched_z) =
                    prune_chunk_zones_for_keys(chunk, chunk_rows, &ks.key_cols, &keys);
                self.stats.zones_pruned += pruned_z;
                self.stats.zones_touched += touched_z;

                if cands.is_empty() || cand_rows.is_empty() {
                    continue;
                }

                let live_cand_rows = match &chunk.resolved_deleted {
                    Some(del) => cand_rows.difference(del),
                    None => cand_rows,
                };
                if live_cand_rows.is_empty() {
                    continue;
                }

                let projection =
                    wave.bind(&chunk.plan, &live_cand_rows, &key_col_mask, &self.io_scope)?;
                tasks.push(KeyChunkTask {
                    projection,
                    file_idx: fi,
                    chunk_idx: ci,
                    candidates: cands,
                    candidate_rows: live_cand_rows,
                });
            }
        }

        Ok(WaveExecState::FetchingKeyColumns {
            wave_len,
            tasks,
            wave,
        })
    }

    fn decode_and_scatter(
        &mut self,
        wave_len: usize,
        chunk_specs: &[Payload],
        wave: &mut Projections,
    ) -> VortexResult<ProbeBatch> {
        let mut chunk_arrays: Vec<ArrayRef> = Vec::with_capacity(chunk_specs.len());
        let mut scatter_pairs: Vec<(u32, u64)> = Vec::with_capacity(wave_len);
        let mut found_flags = vec![false; wave_len];
        let mut concat_offset = 0_u64;

        for spec in chunk_specs {
            if spec.rows.is_empty() {
                continue;
            }
            let decoded =
                wave.decode(spec.projection, &self.canonical_slots, &mut self.exec_ctx)?;
            let decoded_len = u64::try_from(decoded.len()).unwrap_or(0);

            let mappings_sorted = spec.mappings.windows(2).all(|w| w[0].0 <= w[1].0);
            if mappings_sorted {
                let mut cur_local: Option<u64> = None;
                let mut cur_pos: u64 = 0;
                for &(local_r, req_idx) in &spec.mappings {
                    match cur_local {
                        None => {
                            cur_local = Some(local_r);
                            cur_pos = 0;
                        }
                        Some(prev) if prev != local_r => {
                            cur_local = Some(local_r);
                            cur_pos += 1;
                        }
                        Some(_) => {}
                    }
                    let global_pos = concat_offset + cur_pos;
                    scatter_pairs.push((req_idx, global_pos));
                    if let Some(slot) = found_flags.get_mut(req_idx as usize) {
                        *slot = true;
                    }
                }
            } else {
                let unique_ordinals = expand_row_set_ordinals(&spec.rows);
                for &(local_r, req_idx) in &spec.mappings {
                    if let Ok(pos) = unique_ordinals.binary_search(&local_r) {
                        let global_pos = concat_offset + (pos as u64);
                        scatter_pairs.push((req_idx, global_pos));
                        if let Some(slot) = found_flags.get_mut(req_idx as usize) {
                            *slot = true;
                        }
                    }
                }
            }

            concat_offset = concat_offset.saturating_add(decoded_len);
            chunk_arrays.push(decoded);
        }

        let found_count = found_flags.iter().filter(|&&b| b).count() as u64;
        self.stats.waves_completed += 1;
        self.stats.requests_probed += wave_len as u64;
        self.stats.requests_found += found_count;
        self.stats.requests_missing += (wave_len as u64).saturating_sub(found_count);

        let mut found_bits = BitBufferMut::with_capacity(wave_len);
        for b in found_flags {
            found_bits.append(b);
        }
        let found_mask = Mask::from_buffer(found_bits.freeze());

        if scatter_pairs.is_empty() || chunk_arrays.is_empty() {
            let empty_arr = self.build_empty_output()?;
            return Ok(ProbeBatch {
                batch: empty_arr,
                request_indices: Vec::new(),
                found: found_mask,
                wave_len,
            });
        }

        scatter_pairs.sort_unstable();

        let concatenated = if chunk_arrays.len() == 1 {
            chunk_arrays.remove(0)
        } else {
            let dt = chunk_arrays[0].dtype().clone();
            ChunkedArray::try_new(chunk_arrays, dt)?.into_array()
        };

        let request_indices: Vec<u32> = scatter_pairs.iter().map(|&(r, _)| r).collect();
        let take_indices: Vec<u64> = scatter_pairs.iter().map(|&(_, g)| g).collect();

        let is_identity = take_indices.len() == concatenated.len()
            && take_indices
                .iter()
                .enumerate()
                .all(|(i, &v)| v == (i as u64));

        let final_batch = if is_identity {
            concatenated
                .execute::<Canonical>(&mut self.exec_ctx)?
                .into_array()
        } else {
            let idx_arr = PrimitiveArray::from_iter(take_indices).into_array();
            concatenated
                .take(idx_arr)?
                .execute::<Canonical>(&mut self.exec_ctx)?
                .into_array()
        };

        self.stats.rows_emitted += final_batch.len() as u64;
        Ok(ProbeBatch {
            batch: final_batch,
            request_indices,
            found: found_mask,
            wave_len,
        })
    }
}
