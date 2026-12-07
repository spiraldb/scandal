//! Driver 4 (`Probe`): Sans-IO random / streaming point-lookup driver over `Plan` (`_row_id` &
//! composite/scalar keys), backed by [`S3FifoCache`] and tight `CoalesceConfig::point_probe()` I/O.
//!
//! Architecture:
//! 1. **Micro-batching & Spatial Grouping**: Accepts unsorted [`ProbeWave`]s (`RowIds` or `Keys`),
//!    groups requests by `(file_idx, chunk_idx)` to turn scattered random lookups into coalesced
//!    per-chunk reads with **zero sequential `IoIntent::Prefetch` read-ahead**.
//! 2. **Pinned-Index + S3-FIFO Segment Caching**: Resolves `Plan::Dict::values` and zone-stats into
//!    `CacheTier::Pinned`, while key/payload data segments enter the scan-resistant `CacheTier::Data`
//!    queue (`S3FifoCache<ReadTarget, BufferHandle>`).

#![allow(clippy::type_complexity)]
//! 3. **Two-Stage Key -> Payload Late Materialization**:
//!    - For `ProbeWave::RowIds`: skips Stage-1 key reads completely (`0` key I/O!), filters out
//!      deleted/out-of-bounds ordinals, fetches strictly surviving payload pages, and scatters
//!      decoded rows back into exact caller `request_idx` order.
//!    - For `ProbeWave::Keys`: prunes candidate chunks via `EvidenceSource` `[min, max]` bounds,
//!      fetches only key-column segments (`LeafNode::probe_sorted` fast path on sorted primary-key
//!      leaves + vectorized residual equality verification on secondary composite columns), then
//!      fetches payload columns strictly for matched rows and scatters back in caller `request_idx` order!

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use rustc_hash::FxHashMap;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::NumericalAggregateOpts;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, DictArray, PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use crate::budget::{CacheTier, PinnedKind, S3FifoCache};
use crate::io::{
    IoLimits, IoScheduler, IoScope, IoSession, Priority, ReadBatch, ReadBatchBuilder,
    ReadBatchStep, ReadTarget,
};
use crate::kernel::SortOrder;
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{
    AggRequest, ColMask, DeleteSource, EvalCx, EvidenceSource, FieldId, IoCx, IoRequest, KeySlice,
    Plan, ReadBuffers, RowSet, ZoneMask,
};
use crate::split::PinnedNodeFuture;

use super::batch::{
    CompositeKey, PointProbeProgress, PointProbeState, PointProbeStats, ProbeBatch, ProbeWave,
    RowAddress,
};

const DEFAULT_DATA_CACHE_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_PINNED_CACHE_BYTES: usize = 8 * 1024 * 1024;

#[derive(Clone, Debug)]
struct CachedProjStruct {
    field_names: FieldNames,
    field_plans: Vec<Arc<Plan>>,
    validity_plan: Option<Arc<Plan>>,
    is_nullable: bool,
}

#[derive(Clone, Debug)]
struct ChunkDesc {
    local_range: Range<u64>,
    plan: Arc<Plan>,
    /// `(EvidenceSource, delta = chunk.local_range.start - evidence_src_base_offset)`
    zones: Vec<(Arc<dyn EvidenceSource>, u64)>,
    /// `(DeleteSource, delta = chunk.local_range.start - delete_src_base_offset)`
    deletes: Vec<(Arc<dyn DeleteSource>, u64)>,
    /// Cached per-zone `(min, max)` bounds lazily extracted on first `Keys` wave (`0` recomputation!).
    cached_col_bounds: FxHashMap<FieldId, Vec<(Option<Scalar>, Option<Scalar>)>>,
    /// Cached in-memory delete set in chunk-local `0..chunk_rows` coordinates once resolved.
    resolved_deleted: Option<RowSet>,
    /// Memoized projected `FieldTable` children + `FieldNames` resolved on first touch of this chunk
    /// (`0` `RwLock` / `Arc` / `FieldNames` allocations on subsequent cached waves!).
    cached_proj_struct: Option<CachedProjStruct>,
    /// Memoized chunk-invariant `(ReadTarget, CacheTier)` list when every leaf in the projected chunk
    /// has chunk-level `reads()` (no sub-range page index), bypassing `Plan` traversal on warm waves!
    cached_chunk_reads: Option<Vec<(ReadTarget, CacheTier)>>,
}

#[derive(Clone, Debug)]
struct FileEntry {
    global_row_start: u64,
    row_count: u64,
    dtype: Option<DType>,
    chunks: Vec<ChunkDesc>,
}

/// Specification of logical key columns for `ProbeWave::Keys`.
#[derive(Clone, Debug)]
pub struct KeySchema {
    /// Ordered key `FieldId`s matching `CompositeKey::fields()`.
    pub key_cols: Vec<FieldId>,
    /// Optional `SortOrder` when `key_cols[0]` is physically sorted within chunks (enables
    /// `LeafNode::probe_sorted` compressed binary search!).
    pub primary_sort: Option<SortOrder>,
}

impl KeySchema {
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
struct RowIdChunkTask {
    file_idx: usize,
    chunk_idx: usize,
    /// Sorted unique chunk-local row ordinals to decode.
    unique_local_rows: RowSet,
    /// `(local_row_ordinal, orig_request_idx)` pairs sorted by `local_row_ordinal` for $O(1)$
    /// linear-cursor scattering back to caller order.
    req_mappings: Vec<(u64, u32)>,
}

#[derive(Debug)]
struct KeyChunkTask {
    file_idx: usize,
    chunk_idx: usize,
    /// Candidate `(orig_request_idx, CompositeKey)` requests that survived zone pruning on this chunk,
    /// paired with the surviving sub-range `candidate_rows` inside `0..chunk_rows`.
    candidates: Vec<(u32, CompositeKey)>,
    candidate_rows: RowSet,
}

#[derive(Debug)]
struct MatchedKeyChunk {
    file_idx: usize,
    chunk_idx: usize,
    unique_local_rows: Vec<u64>,
    /// `(local_row_ordinal, orig_request_idx)` pairs (may map 1 local row -> multiple duplicate request_idxs,
    /// or 1 request_idx -> multiple matching rows!).
    req_mappings: Vec<(u64, u32)>,
}

#[derive(Debug)]
enum WaveExecState {
    Idle,
    /// Lazily resolving `DeleteSource::fetch_deleted` on touched chunks before reading payload/keys.
    ResolvingDeletes {
        pending_wave: ProbeWave,
        file_idx: usize,
        chunk_idx: usize,
        del_idx: usize,
        surviving: RowSet,
        task: PinnedNodeFuture<dyn DeleteSource, RowSet, VortexResult<RowSet>>,
    },
    /// Lazily populating `EvidenceSource` `(min, max)` bounds for `key_cols` via sans-IO `PinnedNodeFuture`.
    ResolvingZoneBounds {
        pending_wave: ProbeWave,
        file_idx: usize,
        chunk_idx: usize,
        zone_src_idx: usize,
        col_pos: usize,
        is_max: bool,
        nzones: usize,
        acc_mins: Vec<Option<Scalar>>,
        task: PinnedNodeFuture<
            dyn EvidenceSource,
            (AggRequest, ZoneMask),
            VortexResult<Vec<Option<Scalar>>>,
        >,
    },
    FetchingRowIdPayloads {
        wave_len: usize,
        tasks: Vec<RowIdChunkTask>,
        batch: Option<ReadBatch>,
        targets: Vec<(ReadTarget, CacheTier)>,
        cached_entries: Vec<(ReadTarget, BufferHandle)>,
    },
    FetchingKeyColumns {
        wave_len: usize,
        tasks: Vec<KeyChunkTask>,
        batch: Option<ReadBatch>,
        targets: Vec<(ReadTarget, CacheTier)>,
        cached_entries: Vec<(ReadTarget, BufferHandle)>,
    },
    FetchingKeyPayloads {
        wave_len: usize,
        matches: Vec<MatchedKeyChunk>,
        batch: Option<ReadBatch>,
        targets: Vec<(ReadTarget, CacheTier)>,
        cached_entries: Vec<(ReadTarget, BufferHandle)>,
    },
}

/// Driver 4: Sans-IO random / streaming point-lookup driver (`_row_id` & composite/scalar keys).
#[derive(Debug)]
pub struct Probe {
    files: Vec<FileEntry>,
    total_rows: u64,
    proj_cols: ColMask,
    key_schema: Option<KeySchema>,
    queued_waves: VecDeque<ProbeWave>,
    finished_input: bool,
    state: PointProbeState,
    exec: WaveExecState,
    scheduler: Arc<IoScheduler>,
    io_scope: IoScope,
    io_session: IoSession,
    cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>,
    canonical_slots: CanonicalSlots,
    col_cache: ColumnCache,
    exec_ctx: ExecutionCtx,
    stats: PointProbeStats,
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
        let mut files = Vec::with_capacity(file_plans.len());
        let mut global_cursor = 0_u64;
        for fp in file_plans {
            let row_count = fp.row_count();
            let dtype = extract_plan_dtype(&fp).cloned();
            let mut chunks = Vec::new();
            flatten_plan_chunks(&fp, 0, &mut Vec::new(), &mut Vec::new(), &mut chunks);
            files.push(FileEntry {
                global_row_start: global_cursor,
                row_count,
                dtype,
                chunks,
            });
            global_cursor = global_cursor.saturating_add(row_count);
        }

        let io_scope = scheduler.scope();
        let io_session = scheduler.session(&io_scope);
        Self {
            files,
            total_rows: global_cursor,
            proj_cols,
            key_schema,
            queued_waves: VecDeque::new(),
            finished_input: false,
            state: PointProbeState::NeedWave,
            exec: WaveExecState::Idle,
            scheduler,
            io_scope,
            io_session,
            cache,
            canonical_slots: CanonicalSlots::new(),
            col_cache: ColumnCache::new(),
            exec_ctx: ExecutionCtx::new(crate::scan::worker::WORKER_SESSION.clone()),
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

    /// Attaches or updates the [`KeySchema`] used for `ProbeWave::Keys` waves.
    #[must_use]
    pub fn with_key_schema(mut self, key_schema: KeySchema) -> Self {
        self.key_schema = Some(key_schema);
        self
    }

    /// Overrides the [`vortex_session::VortexSession`] used to construct `ExecutionCtx` for SIMD
    /// array kernels (e.g. FastLanes, ALP, FSST) during `take` and canonicalization.
    #[must_use]
    pub fn with_session(mut self, session: vortex_session::VortexSession) -> Self {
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
        &self.scheduler
    }

    /// Advances the sans-IO `Probe` state machine by one non-blocking step (`0` syscalls).
    pub fn step(&mut self) -> VortexResult<PointProbeProgress> {
        loop {
            match std::mem::replace(&mut self.exec, WaveExecState::Idle) {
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
                    // Snapshot `driver_waiter()` BEFORE polling `task` for Dekker wakeup soundness!
                    let waiter = self.scheduler.driver_waiter();
                    let waker = Waker::noop();
                    let mut cx = Context::from_waker(waker);
                    match task.poll(&mut cx) {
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
                    // Snapshot `driver_waiter()` BEFORE polling `task` for Dekker wakeup soundness!
                    let waiter = self.scheduler.driver_waiter();
                    let waker = Waker::noop();
                    let mut cx = Context::from_waker(waker);
                    match task.poll(&mut cx) {
                        Poll::Ready(Ok(summaries)) => {
                            let vals: Vec<Option<Scalar>> = (0..nzones)
                                .map(|z| {
                                    summaries
                                        .get(z)
                                        .and_then(Option::as_ref)
                                        .filter(|s| !s.is_null())
                                        .cloned()
                                })
                                .collect();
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
                                let mask = ZoneMask {
                                    live: vec![true; nzones],
                                };
                                let next_task = PinnedNodeFuture::new(
                                    z_src,
                                    (req, mask),
                                    &self.scheduler,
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

                WaveExecState::FetchingRowIdPayloads {
                    wave_len,
                    tasks,
                    batch,
                    targets,
                    cached_entries,
                } => {
                    let bufs = match self.poll_or_merge_io(batch, &targets, cached_entries)? {
                        Ok(b) => b,
                        Err((pending_batch, carried, waiter)) => {
                            self.exec = WaveExecState::FetchingRowIdPayloads {
                                wave_len,
                                tasks,
                                batch: Some(pending_batch),
                                targets,
                                cached_entries: carried,
                            };
                            return Ok(PointProbeProgress::Blocked(waiter));
                        }
                    };
                    let out = self.finish_row_id_wave(wave_len, &tasks, &bufs)?;
                    return Ok(PointProbeProgress::Batch(out));
                }

                WaveExecState::FetchingKeyColumns {
                    wave_len,
                    tasks,
                    batch,
                    targets,
                    cached_entries,
                } => {
                    let key_bufs = match self.poll_or_merge_io(batch, &targets, cached_entries)? {
                        Ok(b) => b,
                        Err((pending_batch, carried, waiter)) => {
                            self.exec = WaveExecState::FetchingKeyColumns {
                                wave_len,
                                tasks,
                                batch: Some(pending_batch),
                                targets,
                                cached_entries: carried,
                            };
                            return Ok(PointProbeProgress::Blocked(waiter));
                        }
                    };
                    let matches = self.evaluate_key_tasks(&tasks, &key_bufs)?;
                    if matches.is_empty() {
                        let empty_arr = self.build_empty_output()?;
                        self.stats.waves_completed += 1;
                        self.stats.requests_probed += wave_len as u64;
                        self.stats.requests_missing += wave_len as u64;
                        return Ok(PointProbeProgress::Batch(ProbeBatch {
                            batch: empty_arr,
                            request_indices: Vec::new(),
                            found: Mask::new_false(wave_len),
                            wave_len,
                        }));
                    }

                    // Stage 2: Fetch payload projection columns STRICTLY for matched rows!
                    let mut reqs: Vec<(IoRequest, CacheTier)> = Vec::new();
                    for m in &matches {
                        let rows = RowSet::from_sorted_unique_indices(m.unique_local_rows.clone());
                        self.collect_chunk_projected_reads(
                            m.file_idx,
                            m.chunk_idx,
                            &rows,
                            &mut reqs,
                        )?;
                    }
                    let (batch_opt, target_tiers, cached) = self.submit_cached_reads(reqs);
                    self.exec = WaveExecState::FetchingKeyPayloads {
                        wave_len,
                        matches,
                        batch: batch_opt,
                        targets: target_tiers,
                        cached_entries: cached,
                    };
                    if let WaveExecState::FetchingKeyPayloads { batch: Some(_), .. } = &self.exec {
                        return Ok(PointProbeProgress::Yield);
                    }
                    continue;
                }

                WaveExecState::FetchingKeyPayloads {
                    wave_len,
                    matches,
                    batch,
                    targets,
                    cached_entries,
                } => {
                    let bufs = match self.poll_or_merge_io(batch, &targets, cached_entries)? {
                        Ok(b) => b,
                        Err((pending_batch, carried, waiter)) => {
                            self.exec = WaveExecState::FetchingKeyPayloads {
                                wave_len,
                                matches,
                                batch: Some(pending_batch),
                                targets,
                                cached_entries: carried,
                            };
                            return Ok(PointProbeProgress::Blocked(waiter));
                        }
                    };
                    let out = self.finish_key_wave(wave_len, &matches, &bufs)?;
                    return Ok(PointProbeProgress::Batch(out));
                }
            }
        }
    }

    fn prepare_wave_prereqs(&mut self, wave: ProbeWave) -> VortexResult<Option<WaveExecState>> {
        match &wave {
            ProbeWave::RowIds(addrs) => {
                // Find which `(file_idx, chunk_idx)` chunks are touched and ensure any `DeleteSource`
                // on those chunks is resolved before reading payload pages!
                let mut touched: Vec<(usize, usize)> = Vec::with_capacity(addrs.len());
                for &addr in addrs {
                    if let Some((fi, ci, _)) = self.resolve_row_address(addr) {
                        touched.push((fi, ci));
                    }
                }
                touched.sort_unstable();
                touched.dedup();
                for (fi, ci) in touched {
                    if let Some(del_state) = self.maybe_start_delete_fetch(&wave, fi, ci) {
                        return Ok(Some(del_state));
                    }
                }
                Ok(Some(self.start_row_id_wave(wave)?))
            }

            ProbeWave::Keys(_) => {
                let Some(ks) = &self.key_schema else {
                    vortex_bail!(
                        "Probe::with_key_schema(...) must be configured before pushing ProbeWave::Keys"
                    );
                };
                let key_cols = ks.key_cols.clone();
                for fi in 0..self.files.len() {
                    for ci in 0..self.files[fi].chunks.len() {
                        // If no outer `Plan::Indexed` wraps this chunk, synthesize a composite
                        // `EvidenceSource` from per-column `Plan::Indexed` children inside
                        // `Plan::Struct` (e.g. Vortex `ZonedLayout` per-column zone maps).
                        if self.files[fi].chunks[ci].zones.is_empty()
                            && let Some(fields) = unwrap_top_struct(&self.files[fi].chunks[ci].plan)
                        {
                            let col_indices: Vec<usize> =
                                key_cols.iter().map(|c| c.0).collect();
                            let masks = crate::plan::FieldMaskOps::from_field_indices(
                                fields.dtype(),
                                &col_indices,
                            );
                            if let Ok(fetched) = fields.fields(&masks) {
                                let mut col_evs: FxHashMap<
                                    FieldId,
                                    (DType, Arc<dyn EvidenceSource>),
                                > = FxHashMap::default();
                                let mut common_bounds: Option<crate::plan::ZoneBounds> = None;
                                for (idx, child_plan) in fetched {
                                    if let Plan::Indexed { data, evidence } = child_plan.as_ref() {
                                        let b = evidence.zone_bounds();
                                        if !b.is_empty() {
                                            if common_bounds.is_none() {
                                                common_bounds = Some(b);
                                            }
                                            col_evs.insert(
                                                FieldId(idx),
                                                (data.dtype().clone(), Arc::clone(evidence)),
                                            );
                                        }
                                    }
                                }
                                if let Some(bounds) = common_bounds {
                                    let base = self.files[fi].chunks[ci].local_range.start;
                                    let adapter = Arc::new(PerColumnStructZoneSource {
                                        bounds,
                                        cols: col_evs,
                                    });
                                    self.files[fi].chunks[ci].zones.push((adapter, base));
                                }
                            }
                        }
                        // Use the innermost `EvidenceSource` (`zones.last()`) so chunk-specific zones
                        // win while still supporting ancestor `Plan::Indexed(Plan::Concat)` wrappers!
                        if let Some((z_src, _)) = self.files[fi].chunks[ci].zones.last().cloned() {
                            let zone_idx_pos = self.files[fi].chunks[ci].zones.len() - 1;
                            let nzones = z_src.zone_bounds().len();
                            if nzones > 0 {
                                for (col_pos, &col_id) in key_cols.iter().enumerate() {
                                    if !self.files[fi].chunks[ci]
                                        .cached_col_bounds
                                        .contains_key(&col_id)
                                    {
                                        let chunk_dt = self.files[fi].chunks[ci].plan.dtype();
                                        let Ok(req) = AggRequest::top_field(
                                            chunk_dt,
                                            col_id,
                                            Min.bind(NumericalAggregateOpts::default()),
                                        ) else {
                                            self.files[fi].chunks[ci]
                                                .cached_col_bounds
                                                .insert(col_id, vec![(None, None); nzones]);
                                            continue;
                                        };
                                        let mask = ZoneMask {
                                            live: vec![true; nzones],
                                        };
                                        let task = PinnedNodeFuture::new(
                                            z_src,
                                            (req, mask),
                                            &self.scheduler,
                                            |z, (rq, mk), io_cx| z.eval_aggregate(rq, mk, io_cx),
                                        );
                                        return Ok(Some(WaveExecState::ResolvingZoneBounds {
                                            pending_wave: wave,
                                            file_idx: fi,
                                            chunk_idx: ci,
                                            zone_src_idx: zone_idx_pos,
                                            col_pos,
                                            is_max: false,
                                            nzones,
                                            acc_mins: Vec::new(),
                                            task,
                                        }));
                                    }
                                }
                            }
                        }
                        // Ensure any `DeleteSource` on candidate chunks is resolved
                        if let Some(del_state) = self.maybe_start_delete_fetch(&wave, fi, ci) {
                            return Ok(Some(del_state));
                        }
                    }
                }
                Ok(Some(self.start_key_wave(wave)?))
            }
        }
    }

    fn maybe_start_delete_fetch(
        &mut self,
        wave: &ProbeWave,
        fi: usize,
        ci: usize,
    ) -> Option<WaveExecState> {
        let chunk = &self.files[fi].chunks[ci];
        if chunk.deletes.is_empty() || chunk.resolved_deleted.is_some() {
            return None;
        }
        let chunk_rows = chunk
            .local_range
            .end
            .saturating_sub(chunk.local_range.start);
        let surviving = RowSet::from_range(0..chunk_rows);
        self.advance_delete_chain(wave, fi, ci, 0, surviving)
    }

    /// Resolves any synchronous `DeleteSource::initial_mask()` (`deleted` row ordinals in
    /// `[delta .. delta + chunk_rows)`) in 0 I/O, pausing in `WaveExecState::ResolvingDeletes`
    /// only when a `DeleteSource` returns `initial_mask() -> None`.
    fn advance_delete_chain(
        &mut self,
        wave: &ProbeWave,
        fi: usize,
        ci: usize,
        mut del_idx: usize,
        mut surviving: RowSet,
    ) -> Option<WaveExecState> {
        let chunk = &mut self.files[fi].chunks[ci];
        let chunk_rows = chunk
            .local_range
            .end
            .saturating_sub(chunk.local_range.start);
        while del_idx < chunk.deletes.len() && !surviving.is_empty() {
            let (d, delta) = &chunk.deletes[del_idx];
            let delta = *delta;
            if let Some(deleted_in_src) = d.initial_mask() {
                let window_in_src = RowSet::from_range(delta..delta.saturating_add(chunk_rows));
                let local_del =
                    shift_row_set_left(&deleted_in_src.intersect(&window_in_src), delta);
                surviving = surviving.difference(&local_del);
                del_idx += 1;
                continue;
            }
            let next_del = Arc::clone(d);
            let surv_in_src = shift_row_set_right(&surviving, delta);
            let task = PinnedNodeFuture::new(
                next_del,
                surviving_arg_from(surv_in_src),
                &self.scheduler,
                |del_src, surv, io_cx| del_src.fetch_deleted(surv, io_cx),
            );
            return Some(WaveExecState::ResolvingDeletes {
                pending_wave: wave.clone(),
                file_idx: fi,
                chunk_idx: ci,
                del_idx,
                surviving,
                task,
            });
        }
        let full_local = RowSet::from_range(0..chunk_rows);
        chunk.resolved_deleted = Some(full_local.difference(&surviving));
        None
    }

    fn resolve_row_address(&self, addr: RowAddress) -> Option<(usize, usize, u64)> {
        let (fi, file_row) = if addr.is_global() {
            if addr.local_row >= self.total_rows {
                return None;
            }
            let pos = self.files.partition_point(|f| {
                f.global_row_start.saturating_add(f.row_count) <= addr.local_row
            });
            let f = self.files.get(pos)?;
            if addr.local_row < f.global_row_start
                || addr.local_row >= f.global_row_start.saturating_add(f.row_count)
            {
                return None;
            }
            (pos, addr.local_row - f.global_row_start)
        } else {
            let fi = usize::try_from(addr.file_idx).ok()?;
            let f = self.files.get(fi)?;
            if addr.local_row >= f.row_count {
                return None;
            }
            (fi, addr.local_row)
        };

        let chunks = &self.files[fi].chunks;
        let ci = chunks.partition_point(|c| c.local_range.end <= file_row);
        let chunk = chunks.get(ci)?;
        if !chunk.local_range.contains(&file_row) {
            return None;
        }
        let chunk_local = file_row - chunk.local_range.start;
        if let Some(del) = &chunk.resolved_deleted
            && !RowSet::from_indices(vec![chunk_local])
                .intersect(del)
                .is_empty()
        {
            return None;
        }
        Some((fi, ci, chunk_local))
    }

    fn start_row_id_wave(&mut self, wave: ProbeWave) -> VortexResult<WaveExecState> {
        let ProbeWave::RowIds(addrs) = wave else {
            vortex_bail!("expected ProbeWave::RowIds");
        };
        let wave_len = addrs.len();

        // Group unsorted requests by `(file_idx, chunk_idx)` while retaining `orig_request_idx`.
        let mut grouped: Vec<(usize, usize, u64, u32)> = Vec::with_capacity(wave_len);
        for (req_i, &addr) in addrs.iter().enumerate() {
            if let Some((fi, ci, local_row)) = self.resolve_row_address(addr) {
                grouped.push((fi, ci, local_row, u32::try_from(req_i).unwrap_or(u32::MAX)));
            }
        }
        grouped.sort_unstable_by_key(|&(fi, ci, r, req_i)| (fi, ci, r, req_i));

        let mut tasks: Vec<RowIdChunkTask> = Vec::new();
        let mut reqs: Vec<(IoRequest, CacheTier)> = Vec::new();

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
            self.collect_chunk_projected_reads(fi, ci, &row_set, &mut reqs)?;
            tasks.push(RowIdChunkTask {
                file_idx: fi,
                chunk_idx: ci,
                unique_local_rows: row_set,
                req_mappings: mappings,
            });
            idx = end;
        }

        let (batch, targets, cached_entries) = self.submit_cached_reads(reqs);
        Ok(WaveExecState::FetchingRowIdPayloads {
            wave_len,
            tasks,
            batch,
            targets,
            cached_entries,
        })
    }

    fn start_key_wave(&mut self, wave: ProbeWave) -> VortexResult<WaveExecState> {
        let ProbeWave::Keys(keys) = wave else {
            vortex_bail!("expected ProbeWave::Keys");
        };
        let wave_len = keys.len();
        let Some(ks) = self.key_schema.clone() else {
            vortex_bail!("missing KeySchema");
        };
        let key_col_mask = ColMask::from_indices(ks.key_cols.clone());

        let mut tasks: Vec<KeyChunkTask> = Vec::new();
        let mut reqs: Vec<(IoRequest, CacheTier)> = Vec::new();

        for fi in 0..self.files.len() {
            for ci in 0..self.files[fi].chunks.len() {
                let chunk = &self.files[fi].chunks[ci];
                let chunk_rows = chunk
                    .local_range
                    .end
                    .saturating_sub(chunk.local_range.start);
                if chunk_rows == 0 {
                    continue;
                }

                // Prune keys & sub-zones against cached `(min, max)` zone bounds!
                let (cands, cand_rows, pruned_z, touched_z) =
                    prune_chunk_zones_for_keys(chunk, chunk_rows, &ks.key_cols, &keys);
                self.stats.zones_pruned += pruned_z;
                self.stats.zones_touched += touched_z;

                if cands.is_empty() || cand_rows.is_empty() {
                    continue;
                }

                // Exclude deleted rows from `cand_rows` before issuing key I/O!
                let live_cand_rows = match &chunk.resolved_deleted {
                    Some(del) => cand_rows.difference(del),
                    None => cand_rows,
                };
                if live_cand_rows.is_empty() {
                    continue;
                }

                collect_tiered_reads(
                    &chunk.plan,
                    &live_cand_rows,
                    &key_col_mask,
                    false,
                    &mut reqs,
                )?;
                tasks.push(KeyChunkTask {
                    file_idx: fi,
                    chunk_idx: ci,
                    candidates: cands,
                    candidate_rows: live_cand_rows,
                });
            }
        }

        let (batch, targets, cached_entries) = self.submit_cached_reads(reqs);
        Ok(WaveExecState::FetchingKeyColumns {
            wave_len,
            tasks,
            batch,
            targets,
            cached_entries,
        })
    }

    fn submit_cached_reads(
        &mut self,
        reqs: Vec<(IoRequest, CacheTier)>,
    ) -> (
        Option<ReadBatch>,
        Vec<(ReadTarget, CacheTier)>,
        Vec<(ReadTarget, BufferHandle)>,
    ) {
        let mut seen: FxHashMap<ReadTarget, CacheTier> = FxHashMap::default();
        for (req, tier) in reqs {
            // Only `Fetch` requests are issued; `Probe` NEVER issues sequential `Prefetch`!
            if matches!(req.intent, crate::io::IoIntent::Prefetch) {
                continue;
            }
            seen.entry(req.target)
                .and_modify(|cur| {
                    if matches!(tier, CacheTier::Pinned(_)) {
                        *cur = tier;
                    }
                })
                .or_insert(tier);
        }

        let unique: Vec<(ReadTarget, CacheTier)> = seen.into_iter().collect();
        let mut cached_entries = Vec::with_capacity(unique.len());
        let mut misses = Vec::new();

        if self.cache.is_disabled() {
            misses = unique;
        } else {
            self.cache
                .partition_batch(unique, &mut cached_entries, &mut misses);
        }

        if misses.is_empty() {
            return (None, Vec::new(), cached_entries);
        }

        // Sort ONLY cache-miss targets by `(object_id, byte_offset)` so `IoScheduler` coalesces nearby pages!
        misses.sort_unstable_by_key(|(t, _)| {
            let off = match t.read {
                crate::io::ByteRead::Range { offset, .. } => offset,
                crate::io::ByteRead::Suffix { .. } => u64::MAX,
            };
            (t.object.0, off)
        });

        self.stats.io_targets_fetched += misses.len() as u64;
        let mut builder = ReadBatchBuilder::with_capacity(misses.len());
        for (target, _) in &misses {
            builder.add_fetch(*target);
        }
        let batch = self.io_session.submit_batch(builder, Priority::Demand);
        self.scheduler
            .flush(&mut self.io_session, Some(&self.io_scope));
        (Some(batch), misses, cached_entries)
    }

    fn poll_or_merge_io(
        &mut self,
        batch_opt: Option<ReadBatch>,
        targets: &[(ReadTarget, CacheTier)],
        mut cached_entries: Vec<(ReadTarget, BufferHandle)>,
    ) -> VortexResult<
        Result<
            ReadBuffers,
            (
                ReadBatch,
                Vec<(ReadTarget, BufferHandle)>,
                crate::sync::Waiter,
            ),
        >,
    > {
        let Some(batch) = batch_opt else {
            return Ok(Ok(Self::build_sorted_read_buffers(cached_entries)));
        };
        match batch.poll() {
            ReadBatchStep::Ready(res) => {
                let handles = res.map_err(|e| vortex_err!("{e}"))?;
                if self.cache.is_disabled() {
                    cached_entries.reserve(handles.len());
                    for ((target, _), handle) in targets.iter().zip(handles) {
                        cached_entries.push((*target, handle));
                    }
                } else {
                    let mut to_insert = Vec::with_capacity(handles.len());
                    cached_entries.reserve(handles.len());
                    for ((target, tier), handle) in targets.iter().zip(handles) {
                        let weight = handle.len().max(1);
                        to_insert.push((*target, handle.clone(), weight, *tier));
                        cached_entries.push((*target, handle));
                    }
                    self.cache.insert_batch(to_insert);
                }
                Ok(Ok(Self::build_sorted_read_buffers(cached_entries)))
            }
            ReadBatchStep::Blocked(waiter) => Ok(Err((batch, cached_entries, waiter))),
        }
    }

    /// Builds a `ReadBuffers` table from `(ReadTarget, BufferHandle)` entries.
    #[inline]
    fn build_sorted_read_buffers(entries: Vec<(ReadTarget, BufferHandle)>) -> ReadBuffers {
        ReadBuffers::from_entries(entries)
    }

    fn evaluate_key_tasks(
        &mut self,
        tasks: &[KeyChunkTask],
        bufs: &ReadBuffers,
    ) -> VortexResult<Vec<MatchedKeyChunk>> {
        let Some(ks) = self.key_schema.clone() else {
            vortex_bail!("missing KeySchema");
        };
        let mut matched_chunks = Vec::new();

        for task in tasks {
            let chunk_plan = Arc::clone(&self.files[task.file_idx].chunks[task.chunk_idx].plan);
            let chunk_rows = self.files[task.file_idx].chunks[task.chunk_idx]
                .local_range
                .end
                .saturating_sub(
                    self.files[task.file_idx].chunks[task.chunk_idx]
                        .local_range
                        .start,
                );
            let primary_col = ks.key_cols[0];

            // Fast path: when `primary_sort` is specified AND the chunk covers `0..chunk_rows`
            // on a `LeafNode` implementing `probe_sorted`, narrow candidate rows via compressed
            // binary search (`ALP`, `FoR`, `FSST`, `BitPacked`, Parquet pages) BEFORE decoding!
            let mut narrowed_rows = task.candidate_rows.clone();
            if let Some(sort_order) = ks.primary_sort
                && let Some(leaf_hits) = try_probe_sorted_primary_leaf(
                    &chunk_plan,
                    primary_col,
                    &task.candidates,
                    sort_order,
                    bufs,
                )?
            {
                let bounded = leaf_hits.intersect(&RowSet::from_range(0..chunk_rows));
                narrowed_rows = narrowed_rows.intersect(&bounded);
                if narrowed_rows.is_empty() {
                    continue;
                }
            }

            // Decode only `narrowed_rows` of `ks.key_cols` in exact `ks.key_cols` order!
            self.col_cache.clear();
            let decoded_key_cols =
                self.decode_selected_columns(&chunk_plan, &narrowed_rows, &ks.key_cols, bufs)?;
            if decoded_key_cols.is_empty() {
                continue;
            }

            let local_ordinals = expand_row_set_ordinals(&narrowed_rows);
            if local_ordinals.is_empty() {
                continue;
            }

            let matches_in_chunk = match_decoded_keys_to_requests(
                &decoded_key_cols,
                &local_ordinals,
                &task.candidates,
                &mut self.exec_ctx,
            )?;
            if matches_in_chunk.is_empty() {
                continue;
            }

            let mut unique_rows = Vec::with_capacity(matches_in_chunk.len());
            for &(local_r, _) in &matches_in_chunk {
                if unique_rows.last().copied() != Some(local_r) {
                    unique_rows.push(local_r);
                }
            }
            unique_rows.sort_unstable();
            unique_rows.dedup();

            matched_chunks.push(MatchedKeyChunk {
                file_idx: task.file_idx,
                chunk_idx: task.chunk_idx,
                unique_local_rows: unique_rows,
                req_mappings: matches_in_chunk,
            });
        }

        Ok(matched_chunks)
    }

    fn finish_row_id_wave(
        &mut self,
        wave_len: usize,
        tasks: &[RowIdChunkTask],
        bufs: &ReadBuffers,
    ) -> VortexResult<ProbeBatch> {
        let chunk_specs: Vec<(usize, usize, RowSet, &[(u64, u32)])> = tasks
            .iter()
            .map(|t| {
                (
                    t.file_idx,
                    t.chunk_idx,
                    t.unique_local_rows.clone(),
                    t.req_mappings.as_slice(),
                )
            })
            .collect();
        self.decode_and_scatter(wave_len, &chunk_specs, bufs)
    }

    fn finish_key_wave(
        &mut self,
        wave_len: usize,
        matches: &[MatchedKeyChunk],
        bufs: &ReadBuffers,
    ) -> VortexResult<ProbeBatch> {
        let chunk_specs: Vec<(usize, usize, RowSet, &[(u64, u32)])> = matches
            .iter()
            .map(|m| {
                (
                    m.file_idx,
                    m.chunk_idx,
                    RowSet::from_sorted_unique_indices(m.unique_local_rows.clone()),
                    m.req_mappings.as_slice(),
                )
            })
            .collect();
        self.decode_and_scatter(wave_len, &chunk_specs, bufs)
    }

    fn decode_and_scatter(
        &mut self,
        wave_len: usize,
        chunk_specs: &[(usize, usize, RowSet, &[(u64, u32)])],
        bufs: &ReadBuffers,
    ) -> VortexResult<ProbeBatch> {
        let mut chunk_arrays: Vec<ArrayRef> = Vec::with_capacity(chunk_specs.len());
        // `(orig_request_idx, global_concat_row_idx)`
        let mut scatter_pairs: Vec<(u32, u64)> = Vec::with_capacity(wave_len);
        let mut found_flags = vec![false; wave_len];
        let mut concat_offset = 0_u64;

        for (fi, ci, rows, mappings) in chunk_specs {
            if rows.is_empty() {
                continue;
            }
            self.col_cache.clear();
            let decoded = self.decode_chunk_projected(*fi, *ci, rows, bufs)?;
            let decoded_len = u64::try_from(decoded.len()).unwrap_or(0);

            // Check whether `mappings` is already sorted by `local_r` (always true for `RowIds`
            // and non-composite `Keys`): if so, advance `pos` in O(1) without binary_search!
            let mappings_sorted = mappings.windows(2).all(|w| w[0].0 <= w[1].0);
            if mappings_sorted {
                let mut cur_local: Option<u64> = None;
                let mut cur_pos: u64 = 0;
                for &(local_r, req_idx) in *mappings {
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
                let unique_ordinals = expand_row_set_ordinals(rows);
                for &(local_r, req_idx) in *mappings {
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

        // Sort strictly by `(orig_request_idx, global_concat_row_idx)` so output rows match caller order!
        scatter_pairs.sort_unstable();

        let concatenated = if chunk_arrays.len() == 1 {
            chunk_arrays.remove(0)
        } else {
            let dt = chunk_arrays[0].dtype().clone();
            ChunkedArray::try_new(chunk_arrays, dt)?.into_array()
        };

        let request_indices: Vec<u32> = scatter_pairs.iter().map(|&(r, _)| r).collect();
        let take_indices: Vec<u64> = scatter_pairs.iter().map(|&(_, g)| g).collect();

        // Check if `take_indices` is already `0..concatenated.len()` identity!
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

    fn ensure_chunk_proj_cached(&mut self, fi: usize, ci: usize) -> VortexResult<()> {
        if self.files[fi].chunks[ci].cached_proj_struct.is_some() {
            return Ok(());
        }
        let chunk = &self.files[fi].chunks[ci];
        if let Some(fields) = unwrap_top_struct(&chunk.plan) {
            let masks = self.proj_cols.to_field_masks(fields.dtype());
            let projected = fields.fields(&masks)?;
            let mut names = Vec::with_capacity(projected.len());
            let mut field_plans = Vec::with_capacity(projected.len());
            let sf_opt = fields.dtype().as_struct_fields_opt();
            for (idx, child) in projected {
                let name = sf_opt
                    .and_then(|sf| sf.field_name(idx).cloned())
                    .unwrap_or_else(|| format!("c_{idx}").into());
                names.push(name);
                field_plans.push(child);
            }
            let validity_plan = fields.validity()?;
            let is_nullable = fields.dtype().is_nullable();
            let field_names: FieldNames = names.into_iter().collect();

            // Check whether every projected child (and validity) has row-invariant chunk reads
            // (i.e. single-row probe at `0` produces the exact same `ReadTarget`s as `0..chunk_rows`,
            // which is true for Vortex `FlatLayout` blocks while `false` for multi-page Parquet chunks).
            let chunk_rows = chunk
                .local_range
                .end
                .saturating_sub(chunk.local_range.start);
            let cached_reads = if chunk_rows > 1 {
                let mut r_full = Vec::new();
                let mut r_one = Vec::new();
                let full_set = RowSet::from_range(0..chunk_rows);
                let one_set = RowSet::from_range(0..1);
                let last_set = RowSet::from_range((chunk_rows - 1)..chunk_rows);
                let mut r_last = Vec::new();
                let all = ColMask::all();
                if let Some(vp) = &validity_plan {
                    collect_tiered_reads(vp, &full_set, &all, true, &mut r_full)?;
                    collect_tiered_reads(vp, &one_set, &all, true, &mut r_one)?;
                    collect_tiered_reads(vp, &last_set, &all, true, &mut r_last)?;
                }
                for fp in &field_plans {
                    collect_tiered_reads(fp, &full_set, &all, true, &mut r_full)?;
                    collect_tiered_reads(fp, &one_set, &all, true, &mut r_one)?;
                    collect_tiered_reads(fp, &last_set, &all, true, &mut r_last)?;
                }
                let same_one = r_full.len() == r_one.len()
                    && r_full
                        .iter()
                        .zip(&r_one)
                        .all(|((a, ta), (b, tb))| a.target == b.target && ta == tb);
                let same_last = r_full.len() == r_last.len()
                    && r_full
                        .iter()
                        .zip(&r_last)
                        .all(|((a, ta), (b, tb))| a.target == b.target && ta == tb);
                if same_one && same_last {
                    Some(
                        r_full
                            .into_iter()
                            .filter(|(req, _)| !matches!(req.intent, crate::io::IoIntent::Prefetch))
                            .map(|(req, tier)| (req.target, tier))
                            .collect(),
                    )
                } else {
                    None
                }
            } else {
                None
            };

            let chunk_mut = &mut self.files[fi].chunks[ci];
            chunk_mut.cached_proj_struct = Some(CachedProjStruct {
                field_names,
                field_plans,
                validity_plan,
                is_nullable,
            });
            chunk_mut.cached_chunk_reads = cached_reads;
        }
        Ok(())
    }

    fn collect_chunk_projected_reads(
        &mut self,
        fi: usize,
        ci: usize,
        rows: &RowSet,
        out: &mut Vec<(IoRequest, CacheTier)>,
    ) -> VortexResult<()> {
        self.ensure_chunk_proj_cached(fi, ci)?;
        let chunk = &self.files[fi].chunks[ci];
        if let Some(targets) = &chunk.cached_chunk_reads {
            for &(target, tier) in targets {
                out.push((
                    IoRequest::new(
                        crate::io::IoRequestId(0),
                        target,
                        crate::io::IoIntent::Fetch(Priority::Demand),
                    ),
                    tier,
                ));
            }
            return Ok(());
        }
        if let Some(cps) = &chunk.cached_proj_struct {
            let all = ColMask::all();
            if let Some(vp) = &cps.validity_plan {
                collect_tiered_reads(vp, rows, &all, true, out)?;
            }
            for fp in &cps.field_plans {
                collect_tiered_reads(fp, rows, &all, true, out)?;
            }
            return Ok(());
        }
        collect_tiered_reads(&chunk.plan, rows, &self.proj_cols, true, out)
    }

    fn decode_chunk_projected(
        &mut self,
        fi: usize,
        ci: usize,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        self.ensure_chunk_proj_cached(fi, ci)?;
        if let Some(cps) = self.files[fi].chunks[ci].cached_proj_struct.clone() {
            let mut cols = Vec::with_capacity(cps.field_plans.len());
            for child in &cps.field_plans {
                cols.push(self.decode_projected_plan(child, rows, bufs)?);
            }
            let len = cols
                .first()
                .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
            let validity = if let Some(val_plan) = &cps.validity_plan {
                let val_arr = self.decode_projected_plan(val_plan, rows, bufs)?;
                let bool_arr = val_arr.execute::<BoolArray>(&mut self.exec_ctx)?;
                Validity::from(bool_arr.to_bit_buffer())
            } else if cps.is_nullable {
                Validity::AllValid
            } else {
                Validity::NonNullable
            };
            return Ok(StructArray::try_new(cps.field_names, cols, len, validity)?.into_array());
        }
        let plan = Arc::clone(&self.files[fi].chunks[ci].plan);
        self.decode_projected_plan(&plan, rows, bufs)
    }

    fn decode_projected_plan(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        bufs: &ReadBuffers,
    ) -> VortexResult<ArrayRef> {
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = EvalCx::new(&self.canonical_slots, &mut self.col_cache);
                leaf.decode(rows, bufs, &mut cx)
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.decode_projected_plan(data, rows, bufs)
            }
            Plan::Struct { fields, .. } => {
                let masks = self.proj_cols.to_field_masks(fields.dtype());
                let projected = fields.fields(&masks)?;
                let mut names = Vec::with_capacity(projected.len());
                let mut cols = Vec::with_capacity(projected.len());
                let sf_opt = fields.dtype().as_struct_fields_opt();
                for (idx, child) in projected {
                    let name = sf_opt
                        .and_then(|sf| sf.field_name(idx).cloned())
                        .unwrap_or_else(|| format!("c_{idx}").into());
                    names.push(name);
                    let arr = self.decode_projected_plan(&child, rows, bufs)?;
                    cols.push(arr);
                }
                let len = cols
                    .first()
                    .map_or_else(|| usize::try_from(rows.len()).unwrap_or(0), ArrayRef::len);
                let validity = if let Some(val_plan) = fields.validity()? {
                    let val_arr = self.decode_projected_plan(&val_plan, rows, bufs)?;
                    let bool_arr = val_arr.execute::<BoolArray>(&mut self.exec_ctx)?;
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
                let codes_arr = self.decode_projected_plan(codes, rows, bufs)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let vals_arr = self.decode_projected_plan(values, &val_rows, bufs)?;
                Ok(DictArray::try_new(codes_arr, vals_arr)?.into_array())
            }
            Plan::List { .. } => {
                vortex_bail!("Plan::List is not yet supported in random-access Probe decode")
            }
            Plan::Nested(nested) => {
                let mut io_cx =
                    IoCx::new(&self.scheduler, &mut self.io_session, Some(&self.io_scope));
                let waker = Waker::noop();
                let mut cx = Context::from_waker(waker);
                let masks = self.proj_cols.to_field_masks(nested.dtype());
                let mut fut = nested.execute(rows, &masks, &mut io_cx);
                match fut.as_mut().poll(&mut cx) {
                    Poll::Ready(res) => res,
                    Poll::Pending => {
                        vortex_bail!("NestedNode::execute yielded Pending inside Probe decode")
                    }
                }
            }
            Plan::Sequence(seq) => {
                let mut chunks = Vec::new();
                if let Some(bounds) = rows.bounds() {
                    let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                    for i in start_idx..seq.len() {
                        let cr = seq.child_row_range(i);
                        if cr.start >= bounds.end {
                            break;
                        }
                        let local = rows.intersect(&RowSet::from_range(cr.clone()));
                        if !local.is_empty() {
                            let shifted = shift_row_set_left(&local, cr.start);
                            let child = seq.materialize(i, None)?;
                            self.col_cache.clear();
                            chunks.push(self.decode_projected_plan(&child, &shifted, bufs)?);
                            self.col_cache.clear();
                        }
                    }
                }
                if chunks.len() == 1 {
                    return Ok(chunks.remove(0));
                }
                let out_dt = chunks.first().map_or_else(
                    || project_dtype(seq.dtype(), &self.proj_cols),
                    |c| c.dtype().clone(),
                );
                Ok(ChunkedArray::try_new(chunks, out_dt)?.into_array())
            }
            Plan::Concat {
                children, dtype, ..
            } => {
                let mut chunks = Vec::new();
                let mut offset = 0_u64;
                for child in children {
                    let c_len = child.row_count();
                    let end = offset.saturating_add(c_len);
                    let local = rows.intersect(&RowSet::from_range(offset..end));
                    if !local.is_empty() {
                        let shifted = shift_row_set_left(&local, offset);
                        self.col_cache.clear();
                        chunks.push(self.decode_projected_plan(child, &shifted, bufs)?);
                        self.col_cache.clear();
                    }
                    offset = end;
                }
                if chunks.len() == 1 {
                    return Ok(chunks.remove(0));
                }
                let out_dt = chunks.first().map_or_else(
                    || project_dtype(dtype, &self.proj_cols),
                    |c| c.dtype().clone(),
                );
                Ok(ChunkedArray::try_new(chunks, out_dt)?.into_array())
            }
            _ => vortex_bail!("unsupported Plan variant in Probe::decode_projected_plan"),
        }
    }

    fn decode_selected_columns(
        &mut self,
        plan: &Plan,
        rows: &RowSet,
        ordered_cols: &[FieldId],
        bufs: &ReadBuffers,
    ) -> VortexResult<Vec<ArrayRef>> {
        match plan {
            Plan::Leaf(leaf) => {
                let mut cx = EvalCx::new(&self.canonical_slots, &mut self.col_cache);
                Ok(vec![leaf.decode(rows, bufs, &mut cx)?])
            }
            Plan::Dict { codes, values, .. } => {
                let codes_arr = self.decode_projected_plan(codes, rows, bufs)?;
                let val_rows = RowSet::from_range(0..values.row_count());
                let vals_arr = self.decode_projected_plan(values, &val_rows, bufs)?;
                Ok(vec![DictArray::try_new(codes_arr, vals_arr)?.into_array()])
            }
            Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
                self.decode_selected_columns(data, rows, ordered_cols, bufs)
            }
            Plan::Struct { fields, .. } => {
                let indices: Vec<usize> = ordered_cols.iter().map(|id| id.0).collect();
                let masks = crate::plan::FieldMaskOps::from_field_indices(fields.dtype(), &indices);
                let fetched = fields.fields(&masks)?;
                // Return columns strictly in caller `ordered_cols` (`ks.key_cols`) order — even
                // when `ordered_cols` is non-ascending (e.g. `[FieldId(1), FieldId(0)]`)!
                let mut out = Vec::with_capacity(ordered_cols.len());
                for &wanted_id in ordered_cols {
                    let Some((_, child_plan)) = fetched.iter().find(|(idx, _)| *idx == wanted_id.0)
                    else {
                        vortex_bail!("Key column FieldId({}) not found in Struct", wanted_id.0);
                    };
                    let mut sub =
                        self.decode_selected_columns(child_plan, rows, &[FieldId(0)], bufs)?;
                    if let Some(arr) = sub.pop() {
                        out.push(arr);
                    }
                }
                Ok(out)
            }
            Plan::Sequence(seq) => {
                let mut per_col: Vec<Vec<ArrayRef>> = vec![Vec::new(); ordered_cols.len()];
                if let Some(bounds) = rows.bounds() {
                    let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                    for i in start_idx..seq.len() {
                        let cr = seq.child_row_range(i);
                        if cr.start >= bounds.end {
                            break;
                        }
                        let local = rows.intersect(&RowSet::from_range(cr.clone()));
                        if !local.is_empty() {
                            let shifted = shift_row_set_left(&local, cr.start);
                            let child = seq.materialize(i, None)?;
                            self.col_cache.clear();
                            let cols =
                                self.decode_selected_columns(&child, &shifted, ordered_cols, bufs)?;
                            self.col_cache.clear();
                            for (slot, arr) in per_col.iter_mut().zip(cols) {
                                slot.push(arr);
                            }
                        }
                    }
                }
                let mut out = Vec::with_capacity(per_col.len());
                for mut chunks in per_col {
                    if chunks.len() == 1 {
                        out.push(chunks.remove(0));
                    } else if let Some(first) = chunks.first() {
                        let dt = first.dtype().clone();
                        out.push(ChunkedArray::try_new(chunks, dt)?.into_array());
                    }
                }
                Ok(out)
            }
            Plan::Concat { children, .. } => {
                let mut per_col: Vec<Vec<ArrayRef>> = vec![Vec::new(); ordered_cols.len()];
                let mut offset = 0u64;
                for child in children {
                    let c_len = child.row_count();
                    let end = offset.saturating_add(c_len);
                    let local = rows.intersect(&RowSet::from_range(offset..end));
                    if !local.is_empty() {
                        let shifted = shift_row_set_left(&local, offset);
                        self.col_cache.clear();
                        let cols =
                            self.decode_selected_columns(child, &shifted, ordered_cols, bufs)?;
                        self.col_cache.clear();
                        for (slot, arr) in per_col.iter_mut().zip(cols) {
                            slot.push(arr);
                        }
                    }
                    offset = end;
                }
                let mut out = Vec::with_capacity(per_col.len());
                for mut chunks in per_col {
                    if chunks.len() == 1 {
                        out.push(chunks.remove(0));
                    } else if let Some(first) = chunks.first() {
                        let dt = first.dtype().clone();
                        out.push(ChunkedArray::try_new(chunks, dt)?.into_array());
                    }
                }
                Ok(out)
            }
            _ => vortex_bail!("unsupported Plan variant in Probe::decode_selected_columns"),
        }
    }

    fn build_empty_output(&self) -> VortexResult<ArrayRef> {
        let base_dt = self
            .files
            .iter()
            .find_map(|f| f.dtype.as_ref())
            .cloned()
            .unwrap_or(DType::Null);
        let out_dt = project_dtype(&base_dt, &self.proj_cols);
        Ok(Canonical::empty(&out_dt).into_array())
    }
}

#[derive(Debug)]
struct PerColumnStructZoneSource {
    bounds: crate::plan::ZoneBounds,
    cols: FxHashMap<FieldId, (DType, Arc<dyn EvidenceSource>)>,
}

impl EvidenceSource for PerColumnStructZoneSource {
    fn zone_bounds(&self) -> crate::plan::ZoneBounds {
        self.bounds.clone()
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        mask: &ZoneMask,
        io: &mut IoCx<'_>,
    ) -> futures::future::BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let Some(col_id) = req.top_field_id() else {
            return Box::pin(async { Ok(Vec::new()) });
        };
        let Some((col_dtype, ev)) = self.cols.get(&col_id) else {
            return Box::pin(async { Ok(Vec::new()) });
        };
        let root_req = AggRequest::root(col_dtype.clone(), req.func.clone());
        ev.eval_aggregate(&root_req, mask, io)
    }
}

fn unwrap_top_struct(plan: &Plan) -> Option<&Arc<dyn crate::plan::FieldTable>> {
    match plan {
        Plan::Struct { fields, .. } => Some(fields),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => unwrap_top_struct(data),
        _ => None,
    }
}

fn extract_plan_dtype(plan: &Plan) -> Option<&DType> {
    match plan {
        Plan::Leaf(leaf) => Some(leaf.dtype()),
        Plan::Struct { fields, .. } => Some(fields.dtype()),
        Plan::Concat { dtype, .. } | Plan::List { dtype, .. } => Some(dtype),
        Plan::Sequence(seq) => Some(seq.dtype()),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => extract_plan_dtype(data),
        Plan::Dict { values, .. } => extract_plan_dtype(values),
        Plan::Nested(n) => Some(n.dtype()),
        Plan::Lazy(l) => Some(l.dtype()),
    }
}

fn flatten_plan_chunks(
    plan: &Arc<Plan>,
    base_offset: u64,
    inherited_zones: &mut Vec<(Arc<dyn EvidenceSource>, u64)>,
    inherited_deletes: &mut Vec<(Arc<dyn DeleteSource>, u64)>,
    out: &mut Vec<ChunkDesc>,
) {
    match plan.as_ref() {
        Plan::Indexed { data, evidence } => {
            inherited_zones.push((Arc::clone(evidence), base_offset));
            flatten_plan_chunks(data, base_offset, inherited_zones, inherited_deletes, out);
            inherited_zones.pop();
        }
        Plan::Deleted { data, deletes } => {
            inherited_deletes.push((Arc::clone(deletes), base_offset));
            flatten_plan_chunks(data, base_offset, inherited_zones, inherited_deletes, out);
            inherited_deletes.pop();
        }
        Plan::Sequence(seq) => {
            for i in 0..seq.len() {
                if let Ok(child) = seq.materialize(i, None) {
                    let cr = seq.child_row_range(i);
                    flatten_plan_chunks(
                        &child,
                        base_offset.saturating_add(cr.start),
                        inherited_zones,
                        inherited_deletes,
                        out,
                    );
                }
            }
        }
        Plan::Concat { children, .. } => {
            let mut cur = base_offset;
            for child in children {
                let len = child.row_count();
                flatten_plan_chunks(child, cur, inherited_zones, inherited_deletes, out);
                cur = cur.saturating_add(len);
            }
        }
        _ => {
            let rows = plan.row_count();
            let zones = inherited_zones
                .iter()
                .map(|(z, src_base)| (Arc::clone(z), base_offset.saturating_sub(*src_base)))
                .collect();
            let deletes = inherited_deletes
                .iter()
                .map(|(d, src_base)| (Arc::clone(d), base_offset.saturating_sub(*src_base)))
                .collect();
            out.push(ChunkDesc {
                local_range: base_offset..base_offset.saturating_add(rows),
                plan: Arc::clone(plan),
                zones,
                deletes,
                cached_col_bounds: FxHashMap::default(),
                resolved_deleted: None,
                cached_proj_struct: None,
                cached_chunk_reads: None,
            });
        }
    }
}

fn collect_tiered_reads(
    plan: &Plan,
    rows: &RowSet,
    cols: &ColMask,
    include_struct_validity: bool,
    out: &mut Vec<(IoRequest, CacheTier)>,
) -> VortexResult<()> {
    match plan {
        Plan::Leaf(leaf) => {
            let mut tmp = Vec::new();
            leaf.reads(rows, &mut tmp);
            for r in tmp {
                out.push((r, CacheTier::Data));
            }
        }
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => {
            collect_tiered_reads(data, rows, cols, include_struct_validity, out)?;
        }
        Plan::Struct { fields, .. } => {
            let all = ColMask::all();
            if include_struct_validity && let Some(val_plan) = fields.validity()? {
                collect_tiered_reads(&val_plan, rows, &all, true, out)?;
            }
            let masks = cols.to_field_masks(fields.dtype());
            for (_, child) in fields.fields(&masks)? {
                collect_tiered_reads(&child, rows, &all, true, out)?;
            }
        }
        Plan::Dict { codes, values, .. } => {
            collect_tiered_reads(codes, rows, cols, include_struct_validity, out)?;
            let val_rows = RowSet::from_range(0..values.row_count());
            let mut val_reqs = Vec::new();
            collect_tiered_reads(
                values,
                &val_rows,
                cols,
                include_struct_validity,
                &mut val_reqs,
            )?;
            for (r, _) in val_reqs {
                // Dictionary values are pinned so cold payload misses NEVER evict shared dicts!
                out.push((r, CacheTier::Pinned(PinnedKind::DictValues)));
            }
        }
        Plan::Sequence(seq) => {
            if let Some(bounds) = rows.bounds() {
                let start_idx = seq.child_index_at_row(bounds.start).unwrap_or(seq.len());
                for i in start_idx..seq.len() {
                    let cr = seq.child_row_range(i);
                    if cr.start >= bounds.end {
                        break;
                    }
                    let local = rows.intersect(&RowSet::from_range(cr.clone()));
                    if !local.is_empty() {
                        let shifted = shift_row_set_left(&local, cr.start);
                        let child = seq.materialize(i, None)?;
                        collect_tiered_reads(
                            &child,
                            &shifted,
                            cols,
                            include_struct_validity,
                            out,
                        )?;
                    }
                }
            }
        }
        Plan::Concat { children, .. } => {
            let mut offset = 0_u64;
            for child in children {
                let c_len = child.row_count();
                let end = offset.saturating_add(c_len);
                let local = rows.intersect(&RowSet::from_range(offset..end));
                if !local.is_empty() {
                    let shifted = shift_row_set_left(&local, offset);
                    collect_tiered_reads(child, &shifted, cols, include_struct_validity, out)?;
                }
                offset = end;
            }
        }
        _ => {}
    }
    Ok(())
}

fn prune_chunk_zones_for_keys(
    chunk: &ChunkDesc,
    chunk_rows: u64,
    key_cols: &[FieldId],
    keys: &[CompositeKey],
) -> (Vec<(u32, CompositeKey)>, RowSet, u64, u64) {
    let Some((z_src, z_delta)) = chunk.zones.last() else {
        let all_cands: Vec<(u32, CompositeKey)> = keys
            .iter()
            .enumerate()
            .map(|(i, k)| (u32::try_from(i).unwrap_or(u32::MAX), k.clone()))
            .collect();
        return (all_cands, RowSet::from_range(0..chunk_rows), 0, 1);
    };

    let bounds = z_src.zone_bounds();
    let nzones = bounds.len();
    if nzones == 0 {
        return (Vec::new(), RowSet::empty(), 0, 0);
    }

    let chunk_in_src_start = *z_delta;
    let chunk_in_src_end = z_delta.saturating_add(chunk_rows);

    let mut zone_has_match = vec![false; nzones];
    let mut surviving_cands: Vec<(u32, CompositeKey)> = Vec::new();

    for (req_i, key) in keys.iter().enumerate() {
        let mut any_zone_for_key = false;
        for (z, z_matched) in zone_has_match.iter_mut().enumerate() {
            // Skip zones in an ancestor `EvidenceSource` that do not overlap this chunk's row window!
            if let Some(zr) = bounds.range(z)
                && (zr.end <= chunk_in_src_start || zr.start >= chunk_in_src_end)
            {
                continue;
            }
            if key_might_exist_in_zone(chunk, z, key_cols, key) {
                *z_matched = true;
                any_zone_for_key = true;
            }
        }
        if any_zone_for_key {
            surviving_cands.push((u32::try_from(req_i).unwrap_or(u32::MAX), key.clone()));
        }
    }

    let mut runs = Vec::new();
    let mut pruned = 0_u64;
    let mut touched = 0_u64;
    for (z, &hit) in zone_has_match.iter().enumerate() {
        let Some(zr) = bounds.range(z) else {
            continue;
        };
        if zr.end <= chunk_in_src_start || zr.start >= chunk_in_src_end {
            continue;
        }
        if hit {
            touched += 1;
            let ov_start = zr.start.max(chunk_in_src_start) - chunk_in_src_start;
            let ov_end = (zr.end.min(chunk_in_src_end) - chunk_in_src_start).min(chunk_rows);
            if ov_start < ov_end {
                runs.push(ov_start..ov_end);
            }
        } else {
            pruned += 1;
        }
    }

    (surviving_cands, RowSet::from_ranges(runs), pruned, touched)
}

fn key_might_exist_in_zone(
    chunk: &ChunkDesc,
    zone_idx: usize,
    key_cols: &[FieldId],
    key: &CompositeKey,
) -> bool {
    for (pos, &col_id) in key_cols.iter().enumerate() {
        let Some(k_scalar) = key.fields().get(pos) else {
            continue;
        };
        let Some(k_dyn) = DynamicValue::from_scalar(k_scalar) else {
            continue;
        };
        if let Some(z_bounds) = chunk.cached_col_bounds.get(&col_id)
            && let Some((min_opt, max_opt)) = z_bounds.get(zone_idx)
        {
            if let Some(lo_s) = min_opt
                && let Some(lo_dyn) = DynamicValue::from_scalar(lo_s)
                && k_dyn.partial_cmp_value(&lo_dyn) == Some(std::cmp::Ordering::Less)
            {
                return false;
            }
            if let Some(hi_s) = max_opt
                && let Some(hi_dyn) = DynamicValue::from_scalar(hi_s)
                && k_dyn.partial_cmp_value(&hi_dyn) == Some(std::cmp::Ordering::Greater)
            {
                return false;
            }
        }
    }
    true
}

fn try_probe_sorted_primary_leaf(
    plan: &Plan,
    primary_col: FieldId,
    candidates: &[(u32, CompositeKey)],
    order: SortOrder,
    bufs: &ReadBuffers,
) -> VortexResult<Option<RowSet>> {
    let leaf = match find_col_leaf(plan, primary_col)? {
        Some(l) => l,
        None => return Ok(None),
    };

    // Sort & deduplicate encoded primary keys according to `order` before calling `probe_sorted`!
    let mut scalar_keys: Vec<&Scalar> = Vec::with_capacity(candidates.len());
    for (_, ck) in candidates {
        let Some(first) = ck.fields().first() else {
            return Ok(None);
        };
        if first.is_null() {
            return Ok(None);
        }
        scalar_keys.push(first);
    }
    scalar_keys.sort_by(|a, b| cmp_probe_scalars(a, b, order));
    scalar_keys.dedup();

    let mut encoded = Vec::with_capacity(scalar_keys.len() * 8);
    let mut encoded_count = 0usize;
    for s in scalar_keys {
        if !encode_scalar_key_le(s, leaf.dtype(), &mut encoded) {
            return Ok(None);
        }
        encoded_count += 1;
    }
    if encoded_count == 0 {
        return Ok(Some(RowSet::empty()));
    }

    let key_slice = KeySlice {
        data: &encoded,
        len: encoded_count,
    };
    match leaf.probe_sorted(&key_slice, &order, bufs) {
        Some(res) => res.map(Some),
        None => Ok(None),
    }
}

fn find_col_leaf(
    plan: &Plan,
    col: FieldId,
) -> VortexResult<Option<Arc<dyn crate::plan::LeafNode>>> {
    match plan {
        Plan::Leaf(l) => Ok(Some(Arc::clone(l))),
        Plan::Indexed { data, .. } | Plan::Deleted { data, .. } => find_col_leaf(data, col),
        Plan::Struct { fields, .. } => {
            let masks = crate::plan::FieldMaskOps::from_field_indices(fields.dtype(), &[col.0]);
            let mut v = fields.fields(&masks)?;
            let Some((_, child)) = v.pop() else {
                return Ok(None);
            };
            find_col_leaf(&child, FieldId(0))
        }
        _ => Ok(None),
    }
}

fn cmp_probe_scalars(a: &Scalar, b: &Scalar, order: SortOrder) -> std::cmp::Ordering {
    if let (Some(da), Some(db)) = (DynamicValue::from_scalar(a), DynamicValue::from_scalar(b))
        && let Some(ord) = da.partial_cmp_value(&db)
    {
        return match order.direction {
            crate::kernel::SortDirection::Ascending => ord,
            crate::kernel::SortDirection::Descending => ord.reverse(),
        };
    }
    std::cmp::Ordering::Equal
}

fn encode_scalar_key_le(s: &Scalar, leaf_dtype: &DType, out: &mut Vec<u8>) -> bool {
    if let DType::Primitive(pt, _) = leaf_dtype
        && let Some(ps) = s.as_primitive_opt()
        && let Some(pv) = ps.pvalue()
    {
        use vortex_array::dtype::PType;
        match (pt, pv) {
            (PType::I32, PValue::I32(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::I32, PValue::I64(v)) => {
                if let Ok(v32) = i32::try_from(v) {
                    out.extend_from_slice(&v32.to_le_bytes());
                    return true;
                }
            }
            (PType::I64, PValue::I64(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::I64, PValue::I32(v)) => {
                out.extend_from_slice(&i64::from(v).to_le_bytes());
                return true;
            }
            (PType::U32, PValue::U32(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::U64, PValue::U64(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::F64, PValue::F64(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            (PType::F32, PValue::F32(v)) => {
                out.extend_from_slice(&v.to_le_bytes());
                return true;
            }
            _ => return false,
        }
    }
    if matches!(leaf_dtype, DType::Utf8(_))
        && let Some(u) = s.as_utf8_opt()
        && let Some(val) = u.value()
    {
        let bytes = val.as_bytes();
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(bytes);
        return true;
    }
    if matches!(leaf_dtype, DType::Binary(_))
        && let Some(b) = s.as_binary_opt()
        && let Some(val) = b.value()
    {
        let bytes = val.as_slice();
        let len = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
        out.extend_from_slice(&len.to_le_bytes());
        out.extend_from_slice(bytes);
        return true;
    }
    false
}

fn match_decoded_keys_to_requests(
    decoded_cols: &[ArrayRef],
    local_ordinals: &[u64],
    candidates: &[(u32, CompositeKey)],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Vec<(u64, u32)>> {
    let nrows = local_ordinals.len();
    let ncols = decoded_cols.len();
    if nrows == 0 || ncols == 0 {
        return Ok(Vec::new());
    }

    // Canonicalize decoded key columns once per narrowed chunk!
    let mut canon_cols = Vec::with_capacity(ncols);
    for col in decoded_cols {
        canon_cols.push(col.clone().execute::<Canonical>(ctx)?.into_array());
    }

    // Build hash index on primary key `DynamicValue -> SmallVec<[cand_pos]>` for O(N + K) matching!
    let mut key_index: FxHashMap<DynamicValue, Vec<(u32, Vec<DynamicValue>)>> =
        FxHashMap::default();
    for (req_idx, ck) in candidates {
        let mut dyn_fields = Vec::with_capacity(ncols);
        let mut valid_key = true;
        for f in ck.fields().iter().take(ncols) {
            if let Some(dv) = DynamicValue::from_scalar(f) {
                dyn_fields.push(dv);
            } else {
                valid_key = false;
                break;
            }
        }
        if !valid_key || dyn_fields.len() != ncols {
            continue;
        }
        let head = dyn_fields[0].clone();
        key_index
            .entry(head)
            .or_default()
            .push((*req_idx, dyn_fields));
    }
    if key_index.is_empty() {
        return Ok(Vec::new());
    }

    let mut out = Vec::new();
    for (row_pos, &local_ord) in local_ordinals.iter().enumerate() {
        let s0 = canon_cols[0].execute_scalar(row_pos, ctx)?;
        let Some(dv0) = DynamicValue::from_scalar(&s0) else {
            continue;
        };
        let Some(bucket) = key_index.get(&dv0) else {
            continue;
        };

        // Only materialize secondary composite columns on primary-key hits!
        let mut row_tail: Option<Vec<DynamicValue>> = None;
        for (req_idx, target_fields) in bucket {
            if ncols == 1 {
                out.push((local_ord, *req_idx));
                continue;
            }
            if row_tail.is_none() {
                let mut tail = Vec::with_capacity(ncols - 1);
                let mut all_non_null = true;
                for c in &canon_cols[1..] {
                    let sc = c.execute_scalar(row_pos, ctx)?;
                    if let Some(dv) = DynamicValue::from_scalar(&sc) {
                        tail.push(dv);
                    } else {
                        all_non_null = false;
                        break;
                    }
                }
                if !all_non_null {
                    break;
                }
                row_tail = Some(tail);
            }
            if let Some(rt) = &row_tail
                && rt.as_slice() == &target_fields[1..]
            {
                out.push((local_ord, *req_idx));
            }
        }
    }

    Ok(out)
}

fn expand_row_set_ordinals(rows: &RowSet) -> Vec<u64> {
    let mut out = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
    for r in rows.to_runs_vec() {
        out.extend(r);
    }
    out
}

#[inline]
fn surviving_arg_from(rows: RowSet) -> RowSet {
    rows
}

fn shift_row_set_right(rows: &RowSet, offset: u64) -> RowSet {
    if offset == 0 {
        return rows.clone();
    }
    let runs: Vec<Range<u64>> = rows
        .to_runs_vec()
        .into_iter()
        .filter_map(|r| {
            let s = r.start.saturating_add(offset);
            let e = r.end.saturating_add(offset);
            (s < e).then_some(s..e)
        })
        .collect();
    RowSet::from_sorted_disjoint_runs(runs)
}

fn shift_row_set_left(rows: &RowSet, offset: u64) -> RowSet {
    if offset == 0 {
        return rows.clone();
    }
    let runs: Vec<Range<u64>> = rows
        .to_runs_vec()
        .into_iter()
        .filter_map(|r| {
            let s = r.start.saturating_sub(offset);
            let e = r.end.saturating_sub(offset);
            (s < e).then_some(s..e)
        })
        .collect();
    RowSet::from_sorted_disjoint_runs(runs)
}

fn project_dtype(dtype: &DType, proj_cols: &ColMask) -> DType {
    match (dtype, proj_cols.indices()) {
        (DType::Struct(sf, nullability), Some(indices)) => {
            let mut names = Vec::with_capacity(indices.len());
            let mut types = Vec::with_capacity(indices.len());
            for id in indices {
                if let (Some(name), Some(ft)) = (sf.field_name(id.0), sf.field_by_index(id.0)) {
                    names.push(name.clone());
                    types.push(ft);
                }
            }
            let field_names: FieldNames = names.into_iter().collect();
            DType::Struct(StructFields::new(field_names, types), *nullability)
        }
        (DType::Null, _) => DType::Struct(
            StructFields::new(FieldNames::default(), Vec::new()),
            Nullability::NonNullable,
        ),
        _ => dtype.clone(),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
enum DynamicValue {
    I64(i64),
    U64(u64),
    F64Bits(u64),
    Bool(bool),
    Utf8(String),
    Bytes(Vec<u8>),
}

impl DynamicValue {
    fn from_scalar(s: &Scalar) -> Option<Self> {
        if s.is_null() {
            return None;
        }
        if let Some(p) = s.as_primitive_opt() {
            return match p.pvalue()? {
                vortex_array::scalar::PValue::I8(v) => Some(Self::I64(i64::from(v))),
                vortex_array::scalar::PValue::I16(v) => Some(Self::I64(i64::from(v))),
                vortex_array::scalar::PValue::I32(v) => Some(Self::I64(i64::from(v))),
                vortex_array::scalar::PValue::I64(v) => Some(Self::I64(v)),
                vortex_array::scalar::PValue::U8(v) => Some(Self::U64(u64::from(v))),
                vortex_array::scalar::PValue::U16(v) => Some(Self::U64(u64::from(v))),
                vortex_array::scalar::PValue::U32(v) => Some(Self::U64(u64::from(v))),
                vortex_array::scalar::PValue::U64(v) => Some(Self::U64(v)),
                vortex_array::scalar::PValue::F16(v) => {
                    let f = f64::from(v.to_f32());
                    Some(Self::F64Bits(if f == 0.0 {
                        0.0_f64.to_bits()
                    } else {
                        f.to_bits()
                    }))
                }
                vortex_array::scalar::PValue::F32(v) => {
                    let f = f64::from(v);
                    Some(Self::F64Bits(if f == 0.0 {
                        0.0_f64.to_bits()
                    } else {
                        f.to_bits()
                    }))
                }
                vortex_array::scalar::PValue::F64(v) => Some(Self::F64Bits(if v == 0.0 {
                    0.0_f64.to_bits()
                } else {
                    v.to_bits()
                })),
            };
        }
        if let Some(b) = s.as_bool_opt() {
            return b.value().map(Self::Bool);
        }
        if let Some(u) = s.as_utf8_opt() {
            return u.value().map(|bs| Self::Utf8(bs.as_str().to_owned()));
        }
        if let Some(bin) = s.as_binary_opt() {
            return bin.value().map(|b| Self::Bytes(b.as_slice().to_vec()));
        }
        None
    }

    fn partial_cmp_value(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => Some(a.cmp(b)),
            (Self::U64(a), Self::U64(b)) => Some(a.cmp(b)),
            (Self::F64Bits(a), Self::F64Bits(b)) => {
                f64::from_bits(*a).partial_cmp(&f64::from_bits(*b))
            }
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::Utf8(a), Self::Utf8(b)) => Some(a.cmp(b)),
            (Self::Bytes(a), Self::Bytes(b)) => Some(a.cmp(b)),
            _ => None,
        }
    }
}
