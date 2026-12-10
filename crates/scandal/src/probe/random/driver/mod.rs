//! Driver 4 (`Probe`): Sans-IO random / streaming point-lookup driver over `Plan` (`_row_id` &
//! composite/scalar keys), backed by [`S3FifoCache`] and tight `CoalesceConfig::point_probe()` I/O.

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
use vortex_array::dtype::{DType, FieldNames};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, VortexSessionExecute, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::budget::{CacheTier, S3FifoCache};
use crate::io::{
    ByteRead, IoIntent, IoLimits, IoRequest, IoScheduler, IoScope, IoSession, Priority, ReadBatch,
    ReadBatchBuilder, ReadBatchStep, ReadTarget,
};
use crate::kernel::SortOrder;
use crate::morsel::{CanonicalSlots, ColumnCache};
use crate::plan::{
    AggRequest, ColMask, DeleteSource, EvidenceSource, FieldId, Plan, ReadBuffers, RowSet, ZoneMask,
};
use crate::scan::worker::WORKER_SESSION;
use crate::split::PinnedNodeFuture;
use crate::sync::Waiter;

use self::decode::{collect_tiered_reads, extract_plan_dtype, flatten_plan_chunks};
use self::key_match::{expand_row_set_ordinals, prune_chunk_zones_for_keys, shift_row_set_left};
use super::batch::{
    CompositeKey, PointProbeProgress, PointProbeState, PointProbeStats, ProbeBatch, ProbeWave,
    RowAddress,
};

const DEFAULT_DATA_CACHE_BYTES: usize = 32 * 1024 * 1024;
const DEFAULT_PINNED_CACHE_BYTES: usize = 8 * 1024 * 1024;

type CachedColBoundsMap = FxHashMap<FieldId, Vec<(Option<Scalar>, Option<Scalar>)>>;
type CachedChunkReadList = Vec<(ReadTarget, CacheTier)>;
type BufferedEntries = Vec<(ReadTarget, BufferHandle)>;
type PollIoOutcome = Result<ReadBuffers, (ReadBatch, BufferedEntries, Waiter)>;
type ZoneBoundsFuture =
    PinnedNodeFuture<dyn EvidenceSource, (AggRequest, ZoneMask), VortexResult<Vec<Option<Scalar>>>>;

#[derive(Clone, Debug)]
pub(super) struct CachedProjStruct {
    pub(super) field_names: FieldNames,
    pub(super) field_plans: Vec<Arc<Plan>>,
    pub(super) validity_plan: Option<Arc<Plan>>,
    pub(super) is_nullable: bool,
}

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
    /// Memoized projected `FieldTable` children + `FieldNames` resolved on first touch of this chunk.
    pub(super) cached_proj_struct: Option<CachedProjStruct>,
    /// Memoized chunk-invariant `(ReadTarget, CacheTier)` list when every leaf in the projected chunk
    /// has chunk-level `reads()`.
    pub(super) cached_chunk_reads: Option<CachedChunkReadList>,
}

#[derive(Clone, Debug)]
pub(super) struct FileEntry {
    pub(super) global_row_start: u64,
    pub(super) row_count: u64,
    pub(super) dtype: Option<DType>,
    pub(super) chunks: Vec<ChunkDesc>,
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
pub(super) struct RowIdChunkTask {
    pub(super) file_idx: usize,
    pub(super) chunk_idx: usize,
    pub(super) unique_local_rows: RowSet,
    pub(super) req_mappings: Vec<(u64, u32)>,
}

#[derive(Debug)]
pub(super) struct KeyChunkTask {
    pub(super) file_idx: usize,
    pub(super) chunk_idx: usize,
    pub(super) candidates: Vec<(u32, CompositeKey)>,
    pub(super) candidate_rows: RowSet,
}

#[derive(Debug)]
pub(super) struct MatchedKeyChunk {
    pub(super) file_idx: usize,
    pub(super) chunk_idx: usize,
    pub(super) unique_local_rows: Vec<u64>,
    pub(super) req_mappings: Vec<(u64, u32)>,
}

#[derive(Debug)]
pub(super) enum WaveExecState {
    Idle,
    ResolvingDeletes {
        pending_wave: ProbeWave,
        file_idx: usize,
        chunk_idx: usize,
        del_idx: usize,
        surviving: RowSet,
        task: PinnedNodeFuture<dyn DeleteSource, RowSet, VortexResult<RowSet>>,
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
    FetchingRowIdPayloads {
        wave_len: usize,
        tasks: Vec<RowIdChunkTask>,
        batch: Option<ReadBatch>,
        targets: CachedChunkReadList,
        cached_entries: BufferedEntries,
    },
    FetchingKeyColumns {
        wave_len: usize,
        tasks: Vec<KeyChunkTask>,
        batch: Option<ReadBatch>,
        targets: CachedChunkReadList,
        cached_entries: BufferedEntries,
    },
    FetchingKeyPayloads {
        wave_len: usize,
        matches: Vec<MatchedKeyChunk>,
        batch: Option<ReadBatch>,
        targets: CachedChunkReadList,
        cached_entries: BufferedEntries,
    },
}

/// Driver 4: Sans-IO random / streaming point-lookup driver (`_row_id` & composite/scalar keys).
#[derive(Debug)]
pub struct Probe {
    pub(super) files: Vec<FileEntry>,
    pub(super) total_rows: u64,
    pub(super) proj_cols: ColMask,
    pub(super) key_schema: Option<KeySchema>,
    queued_waves: VecDeque<ProbeWave>,
    finished_input: bool,
    state: PointProbeState,
    exec: WaveExecState,
    pub(super) scheduler: Arc<IoScheduler>,
    pub(super) io_scope: IoScope,
    pub(super) io_session: IoSession,
    cache: Arc<S3FifoCache<ReadTarget, BufferHandle>>,
    pub(super) canonical_slots: CanonicalSlots,
    pub(super) col_cache: ColumnCache,
    pub(super) exec_ctx: ExecutionCtx,
    pub(super) stats: PointProbeStats,
    pub(super) sync_io_driver: Option<Arc<dyn crate::host::HostIoDriver>>,
}

impl Probe {
    /// Attaches a synchronous [`HostIoDriver`](crate::host::HostIoDriver) so sparse multi-phase
    /// `NestedNode`s (e.g. shredded Variants) can drive validity-gated child I/O waves inline.
    #[must_use]
    pub fn with_sync_io_driver(mut self, driver: Arc<dyn crate::host::HostIoDriver>) -> Self {
        self.sync_io_driver = Some(driver);
        self
    }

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
            exec_ctx: ExecutionCtx::new(WORKER_SESSION.clone()),
            stats: PointProbeStats::default(),
            sync_io_driver: None,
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
        &self.scheduler
    }

    /// Advances the sans-IO `Probe` state machine by one non-blocking step (`0` syscalls).
    pub fn step(&mut self) -> VortexResult<PointProbeProgress> {
        loop {
            match mem::replace(&mut self.exec, WaveExecState::Idle) {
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

    pub(super) fn resolve_row_address(&self, addr: RowAddress) -> Option<(usize, usize, u64)> {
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
    ) -> (Option<ReadBatch>, CachedChunkReadList, BufferedEntries) {
        let mut seen: FxHashMap<ReadTarget, CacheTier> = FxHashMap::default();
        for (req, tier) in reqs {
            if matches!(req.intent, IoIntent::Prefetch) {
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

        let unique: CachedChunkReadList = seen.into_iter().collect();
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

        misses.sort_unstable_by_key(|(t, _)| {
            let off = match t.read {
                ByteRead::Range { offset, .. } => offset,
                ByteRead::Suffix { .. } => u64::MAX,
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
        mut cached_entries: BufferedEntries,
    ) -> VortexResult<PollIoOutcome> {
        let Some(batch) = batch_opt else {
            return Ok(Ok(ReadBuffers::from_entries(cached_entries)));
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
                Ok(Ok(ReadBuffers::from_entries(cached_entries)))
            }
            ReadBatchStep::Blocked(waiter) => Ok(Err((batch, cached_entries, waiter))),
        }
    }
}

struct ScatterChunkSpec<'a> {
    file_idx: usize,
    chunk_idx: usize,
    rows: RowSet,
    mappings: &'a [(u64, u32)],
}

impl Probe {
    fn finish_row_id_wave(
        &mut self,
        wave_len: usize,
        tasks: &[RowIdChunkTask],
        bufs: &ReadBuffers,
    ) -> VortexResult<ProbeBatch> {
        let chunk_specs: Vec<ScatterChunkSpec<'_>> = tasks
            .iter()
            .map(|t| ScatterChunkSpec {
                file_idx: t.file_idx,
                chunk_idx: t.chunk_idx,
                rows: t.unique_local_rows.clone(),
                mappings: t.req_mappings.as_slice(),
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
        let chunk_specs: Vec<ScatterChunkSpec<'_>> = matches
            .iter()
            .map(|m| ScatterChunkSpec {
                file_idx: m.file_idx,
                chunk_idx: m.chunk_idx,
                rows: RowSet::from_sorted_unique_indices(m.unique_local_rows.clone()),
                mappings: m.req_mappings.as_slice(),
            })
            .collect();
        self.decode_and_scatter(wave_len, &chunk_specs, bufs)
    }

    fn decode_and_scatter(
        &mut self,
        wave_len: usize,
        chunk_specs: &[ScatterChunkSpec<'_>],
        bufs: &ReadBuffers,
    ) -> VortexResult<ProbeBatch> {
        let mut chunk_arrays: Vec<ArrayRef> = Vec::with_capacity(chunk_specs.len());
        let mut scatter_pairs: Vec<(u32, u64)> = Vec::with_capacity(wave_len);
        let mut found_flags = vec![false; wave_len];
        let mut concat_offset = 0_u64;

        // Pre-populate chunk projection caches, then decode multi-chunk waves in parallel
        // across worker threads (critical when hydrating wide Variant/Zstd columns across many files).
        let mut pre_decoded: Vec<Option<ArrayRef>> = vec![None; chunk_specs.len()];
        if chunk_specs.len() >= 2 {
            for spec in chunk_specs {
                if !spec.rows.is_empty() {
                    self.ensure_chunk_proj_cached(spec.file_idx, spec.chunk_idx)?;
                }
            }
            let session = self.exec_ctx.session().clone();
            let next_idx = std::sync::atomic::AtomicUsize::new(0);
            let n_workers = chunk_specs.len().min(16);
            let results: parking_lot::Mutex<Vec<VortexResult<Option<ArrayRef>>>> =
                parking_lot::Mutex::new((0..chunk_specs.len()).map(|_| Ok(None)).collect());
            std::thread::scope(|scope| {
                for _ in 0..n_workers {
                    let sess = session.clone();
                    let next_ref = &next_idx;
                    let res_ref = &results;
                    let files_ref = &self.files;
                    let proj_ref = &self.proj_cols;
                    let slots_ref = &self.canonical_slots;
                    scope.spawn(move || {
                        let mut local_cache = ColumnCache::new();
                        let mut local_ctx = sess.create_execution_ctx();
                        loop {
                            let idx = next_ref.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                            if idx >= chunk_specs.len() {
                                break;
                            }
                            let spec = &chunk_specs[idx];
                            if spec.rows.is_empty() {
                                continue;
                            }
                            local_cache.clear();
                            let r = Probe::decode_chunk_projected_sync(
                                files_ref,
                                proj_ref,
                                slots_ref,
                                spec.file_idx,
                                spec.chunk_idx,
                                &spec.rows,
                                bufs,
                                &mut local_cache,
                                &mut local_ctx,
                            );
                            res_ref.lock()[idx] = r;
                        }
                    });
                }
            });
            for (idx, r) in results.into_inner().into_iter().enumerate() {
                pre_decoded[idx] = r?;
            }
        }

        for (spec_idx, spec) in chunk_specs.iter().enumerate() {
            if spec.rows.is_empty() {
                continue;
            }
            let decoded = if let Some(arr) = pre_decoded[spec_idx].take() {
                arr
            } else {
                self.col_cache.clear();
                self.decode_chunk_projected(spec.file_idx, spec.chunk_idx, &spec.rows, bufs)?
            };
            let decoded_len = u64::try_from(decoded.len()).unwrap_or(0);

            let mappings_sorted = spec.mappings.windows(2).all(|w| w[0].0 <= w[1].0);
            if mappings_sorted {
                let mut cur_local: Option<u64> = None;
                let mut cur_pos: u64 = 0;
                for &(local_r, req_idx) in spec.mappings {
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
                for &(local_r, req_idx) in spec.mappings {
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
