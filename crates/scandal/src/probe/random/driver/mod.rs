//! `RandomProbe`: Sans-IO random / streaming point-lookup driver over `Plan` (`_row_id` &
//! composite/scalar keys), backed by [`ProbeCache`] and tight `CoalesceConfig::point_probe()` I/O.

mod chunks;
mod compute;
mod decode;
mod key_match;
mod prereqs;

use std::collections::VecDeque;
use std::mem;
use std::ops::Range;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use rustc_hash::FxHashMap;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexError, VortexResult, vortex_bail, vortex_err};
use vortex_session::VortexSession;

use crate::io::{IoLimits, IoScheduler, IoScope, IoSession};
use crate::kernel::SortOrder;
use crate::morsel::CanonicalSlots;
use crate::operator::{ComputeResult, SerialCompute};
use crate::plan::{
    ColumnSelection, DeleteSource, FieldMaskOps, FieldOrdinal, Plan, RowSet, ZoneSource,
};
use crate::probe::ProbeCache;
use crate::probe::projection::{ProjectionBatch, ProjectionId};
use crate::sync::WaitQueue;

use self::chunks::FileEntry;
use self::compute::RandomOutput;
use self::prereqs::{Pending, Prerequisites};
use super::batch::{
    CompositeKey, RandomProbeBatch, RandomProbeProgress, RandomProbeState, RandomProbeStats,
    RandomProbeWave, RowCoordinates,
};

type CachedColBoundsMap = FxHashMap<FieldOrdinal, Vec<(Option<Scalar>, Option<Scalar>)>>;

#[derive(Clone, Debug)]
pub(super) struct ChunkDesc {
    pub(super) local_range: Range<u64>,
    pub(super) plan: Arc<Plan>,
    /// `(ZoneSource, delta = chunk.local_range.start - evidence_src_base_offset)`
    pub(super) zones: Vec<(Arc<dyn ZoneSource>, u64)>,
    /// `(DeleteSource, delta = chunk.local_range.start - delete_src_base_offset)`
    pub(super) deletes: Vec<(Arc<dyn DeleteSource>, u64)>,
    /// Cached per-zone `(min, max)` bounds lazily extracted on first `Keys` wave (`0` recomputation!).
    pub(super) cached_col_bounds: CachedColBoundsMap,
    /// Cached in-memory delete set in chunk-local `0..chunk_rows` coordinates once resolved.
    pub(super) resolved_deleted: Option<RowSet>,
    /// Request candidates in chunk coordinates, independent of delete resolution.
    pub(super) candidates: Option<RowSet>,
}

/// Specification of logical key columns for `RandomProbeWave::Keys`.
#[derive(Clone, Debug)]
pub struct KeySchema {
    /// Ordered key `FieldOrdinal`s matching `CompositeKey::fields()`.
    pub key_cols: Vec<FieldOrdinal>,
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
            } else if self.key_cols == [FieldOrdinal(0)] {
                types[0] = types[0].check(dtype)?;
            } else {
                vortex_bail!("scalar point keys require exactly FieldOrdinal(0)");
            }
        }
        Ok(types)
    }

    fn validate(
        &self,
        files: &[FileEntry],
        cached: &mut Option<Vec<key_match::KeyType>>,
        keys: &[CompositeKey],
    ) -> VortexResult<()> {
        let types = match cached {
            Some(types) => types,
            None => cached.insert(self.check(files)?),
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
        Ok(())
    }

    /// Single-column unsorted key schema (`FieldOrdinal`).
    #[must_use]
    pub fn single(col: FieldOrdinal) -> Self {
        Self {
            key_cols: vec![col],
            primary_sort: None,
        }
    }

    /// Single-column sorted primary-key schema (enables `LeafNode::probe_sorted` fast path!).
    #[must_use]
    pub fn sorted_primary(col: FieldOrdinal, order: SortOrder) -> Self {
        Self {
            key_cols: vec![col],
            primary_sort: Some(order),
        }
    }

    /// Composite multi-column key schema (with optional sorted leading column `primary_sort`).
    #[must_use]
    pub fn composite(key_cols: Vec<FieldOrdinal>, primary_sort: Option<SortOrder>) -> Self {
        Self {
            key_cols,
            primary_sort,
        }
    }
}

#[derive(Debug)]
pub(super) struct RandomPayloadProjection {
    projection_id: ProjectionId,
    mappings: Vec<(u64, u32)>,
}

#[derive(Debug)]
pub(super) struct KeyChunkTask {
    projection_id: ProjectionId,
    keys: Arc<[CompositeKey]>,
    candidates: Vec<u32>,
}

#[derive(Debug, Default)]
struct Payload {
    chunks: Vec<RandomPayloadProjection>,
    wave: ProjectionBatch,
}

impl Payload {
    fn push(
        &mut self,
        plan: &Arc<Plan>,
        rows: RowSet,
        mappings: Vec<(u64, u32)>,
        columns: &ColumnSelection,
    ) -> VortexResult<()> {
        let projection_id = self.wave.bind(plan, rows, columns)?;
        self.chunks.push(RandomPayloadProjection {
            projection_id,
            mappings,
        });
        Ok(())
    }
}

/// Sorting by stable chunk slot groups duplicates without losing their input ordinals.
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
struct ChunkRequest {
    file_idx: usize,
    chunk_idx: usize,
    local_row: u64,
    request_idx: u32,
}

impl ChunkRequest {
    fn same_chunk(&self, other: &Self) -> bool {
        self.file_idx == other.file_idx && self.chunk_idx == other.chunk_idx
    }
}

#[derive(Debug, Clone)]
enum ResolvedWave {
    Rows {
        wave_len: usize,
        requests: Arc<[ChunkRequest]>,
        /// First request whose chunk still needs delete resolution.
        next: usize,
    },
    Keys(Arc<[CompositeKey]>),
}

#[derive(Debug)]
enum RandomProbePhase {
    Idle,
    Computing,
    Preparing(Prerequisites),
    InvalidWave(VortexError),
    InvalidLayout(VortexError),
    Batch(RandomProbeBatch),
    OpenFailed(VortexError),
    Resolving {
        cursor: Prerequisites,
        task: Pending,
    },
    FetchingKeyColumns {
        wave_len: usize,
        tasks: Vec<KeyChunkTask>,
        wave: ProjectionBatch,
    },
    FetchingPayload {
        wave_len: usize,
        payload: Payload,
    },
}

/// Sans-IO random / streaming point-lookup driver (`_row_id` & composite/scalar keys).
///
/// Configuration is fixed by [RandomProbeBuilder::start].
///
/// ```compile_fail,E0599
/// use scandal::operator::probe::{RandomProbe, KeySchema};
/// fn reconfigure(running: RandomProbe) {
///     running.with_key_schema(KeySchema::composite(vec![], None));
/// }
/// ```
#[derive(Debug)]
pub struct RandomProbe {
    files: Vec<FileEntry>,
    pub(super) total_rows: u64,
    proj_cols: Arc<ColumnSelection>,
    pub(super) key_schema: Option<KeySchema>,
    key_types: Option<Vec<key_match::KeyType>>,
    queued_waves: VecDeque<RandomProbeWave>,
    finished_input: bool,
    phase: RandomProbePhase,
    prereq_wake: Arc<WaitQueue>,
    pub(super) io_scope: IoScope,
    pub(super) io_session: IoSession,
    cache: ProbeCache,
    canonical_slots: Arc<CanonicalSlots>,
    compute: SerialCompute<RandomOutput>,
    pub(super) stats: RandomProbeStats,
}

/// Configuration for a sequence of point lookups sharing one key schema.
pub struct RandomProbeBuilder {
    file_plans: Vec<Arc<Plan>>,
    proj_cols: ColumnSelection,
    key_schema: Option<KeySchema>,
    io_scope: IoScope,
    cache: ProbeCache,
    session: Option<VortexSession>,
}
impl RandomProbeBuilder {
    /// Bind the key columns for every wave.
    #[must_use]
    pub fn with_key_schema(mut self, key_schema: KeySchema) -> Self {
        self.key_schema = Some(key_schema);
        self
    }
    /// Override the session for [crate::operator::ComputeWork::execute].
    #[must_use]
    pub fn with_session(mut self, session: VortexSession) -> Self {
        self.session = Some(session);
        self
    }
    /// Bind the physical row addresses and create the input queue.
    #[must_use]
    pub fn start(self) -> RandomProbe {
        let Self {
            file_plans,
            proj_cols,
            key_schema,
            io_scope,
            cache,
            session,
        } = self;
        let mut compute = SerialCompute::default();
        if let Some(session) = session {
            compute.set_session(session);
        }
        let mut files = Vec::with_capacity(file_plans.len());
        let mut global_cursor = 0_u64;
        let mut phase = match cache.check_scheduler(io_scope.scheduler()) {
            Ok(()) => RandomProbePhase::Idle,
            Err(e) => RandomProbePhase::InvalidLayout(e),
        };
        for plan in file_plans {
            let Some(row_count) = plan.row_domain().exact_rows() else {
                phase = RandomProbePhase::InvalidLayout(vortex_err!(
                    "point probes require exact physical row counts"
                ));
                break;
            };
            let Some(end) = global_cursor.checked_add(row_count) else {
                phase =
                    RandomProbePhase::InvalidLayout(vortex_err!("probe file offsets overflow u64"));
                break;
            };
            files.push(FileEntry::new(plan, global_cursor, row_count));
            global_cursor = end;
        }

        let io_session = io_scope.session();
        RandomProbe {
            files,
            total_rows: global_cursor,
            proj_cols: Arc::new(proj_cols),
            key_schema,
            key_types: None,
            queued_waves: VecDeque::new(),
            finished_input: false,
            phase,
            prereq_wake: Arc::default(),
            io_scope,
            io_session,
            cache,
            canonical_slots: Arc::default(),
            compute,
            stats: RandomProbeStats::default(),
        }
    }
}

impl RandomProbe {
    /// Opens a single-file / unified-plan `RandomProbe` driver with a dedicated `ProbeCache`
    /// (`32 MiB` Small+Main data cache + `8 MiB` pinned metadata/dictionary tier).
    #[must_use]
    pub fn open(plan: Arc<Plan>, proj_cols: ColumnSelection, scheduler: Arc<IoScheduler>) -> Self {
        Self::builder(plan, proj_cols, scheduler).start()
    }

    /// Configures [Self::open] before starting execution.
    #[must_use]
    pub fn builder(
        plan: Arc<Plan>,
        proj_cols: ColumnSelection,
        scheduler: Arc<IoScheduler>,
    ) -> RandomProbeBuilder {
        let cache = ProbeCache::for_scheduler(&scheduler);
        Self::builder_files_with_cache(vec![plan], proj_cols, None, scheduler, cache)
    }

    /// Opens a multi-file `RandomProbe` driver sharing an explicit [`ProbeCache`] across files & waves.
    #[must_use]
    pub fn open_files_with_cache(
        file_plans: Vec<Arc<Plan>>,
        proj_cols: ColumnSelection,
        key_schema: Option<KeySchema>,
        scheduler: Arc<IoScheduler>,
        cache: ProbeCache,
    ) -> Self {
        Self::builder_files_with_cache(file_plans, proj_cols, key_schema, scheduler, cache).start()
    }

    /// Configures [Self::open_files_with_cache] before starting execution.
    #[must_use]
    pub fn builder_files_with_cache(
        file_plans: Vec<Arc<Plan>>,
        proj_cols: ColumnSelection,
        key_schema: Option<KeySchema>,
        scheduler: Arc<IoScheduler>,
        cache: ProbeCache,
    ) -> RandomProbeBuilder {
        Self::builder_files_in_scope(file_plans, proj_cols, key_schema, scheduler.scope(), cache)
    }

    /// Opens a probe in a dedicated host scope. Prerequisite operations inherit its
    /// object binding and have independent cancellation lifetimes. Only share the
    /// cache with probes using the same object IDs.
    #[must_use]
    pub fn open_files_in_scope(
        file_plans: Vec<Arc<Plan>>,
        proj_cols: ColumnSelection,
        key_schema: Option<KeySchema>,
        io_scope: IoScope,
        cache: ProbeCache,
    ) -> Self {
        Self::builder_files_in_scope(file_plans, proj_cols, key_schema, io_scope, cache).start()
    }

    /// Configures [Self::open_files_in_scope] before starting execution.
    #[must_use]
    pub fn builder_files_in_scope(
        file_plans: Vec<Arc<Plan>>,
        proj_cols: ColumnSelection,
        key_schema: Option<KeySchema>,
        io_scope: IoScope,
        cache: ProbeCache,
    ) -> RandomProbeBuilder {
        RandomProbeBuilder {
            file_plans,
            proj_cols,
            key_schema,
            io_scope,
            cache,
            session: None,
        }
    }

    /// Convenience constructor for in-memory / unit-test plans with default `IoScheduler`.
    #[must_use]
    pub fn new(plan: Arc<Plan>) -> Self {
        Self::builder_default(plan).start()
    }

    /// Configures [Self::new] before starting execution.
    #[must_use]
    pub fn builder_default(plan: Arc<Plan>) -> RandomProbeBuilder {
        Self::builder(
            plan,
            ColumnSelection::all(),
            Arc::new(IoScheduler::new(IoLimits::default(), None)),
        )
    }

    /// Enqueues an unsorted [`RandomProbeWave`] for micro-batched execution.
    pub fn push_input(&mut self, wave: RandomProbeWave) -> VortexResult<()> {
        if let RandomProbePhase::OpenFailed(error) = &self.phase {
            return Err(error.clone());
        }
        self.compute
            .check_live()
            .inspect_err(|e| self.fail(e.clone()))?;
        if self.finished_input {
            vortex_bail!("cannot submit a wave after RandomProbe::finish_input()");
        }
        if u32::try_from(wave.len().saturating_sub(1)).is_err() {
            vortex_bail!("request indices in a random probe wave must fit in u32");
        }
        self.queued_waves.push_back(wave);
        Ok(())
    }

    /// Marks the request stream complete; `RandomProbe::step` transitions to `Done` after draining queued waves.
    pub fn finish_input(&mut self) {
        self.finished_input = true;
    }

    /// Current explicit state-machine state.
    #[must_use]
    pub fn state(&self) -> RandomProbeState {
        if !matches!(self.phase, RandomProbePhase::Idle) || !self.queued_waves.is_empty() {
            RandomProbeState::ExecutingWave
        } else if self.finished_input {
            RandomProbeState::Done
        } else {
            RandomProbeState::NeedInput
        }
    }

    /// Snapshot of cumulative point-lookup & cache telemetry.
    #[must_use]
    pub fn stats(&self) -> RandomProbeStats {
        let mut st = self.stats;
        let cs = self.cache.stats();
        st.cache_hits = cs.hits;
        st.cache_misses = cs.misses;
        st
    }

    /// Borrowed handle to the underlying [`ProbeCache`].
    #[must_use]
    pub fn cache(&self) -> &ProbeCache {
        &self.cache
    }

    /// Borrowed handle to the shared [`IoScheduler`].
    #[must_use]
    pub fn scheduler(&self) -> &Arc<IoScheduler> {
        self.io_scope.scheduler()
    }

    /// Advances the sans-IO `RandomProbe` state machine by one non-blocking step (`0` syscalls).
    pub fn step(&mut self) -> VortexResult<RandomProbeProgress> {
        self.advance().inspect_err(|_| self.io_scope.clear())
    }

    /// Accept the result once. The next step publishes any completed batch.
    pub fn complete(&mut self, result: ComputeResult) -> VortexResult<()> {
        let _callbacks = crate::sync::CallbackPanicGuard::enter();
        let output = self.compute.accept(result)?;
        output
            .and_then(|value| self.resume(value))
            .inspect_err(|error| self.fail(error.clone()))
    }

    fn fail(&mut self, error: VortexError) {
        self.phase = RandomProbePhase::OpenFailed(error);
        self.queued_waves.clear();
        self.io_scope.clear();
        self.compute.wake_on_abort();
    }

    fn advance(&mut self) -> VortexResult<RandomProbeProgress> {
        if let RandomProbePhase::OpenFailed(error) = &self.phase {
            return Err(error.clone());
        }
        if let Some(waiter) = self
            .compute
            .blocked()
            .inspect_err(|e| self.fail(e.clone()))?
        {
            return Ok(RandomProbeProgress::Blocked(waiter));
        }
        loop {
            match mem::replace(&mut self.phase, RandomProbePhase::Idle) {
                RandomProbePhase::OpenFailed(err) => {
                    self.phase = RandomProbePhase::OpenFailed(err.clone());
                    return Err(err);
                }
                RandomProbePhase::Idle => {
                    let Some(wave) = self.queued_waves.pop_front() else {
                        if self.finished_input {
                            return Ok(RandomProbeProgress::Done);
                        }
                        return Ok(RandomProbeProgress::NeedInput);
                    };
                    if wave.is_empty() {
                        self.phase = RandomProbePhase::FetchingPayload {
                            wave_len: 0,
                            payload: Payload::default(),
                        };
                        continue;
                    }
                    let mut files = mem::take(&mut self.files);
                    let total_rows = self.total_rows;
                    let schema = self.key_schema.clone();
                    let mut types = self.key_types.take();
                    self.phase = RandomProbePhase::Computing;
                    return Ok(RandomProbeProgress::Compute(self.compute.issue(
                        move |_| {
                            let columns = if let RandomProbeWave::Keys(keys) = &wave {
                                let Some(schema) = schema else {
                                    return Ok(RandomOutput::InvalidWave(
                                        files,
                                        vortex_err!("missing KeySchema for point keys"),
                                    ));
                                };
                                if let Err(error) = schema.validate(&files, &mut types, keys) {
                                    return Ok(RandomOutput::InvalidWave(files, error));
                                }
                                schema.key_cols
                            } else {
                                Vec::new()
                            };
                            let cursor =
                                FileEntry::resolve_wave_chunks(&mut files, total_rows, wave)
                                    .map(|wave| Prerequisites::new(wave, columns));
                            Ok(RandomOutput::Resolved(files, types, cursor))
                        },
                    )));
                }
                RandomProbePhase::InvalidWave(error) => return Err(error),
                RandomProbePhase::InvalidLayout(error) => {
                    self.fail(error.clone());
                    return Err(error);
                }
                RandomProbePhase::Preparing(cursor) => return Ok(self.prepare(cursor, None)),
                RandomProbePhase::Computing => vortex_bail!("missing point probe computation"),
                RandomProbePhase::Batch(batch) => return Ok(RandomProbeProgress::Batch(batch)),
                RandomProbePhase::Resolving { cursor, mut task } => {
                    let waiter = self.prereq_wake.waiter();
                    let waker = Waker::from(self.prereq_wake.clone());
                    match task.poll(&mut Context::from_waker(&waker)) {
                        Poll::Ready(answer) => return Ok(self.prepare(cursor, Some(answer?))),
                        Poll::Pending => {
                            let job = task.take_compute();
                            self.phase = RandomProbePhase::Resolving { cursor, task };
                            if let Some(job) = job {
                                return Ok(RandomProbeProgress::Compute(
                                    self.compute
                                        .issue(move |ctx| Ok(RandomOutput::Format(job.run(ctx)))),
                                ));
                            }
                            return Ok(RandomProbeProgress::Blocked(waiter));
                        }
                    }
                }

                RandomProbePhase::FetchingKeyColumns {
                    wave_len,
                    tasks,
                    mut wave,
                } => {
                    if let Some(progress) = self.poll_wave(&mut wave)? {
                        self.phase = RandomProbePhase::FetchingKeyColumns {
                            wave_len,
                            tasks,
                            wave,
                        };
                        return Ok(progress);
                    }
                    let ks = self
                        .key_schema
                        .clone()
                        .ok_or_else(|| vortex_err!("missing KeySchema"))?;
                    let slots = Arc::clone(&self.canonical_slots);
                    let wave = wave.into_ready();
                    let columns = Arc::clone(&self.proj_cols);
                    self.phase = RandomProbePhase::Computing;
                    return Ok(RandomProbeProgress::Compute(self.compute.issue(
                        move |ctx| {
                            let payload =
                                ks.evaluate_key_tasks(&tasks, wave, &slots, &columns, ctx)?;
                            Ok(RandomOutput::Matches(wave_len, payload))
                        },
                    )));
                }
                RandomProbePhase::FetchingPayload {
                    wave_len,
                    mut payload,
                } => {
                    if let Some(progress) = self.poll_wave(&mut payload.wave)? {
                        self.phase = RandomProbePhase::FetchingPayload { wave_len, payload };
                        return Ok(progress);
                    }
                    let root = self.files.first().map(|file| Arc::clone(&file.root));
                    let cols = self.proj_cols.clone();
                    let slots = Arc::clone(&self.canonical_slots);
                    let Payload { chunks, wave } = payload;
                    let mut wave = wave.into_ready();
                    self.phase = RandomProbePhase::Computing;
                    return Ok(RandomProbeProgress::Compute(self.compute.issue(
                        move |ctx| {
                            RandomProbeBatch::decode_and_scatter(
                                root, &cols, &slots, ctx, wave_len, &chunks, &mut wave,
                            )
                            .map(RandomOutput::Batch)
                        },
                    )));
                }
            }
        }
    }
}
