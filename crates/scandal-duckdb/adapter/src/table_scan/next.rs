// SPDX-License-Identifier: Apache-2.0
//! One DuckDB pipeline task owns a worker across callbacks, including blocked returns.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, OnceLock};
#[cfg(feature = "_test-harness")]
use std::thread::{self, ThreadId};
use std::task::Wake;
use std::time::Instant;

use parking_lot::Mutex;
use scandal::FieldOrdinal;
use scandal::budget::{CacheTier, S3FifoCache};
use scandal::io::{ByteRead, ObjectId, ObjectIdentity};
use scandal::kernel::RowSet;
use scandal::kernel::group_by::PartialMerger;
use scandal_next::condition::Advice;
use scandal_next::plan::{Cell, Directory, Plan, Span};
use scandal_next::scan::{
    Config, LinkEstimate, Memory, Progress, Query, Scan, TopK, Wanted, Worker,
};
use scandal_next::seam::{Load, Object};
use static_assertions::assert_impl_all;
use vortex::aggregate_fn::fns::first::First;
use vortex::array::arrays::{PrimitiveArray, StructArray};
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::dtype::FieldNames;
use vortex::error::{VortexExpect, VortexResult, vortex_bail, vortex_err};
use vortex::session::VortexSession;

use super::readers::{AsyncPool, Bells, Readers, Reading};
use super::statistics::Summary;
use super::{Engine, ReaderScan};
use crate::duckdb::{DataChunkRef, TableInitInput};
use crate::native_io::{
    ClientContextPtr, DuckDbFileSystem, IoWait, Latch, NATIVE_IO_STATS, Polled, Snapshot, Waiting,
    WorkerWaitState,
};
use crate::registration::NextOpen;
use crate::scan_request::FileRows;
use crate::table_function::{ColumnAggregate, accepts_parallel, bind_output, write_aggregates};
use crate::{BindInput, cpp};

// Object numbers are embedded in every span. Do not transplant a plan
// into a different position in the object list.
type PlanKey = (u64, u32, String, Vec<String>);
pub(crate) struct PlanCache(S3FifoCache<PlanKey, (Snapshot, Arc<Plan>)>);

impl Default for PlanCache {
    fn default() -> Self {
        // Binds are infrequent. A single shard lets a wide schema use the
        // full metadata budget instead of rejecting plans above 4 MiB.
        Self(S3FifoCache::with_shards(64 << 20, 0, 1, 0))
    }
}

pub(super) struct Bound {
    pub plan: Arc<Plan>,
    pub(super) estimated_rows: u64,
    files: Arc<Files>,
    pub(super) query: Option<super::files::Query>,
    pub(super) facts: Vec<OnceLock<Summary>>,
}

fn memory(context: cpp::duckdb_client_context) -> (usize, Arc<Memory>) {
    let mut manager = 0;
    // SAFETY: bind and global init hold a live DuckDB context.
    let limit = unsafe { cpp::duckdb_vx_memory_limit(context, &raw mut manager) };
    let bytes = usize::try_from(limit).unwrap_or(usize::MAX);
    (bytes, Memory::shared(manager, bytes))
}

impl Bound {
    pub fn bind(
        open: &Arc<NextOpen>,
        cache: Option<&PlanCache>,
        input: BindInput<'_>,
        context: cpp::duckdb_client_context,
        allow_statistics: bool,
    ) -> VortexResult<Self> {
        if input.paths.is_empty() {
            vortex_bail!("expected at least one file")
        }
        let session = input.session.clone();
        // SAFETY: the filesystem and synchronous load end within this bind.
        let fs = unsafe { DuckDbFileSystem::new(context, session.clone()) };
        let current = super::files::Query::current(context);
        let path = &input.paths[0];
        let files = Arc::new(Files {
            entries: input.paths.iter().map(|path| Entry {
                identity: super::files::file_spec(path).identity,
                pinned: OnceLock::new(),
            }).collect(),
            open: Arc::clone(open),
            session: session.clone(),
            args: input.args.to_vec(),
            remote: input.remote,
        });
        let entry = &files.entries[0];
        let snapshot = fs.open_snapshot(ObjectId(0), &entry.identity)?;
        let mut miss = None;
        let mut hit = None;
        if let (Some(cache), Some(query)) = (cache, current)
            && snapshot.cacheable()
        {
            let key = (query.connection, 0, path.clone(), input.args.to_vec());
            if let Some((prior, plan)) = cache.0.get(&key)
                && prior == snapshot
            {
                hit = Some(Cell::ready(plan));
                #[cfg(feature = "_test-harness")]
                if let Some(edit) = crate::native_io::AFTER_PLAN_HIT.take() {
                    edit(path);
                }
            } else {
                miss = Some((key, snapshot.clone()));
            }
        }
        let root = match hit {
            Some(ready) => ready,
            None => files.footer(&fs, 0, snapshot.len())?,
        };
        assert!(entry.pinned.set(Ok((snapshot, root.clone()))).is_ok());
        let file = File {
            files: Arc::clone(&files),
            fs,
            start: Instant::now(),
            context: ClientContextPtr(context),
        };
        let latch = Arc::new(Latch::default());
        let wake = Arc::clone(&latch);
        let load = Load::with_bank(&root, &session, &[entry.name(0)], memory(context).1, move || {
            wake.wake_by_ref()
        });
        let read = |span| {
            if file.interrupted() {
                vortex_bail!("DuckDB query interrupted")
            }
            file.fetch(span)
        };
        let wait = || latch.wait_for_bind(|| file.interrupted());
        let first = if let (Some(cache), Some((key, version))) = (cache, miss) {
            load.run_cached(read, wait, |plan, weight| {
                version.validate(&file.context, path)?;
                Ok(cache.0.insert(key, (version, Arc::clone(plan)), weight, CacheTier::Data))
            })?
        } else {
            let first = load.run(read, wait)?;
            entry.validate(&file.context)?;
            first
        };
        let estimated_rows = first.rows().saturating_mul(input.paths.len() as u64);
        let directory = Arc::clone(&files);
        let plan = Directory::discover(Arc::clone(&first), input.paths.len(), move |index| {
            let (_, cell) = directory.entries[index].pinned.get()?.as_ref().ok()?;
            Some(cell.clone())
        })?;
        let query = current.filter(|_| allow_statistics);
        let columns = plan
            .dtype()
            .as_struct_fields_opt()
            .map_or(0, |s| s.nfields());
        let facts = (0..columns).map(|_| OnceLock::new()).collect();
        Ok(Self {
            plan,
            estimated_rows,
            files,
            query,
            facts,
        })
    }

    pub fn start(
        &self,
        input: &TableInitInput,
        output: &[u64],
        limit: Option<u64>,
    ) -> VortexResult<Engine> {
        let bind = input.bind_data();
        #[cfg(feature = "_test-harness")]
        if let Some(edit) = crate::native_io::BEFORE_SCAN.take() {
            edit(&self.files.entries[0].identity.location);
        }
        let (filter, advisory, emit, row_number) = bind_output(input, true, output, &[])?;
        let rows = if let Some(range) = bind.aggregate_rows() {
            if !self.plan.is_dense() || filter.filter.is_some() {
                vortex_bail!("aggregate slice needs a dense snapshot, replan the query");
            }
            let end = range.end.min(self.plan.rows());
            Some(RowSet::from_range(range.start.min(end)..end))
        } else {
            match filter.file_rows(self.plan.rows()) {
                FileRows::All => None,
                FileRows::None => Some(RowSet::empty()),
                FileRows::Some(rows) => Some(rows),
            }
        };
        // A limit hint recorded on the original GET counts rows, never states.
        let limit = limit.filter(|_| !bind.has_reduction());
        // DuckDB still checks advisory predicates. An unsupported hint is safe to discard.
        let wanted = match advisory.and_then(|expr| Advice::new(expr).ok()) {
            Some(advice) => {
                if cfg!(any(test, feature = "_test-harness")) {
                    NATIVE_IO_STATS.next_advice.fetch_add(1, Relaxed);
                }
                Wanted::Candidates(vec![advice])
            }
            None => limit.map_or(Wanted::All, Wanted::First),
        };
        let context = input.client_context();
        if let Some(query) = self.query {
            query.validate(context)?;
        }
        self.files.validate(&ClientContextPtr(context))?;
        let query = Query {
            rows,
            emit,
            filter: filter.filter,
            // MakeTableScan declares NO_ORDER. Wanted::First still selects
            // the prefix of matching rows before workers deliver it.
            ordered: false,
            wanted,
        };
        let output = if query.emit.is_scalar_aggregate() {
            // DuckDB ANY_VALUE may take any non-null value.
            let mut merger = PartialMerger::new(query.emit.aggregates(), |r| {
                accepts_parallel(r) || r.func().is::<First>()
            })?;
            let mut ctx = bind.session.create_execution_ctx();
            if let Some(partial) = query.metadata_partial(&self.plan, &mut ctx) {
                if cfg!(any(test, feature = "_test-harness")) {
                    NATIVE_IO_STATS.next_rows.fetch_add(1, Relaxed);
                    NATIVE_IO_STATS
                        .next_bytes
                        .fetch_add(partial.nbytes(), Relaxed);
                }
                merger.merge(&partial, &mut ctx)?;
                return Ok(Engine::Metadata(Metadata {
                    files: Arc::clone(&self.files),
                    context: ClientContextPtr(context),
                    columns: bind.aggregates().to_vec(),
                    values: Mutex::new(Some(merger.finish()?)),
                }));
            }
            Output::Scalar(Mutex::new(Reduction {
                active: 0,
                merger: Some(merger),
                columns: bind.aggregates().to_vec(),
            }))
        } else {
            Output::Rows(row_number)
        };
        let plan = self.execution_plan()?;
        let mut config = Config {
            workers: input.max_threads(),
            ..Config::new(bind.session.clone())
        };
        if let Some((name, descending, _, fetch)) = &bind.topk_zone_order
            && let Some(i) = self
                .plan
                .dtype()
                .as_struct_fields()
                .names()
                .iter()
                .position(|n| n == name.as_str())
        {
            config.top_k = Some(TopK {
                field: FieldOrdinal(i),
                descending: *descending,
                fetch: *fetch,
            });
        }
        // A chunk can be larger than one worker's share of the
        // whole input. Hand it out in independently drainable slices.
        let share = plan.rows().div_ceil(config.workers.max(1) as u64);
        config.batch_rows = usize::try_from(share)
            .unwrap_or(usize::MAX)
            .max(super::duckdb_vector_size());
        Host::new(
            context,
            Arc::clone(&self.files),
            bind.is_remote,
            output,
            |config| Scan::open(plan, query, config),
            config,
        )
        .map(Engine::Next)
    }
}

// Copies of the bind (including the two sides of a row-id join) share
// snapshot positions. A DuckDB execution context never lives in the bind.
struct Files {
    entries: Vec<Entry>,
    open: Arc<NextOpen>,
    session: VortexSession,
    args: Vec<String>,
    remote: bool,
}

struct Entry {
    identity: ObjectIdentity,
    pinned: OnceLock<VortexResult<(Snapshot, Cell<Arc<Plan>>)>>,
}

impl Entry {
    fn validate(&self, context: &ClientContextPtr) -> VortexResult<()> {
        if let Some(result) = self.pinned.get() {
            let (snapshot, _) = result.as_ref().map_err(Clone::clone)?;
            snapshot.validate(context, &self.identity.location)?;
        }
        Ok(())
    }

    fn name(&self, index: usize) -> Object {
        Object {
            name: self.identity.location.as_bytes().to_vec(),
            revision: index.to_le_bytes().to_vec(),
        }
    }
}

impl Files {
    fn footer(&self, fs: &DuckDbFileSystem, index: u32, len: u64) -> VortexResult<Cell<Arc<Plan>>> {
        let path = self.entries[index as usize].identity.location.to_string();
        let input = BindInput {
            paths: std::slice::from_ref(&path),
            args: &self.args,
            session: &self.session,
            remote: self.remote,
        };
        (self.open)(input, index, len, &|sidecar| fs.sidecar_size(sidecar))
    }

    fn validate(&self, context: &ClientContextPtr) -> VortexResult<()> {
        for entry in &self.entries {
            entry.validate(context)?;
        }
        Ok(())
    }
}

pub(crate) struct File {
    files: Arc<Files>,
    fs: DuckDbFileSystem,
    start: Instant,
    context: ClientContextPtr,
}

impl File {
    pub(super) fn now(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    pub(super) fn interrupted(&self) -> bool {
        // SAFETY: only called within bind, execution or a DuckDB-owned task.
        unsafe { cpp::duckdb_vx_interrupted(self.context.0) }
    }

    pub(super) fn fetch_read(&self, read: &scandal_next::scan::Read) -> VortexResult<ByteBuffer> {
        let span = read.span();
        if let Some(object) = read.object() {
            // The revision is a snapshot index in this execution, even for equal paths.
            let index = usize::from_le_bytes(
                object
                    .revision
                    .as_slice()
                    .try_into()
                    .map_err(|_| vortex_err!("unknown snapshot revision"))?,
            );
            if self
                .files
                .entries
                .get(index)
                .is_none_or(|entry| entry.identity.location.as_bytes() != object.name)
            {
                vortex_bail!("unknown snapshot {index}")
            }
            return self.fetch(Span {
                object: u32::try_from(index)?,
                ..span
            });
        }
        self.fetch(span)
    }

    pub(super) fn fetch(&self, span: Span) -> VortexResult<ByteBuffer> {
        let request = ByteRead::Range {
            byte_offset: span.offset,
            len_bytes: span.len,
            alignment: Alignment::new(64),
        };
        let Some(entry) = self.files.entries.get(span.object as usize) else {
            vortex_bail!("unknown file {}", span.object)
        };
        let id = ObjectId(span.object);
        let (snapshot, _) = entry.pinned.get_or_init(|| {
            let snapshot = self.fs.open_snapshot(id, &entry.identity)?;
            let footer = self.files.footer(&self.fs, span.object, snapshot.len())?;
            Ok((snapshot, footer))
        }).as_ref().map_err(Clone::clone)?;
        if span.len == 0 {
            return Ok(ByteBuffer::empty());
        }
        self.fs
            .read_snapshot(id, &entry.identity, request, snapshot)
            .map(|result| result.bytes.unwrap_host())
    }
}

pub(super) struct Metadata {
    files: Arc<Files>,
    context: ClientContextPtr,
    columns: Vec<ColumnAggregate>,
    values: Mutex<Option<Vec<vortex::scalar::Scalar>>>,
}

impl Metadata {
    pub(super) fn emit(&self, chunk: &mut DataChunkRef) -> VortexResult<ReaderScan> {
        let Some(values) = self.values.lock().take() else {
            return Ok(ReaderScan::Finished);
        };
        self.files.validate(&self.context)?;
        write_aggregates(&self.columns, values, chunk)?;
        Ok(ReaderScan::HaveMoreOutput)
    }
}

pub(super) struct Reduction {
    active: usize,
    merger: Option<PartialMerger>,
    columns: Vec<ColumnAggregate>,
}

/// Only an executing call can be between taking a partial and merging it.
/// A parked or abandoned worker owns no contribution.
struct Active<'a>(&'a Mutex<Reduction>);

impl<'a> Active<'a> {
    fn enter(shared: &'a Mutex<Reduction>) -> Option<Self> {
        let mut state = shared.lock();
        state.merger.as_ref()?;
        state.active += 1;
        Some(Self(shared))
    }
}

impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.lock().active -= 1;
    }
}

pub(super) enum Output {
    Scalar(Mutex<Reduction>),
    Rows(Option<usize>),
}

pub(super) struct Host {
    pub output: Output,
    pub reading: Readers,
    local: bool,
    validated: OnceLock<VortexResult<()>>,
}

pub(super) struct Local {
    // Withdraw a parked task before dropping the worker can notify its peers.
    wait: WorkerWaitState,
    worker: Worker,
    #[cfg(feature = "_test-harness")]
    thread: ThreadId,
}

assert_impl_all!(Local: Send);
assert_impl_all!(Host: Send, Sync);

impl Host {
    fn new(
        context: cpp::duckdb_client_context,
        files: Arc<Files>,
        remote: bool,
        output: Output,
        open: impl FnOnce(Config) -> VortexResult<Scan>,
        mut config: Config,
    ) -> VortexResult<Self> {
        let (limit, bank) = memory(context);
        config.memory = limit;
        config.bank = Some(bank);
        let file = File {
            // SAFETY: DuckDB drains the execution's readers before releasing the context.
            fs: unsafe { DuckDbFileSystem::new(context, files.session.clone()) },
            files,
            start: Instant::now(),
            context: ClientContextPtr(context),
        };
        // Workers read local files themselves, so there are no more reads than workers. Those that
        // take long go to DuckDB's async threads, if it has any.
        config.reads = config.workers.max(1);
        let mut pool = None;
        if remote {
            config.link = LinkEstimate::OBJECT_STORE;
        }
        // Reproduce the local trial without changing the device estimate or the production path.
        let trial = cfg!(feature = "_test-harness")
            && !remote
            && std::env::var_os("SCANDAL_TEST_LOCAL_ASYNC").is_some();
        if remote || trial {
            // SAFETY: DuckDB destroys the global state that holds this host before it releases the context.
            if let Some((tasks, threads)) = unsafe { AsyncPool::new(context) } {
                pool = Some(tasks);
                config.reads = threads + if trial { config.workers } else { 0 };
            }
        }
        config.objects = file.files.entries.iter().enumerate()
            .map(|(index, entry)| entry.name(index)).collect();
        let bells = Arc::new(Bells::new(config.workers.max(1)));
        let (all, one) = (Arc::clone(&bells), Arc::clone(&bells));
        config.notify = Arc::new(move || {
            for bell in &all.0 {
                bell.notify_all();
            }
        });
        // DuckDB runs a task again after each interrupt, until the pipeline ends for all.
        config.ring = Some(Arc::new(move |seat| {
            one.0[seat].notify_all();
        }));
        if pool.is_none() {
            let more = Arc::clone(&bells);
            config.reader = Arc::new(move || more.ring_one());
        }
        Ok(Self {
            local: !remote,
            reading: Readers::new(Reading::new(open(config)?, file, bells, pool)),
            output,
            validated: OnceLock::new(),
        })
    }

    pub fn local(&self) -> Local {
        Local {
            worker: self.reading.scan.worker(),
            wait: WorkerWaitState::default(),
            #[cfg(feature = "_test-harness")]
            thread: thread::current().id(),
        }
    }

    pub fn reduce(
        &self,
        shared: &Mutex<Reduction>,
        local: &mut Local,
        waiting: Waiting<'_>,
        chunk: &mut DataChunkRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ReaderScan> {
        let Some(active) = Active::enter(shared) else {
            return Ok(ReaderScan::Finished);
        };
        loop {
            match self.next(local, waiting, ctx.session()) {
                Polled::Ready(Some(batch)) => {
                    let array = batch?;
                    shared
                        .lock()
                        .merger
                        .as_mut()
                        .vortex_expect("active reduction")
                        .merge(&array, ctx)?;
                }
                Polled::Blocked(wait) => return Ok(ReaderScan::Blocked(wait)),
                Polled::Ready(None) => {
                    drop(active);
                    let mut state = shared.lock();
                    if state.active != 0 {
                        return Ok(ReaderScan::Finished);
                    }
                    let Some(merger) = state.merger.take() else {
                        return Ok(ReaderScan::Finished);
                    };
                    let values = merger.finish()?;
                    write_aggregates(&state.columns, values, chunk)?;
                    return Ok(ReaderScan::HaveMoreOutput);
                }
            }
        }
    }

    pub fn next(
        &self,
        local: &mut Local,
        waiting: Waiting<'_>,
        session: &VortexSession,
    ) -> Polled<VortexResult<ArrayRef>> {
        #[cfg(feature = "_test-harness")]
        if local.thread != thread::current().id() {
            local.thread = thread::current().id();
            NATIVE_IO_STATS.next_migrations.fetch_add(1, Relaxed);
        }
        drop(local.wait.withdraw());
        let Reading {
            scan, file, bells, ..
        } = &**self.reading;
        let bell = &bells.0[local.worker.seat()];
        loop {
            if file.interrupted() {
                scan.cancel(vortex_err!("DuckDB query interrupted"));
            }
            let epoch = bell.epoch();
            let progress = local.worker.step(|| file.now());
            self.reading.keep_reading();
            match progress {
                Err(error) => return Polled::Ready(Some(Err(error))),
                Ok(Progress::Done) => {
                    let result = self.validated.get_or_init(|| {
                        file.files.validate(&file.context)
                            .inspect_err(|e| scan.cancel(e.clone()))
                    });
                    return Polled::Ready(result.as_ref().err().cloned().map(Err));
                }
                Ok(Progress::Output(batch)) => {
                    // A LIMIT can stop the pipeline without asking for Done.
                    let index = if file.files.entries.len() == 1 {
                        0
                    } else {
                        (batch.start / Directory::STRIDE) as usize
                    };
                    if let Err(e) = file.files.entries[index].validate(&file.context) {
                        scan.cancel(e.clone());
                        return Polled::Ready(Some(Err(e)));
                    }
                    if cfg!(any(test, feature = "_test-harness")) {
                        NATIVE_IO_STATS
                            .next_bytes
                            .fetch_add(batch.array.nbytes(), Relaxed);
                        NATIVE_IO_STATS
                            .next_rows
                            .fetch_add(batch.array.len() as u64, Relaxed);
                    }
                    if matches!(self.output, Output::Rows(Some(_))) {
                        let ids = batch.positions();
                        let mut ctx = session.create_execution_ctx();
                        let array =
                            batch
                                .array
                                .execute::<StructArray>(&mut ctx)
                                .and_then(|array| {
                                    let len = array.len();
                                    let parts = array.into_data_parts();
                                    let names: FieldNames =
                                        std::iter::once("file_row_number".into())
                                            .chain(parts.struct_fields.names().iter().cloned())
                                            .collect();
                                    let mut fields =
                                        vec![PrimitiveArray::from_iter(ids).into_array()];
                                    fields.extend(parts.fields);
                                    Ok(StructArray::try_new(names, fields, len, parts.validity)?
                                        .into_array())
                                });
                        return Polled::Ready(Some(array));
                    }
                    return Polled::Ready(Some(Ok(batch.array)));
                }
                Ok(Progress::Idle) => {
                    // Without anything else to do it reads, unless tasks do and it can leave its thread.
                    let leaves = !self.local
                        && self.reading.has_tasks()
                        && matches!(waiting, Waiting::Park(_));
                    if !leaves && self.reading.read_one() {
                        continue;
                    }
                    if local.wait.wait(bell.waiter_at(epoch), waiting) {
                        return Polled::Blocked(IoWait::Parked);
                    }
                }
                Ok(Progress::Continue) => {
                    if self.local || !self.reading.has_tasks() {
                        self.reading.read_one();
                    }
                }
            }
        }
    }
}

#[cfg(test)]
#[test]
fn an_abandoned_call_cannot_hold_the_last_partial() -> VortexResult<()> {
    let shared = Mutex::new(Reduction {
        active: 0,
        merger: Some(PartialMerger::new(&[scandal::plan::AggRequest::row_count()], |_| true)?),
        columns: vec![],
    });
    let last = Active::enter(&shared).vortex_expect("first call");
    let fail = || -> VortexResult<()> {
        let _call = Active::enter(&shared).vortex_expect("second call");
        vortex_bail!("worker left before Done")
    };
    assert!(fail().is_err());
    assert_eq!(shared.lock().active, 1);
    drop(last);
    let mut state = shared.lock();
    assert_eq!(state.active, 0);
    assert_eq!(state.merger.take().vortex_expect("last").finish()?.len(), 1);
    drop(state);
    assert!(Active::enter(&shared).is_none());
    Ok(())
}
