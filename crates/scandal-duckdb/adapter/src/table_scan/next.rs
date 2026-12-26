// SPDX-License-Identifier: Apache-2.0
//! One DuckDB pipeline task owns a worker across callbacks, including blocked returns.

#[cfg(unix)]
use std::os::unix::fs::MetadataExt;
use std::sync::{Arc, OnceLock};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
#[cfg(feature = "_test-harness")]
use std::thread::{self, ThreadId};
use std::time::Instant;

use parking_lot::Mutex;
use scandal::budget::{CacheTier, S3FifoCache};
use scandal::kernel::group_by::PartialMerger;
use scandal::{FieldOrdinal, ScanSessionExt};
use scandal::kernel::RowSet;
use scandal::io::{ByteRead, ObjectId, ObjectIdentity};
use scandal::sync::WaitQueue;
use scandal_next::condition::Advice;
use scandal_next::plan::{Cell, Directory, Plan, Span};
use scandal_next::seam::{Object, load_many};
use scandal_next::scan::{Config, LinkEstimate, Progress, Query, Read, Scan, TopK, Wanted, Worker};
use static_assertions::assert_impl_all;
use vortex::aggregate_fn::fns::first::First;
use vortex::array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
use vortex::array::arrays::{PrimitiveArray, StructArray};
use vortex::dtype::FieldNames;
use vortex::session::VortexSession;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::error::{VortexExpect, VortexResult, vortex_bail, vortex_err};

use super::statistics::Summary;
use crate::duckdb::{DataChunkRef, TableInitInput};
use crate::native_io::{
    ClientContextPtr, Device, DuckDbFileSystem, DuckDbReadTask, IoWait, MAX_READ_TASKS, NATIVE_IO_STATS,
    Polled, SnapshotReader, Waiting, WorkerWaitState,
};
use crate::table_function::{ColumnAggregate, accepts_parallel, bind_output, write_aggregates};
use super::{Engine, FooterVersion, ReaderScan, is_remote_path};
use crate::registration::NextOpen;
use crate::scan_request::FileRows;
use crate::{BindInput, ObjectReader, cpp};

// Object numbers are embedded in every span. Do not transplant a plan
// into a different position in the object list.
type PlanKey = (u64, u32, String, Vec<String>);
type Revision = (FooterVersion, Option<(i64, i64)>);
pub(crate) struct PlanCache(S3FifoCache<PlanKey, (Revision, Arc<Plan>)>);

impl DuckDbFileSystem {
    // Local requires a handle already opened and authorized by DuckDB on
    // LocalFileSystem. Its Stats omits change time. Only use the path's
    // change time when it still names that same device and inode.
    fn plan_revision(&self, id: ObjectId, path: &str) -> VortexResult<Option<Revision>> {
        let Some(version) = self.current_version(id, is_remote_path(path))? else { return Ok(None) };
        #[cfg(unix)]
        if let FooterVersion::Local(file) = &version {
            let Ok(meta) = std::fs::metadata(path) else { return Ok(None) };
            if (meta.dev(), meta.ino()) != (file.dev, file.ino) { return Ok(None) }
            return Ok(Some((version, Some((meta.ctime(), meta.ctime_nsec())))));
        }
        Ok(Some((version, None)))
    }
}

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
    snapshots: Arc<[(SnapshotReader, ObjectIdentity)]>,
    pub(super) query: Option<super::files::Query>,
    pub(super) facts: Vec<OnceLock<Summary>>,
}

impl Bound {
    pub fn bind(open: &NextOpen, cache: Option<&PlanCache>, input: BindInput<'_>, context: cpp::duckdb_client_context, allow_statistics: bool) -> VortexResult<Self> {
        if input.paths.is_empty() { vortex_bail!("expected at least one file") }
        let session = input.session.clone();
        // SAFETY: the filesystem and synchronous load end within this bind.
        let fs = Arc::new(unsafe { DuckDbFileSystem::new(context, session.clone()) });
        let mut objects = Vec::new();
        let mut roots = Vec::new();
        let current = super::files::Query::current(context);
        let mut miss = None;
        for (index, path) in input.paths.iter().enumerate() {
            let object = u32::try_from(index)?;
            let len = fs.open_file(ObjectId(object), path)?;
            let file = BindInput { paths: std::slice::from_ref(path), ..input };
            let mut hit = None;
            if index == 0 && let (Some(cache), Some(query)) = (cache, current)
                && let Some(version) = fs.plan_revision(ObjectId(object), path)?
            {
                let key = (query.connection, object, path.clone(), input.args.to_vec());
                if let Some((prior, plan)) = cache.0.get(&key) && prior == version {
                    hit = Some(Cell::ready(plan));
                } else {
                    miss = Some((key, version));
                }
            }
            roots.push(match hit {
                Some(ready) => ready,
                None => open(file, object, len, &|sidecar| fs.sidecar_size(sidecar))?,
            });
            objects.push((fs.clone() as Arc<dyn ObjectReader>, super::files::file_spec(path).identity));
        }
        // Both sides of the row-id join use these same file boundaries and handles.
        let file = File { objects, start: Instant::now(), context: ClientContextPtr(context) };
        // Only the schema footer was loaded here. Charge its bytes to the cache.
        let read = AtomicUsize::new(0);
        let first = load_many(&roots[0], &session, &file.named(), MAX_READ_TASKS, |span| {
            if file.interrupted() { vortex_bail!("DuckDB query interrupted") }
            read.fetch_add(span.len as usize, Relaxed);
            file.fetch(span)
        })?;
        let weight = read.into_inner().max(1);
        let mut snapshots = Vec::new();
        for (index, (_, identity)) in file.objects.iter().enumerate() {
            let snapshot = fs.snapshot(ObjectId(u32::try_from(index)?), identity)?
                .ok_or_else(|| vortex_err!("need a local file handle or a versioned object"))?;
            snapshots.push((snapshot, identity.clone()));
        }
        if let (Some(cache), Some((key, version))) = (cache, miss) {
            if fs.plan_revision(ObjectId(0), &key.2)?.as_ref() != Some(&version) {
                vortex_bail!("file changed while reading its footer: {}", key.2)
            }
            cache.0.replace(key, (version, Arc::clone(&first)), weight, CacheTier::Data);
        }
        let estimated_rows = first.rows().saturating_mul(roots.len() as u64);
        let plan = Directory::from_first(Arc::clone(&first), roots)?;
        let query = current.filter(|_| allow_statistics);
        let columns = plan.dtype().as_struct_fields_opt().map_or(0, |s| s.nfields());
        let facts = (0..columns).map(|_| OnceLock::new()).collect();
        Ok(Self { plan, estimated_rows, snapshots: snapshots.into(), query, facts })
    }

    pub fn start(&self, input: &TableInitInput, output: &[u64], limit: Option<u64>) -> VortexResult<Engine> {
        let bind = input.bind_data();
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
        let query = Query { rows, emit, filter: filter.filter, ordered: limit.is_some(), wanted };
        let output = if query.emit.is_scalar_aggregate() {
            // DuckDB ANY_VALUE may take any non-null value.
            let mut merger = PartialMerger::new(query.emit.aggregates(), |r| accepts_parallel(r) || r.func().is::<First>())?;
            let mut ctx = bind.session.create_execution_ctx();
            if let Some(partial) = query.metadata_partial(&self.plan, &mut ctx) {
                if cfg!(any(test, feature = "_test-harness")) {
                    NATIVE_IO_STATS.next_rows.fetch_add(1, Relaxed);
                    NATIVE_IO_STATS.next_bytes.fetch_add(partial.nbytes(), Relaxed);
                }
                merger.merge(&partial, &mut ctx)?;
                return Ok(Engine::Metadata(Metadata {
                    columns: bind.aggregates().to_vec(), values: Mutex::new(Some(merger.finish()?)),
                }));
            }
            Output::Scalar(Mutex::new(Reduction { active: 0, merger: Some(merger), columns: bind.aggregates().to_vec() }))
        } else { Output::Rows(row_number) };
        let plan = self.execution_plan()?;
        // SAFETY: DuckDB retires its async tasks before releasing this execution context.
        let objects = self.snapshots.iter().map(|(snapshot, identity)| {
            (unsafe { snapshot.for_execution(context) }, identity.clone())
        }).collect();
        let mut config = Config { workers: input.max_threads(), ..Config::new(bind.session.clone()) };
        if let Some((name, descending, _, fetch)) = &bind.topk_zone_order
            && let Some(i) = self.plan.dtype().as_struct_fields().names().iter().position(|n| n == name.as_str()) {
            config.top_k = Some(TopK { field: FieldOrdinal(i), descending: *descending, fetch: *fetch });
        }
        // SAFETY: the context is live during global init.
        if unsafe { cpp::duckdb_vx_next_cursor(context) } {
            config.engine = scandal_next::scan::Engine::Cursor;
        } else if unsafe { cpp::duckdb_vx_next_owner(context) } {
            config.engine = scandal_next::scan::Engine::Owner;
        }
        Host::new(context, objects, self.snapshots.clone(), bind.is_remote, output, |config| {
            Scan::open_files(plan, query, config, |reason| eprintln!("cursor fallback to owner: {reason}"))
        }, config).map(Engine::Next)
    }
}

pub(crate) struct File {
    objects: Vec<(Arc<dyn ObjectReader>, ObjectIdentity)>,
    start: Instant,
    context: ClientContextPtr,
}

impl File {
    /// Each object as a device knows it. Its position is its revision: each handle pins its own
    /// snapshot, even for repeated opens of a path.
    fn named(&self) -> Vec<Object> {
        self.objects.iter().enumerate().map(|(index, (_, identity))| Object {
            name: identity.location.as_bytes().to_vec(),
            revision: index.to_le_bytes().to_vec(),
        }).collect()
    }

    fn now(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    fn interrupted(&self) -> bool {
        // SAFETY: only called within bind, execution or a DuckDB-owned task.
        unsafe { cpp::duckdb_vx_interrupted(self.context.0) }
    }

    pub(crate) fn read(&self, read: Read) {
        let result = self.fetch(read.span());
        read.complete(self.now(), result);
    }

    fn fetch(&self, span: Span) -> VortexResult<ByteBuffer> {
        let request = ByteRead::Range {
            byte_offset: span.offset, len_bytes: span.len, alignment: Alignment::new(64),
        };
        let Some((reader, identity)) = self.objects.get(span.object as usize) else {
            vortex_bail!("unknown file {}", span.object)
        };
        reader.read(ObjectId(span.object), identity, request).map(|result| result.bytes.unwrap_host())
    }
}

pub(super) struct Metadata {
    columns: Vec<ColumnAggregate>,
    values: Mutex<Option<Vec<vortex::scalar::Scalar>>>,
}

impl Metadata {
    pub(super) fn emit(&self, chunk: &mut DataChunkRef) -> VortexResult<ReaderScan> {
        let Some(values) = self.values.lock().take() else { return Ok(ReaderScan::Finished) };
        write_aggregates(&self.columns, values, chunk)?;
        Ok(ReaderScan::HaveMoreOutput)
    }
}

pub(super) struct Reduction {
    active: usize,
    merger: Option<PartialMerger>,
    columns: Vec<ColumnAggregate>,
}

pub(super) enum Output {
    Scalar(Mutex<Reduction>),
    Rows(Option<usize>),
}

pub(super) struct Host {
    pub output: Output,
    pub scan: Scan,
    file: Arc<File>,
    /// The device of the query, which does the reads of the new engine. It goes after the scan.
    device: Option<Arc<Device>>,
    snapshots: Arc<[(SnapshotReader, ObjectIdentity)]>,
    validated: OnceLock<VortexResult<()>>,
    /// Where each worker waits, so that a ring wakes no other.
    bells: Arc<[WaitQueue]>,
    remote: bool,
}

pub(super) struct Local {
    // Withdraw a parked task before dropping the worker can notify its peers.
    wait: WorkerWaitState,
    worker: Worker,
    reducing: bool,
    #[cfg(feature = "_test-harness")]
    thread: ThreadId,
}

assert_impl_all!(Local: Send);
assert_impl_all!(Host: Send, Sync);

impl Host {
    fn new(
        context: cpp::duckdb_client_context, objects: Vec<(Arc<dyn ObjectReader>, ObjectIdentity)>, snapshots: Arc<[(SnapshotReader, ObjectIdentity)]>,
        remote: bool, output: Output, open: impl FnOnce(Config) -> VortexResult<Scan>, mut config: Config,
    ) -> VortexResult<Self> {
        let use_device = config.engine != scandal_next::scan::Engine::Present;
        if let Some(budget) = config.session.scan_budget() {
            config.memory = budget.capacity_bytes();
        } else if use_device {
            // DuckDB does not count what a scan holds. A quarter of its `memory_limit` is left
            // to the scans of a query until its buffer manager lends them their bytes.
            // SAFETY: the context is live during global init.
            let limit = unsafe { cpp::duckdb_vx_memory_limit(context) };
            config.memory = usize::try_from(limit / 4).unwrap_or(usize::MAX);
        }
        if remote {
            config.link = LinkEstimate::OBJECT_STORE;
        }
        let file = Arc::new(File { objects, start: Instant::now(), context: ClientContextPtr(context) });
        // This limits bank slots. Only the present engine hands reads to step.
        config.reads = if remote { MAX_READ_TASKS } else { config.workers };
        config.objects = file.named();
        let mut device = None;
        if use_device {
            // Idle workers read local files themselves. More readers have to earn their
            // place, or they take the cores of the workers. Nobody else reads a remote file.
            let cursor = config.engine == scandal_next::scan::Engine::Cursor;
            let readers = if cursor && !remote { 1 } else { config.reads.max(1) };
            let query = super::files::Query::current(context).map(super::files::Query::key);
            // SAFETY: DuckDB destroys the global state that holds this host, and with it the
            // device, before it releases the context of the query.
            let of_query = unsafe { Device::of_query(query, context, config.session.clone(), config.reads.max(1), readers, config.memory) }?;
            config.bank = Some(of_query.bank());
            config.objects = snapshots.iter().map(|(snapshot, identity)| Object {
                name: identity.location.as_bytes().to_vec(),
                revision: snapshot.revision(),
            }).collect();
            device = Some(of_query);
        }
        let bells: Arc<[WaitQueue]> = (0..config.workers.max(1)).map(|_| WaitQueue::new()).collect();
        let (all, one) = (bells.clone(), bells.clone());
        config.notify = Arc::new(move || for bell in all.iter() { bell.notify_all(); });
        // DuckDB runs a task again after each interrupt, until the pipeline ends for all.
        config.ring = Some(Arc::new(move |seat| { one[seat].notify_all(); }));
        Ok(Self { scan: open(config)?, output, file, device, bells, remote, snapshots, validated: OnceLock::new() })
    }

    /// The clock of the query's device, which every scan of its bank steps on.
    fn now(&self) -> u64 { self.device.as_ref().map_or_else(|| self.file.now(), |device| device.now()) }

    pub fn local(&self) -> Local {
        Local {
            worker: self.scan.worker(),
            reducing: false,
            wait: WorkerWaitState::default(),
            #[cfg(feature = "_test-harness")]
            thread: thread::current().id(),
        }
    }

    /// A worker between step and merge still owns a contribution, even
    /// after another worker has seen Done. Count it across blocked returns.
    pub fn reduce(&self, shared: &Mutex<Reduction>, local: &mut Local, waiting: Waiting<'_>, chunk: &mut DataChunkRef, ctx: &mut ExecutionCtx) -> VortexResult<ReaderScan> {
        if !local.reducing {
            let mut state = shared.lock();
            if state.merger.is_none() { return Ok(ReaderScan::Finished) }
            state.active += 1;
            local.reducing = true;
        }
        loop {
            match self.next(local, waiting, ctx.session()) {
                Polled::Ready(Some(batch)) => {
                    let array = batch?;
                    shared.lock().merger.as_mut().vortex_expect("active reduction").merge(&array, ctx)?;
                }
                Polled::Blocked(wait) => return Ok(ReaderScan::Blocked(wait)),
                Polled::Ready(None) => {
                    local.reducing = false;
                    let mut state = shared.lock();
                    state.active -= 1;
                    if state.active != 0 { return Ok(ReaderScan::Finished) }
                    let values = state.merger.take().vortex_expect("last worker").finish()?;
                    write_aggregates(&state.columns, values, chunk)?;
                    return Ok(ReaderScan::HaveMoreOutput);
                }
            }
        }
    }

    pub fn next(&self, local: &mut Local, waiting: Waiting<'_>, session: &VortexSession) -> Polled<VortexResult<ArrayRef>> {
        #[cfg(feature = "_test-harness")]
        if local.thread != thread::current().id() {
            local.thread = thread::current().id();
            NATIVE_IO_STATS.next_migrations.fetch_add(1, Relaxed);
        }
        drop(local.wait.withdraw());
        let bell = &self.bells[local.worker.seat()];
        loop {
            if self.file.interrupted() {
                self.scan.cancel(vortex_err!("DuckDB query interrupted"));
            }
            let epoch = bell.epoch();
            let capacity = if self.remote { MAX_READ_TASKS } else { 1 };
            match local.worker.step(|| self.now(), capacity) {
                Err(error) => return Polled::Ready(Some(Err(error))),
                Ok(Progress::Done) => {
                    let result = self.validated.get_or_init(|| {
                        self.snapshots.iter().try_for_each(|(snapshot, _)| snapshot.validate())
                            .inspect_err(|e| self.scan.cancel(e.clone()))
                    });
                    return Polled::Ready(result.as_ref().err().cloned().map(Err))
                }
                Ok(Progress::Output(batch)) => {
                    if cfg!(any(test, feature = "_test-harness")) {
                        NATIVE_IO_STATS.next_bytes.fetch_add(batch.array.nbytes(), Relaxed);
                        NATIVE_IO_STATS.next_rows.fetch_add(batch.array.len() as u64, Relaxed);
                    }
                    if matches!(self.output, Output::Rows(Some(_))) {
                        let ids = batch.positions();
                        let mut ctx = session.create_execution_ctx();
                        let array = batch.array.execute::<StructArray>(&mut ctx).and_then(|array| {
                            let len = array.len();
                            let parts = array.into_data_parts();
                            let names: FieldNames = std::iter::once("file_row_number".into())
                                .chain(parts.struct_fields.names().iter().cloned()).collect();
                            let mut fields = vec![PrimitiveArray::from_iter(ids).into_array()];
                            fields.extend(parts.fields);
                            Ok(StructArray::try_new(names, fields, len, parts.validity)?.into_array())
                        });
                        return Polled::Ready(Some(array));
                    }
                    return Polled::Ready(Some(Ok(batch.array)));
                }
                Ok(Progress::Continue) => {}
                Ok(Progress::Idle) => {
                    if self.device.as_ref().is_some_and(|device| device.try_read()) {
                        continue;
                    }
                    if local.wait.wait(bell.waiter_at(epoch), waiting) {
                        return Polled::Blocked(IoWait::Parked);
                    }
                }
                Ok(Progress::Reads(reads)) if self.remote => {
                    let tasks = reads.into_iter()
                        .map(|read| DuckDbReadTask::next(self.file.clone(), read))
                        .collect();
                    NATIVE_IO_STATS.blocked_on_reads.fetch_add(1, Relaxed);
                    return Polled::Blocked(IoWait::Reads(tasks));
                }
                Ok(Progress::Reads(reads)) => {
                    if cfg!(any(test, feature = "_test-harness")) {
                        NATIVE_IO_STATS.inline_reads.fetch_add(reads.len() as u64, Relaxed);
                    }
                    for read in reads {
                        self.file.read(read);
                    }
                }
            }
        }
    }
}
