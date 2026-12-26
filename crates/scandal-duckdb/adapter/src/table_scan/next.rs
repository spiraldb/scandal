// SPDX-License-Identifier: Apache-2.0
//! One DuckDB pipeline task owns a worker across callbacks, including blocked returns.

use std::sync::{Arc, OnceLock};
use std::sync::atomic::Ordering::Relaxed;
#[cfg(feature = "_test-harness")]
use std::thread::{self, ThreadId};
use std::time::Instant;

use parking_lot::Mutex;
use scandal::kernel::group_by::PartialMerger;
use scandal::ScanSessionExt;
use scandal::kernel::RowSet;
use scandal::io::{ByteRead, ObjectId, ObjectIdentity};
use scandal::sync::WaitQueue;
use scandal_next::condition::Advice;
use scandal_next::plan::{Cell, Plan, Span, Step};
use scandal_next::seam::{Object, load_many};
use scandal_next::scan::{Config, Engine, LinkEstimate, Progress, Query, Read, Scan, Wanted, Worker};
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
    ClientContextPtr, DuckDbFileSystem, DuckDbReadTask, IoWait, MAX_READ_TASKS, NATIVE_IO_STATS,
    Polled, SnapshotReader, Waiting, WorkerWaitState,
};
use crate::table_function::{ColumnAggregate, accepts_parallel, bind_output, write_aggregates};
use super::ReaderScan;
use crate::registration::NextOpen;
use crate::scan_request::FileRows;
use crate::{BindInput, ObjectReader, cpp};

pub(super) struct Bound {
    pub plan: Arc<Plan>,
    snapshots: Vec<(SnapshotReader, ObjectIdentity)>,
    pub(super) query: Option<super::files::Query>,
    pub(super) facts: Vec<OnceLock<Summary>>,
}

impl Bound {
    pub fn bind(open: &NextOpen, input: BindInput<'_>, context: cpp::duckdb_client_context, allow_statistics: bool) -> VortexResult<Self> {
        if input.paths.is_empty() { vortex_bail!("expected at least one file") }
        let session = input.session.clone();
        // SAFETY: the filesystem and synchronous load end within this bind.
        let fs = Arc::new(unsafe { DuckDbFileSystem::new(context, session.clone()) });
        let mut objects = Vec::new();
        let mut roots = Vec::new();
        for (index, path) in input.paths.iter().enumerate() {
            let object = u32::try_from(index)?;
            let len = fs.open_file(ObjectId(object), path)?;
            let file = BindInput { paths: std::slice::from_ref(path), ..input };
            roots.push(open(file, object, len, &|sidecar| fs.sidecar_size(sidecar))?);
            objects.push((fs.clone() as Arc<dyn ObjectReader>, super::files::file_spec(path).identity));
        }
        // Both sides of the row-id join use these same file boundaries and handles.
        let cell = if roots.len() == 1 {
            roots.remove(0)
        } else {
            Cell::read(roots, |roots| {
                let plans: Vec<_> = roots.map(|root| Arc::clone(&*root)).collect();
                Ok(Step::Ready(Arc::new(Plan::concat(plans[0].dtype().clone(), plans)?), 0))
            })
        };
        let file = File { objects, start: Instant::now(), context: ClientContextPtr(context) };
        let plan = load_many(&cell, &session, &file.named(), MAX_READ_TASKS, |span| {
            if file.interrupted() { vortex_bail!("DuckDB query interrupted") }
            file.fetch(span)
        })?;
        let mut snapshots = Vec::new();
        for (index, (_, identity)) in file.objects.iter().enumerate() {
            let snapshot = fs.snapshot(ObjectId(u32::try_from(index)?), identity)?
                .ok_or_else(|| vortex_err!("need a local file handle or a versioned object"))?;
            snapshots.push((snapshot, identity.clone()));
        }
        let query = allow_statistics.then(|| super::files::Query::current(context)).flatten();
        let columns = plan.dtype().as_struct_fields_opt().map_or(0, |s| s.nfields());
        let facts = (0..columns).map(|_| OnceLock::new()).collect();
        Ok(Self { plan: Arc::clone(&plan), snapshots, query, facts })
    }

    pub fn start(&self, input: &TableInitInput, output: &[u64], limit: Option<u64>) -> VortexResult<Host> {
        let bind = input.bind_data();
        let (filter, advisory, emit, row_number) = bind_output(input, true, output, &[])?;
        let rows = match filter.file_rows(self.plan.rows()) {
            FileRows::All => None,
            FileRows::None => Some(RowSet::empty()),
            FileRows::Some(rows) => Some(rows),
        };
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
        let output = if emit.is_scalar_aggregate() {
            // DuckDB ANY_VALUE may take any non-null value.
            let merger = PartialMerger::new(emit.aggregates(), |r| accepts_parallel(r) || r.func().is::<First>())?;
            Output::Scalar(Mutex::new(Reduction { active: 0, merger: Some(merger), columns: bind.aggregates.clone() }))
        } else { Output::Rows(row_number) };
        let query = Query { rows, emit, filter: filter.filter, ordered: limit.is_some(), wanted };
        let context = input.client_context();
        if let Some(query) = self.query {
            query.validate(context)?;
        }
        let plan = self.execution_plan()?;
        // SAFETY: DuckDB retires its async tasks before releasing this execution context.
        let objects = self.snapshots.iter().map(|(snapshot, identity)| {
            (unsafe { snapshot.for_execution(context) }, identity.clone())
        }).collect();
        let mut config = Config { workers: input.max_threads(), ..Config::new(bind.session.clone()) };
        // SAFETY: the context is live during global init.
        if unsafe { cpp::duckdb_vx_next_owner(context) } {
            config.engine = Engine::Owner;
        }
        Host::new(context, objects, bind.is_remote, output, |config| Scan::open(plan, query, config), config)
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
    progress: WaitQueue,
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
        context: cpp::duckdb_client_context, objects: Vec<(Arc<dyn ObjectReader>, ObjectIdentity)>,
        remote: bool, output: Output, open: impl FnOnce(Config) -> VortexResult<Scan>, mut config: Config,
    ) -> VortexResult<Self> {
        if let Some(budget) = config.session.scan_budget() {
            config.memory = budget.capacity_bytes();
        }
        let progress = WaitQueue::new();
        let wake = progress.clone();
        config.notify = Arc::new(move || { wake.notify_all(); });
        if remote {
            config.link = LinkEstimate::OBJECT_STORE;
        }
        let file = Arc::new(File { objects, start: Instant::now(), context: ClientContextPtr(context) });
        // A local read is made by the thread that is handed it.
        config.reads = if remote { MAX_READ_TASKS } else { config.workers };
        config.objects = file.named();
        Ok(Self { scan: open(config)?, output, file, progress, remote })
    }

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
        loop {
            if self.file.interrupted() {
                self.scan.cancel(vortex_err!("DuckDB query interrupted"));
            }
            let epoch = self.progress.epoch();
            let capacity = if self.remote { MAX_READ_TASKS } else { 1 };
            match local.worker.step(|| self.file.now(), capacity) {
                Err(error) => return Polled::Ready(Some(Err(error))),
                Ok(Progress::Done) => return Polled::Ready(None),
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
                    if local.wait.wait(self.progress.waiter_at(epoch), waiting) {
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
