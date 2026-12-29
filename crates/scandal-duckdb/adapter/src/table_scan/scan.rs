// SPDX-License-Identifier: Apache-2.0
//! One DuckDB pipeline task owns a worker across callbacks, including blocked returns.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, OnceLock, mpsc};
use std::task::Wake;
#[cfg(feature = "_test-harness")]
use std::thread::{self, ThreadId};
use std::time::Instant;

use crate::convert::join_filter;
use crate::duckdb::{BindResultRef, Value};
use parking_lot::{Mutex, RwLock, RwLockWriteGuard};
use scandal::condition::Advice;
use scandal::files::{FileOps, Reader};
use scandal::format::{Formats, Lookup, Source, Table, cache_args};
use scandal::kernel::RowSet;
use scandal::kernel::group_by::PartialMerger;
use scandal::operator::scan::ColumnFacts;
use scandal::plan::{Cell, Directory, Plan, Span};
use scandal::scan::{Config, LinkEstimate, Memory, Progress, Query, Scan, Wanted, Worker};
use scandal::seam::Load;
use scandal::values::Store;
use static_assertions::assert_impl_all;
use vortex::aggregate_fn::fns::first::First;
use vortex::array::ExecutionCtx;
use vortex::array::arrays::{PrimitiveArray, StructArray};
use vortex::array::scalar::Scalar;
use vortex::array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex::buffer::{BufferAllocatorRef, ByteBuffer};
use vortex::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex::error::{VortexResult, vortex_bail, vortex_err};
use vortex::session::VortexSession;

use super::readers::{AsyncPool, Bells, Readers, Reading};
use super::reduction::Reduction;
use super::{Cardinality, Engine, ReaderScan};
use crate::duckdb::{DataChunkRef, TableInitInput};
use crate::native_io::{
    ClientContextPtr, FsFile, Latch, NATIVE_IO_STATS, Polled, SharedLocalFsFile, Snapshot, Waiting,
    WorkerWaitState,
};
use crate::scan_request::FileRows;
use crate::table_function::{ColumnAggregate, accepts_parallel, bind_output, write_aggregates};
use crate::{BindInput, DuckDbAllocator, cpp};
mod lookup;

pub(super) struct Bound {
    deferred: Option<Arc<dyn Table>>,
    metadata: Option<Arc<Files>>,
    pub plan: Arc<Plan>,
    pub(super) rows: Cardinality,
    files: Arc<Files>,
    pub(super) query: Option<super::files::Query>,
    pub(super) facts: Vec<OnceLock<ColumnFacts>>,
}

fn memory(context: cpp::duckdb_client_context) -> (usize, Arc<Memory>) {
    let mut manager = 0;
    // SAFETY: bind and global init hold a live DuckDB context.
    let limit = unsafe { cpp::duckdb_vx_memory_limit(context, &raw mut manager) };
    let bytes = usize::try_from(limit).unwrap_or(usize::MAX);
    (
        bytes,
        Memory::shared_accounted(manager, bytes, crate::allocator::Account::new(context)),
    )
}

fn connection_store(context: cpp::duckdb_client_context, limit: usize) -> VortexResult<Arc<Store>> {
    type Slot = OnceLock<Arc<Store>>;
    unsafe extern "C-unwind" fn create() -> cpp::duckdb_vx_data {
        crate::duckdb::Data::from(Box::<Slot>::default()).into_ptr()
    }
    // SAFETY: DuckDB owns the slot until this client context closes. Its
    // initialization and all other accesses through the pointer are shared.
    let slot = unsafe {
        cpp::duckdb_vx_connection_store(context, Some(create))
            .cast::<Slot>()
            .as_ref()
    }
    .ok_or_else(|| vortex_err!("cannot initialize DuckDB metadata store"))?;
    Ok(Arc::clone(slot.get_or_init(|| {
        Store::with_workers(
            limit,
            vortex_utils::parallelism::get_available_parallelism().unwrap_or(1),
        )
    })))
}

pub(super) fn now() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    u64::try_from(START.get_or_init(Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

impl Bound {
    pub(super) fn cardinality(&self) -> Cardinality {
        if self.query.is_some() {
            self.plan
                .cardinality(&self.files.session)
                .unwrap_or(self.rows)
        } else {
            self.rows
        }
    }

    pub(super) fn revision(&self) -> Option<Vec<u8>> {
        if matches!(self.files.format, Source::Table(_)) {
            return None;
        }
        Some(
            self.files
                .snapshot(0)
                .ok()?
                .revision(self.query?.connection),
        )
    }

    pub fn bind(
        format: &Source,
        formats: &Formats,
        result: &BindResultRef,
        input: BindInput<'_>,
        context: cpp::duckdb_client_context,
        allow_statistics: bool,
    ) -> VortexResult<Self> {
        let session = input.session.clone();
        let current = super::files::Query::current(context);
        let options = format.parse_encoded(input.args)?;
        let format = format.bind(&options)?;
        let args = cache_args(&options);
        let (limit, bank) = memory(context);
        let store = connection_store(context, limit)?;
        #[cfg(feature = "_test-harness")]
        NATIVE_IO_STATS
            .first_store
            .get_or_init(|| Arc::downgrade(&store));
        let files = Arc::new(Files {
            store,
            footers: input.paths.iter().map(|_| OnceLock::new()).collect(),
            list: scandal::files::Files::new(input.paths.to_vec(), |p| {
                scandal::files::object_name(p.as_bytes(), &args)
            }),
            format,
            formats: formats.clone(),
            session: session.clone(),
            remote: input.remote,
        });
        if input.paths.is_empty() {
            let dtype = DType::Struct(
                StructFields::new(
                    ["empty"].into_iter().collect(),
                    vec![DType::Bool(Nullability::Nullable)],
                ),
                Nullability::NonNullable,
            );
            return Ok(Self {
                deferred: None,
                metadata: None,
                plan: Arc::new(Plan::concat(dtype, vec![])?),
                rows: Cardinality::Estimate(0),
                files,
                query: None,
                facts: vec![OnceLock::new()],
            });
        }
        let link = files.link();
        let file = File::new(Arc::clone(&files), context);
        if let Source::Table(table) = &files.format {
            let [path] = input.paths else {
                vortex_bail!("{} expects a single location", table.name());
            };
            let open = table.open(path, &options, formats, &session, link)?;
            let (table, metadata) = open.run(&file)?;
            if let Lookup::Ready(plan) = table.plan(None)? {
                let files = files.for_plan(&plan)?;
                let rows = table
                    .count()
                    .or_else(|| plan.cardinality(&session))
                    .unwrap_or(Cardinality::Estimate(0));
                let mut bound = Self::new(files, plan, rows, current.filter(|_| allow_statistics));
                bound.metadata = metadata;
                return Ok(bound);
            }
            let plan = Arc::new(Plan::concat(table.dtype().clone(), vec![])?);
            return Ok(Self {
                rows: table.count().unwrap_or(Cardinality::Estimate(1)),
                deferred: Some(table),
                metadata,
                plan,
                files,
                query: None,
                facts: vec![],
            });
        }
        // SAFETY: the bind result and its values live until this call returns.
        let union = unsafe { cpp::duckdb_vx_union_by_name(result.as_ptr()) };
        let file = Arc::new(file);
        let open = {
            let file = Arc::clone(&file);
            move |i| file.bind_footer(i, Arc::clone(&bank), link)
        };
        let n = input.paths.len();
        let mut ctx = ExecutionCtx::new(session);
        let directory = Arc::clone(&files);
        // Each typed column is its name followed by one value per file.
        // DuckDB owns the Values until bind returns.
        let value = |i| unsafe {
            let ptr = cpp::duckdb_vx_file_constant(result.as_ptr(), i);
            (!ptr.is_null()).then(|| Value::borrow(ptr))
        };
        let mut columns = Vec::new();
        let mut pos = 0;
        while let Some(name) = value(pos) {
            pos += 1;
            let values = (pos..pos + input.paths.len())
                .map(|i| {
                    Scalar::try_from(value(i).ok_or_else(|| vortex_err!("short partition column"))?)
                })
                .collect::<VortexResult<Vec<_>>>()?;
            columns.push((name.as_string().to_string(), values));
            pos += input.paths.len();
        }
        let plan = if union {
            Directory::union(
                file.parallel((0..n).collect(), open)?,
                columns,
                &mut ctx,
                scandal::plan::Names::AsciiInsensitive,
            )?
        } else {
            let plans = file.parallel(Directory::sample(n).collect(), open)?;
            Directory::with_columns(
                plans,
                n,
                move |index| directory.footers[index].get().cloned(),
                columns,
                &mut ctx,
                scandal::plan::Names::AsciiInsensitive,
            )?
        };
        let estimated_rows = plan
            .cardinality(&files.session)
            .map_or(0, Cardinality::rows);
        let query = current.filter(|_| allow_statistics);
        Ok(Self::new(files, plan, estimated_rows.into(), query))
    }

    fn new(
        files: Arc<Files>,
        plan: Arc<Plan>,
        rows: Cardinality,
        query: Option<super::files::Query>,
    ) -> Self {
        let columns = plan
            .dtype()
            .as_struct_fields_opt()
            .map_or(0, |s| s.nfields());
        let facts = (0..columns).map(|_| OnceLock::new()).collect();
        Self {
            deferred: None,
            metadata: None,
            plan,
            rows,
            files,
            query,
            facts,
        }
    }

    fn directory(
        &self,
        context: cpp::duckdb_client_context,
        predicate: Option<&vortex::expr::BoundExpression>,
    ) -> VortexResult<(Arc<Files>, Arc<Plan>)> {
        let Some(table) = &self.deferred else {
            return Ok((Arc::clone(&self.files), Arc::clone(&self.plan)));
        };
        let file = File::new(Arc::clone(&self.files), context);
        let (plan, _) = table.plan(predicate)?.run(&file)?;
        Ok((self.files.for_plan(&plan)?, plan))
    }

    // Addresses are valid only within this complete, unpruned snapshot.
    pub(super) fn pin_positions(
        &mut self,
        context: cpp::duckdb_client_context,
    ) -> VortexResult<()> {
        (self.files, self.plan) = self.directory(context, None)?;
        self.deferred = None;
        let file = File::new(Arc::clone(&self.files), context);
        for i in 0..self.files.list.locations.len() {
            if self.files.list.version(i).is_none() {
                if let Source::File(reader) = &self.files.format {
                    reader.check(&self.files.list.locations[i])?.run(&file)?;
                }
                file.fetch(
                    Span {
                        object: u32::try_from(i)?,
                        offset: 0,
                        len: 0,
                    },
                    &mut Reader::default(),
                )?;
            }
        }
        self.files.validate(&file.context)
    }

    fn config(&self, files: &Files, context: cpp::duckdb_client_context, workers: usize) -> Config {
        let (memory, bank) = memory(context);
        Config {
            workers,
            reads: workers.max(1),
            memory,
            bank: Some(bank),
            store: Some(Arc::clone(&files.store)),
            objects: scandal::scan::Sources::Pinned(Arc::clone(&files.list.pinned)),
            clock: now,
            ..Config::new(files.session.clone())
        }
    }

    pub fn start(
        &self,
        input: &TableInitInput,
        output: &[u64],
        limit: Option<u64>,
        ordered: bool,
    ) -> VortexResult<Engine> {
        let bind = input.bind_data();
        #[cfg(feature = "_test-harness")]
        if let Some(edit) = crate::native_io::BEFORE_SCAN.take() {
            edit(self.files.list.locations.first().map_or("", String::as_str));
        }
        let (filter, advisory, emit, row_number) = bind_output(input, true, output, &[])?;
        let context = input.client_context();
        // DuckDB may fetch payloads with a second GET that has different
        // predicates. Both must number files in the same complete snapshot.
        let predicate = if row_number.is_some() {
            None
        } else {
            filter.filter.as_ref()
        };
        let (files, plan) = self.directory(context, predicate)?;
        let rows = if let Some(range) = bind.aggregate_rows() {
            if !plan.is_dense() || filter.filter.is_some() {
                vortex_bail!("aggregate slice needs a dense snapshot, replan the query");
            }
            let end = range.end.min(plan.rows());
            Some(RowSet::from_range(range.start.min(end)..end))
        } else {
            match filter.file_rows(plan.rows()) {
                FileRows::All => None,
                FileRows::None => Some(RowSet::empty()),
                FileRows::Some(rows) => Some(rows),
            }
        };
        // A limit hint recorded on the original GET counts rows, never states.
        let rows = match &bind.positions {
            Some(positions) => Some(
                positions.intersect(&rows.unwrap_or_else(|| RowSet::from_range(0..plan.rows()))),
            ),
            None => rows,
        };
        let limit = limit.filter(|_| !bind.has_reduction());
        // DuckDB still checks advisory predicates, so an unsupported hint is safe to discard.
        // Its check may drop rows, so a limit must not end the scan before it.
        // Beside Top-N the hint is DuckDB's own bound on the same order.
        let wanted = if let Some(top) = &bind.top_n
            && limit.is_none()
        {
            Wanted::TopN(top.bind(bind)?)
        } else if let Some(expr) = advisory {
            Advice::new(expr).map_or(Wanted::All, |advice| {
                if cfg!(any(test, feature = "_test-harness")) {
                    NATIVE_IO_STATS.scan_advice.fetch_add(1, Relaxed);
                }
                Wanted::Candidates(vec![advice.with_integer_lookup(join_filter::bitmap)])
            })
        } else {
            limit.map_or(Wanted::All, Wanted::First)
        };

        if let Some(query) = self.query {
            query.validate(context)?;
        }
        files.validate(&ClientContextPtr(context))?;
        let query = Query {
            rows,
            emit,
            filter: filter.filter,
            ordered: ordered && !bind.has_reduction() && !matches!(wanted, Wanted::TopN(_)),
            wanted,
        };
        let output = if query.emit.is_scalar_aggregate() {
            // DuckDB ANY_VALUE may take any non-null value.
            let mut merger = PartialMerger::new(query.emit.aggregates(), |r| {
                accepts_parallel(r) || r.func().is::<First>()
            })?;
            let mut ctx = bind.session.create_execution_ctx();
            if let Some(partial) = query.metadata_partial(&plan, &mut ctx) {
                if cfg!(any(test, feature = "_test-harness")) {
                    NATIVE_IO_STATS.scan_rows.fetch_add(1, Relaxed);
                    NATIVE_IO_STATS
                        .scan_bytes
                        .fetch_add(partial.nbytes(), Relaxed);
                }
                merger.merge(&partial, &mut ctx)?;
                return Ok(Engine::Metadata(Metadata {
                    files: Arc::clone(&files),
                    context: ClientContextPtr(context),
                    columns: bind.aggregates().to_vec(),
                    values: Mutex::new(Some(merger.finish()?)),
                }));
            }
            Output::Scalar(Reduction::new(merger, bind.aggregates().to_vec()))
        } else {
            Output::Rows(row_number)
        };

        let mut config = self.config(&files, context, input.max_threads());
        // ArrayExporter drains a projection over as many DataChunks as it
        // takes. Only bound the scan handoff when the next vector can
        // change which rows are needed, or when delivering aggregate states.
        if !matches!(query.wanted, Wanted::All | Wanted::Candidates(_))
            || !matches!(
                query.emit,
                scandal::plan::Emit::Project(_) | scandal::plan::Emit::Unnest(_)
            )
        {
            config.batch_rows = super::duckdb_vector_size();
        }
        Host::new(
            context,
            Arc::clone(&files),
            bind.is_remote,
            output,
            |config| Scan::open(plan, query, config),
            config,
        )
        .map(Engine::Scan)
    }
}

// Copies of the bind (including the two sides of a row-id join) share
// snapshot positions. A DuckDB execution context never lives in the bind.
pub(crate) struct Files {
    list: scandal::files::Files<String, Snapshot>,
    footers: Vec<OnceLock<Cell<Arc<Plan>>>>,
    format: Source,
    formats: Formats,
    session: VortexSession,
    store: Arc<Store>,
    remote: bool,
}

impl Files {
    fn snapshot(&self, index: usize) -> VortexResult<&Snapshot> {
        self.list
            .version(index)
            .ok_or_else(|| vortex_err!("no version after opening object {index}"))
    }

    fn publish(&self, i: usize) -> VortexResult<()> {
        self.list.publish(i, self.snapshot(i)?.position_revision());
        Ok(())
    }

    fn check(&self, index: usize, context: &ClientContextPtr) -> VortexResult<()> {
        if self.list.version(index).is_some_and(Snapshot::local) {
            let version = Snapshot::check_local(context, &self.list.locations[index])?;
            self.list.pin(index, version)?;
        }
        Ok(())
    }

    fn validate_positions(&self, context: &ClientContextPtr) -> VortexResult<()> {
        for (i, path) in self.list.locations.iter().enumerate() {
            if self.snapshot(i)?.local() {
                self.check(i, context)?;
            } else {
                self.list.pin(i, Snapshot::open(context, path)?.1)?;
            }
        }
        Ok(())
    }

    fn validate(&self, context: &ClientContextPtr) -> VortexResult<()> {
        (0..self.list.locations.len()).try_for_each(|i| self.check(i, context))
    }
}

pub(crate) struct File {
    // One slot per pipeline worker. A read guard pins the descriptor
    // across pread. Drop a displaced descriptor before opening its successor.
    handles: Vec<RwLock<Option<(u32, SharedLocalFsFile)>>>,
    files: Arc<Files>,
    allocator: BufferAllocatorRef,
    context: ClientContextPtr,
}

struct Drain(AsyncPool);

impl Drop for Drain {
    fn drop(&mut self) {
        self.0.drain()
    }
}

impl File {
    fn new(files: Arc<Files>, context: cpp::duckdb_client_context) -> Self {
        Self {
            allocator: DuckDbAllocator::session_read(&files.session),
            handles: Vec::new(),
            context: ClientContextPtr(context),
            files,
        }
    }

    fn size(&self, reader: &mut Reader<FsFile>) -> VortexResult<u64> {
        self.fetch(
            Span {
                object: 0,
                offset: 0,
                len: 0,
            },
            reader,
        )?;
        Ok(self.files.snapshot(0)?.len())
    }

    fn footer(&self, index: u32) -> VortexResult<Cell<Arc<Plan>>> {
        let files = &self.files;
        let Source::File(format) = &files.format else {
            vortex_bail!("expected a file reader");
        };
        let i = index as usize;
        format.check(&files.list.locations[i])?.run(self)?;
        let len = files.snapshot(i)?.len();
        let tail = if files.remote {
            Span::first(index, len, files.list.locations.len(), files.link())
        } else {
            Span::trailer(index, len)
        };
        Ok(format.open(tail, &files.session))
    }

    fn bind_footer(
        &self,
        i: usize,
        bank: Arc<Memory>,
        link: LinkEstimate,
    ) -> VortexResult<Arc<Plan>> {
        let files = &self.files;
        let object = u32::try_from(i)?;
        let mut reader = Reader::default();
        self.fetch(
            Span {
                object,
                offset: 0,
                len: 0,
            },
            &mut reader,
        )?;
        let root = self.footer(object)?;
        let latch = Arc::new(Latch::default());
        let wake = Arc::clone(&latch);
        let load = Load::with_bank(&root, &files.session, &[], bank, move || wake.wake_by_ref());
        let read = |span| {
            if self.interrupted() {
                vortex_bail!("DuckDB query interrupted")
            }
            self.fetch(span, &mut reader)
        };
        let wait = || latch.wait_interruptible(|| self.interrupted());
        let plan = load
            .with_store(
                Some(Arc::clone(&files.store)),
                link,
                now,
                Arc::clone(&files.list.pinned),
            )
            .run(read, wait)?;
        #[cfg(feature = "_test-harness")]
        if files.list.io().0 == 0
            && let Some(edit) = crate::native_io::AFTER_PLAN_HIT.take()
        {
            edit(&files.list.locations[i]);
        }
        files.check(i, &self.context)?;
        Ok(Arc::unwrap_or_clone(plan))
    }

    fn pool(&self) -> Option<Drain> {
        // SAFETY: bind and global init own the context until the guard
        // has drained all submissions, including on errors or unwind.
        unsafe { AsyncPool::new(self.context.0) }.map(|(pool, _)| Drain(pool))
    }

    // DuckDB lets the caller work on its own queue. A nested set of path
    // checks can therefore finish even if every async thread is binding.
    fn parallel<A: Send + 'static, T: Send + 'static>(
        &self,
        work: Vec<A>,
        action: impl Fn(A) -> VortexResult<T> + Clone + Send + 'static,
    ) -> VortexResult<Vec<T>> {
        let Some(pool) = (work.len() > 1).then(|| self.pool()).flatten() else {
            return work.into_iter().map(action).collect();
        };
        let mut results = Vec::with_capacity(work.len());
        for item in work {
            let action = action.clone();
            let (tx, rx) = mpsc::channel();
            pool.0.metadata(move || {
                let value = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| action(item)))
                    .unwrap_or_else(|_| Err(vortex_err!("metadata request panicked")));
                drop(tx.send(value));
            })?;
            results.push(rx);
        }
        pool.0.join()?;
        results
            .into_iter()
            .map(|rx| {
                rx.recv()
                    .map_err(|_| vortex_err!("metadata request cancelled"))?
            })
            .collect()
    }

    fn load<T: Send + Sync + 'static>(
        &self,
        cell: &Cell<T>,
        mut reader: Reader<FsFile>,
    ) -> VortexResult<Arc<T>> {
        let link = self.files.link();
        let latch = Arc::new(Latch::default());
        let wake = Arc::clone(&latch);
        let mut load = Load::with_bank(
            cell,
            &self.files.session,
            &[],
            memory(self.context.0).1,
            move || wake.wake_by_ref(),
        )
        .with_store(
            Some(Arc::clone(&self.files.store)),
            link,
            now,
            Arc::clone(&self.files.list.pinned),
        );
        if self.files.list.locations.len() > 1
            && let Some(pool) = self.pool()
        {
            let file = Arc::new(File {
                handles: Vec::new(),
                files: Arc::clone(&self.files),
                context: ClientContextPtr(self.context.0),
                allocator: self.allocator.clone(),
            });
            loop {
                if let Some(result) = load.step()? {
                    return Ok(result);
                }
                let (tx, rx) = mpsc::channel();
                while let Some(read) = load.next_read() {
                    let file = Arc::clone(&file);
                    let tx = tx.clone();
                    pool.0.metadata(move || {
                        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            if file.interrupted() {
                                vortex_bail!("DuckDB query interrupted")
                            }
                            file.fetch(read.span(), &mut Reader::default())
                        }))
                        .unwrap_or_else(|_| Err(vortex_err!("manifest read panicked")));
                        read.complete(now(), result);
                        drop(tx);
                    })?;
                }
                drop(tx);
                let _: Result<(), _> = rx.recv();
                if self.interrupted() {
                    vortex_bail!("DuckDB query interrupted")
                }
            }
        }
        load.run(
            |span| {
                if self.interrupted() {
                    vortex_bail!("DuckDB query interrupted")
                }
                self.fetch(span, &mut reader)
            },
            || latch.wait_interruptible(|| self.interrupted()),
        )
    }

    pub(super) fn interrupted(&self) -> bool {
        // SAFETY: only called within bind, execution or a DuckDB-owned task.
        unsafe { cpp::duckdb_vx_interrupted(self.context.0) }
    }

    pub(super) fn fetch_read(
        &self,
        read: &scandal::scan::Read,
        reader: &mut Reader<FsFile>,
    ) -> VortexResult<ByteBuffer> {
        let span = self.files.list.span(read)?;
        let result = self.fetch(span, reader)?;
        if span.len == 0 {
            let i = span.object as usize;
            let cell = self.footer(span.object)?;
            self.files.footers[i].get_or_init(|| cell);
        }
        Ok(result)
    }

    fn range(&self, file: &FsFile, span: Span) -> VortexResult<ByteBuffer> {
        let alignment = match &self.files.format {
            Source::File(format) => format.alignment(),
            Source::Table(_) => self.files.formats.max_alignment(),
        };
        file.range(&self.files.session, &self.allocator, span, alignment)
    }

    fn fetch(&self, span: Span, reader: &mut Reader<FsFile>) -> VortexResult<ByteBuffer> {
        if !self.handles.is_empty() {
            let index = span.object as usize;
            let files = &self.files.list;
            let slot = &self.handles[index % self.handles.len()];
            let matches = |v: &Option<(u32, SharedLocalFsFile)>| {
                v.as_ref().is_some_and(|(id, _)| *id == span.object)
            };
            let current = slot.read();
            let current = if matches(&current) {
                current
            } else {
                drop(current);
                let mut next = slot.write();
                if !matches(&next) {
                    drop(next.take());
                    let (file, version) = Snapshot::open(&self.context, &files.locations[index])?;
                    files.pin(index, version)?;
                    let Ok(shared) = SharedLocalFsFile::try_from_fs_file(file) else {
                        // DuckDB may resolve a path through another filesystem.
                        drop(next);
                        return reader
                            .read(files, self, span, true)?
                            .ok_or_else(|| vortex_err!("DuckDB declined a blocking read"));
                    };
                    *next = Some((span.object, shared));
                }
                RwLockWriteGuard::downgrade(next)
            };
            if span.len == 0 {
                self.files.publish(index)?;
                return Ok(ByteBuffer::empty());
            }
            files.issue(span);
            return self.range(
                current
                    .as_ref()
                    .ok_or_else(|| vortex_err!("missing pinned DuckDB file"))?
                    .1
                    .file(),
                span,
            );
        }
        let bytes = reader
            .read(&self.files.list, self, span, true)?
            .ok_or_else(|| vortex_err!("DuckDB declined a blocking read"))?;
        let index = span.object as usize;
        if self.files.list.pinned[index].get().is_none() {
            self.files.publish(index)?;
        }
        Ok(bytes)
    }
}

impl FileOps for FsFile {
    type Location = String;
    type Version = Snapshot;
    type Context = File;

    fn open(context: &File, path: &String) -> VortexResult<(Self, Snapshot)> {
        Snapshot::open(&context.context, path)
    }

    fn read(&mut self, context: &File, span: Span, wait: bool) -> VortexResult<Option<ByteBuffer>> {
        if !wait {
            return Ok(None);
        }
        context.range(self, span).map(Some)
    }

    fn version(&self, path: &String) -> VortexResult<Snapshot> {
        Snapshot::observe(self, path)
    }
}

pub(super) struct Metadata {
    files: Arc<Files>,
    context: ClientContextPtr,
    columns: Vec<ColumnAggregate>,
    values: Mutex<Option<Vec<Scalar>>>,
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

pub(super) enum Output {
    Scalar(Reduction),
    Rows(Option<usize>),
}

pub(super) struct Host {
    pub output: Output,
    pub reading: Readers,
    estimated_bytes: OnceLock<f64>,
    validated: OnceLock<VortexResult<()>>,
}

pub(super) struct Local {
    // Withdraw a parked task before dropping the worker can notify its peers.
    wait: WorkerWaitState,
    worker: Worker,
    pub(super) sequence: u64,
    pub(super) file: usize,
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
        let mut file = File::new(files, context);
        if !remote {
            let slots = config.reads.min(file.files.list.locations.len());
            file.handles.resize_with(slots, || RwLock::new(None));
        }
        // Local reads use workers. Remote reads may also use DuckDB's async threads.
        let mut pool = None;
        if remote {
            config.link = LinkEstimate::OBJECT_STORE;
            // SAFETY: DuckDB destroys the global state that holds this host before it releases the context.
            if let Some((tasks, threads)) = unsafe { AsyncPool::new(context) } {
                pool = Some(tasks);
                config.reads = threads;
            }
        }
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
            estimated_bytes: OnceLock::new(),
            reading: Readers::new(Reading::new(open(config)?, file, bells, pool)),
            output,
            validated: OnceLock::new(),
        })
    }

    pub(super) fn progress(&self) -> f64 {
        if matches!(self.validated.get(), Some(Ok(()))) {
            return 100.;
        }
        let bytes = self.reading.completed_bytes.load(Relaxed);
        if bytes == 0 {
            return 0.;
        }
        // Table snapshots can pin their first size during execution.
        // Freeze the estimate so discovering more files cannot lower progress.
        let total = self.estimated_bytes.get_or_init(|| {
            let files = &self.reading.file.files.list;
            let count = files.locations.len();
            let mut known = 0;
            let mut size = 0.;
            for snapshot in (0..count).filter_map(|i| files.version(i)) {
                known += 1;
                size += snapshot.len() as f64;
            }
            size * count as f64 / f64::from(known.max(1))
        });
        (100. * bytes as f64 / total.max(1.)).min(100.)
    }

    pub fn local(&self) -> Local {
        Local {
            worker: self.reading.scan.worker(),
            sequence: 0,
            file: 0,
            wait: WorkerWaitState::default(),
            #[cfg(feature = "_test-harness")]
            thread: thread::current().id(),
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
            NATIVE_IO_STATS.scan_migrations.fetch_add(1, Relaxed);
        }
        local.wait.withdraw();
        let Reading {
            scan, file, bells, ..
        } = &**self.reading;
        let bell = match local.worker.seat() {
            Ok(seat) => &bells.0[seat],
            Err(error) => return Polled::Ready(Some(Err(error))),
        };
        let batch = 'drive: loop {
            // Only shared positional handles survive a turn. Drop the
            // private reader before waiting, validation or conversion.
            let epoch = {
                let mut reader = Reader::default();
                loop {
                    if file.interrupted() {
                        scan.cancel(vortex_err!("DuckDB query interrupted"));
                    }
                    let epoch = bell.epoch();
                    let progress = local.worker.step(now);
                    self.reading.keep_reading();
                    match progress {
                        Err(error) => return Polled::Ready(Some(Err(error))),
                        Ok(Progress::Done) => break 'drive None,
                        Ok(Progress::Output(batch)) => {
                            // The seat woken for a read can leave with output instead.
                            if !self.reading.has_tasks() {
                                bells.pass(scan.more_reads());
                            }
                            local.worker.handoff(Some(now()));
                            break 'drive Some(batch);
                        }
                        Ok(Progress::Idle) => {
                            if self.reading.has_tasks() || !self.reading.read_one(&mut reader) {
                                break epoch;
                            }
                        }
                        Ok(Progress::Continue) => {
                            if !self.reading.has_tasks() && scan.more_reads() > 0 {
                                self.reading.read_one(&mut reader);
                            }
                        }
                    }
                }
            };
            match local
                .wait
                .wait(bell.waiter_at(epoch), waiting, || file.interrupted())
            {
                Ok(true) => return Polled::Blocked,
                Ok(false) => {}
                Err(error) => {
                    scan.cancel(error.clone());
                    return Polled::Ready(Some(Err(error)));
                }
            }
        };
        let Some(batch) = batch else {
            let result = self.validated.get_or_init(|| {
                file.files
                    .validate(&file.context)
                    .inspect_err(|e| scan.cancel(e.clone()))
            });
            return Polled::Ready(result.as_ref().err().cloned().map(Err));
        };
        local.sequence = batch.sequence;
        // A LIMIT can stop the pipeline without asking for Done.
        let index = if file.files.list.locations.len() == 1 {
            0
        } else {
            (batch.start / Directory::STRIDE) as usize
        };
        local.file = index;
        // Scalar partials stay inside the reduction until final validation.
        if matches!(self.output, Output::Rows(_))
            && let Err(e) = file.files.check(index, &file.context)
        {
            scan.cancel(e.clone());
            return Polled::Ready(Some(Err(e)));
        }
        if cfg!(any(test, feature = "_test-harness")) {
            NATIVE_IO_STATS
                .scan_bytes
                .fetch_add(batch.array.nbytes(), Relaxed);
            NATIVE_IO_STATS
                .scan_rows
                .fetch_add(batch.array.len() as u64, Relaxed);
        }
        if matches!(self.output, Output::Rows(Some(_))) {
            let ids = batch.positions();
            let mut ctx = session.create_execution_ctx();
            let array = batch
                .array
                .execute::<StructArray>(&mut ctx)
                .and_then(|array| {
                    let len = array.len();
                    let parts = array.into_data_parts();
                    let names: FieldNames = std::iter::once("file_row_number".into())
                        .chain(parts.struct_fields.names().iter().cloned())
                        .collect();
                    let mut fields = vec![PrimitiveArray::from_iter(ids).into_array()];
                    fields.extend(parts.fields);
                    Ok(StructArray::try_new(names, fields, len, parts.validity)?.into_array())
                });
            return Polled::Ready(Some(array));
        }
        Polled::Ready(Some(Ok(batch.array)))
    }
}

impl super::TableBindState {
    pub(crate) fn position_revision(
        &self,
        context: cpp::duckdb_client_context,
    ) -> VortexResult<String> {
        let bound = self.source.as_ref();
        bound.files.validate_positions(&ClientContextPtr(context))?;
        let mut token = bound
            .files
            .list
            .position_revision(Snapshot::position_revision)?;
        if let Some(metadata) = &bound.metadata {
            metadata.validate_positions(&ClientContextPtr(context))?;
            token.push(':');
            token.push_str(
                &metadata
                    .list
                    .position_revision(Snapshot::position_revision)?,
            );
        }
        Ok(token)
    }

    // The pipeline lends one input at a time. Keep its most recent
    // announcement pending so Gather sees subscribers across the boundary.
    pub(crate) fn take(
        &self,
        context: cpp::duckdb_client_context,
        state: &mut super::TakeState,
        fields: &[usize],
        (id, ids): (u64, &[u64]),
        chunk: Option<&mut DataChunkRef>,
        keep: &mut [u32],
    ) -> VortexResult<usize> {
        let bound = self.source.as_ref();
        let files = &bound.files;
        let file = File::new(Arc::clone(files), context);
        if state.is_none() {
            if let Some(query) = bound.query {
                query.validate(context)?;
            }
            files.validate_positions(&file.context)?;
            let latch = Arc::new(Latch::default());
            let wake = Arc::clone(&latch);
            let mut config = bound.config(files, context, 1);
            config.batch_rows = super::duckdb_vector_size();
            config.notify = Arc::new(move || wake.wake_by_ref());
            if files.remote {
                config.link = LinkEstimate::OBJECT_STORE;
            }
            let gather =
                scandal::gather::Gather::open(Arc::clone(&bound.plan), fields.to_vec(), config)?;
            *state = Some((gather, latch));
        }
        let Some((gather, latch)) = state else {
            unreachable!()
        };
        if ids.is_empty() {
            gather.end();
        } else {
            gather.announce(id, Arc::from(ids))?;
        }
        if keep.is_empty() {
            return Ok(0);
        }
        let mut reader = Reader::default();
        loop {
            if file.interrupted() {
                vortex_bail!("DuckDB query interrupted")
            }
            if let std::task::Poll::Ready(delivery) = gather.pop()? {
                let batch = delivery.ok_or_else(|| vortex_err!("missing position batch"))?;
                if ids.is_empty() {
                    files.validate(&file.context)?;
                }
                let mut missing = batch.missing().iter().copied().peekable();
                let count = u32::try_from(keep.len())
                    .map_err(|_| vortex_err!("position batch too large"))?;
                let live = (0..count).filter(|i| missing.next_if_eq(i).is_none());
                for (out, i) in keep.iter_mut().zip(live) {
                    *out = i;
                }
                let count = batch.array.len();
                if let Some(chunk) = chunk {
                    let mut exporter = super::ArrayExporter::try_new_from_array(
                        batch.array,
                        &super::ConversionCache::default(),
                        files.session.create_execution_ctx(),
                    )?;
                    exporter.export(chunk, None)?;
                }
                return Ok(count);
            }
            let advanced = gather.turn()?;
            if let Some(read) = gather.next_read(now()) {
                let bytes = file.fetch_read(&read, &mut reader);
                read.complete(now(), bytes);
            } else if !advanced {
                latch.wait_interruptible(|| file.interrupted())?;
            }
        }
    }
}
