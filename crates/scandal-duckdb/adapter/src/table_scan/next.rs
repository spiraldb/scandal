// SPDX-License-Identifier: Apache-2.0
//! One DuckDB pipeline task owns a worker across callbacks, including blocked returns.

use std::sync::atomic::Ordering::Relaxed;
use std::sync::{Arc, OnceLock, mpsc};
use std::task::Wake;
#[cfg(feature = "_test-harness")]
use std::thread::{self, ThreadId};
use std::time::Instant;

use crate::duckdb::{BindResultRef, Value};
use parking_lot::{Mutex, RwLock, RwLockWriteGuard};
use scandal::io::ByteRead;
use scandal::kernel::RowSet;
use scandal::kernel::group_by::PartialMerger;
use scandal::operator::scan::ColumnFacts;
use scandal_next::condition::Advice;
use scandal_next::files::{FileOps, Reader};
use scandal_next::plan::{Cell, Directory, Plan, Span};
use scandal_next::scan::{Config, LinkEstimate, Memory, Progress, Query, Scan, Wanted, Worker};
use scandal_next::seam::Load;
use scandal_next::values::Store;
use scandal_next_iceberg::open::{self, Selector, Table};
use scandal_next_lance_table::open as lance;
use static_assertions::assert_impl_all;
use vortex::aggregate_fn::fns::first::First;
use vortex::array::ExecutionCtx;
use vortex::array::arrays::{PrimitiveArray, StructArray};
use vortex::array::memory::MemorySessionExt;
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
    ClientContextPtr, FsFile, IoWait, Latch, NATIVE_IO_STATS, Polled, SharedLocalFsFile, Snapshot,
    Waiting, WorkerWaitState,
};
use crate::scan_request::FileRows;
use crate::table_function::{ColumnAggregate, accepts_parallel, bind_output, write_aggregates};
use crate::{BindInput, DuckDbAllocator, cpp};
use scandal_next_formats::{Format, Formats, duckdb};

pub(super) struct Bound {
    iceberg: Option<Arc<Table>>,
    pub plan: Arc<Plan>,
    pub(super) rows: Cardinality,
    files: Arc<Files>,
    pub(super) query: Option<super::files::Query>,
    store: Option<Arc<Store>>,
    pub(super) facts: Vec<OnceLock<ColumnFacts>>,
}

fn memory(context: cpp::duckdb_client_context) -> (usize, Arc<Memory>) {
    let mut manager = 0;
    // SAFETY: bind and global init hold a live DuckDB context.
    let limit = unsafe { cpp::duckdb_vx_memory_limit(context, &raw mut manager) };
    let bytes = usize::try_from(limit).unwrap_or(usize::MAX);
    (bytes, Memory::shared(manager, bytes))
}

pub(super) fn now() -> u64 {
    static START: OnceLock<Instant> = OnceLock::new();
    u64::try_from(START.get_or_init(Instant::now).elapsed().as_nanos()).unwrap_or(u64::MAX)
}

impl Bound {
    pub(super) fn cardinality(&self) -> Cardinality {
        if self.query.is_some() {
            self.plan
                .resident_cardinality(&self.files.session)
                .unwrap_or(self.rows)
        } else {
            self.rows
        }
    }

    pub(super) fn revision(&self) -> Option<Vec<u8>> {
        Some(
            self.files
                .snapshot(0)
                .ok()?
                .revision(self.query?.connection),
        )
    }

    pub fn bind(
        extension: &str,
        (format, formats): (Option<Format>, &Formats),
        cache: Option<&OnceLock<Arc<Store>>>,
        result: &BindResultRef,
        input: BindInput<'_>,
        context: cpp::duckdb_client_context,
        allow_statistics: bool,
    ) -> VortexResult<Self> {
        let iceberg = format.is_none() && extension == "iceberg";
        let session = input.session.clone();
        let current = super::files::Query::current(context);

        let make_files = |paths: Vec<String>| {
            Arc::new(Files {
                connection: current.map(|q| q.connection),
                footers: paths.iter().map(|_| OnceLock::new()).collect(),
                list: scandal_next::files::Files::new(paths, |p| {
                    scandal_next::files::object_name(
                        p.as_bytes(),
                        if iceberg { &[] } else { input.args },
                    )
                }),
                format,
                formats: formats.clone(),
                session: session.clone(),
                args: input.args.to_vec(),
                remote: input.remote,
            })
        };
        let manifest = if format.is_none() && extension == "lance" {
            let version = input
                .args
                .first()
                .map(|v| v.parse())
                .transpose()
                .map_err(|_| vortex_err!("invalid Lance version"))?;
            Some(lance::select(input.paths.iter().cloned(), version)?)
        } else {
            None
        };
        let files = if let Some((_, path)) = &manifest {
            make_files(vec![path.clone()])
        } else if iceberg
            && (input.paths.len() != 1 || input.paths[0].ends_with("version-hint.text"))
        {
            let hint = if let Some(path) = input
                .paths
                .iter()
                .find(|p| p.ends_with("/version-hint.text"))
            {
                let file = File::new(make_files(vec![path.clone()]), context);
                Some(*file.load(&open::hint(file.size()?)?)?)
            } else {
                None
            };
            make_files(vec![open::latest(input.paths.iter().cloned(), hint)?])
        } else {
            make_files(input.paths.to_vec())
        };
        if input.paths.is_empty() {
            let dtype = DType::Struct(
                StructFields::new(
                    ["empty"].into_iter().collect(),
                    vec![DType::Bool(Nullability::Nullable)],
                ),
                Nullability::NonNullable,
            );
            return Ok(Self {
                iceberg: None,
                plan: Arc::new(Plan::concat(dtype, vec![])?),
                rows: Cardinality::Estimate(0),
                files,
                query: None,
                store: None,
                facts: vec![OnceLock::new()],
            });
        }
        let file = File::new(Arc::clone(&files), context);
        if iceberg {
            let selector = match input.args {
                [] => Selector::Current,
                [kind, value] => Selector::parse(kind, value)?,
                _ => vortex_bail!("invalid snapshot selector"),
            };
            let size = file.size()?;
            let metadata = open::metadata(&files.list.locations[0], size, selector, &session)?;
            let table = file.load(&metadata)?;
            let plan = Arc::new(Plan::concat(table.dtype.clone(), vec![])?);
            return Ok(Self {
                rows: Cardinality::Estimate(table.estimated_rows().unwrap_or(1)),
                iceberg: Some(table),
                plan,
                files,
                query: None,
                store: None,
                facts: vec![],
            });
        }
        let (limit, bank) = memory(context);
        let store = cache.zip(current).map(|(store, _)| {
            Arc::clone(store.get_or_init(|| {
                Store::with_workers(
                    limit,
                    vortex_utils::parallelism::get_available_parallelism().unwrap_or(1),
                )
            }))
        });
        #[cfg(feature = "_test-harness")]
        if let Some(values) = &store {
            NATIVE_IO_STATS
                .first_store
                .get_or_init(|| Arc::downgrade(values));
        }
        let link = if files.remote {
            LinkEstimate::OBJECT_STORE
        } else {
            LinkEstimate::LOCAL_DISK
        };
        if let Some((version, path)) = manifest {
            let manifest = file.load(&lance::manifest(file.size()?, version)?)?;
            let mut snapshot = lance::Snapshot::new(&path, &manifest, formats.clone())?;
            let mut paths = Vec::new();
            for (name, len) in &mut snapshot.files {
                if len.is_none() {
                    *len = Some(file.context.sidecar_size(name)?);
                }
                paths.push(name.clone());
            }
            let files = make_files(paths);
            let rows = snapshot.rows;
            let plan = snapshot.plan(&files.list.pinned, &session, link)?;
            let rows = rows.map_or(Cardinality::Estimate(0), Cardinality::Exact);
            let query = current.filter(|_| allow_statistics);
            return Ok(Self::new(files, plan, rows, query, store));
        }
        // SAFETY: the bind result and its values live until this call returns.
        let union = unsafe { cpp::duckdb_vx_union_by_name(result.as_ptr()) };
        let file = Arc::new(file);
        let open = {
            let file = Arc::clone(&file);
            let store = store.clone();
            move |i| file.bind_footer(i, Arc::clone(&bank), store.clone(), link)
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
                (0..n).map(open).collect::<VortexResult<_>>()?,
                columns,
                &mut ctx,
                scandal_next::plan::Names::AsciiInsensitive,
            )?
        } else {
            let mut sample = Directory::sample(n);
            let first = sample.next().ok_or_else(|| vortex_err!("empty listing"))?;
            let plans = if let Some(last) = sample.next() {
                let background = open.clone();
                let (head, tail) = file.join(|| open(first), move || background(last))?;
                vec![head, tail]
            } else {
                vec![open(first)?]
            };
            Directory::with_columns(
                plans,
                n,
                move |index| directory.footers[index].get().cloned(),
                columns,
                &mut ctx,
                scandal_next::plan::Names::AsciiInsensitive,
            )?
        };
        let estimated_rows = plan
            .resident_cardinality(&files.session)
            .map_or(0, Cardinality::rows);
        let query = current.filter(|_| allow_statistics);
        Ok(Self::new(files, plan, estimated_rows.into(), query, store))
    }

    fn new(
        files: Arc<Files>,
        plan: Arc<Plan>,
        rows: Cardinality,
        query: Option<super::files::Query>,
        store: Option<Arc<Store>>,
    ) -> Self {
        let columns = plan
            .dtype()
            .as_struct_fields_opt()
            .map_or(0, |s| s.nfields());
        let facts = (0..columns).map(|_| OnceLock::new()).collect();
        Self {
            iceberg: None,
            plan,
            rows,
            files,
            query,
            store,
            facts,
        }
    }

    fn directory(
        &self,
        context: cpp::duckdb_client_context,
        predicate: Option<&vortex::expr::BoundExpression>,
    ) -> VortexResult<(Arc<Files>, Arc<Plan>)> {
        let mut files = Arc::clone(&self.files);
        let mut plan = Arc::clone(&self.plan);
        if let Some(table) = &self.iceberg
            && let Some(list) = &table.list
        {
            let file = |paths| {
                let manifest = Arc::new(Files {
                    connection: files.connection,
                    list: scandal_next::files::Files::new(paths, |p: &String| {
                        p.as_bytes().to_vec()
                    }),
                    footers: vec![],
                    format: files.format,
                    formats: files.formats.clone(),
                    session: self.files.session.clone(),
                    args: vec![],
                    remote: files.remote,
                });
                File::new(manifest, context)
            };
            let list = file(vec![list.clone()]);
            let link = if files.remote {
                LinkEstimate::OBJECT_STORE
            } else {
                Default::default()
            };
            let listing = list.load(&table.manifests_with_link(
                list.size()?,
                predicate,
                &self.files.session,
                link,
                files.formats.clone(),
            )?)?;
            let manifests = file(listing.paths.clone());
            plan = Arc::unwrap_or_clone(manifests.load(&listing.directory)?);
            let paths = plan
                .objects()
                .iter()
                .map(|(_, o)| String::from_utf8_lossy(&o.name).into_owned())
                .collect();
            // An empty snapshot is still identified by its metadata.
            if plan.objects().is_empty() {
                return Ok((files, plan));
            }
            files = file(paths).files;
            for (i, o) in plan.objects().iter() {
                files.list.pinned[*i as usize].get_or_init(|| Arc::new(o.clone()));
            }
        }
        Ok((files, plan))
    }

    // Addresses are valid only within this complete, unpruned snapshot.
    pub(super) fn pin_positions(
        &mut self,
        context: cpp::duckdb_client_context,
    ) -> VortexResult<()> {
        (self.files, self.plan) = self.directory(context, None)?;
        self.iceberg = None;
        let file = File::new(Arc::clone(&self.files), context);
        for i in 0..self.files.list.locations.len() {
            if self.files.list.version(i).is_none() {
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
            store: self.store.clone(),
            objects: scandal_next::scan::Sources::Pinned(Arc::clone(&files.list.pinned)),
            clock: now,
            ..Config::new(files.session.clone())
        }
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
            edit(self.files.list.locations.first().map_or("", String::as_str));
        }
        let (filter, advisory, emit, row_number) = bind_output(input, true, output, &[])?;
        let context = input.client_context();
        let (files, plan) = self.directory(context, filter.filter.as_ref())?;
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
            Wanted::TopN(top.clone())
        } else if let Some(expr) = advisory {
            Advice::new(expr).map_or(Wanted::All, |advice| {
                if cfg!(any(test, feature = "_test-harness")) {
                    NATIVE_IO_STATS.next_advice.fetch_add(1, Relaxed);
                }
                Wanted::Candidates(vec![advice])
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
            if let Some(partial) = query.metadata_partial(&plan, &mut ctx) {
                if cfg!(any(test, feature = "_test-harness")) {
                    NATIVE_IO_STATS.next_rows.fetch_add(1, Relaxed);
                    NATIVE_IO_STATS
                        .next_bytes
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
        .map(Engine::Next)
    }
}

// Copies of the bind (including the two sides of a row-id join) share
// snapshot positions. A DuckDB execution context never lives in the bind.
struct Files {
    connection: Option<u64>,
    list: scandal_next::files::Files<String, Snapshot>,
    footers: Vec<OnceLock<Cell<Arc<Plan>>>>,
    format: Option<Format>,
    formats: Formats,
    session: VortexSession,
    args: Vec<String>,
    remote: bool,
}

impl Files {
    fn snapshot(&self, index: usize) -> VortexResult<&Snapshot> {
        self.list
            .version(index)
            .ok_or_else(|| vortex_err!("no version after opening object {index}"))
    }

    fn footer(
        &self,
        context: &ClientContextPtr,
        index: u32,
        len: u64,
    ) -> VortexResult<Cell<Arc<Plan>>> {
        let i = index as usize;
        let snapshot = self.snapshot(i)?;
        self.list.publish(
            i,
            self.connection
                .map(|c| snapshot.revision(c))
                .unwrap_or_default(),
        );
        let path = &self.list.locations[i];
        let Some(format) = self.format else {
            let [table] = self.args.as_slice() else {
                vortex_bail!("expected a DuckDB table name");
            };
            for sidecar in duckdb::wal_paths(path) {
                duckdb::ensure_checkpointed(&sidecar, context.sidecar_size(&sidecar)?)?;
            }
            return Ok(duckdb::open(index, table, &self.session));
        };
        let tail = if self.remote {
            Span::first(
                index,
                len,
                self.list.locations.len(),
                LinkEstimate::OBJECT_STORE,
            )
        } else {
            Span::trailer(index, len)
        };
        Ok(format.open(tail, &self.session))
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
            allocator: DuckDbAllocator::for_read(files.session.allocator()),
            handles: Vec::new(),
            context: ClientContextPtr(context),
            files,
        }
    }

    fn size(&self) -> VortexResult<u64> {
        self.fetch(
            Span {
                object: 0,
                offset: 0,
                len: 0,
            },
            &mut Reader::default(),
        )?;
        Ok(self.files.snapshot(0)?.len())
    }

    fn bind_footer(
        &self,
        i: usize,
        bank: Arc<Memory>,
        store: Option<Arc<Store>>,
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
        let root = files.footer(&self.context, object, files.snapshot(i)?.len())?;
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
            .with_store(store, link, now, Arc::clone(&files.list.pinned))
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

    /// Run one open on the binding thread and one on DuckDB's async pool.
    /// With no async threads the binding thread services both.
    fn join<T: Send + 'static>(
        &self,
        foreground: impl FnOnce() -> VortexResult<T>,
        background: impl FnOnce() -> VortexResult<T> + Send + 'static,
    ) -> VortexResult<(T, T)> {
        let Some(pool) = self.pool() else {
            return Ok((foreground()?, background()?));
        };
        let (tx, rx) = mpsc::channel();
        pool.0.metadata(move || {
            let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(background))
                .unwrap_or_else(|_| Err(vortex_err!("footer load panicked")));
            drop(tx.send(result));
        })?;
        let first = foreground()?;
        let last = rx
            .recv()
            .map_err(|_| vortex_err!("footer load cancelled"))??;
        Ok((first, last))
    }

    fn load<T: Send + Sync + 'static>(&self, cell: &Cell<T>) -> VortexResult<Arc<T>> {
        if self.files.list.locations.len() > 1
            && let Some(pool) = self.pool()
        {
            let mut load = Load::new(cell, &self.files.session, &[]);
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
        let mut reader = Reader::default();
        Load::new(cell, &self.files.session, &[]).run(
            |span| {
                if self.interrupted() {
                    vortex_bail!("DuckDB query interrupted")
                }
                self.fetch(span, &mut reader)
            },
            || Ok(()),
        )
    }

    pub(super) fn interrupted(&self) -> bool {
        // SAFETY: only called within bind, execution or a DuckDB-owned task.
        unsafe { cpp::duckdb_vx_interrupted(self.context.0) }
    }

    pub(super) fn fetch_read(
        &self,
        read: &scandal_next::scan::Read,
        reader: &mut Reader<FsFile>,
    ) -> VortexResult<ByteBuffer> {
        let span = self.files.list.span(read)?;
        let result = self.fetch(span, reader)?;
        if span.len == 0 {
            let i = span.object as usize;
            let cell =
                self.files
                    .footer(&self.context, span.object, self.files.snapshot(i)?.len())?;
            self.files.footers[i].get_or_init(|| cell);
        }
        Ok(result)
    }

    fn range(&self, file: &FsFile, span: Span) -> VortexResult<ByteBuffer> {
        let request = ByteRead::Range {
            byte_offset: span.offset,
            len_bytes: span.len,
            alignment: self
                .files
                .format
                .map_or_else(|| self.files.formats.max_alignment(), |f| f.alignment),
        };
        file.range(&self.files.session, &self.allocator, request)
            .map(|r| r.bytes.unwrap_host())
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
        reader
            .read(&self.files.list, self, span, true)?
            .ok_or_else(|| vortex_err!("DuckDB declined a blocking read"))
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
                Ok(true) => return Polled::Blocked(IoWait::Parked),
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
        // A LIMIT can stop the pipeline without asking for Done.
        let index = if file.files.list.locations.len() == 1 {
            0
        } else {
            (batch.start / Directory::STRIDE) as usize
        };
        // Scalar partials stay inside the reduction until final validation.
        if matches!(self.output, Output::Rows(_))
            && let Err(e) = file.files.check(index, &file.context)
        {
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
        let super::BoundSource::Next(bound) = self.source.as_ref() else {
            vortex_bail!("expected a Next table")
        };
        bound.files.validate_positions(&ClientContextPtr(context))?;
        bound
            .files
            .list
            .position_revision(Snapshot::position_revision)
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
        let super::BoundSource::Next(bound) = self.source.as_ref() else {
            vortex_bail!("expected a Next table")
        };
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
            let gather = scandal_next::gather::Gather::open(
                Arc::clone(&bound.plan),
                fields.to_vec(),
                config,
            )?;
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
