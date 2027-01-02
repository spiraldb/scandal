//! Bounded local and network runtimes behind Polars' ordered IO iterator.
//!
//! # Polars 2.2 hooks
//!
//! | Hook | Availability and behavior |
//! | --- | --- |
//! | `register_io_source` | Public, unstable. Both local engines call the generator; `_scan_python_function` exposes no parent plan, cardinality, or runtime join filter. |
//! | `scan_external_reader` | Public, unstable. Passes projection, row index, signed pre-slice, filters, pipeline count; Top-N `dynamic_pred` is unreadable from Python. |
//! | `LazyFrameResolver.lazy()` | Public, unstable. Resolves schema, projection, limit, filters, filter-only columns; empty projection requests height; no parent/runtime filters. |
//! | `lazyframe_resolver.v1` / `file_reader.v1` | Private C contracts. Discards `row_estimate`; runs after join ordering; v1 filters omit arithmetic, struct fields, NaN, temporal, regex. |
//! | `new_from_dataset_object` | Private. Runs before join ordering; `table_statistics` bounds must cover all files; calling `visit()` during expansion can deadlock on the GIL. |
//! | `LazyFrame.set_sorted` | Public assertion on both engines when the bound input proves a leading order and null placement. |
//! | `LazyFrame.collect(engine=...)` | Public selection, unstable API. `post_opt_callback` (`set_udf`) returns a `DataFrame` on the in-memory executor even for streaming. |
//!
//! `PyLazyFrame.visit()` (version `(16, 2)`) exposes neither a resolver nor its FFI scan.
use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_schema::{DataType, Field, Schema};
use scandal::fields::Path;
use scandal::format::Formats;
use scandal::kernel::arrow::ScanArrowExt;
use scandal::plan::{Emit, FieldOrdinal, RowSet};
use scandal::scan::{Config, Memory, Query, Sources, Stats, Wanted};
use scandal::values::Store;
use scandal_store::{lookup::LocalCheck, now};
use scandal_vortex_kernels::wrapping_math::WrappingIntMath;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;
use vortex_array::ExecutionCtx;
use vortex_array::dtype::Nullability;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::scalar_fn::builtin::pack::{Pack, PackOptions};
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_error::{VortexResult, vortex_err};
use vortex_expr::ScalarFnExprExt;
use vortex_session::VortexSession;

mod driver;
mod files;
mod join;

mod predicate;
mod pushdown;
pub use pushdown::Prepared;
mod source;
use driver::{Job, Running};
pub use files::{Credentials, Settings, Storage};
pub use join::Joins;
pub use source::SchemaIssue;

/// Decode one Polars list literal into its constituent Arrow arrays.
pub type DecodeList = fn(&[u8]) -> Option<Vec<ArrayRef>>;

// Blocking positional reads and long runs of ready decode work must never
// occupy the worker that polls network sockets.
struct Pools {
    local: Runtime,
    remote: Runtime,
}

impl Pools {
    fn new(workers: usize) -> VortexResult<Self> {
        let build = |name| {
            Builder::new_multi_thread()
                .enable_all()
                .worker_threads(workers)
                .thread_name(name)
                .build()
        };
        Ok(Self {
            local: build("scandal-local")?,
            remote: build("scandal-remote")?,
        })
    }

    fn for_input(&self, remote: bool) -> &Runtime {
        if remote { &self.remote } else { &self.local }
    }
}

pub struct Host {
    formats: Formats,
    decode_list: DecodeList,
    pub session: VortexSession,
    pools: Pools,
    workers: usize,
    bank: Arc<Memory>,
    store: Arc<Store>,
}

impl Host {
    pub fn new(
        session: VortexSession,
        threads: usize,
        formats: Formats,
        decode_list: DecodeList,
    ) -> VortexResult<Arc<Self>> {
        formats.validate()?;
        session.kernels().register_scalar_fn(WrappingIntMath);
        #[expect(
            clippy::disallowed_methods,
            reason = "The host caps its pool at the process CPU allocation"
        )]
        let workers = threads
            .max(1)
            .min(std::thread::available_parallelism()?.get());
        Ok(Arc::new(Self {
            formats,
            decode_list,
            session,
            pools: Pools::new(workers)?,
            workers,
            bank: Memory::new(Config::DEFAULT_MEMORY),
            store: Store::with_workers(Config::DEFAULT_MEMORY, workers),
        }))
    }
}

pub struct Table {
    host: Arc<Host>,
    bound: source::Bound,
    checks: Vec<LocalCheck>,
    pub schema: Schema,
}

impl Table {
    pub fn validate(&self) -> VortexResult<()> {
        if let source::Bound::Files(files, ..) = &self.bound {
            files.check_local()?;
        }
        self.checks.iter().try_for_each(LocalCheck::validate)
    }

    /// The plugin's prefix counts source rows, including rows rejected by a filter.
    /// Dense physical positions can restrict the scan before filtering.
    pub fn scan(
        &self,
        columns: Option<Vec<String>>,
        predicates: &[Option<String>],
        prefix: Option<u64>,
        batch_rows: Option<usize>,
    ) -> VortexResult<Batches> {
        self.scan_with_joins(
            columns,
            predicates,
            prefix,
            batch_rows,
            Joins::default(),
            &[],
        )
    }

    /// Bind runtime advice only to an unrestricted, fully pushed scan.
    pub fn scan_with_joins(
        &self,
        columns: Option<Vec<String>>,
        predicates: &[Option<String>],
        prefix: Option<u64>,
        batch_rows: Option<usize>,
        joins: Joins,
        unused: &[String],
    ) -> VortexResult<Batches> {
        let dtype = self.bound.dtype();
        let (mut filter, residual, fallible) =
            predicate::bind_split(predicates, dtype, &self.host.session, self.host.decode_list);
        // Keep the full request for lazy file schema checks. Only the
        // emitted fields shrink, and a residual keeps all of its inputs.
        let omit = prefix.is_none() && filter.is_some() && residual.is_empty();
        let indices: Vec<_> = match &columns {
            None => (0..self.schema.fields.len()).collect(),
            Some(names) => names
                .iter()
                .filter(|n| !omit || !unused.contains(n))
                .map(|n| self.schema.index_of(n).map_err(|e| vortex_err!("{e}")))
                .collect::<VortexResult<_>>()?,
        };
        let mut schema = self
            .schema
            .project(&indices)
            .map_err(|e| vortex_err!("{e}"))?;
        let paths = indices
            .into_iter()
            .map(|i| FieldOrdinal(i).into())
            .collect();
        let rows = match (&self.bound, prefix) {
            (source::Bound::Files(_, plan, _), Some(n))
                if filter.is_some()
                    && (plan.is_dense() || plan.dense_prefix().is_some_and(|end| n <= end)) =>
            {
                Some(RowSet::from_range(0..n.min(plan.rows())))
            }
            _ => None,
        };
        let mut emit = Path::project(dtype, paths)?;
        let mut mask = None;
        // Preserve the input of every fallible residual. A sparse directory
        // also needs its visible prefix counted before any rows disappear.
        if (fallible || (prefix.is_some() && rows.is_none()))
            && let Some(test) = filter.take()
        {
            let Emit::Project(fields) = &emit else {
                unreachable!()
            };
            let mut name = "__scandal_mask".to_owned();
            while self.schema.index_of(&name).is_ok() {
                name.push('_');
            }
            let mut children = fields.children().to_vec();
            children.push(test);
            let mut columns = schema.fields.to_vec();
            columns.push(Arc::new(Field::new(&name, DataType::Boolean, true)));
            schema = Schema::new(columns);
            let options = PackOptions {
                names: schema.fields.iter().map(|f| f.name().as_str()).collect(),
                nullability: Nullability::NonNullable,
            };
            emit = Emit::Project(Pack.try_new_bound_expr(options, children)?);
            mask = Some(name);
        }
        let mut wanted = prefix
            .filter(|_| rows.is_none())
            .map_or(Wanted::All, Wanted::First);
        let publishers = if prefix.is_none() && residual.is_empty() {
            joins.bind(self, &schema, &mut wanted)
        } else {
            join::Publishers::default()
        };
        let query = Query {
            rows,
            filter,
            emit,
            ordered: true,
            wanted,
        };
        let mut batches = self.start(Job::Scan(query), schema, residual, batch_rows, columns)?;
        batches.mask = mask;
        if publishers.collecting() {
            batches.patience = usize::MAX;
        }
        batches.publishers = publishers;
        Ok(batches)
    }

    fn start(
        &self,
        job: Job,
        schema: Schema,
        residual: Vec<usize>,
        batch_rows: Option<usize>,
        columns: Option<Vec<String>>,
    ) -> VortexResult<Batches> {
        let filter = match &job {
            Job::Scan(query) => query.filter.as_ref(),
            Job::Take(..) => None,
        };
        let mut checks = self.checks.clone();
        let (input, plan) = self
            .bound
            .resolve(&self.host, filter, columns, &mut checks)?;
        checks.push(LocalCheck::Files(Arc::clone(&input)));
        for check in &checks {
            check.validate()?;
        }
        let host = &self.host;
        let wake = Arc::new(Notify::new());
        let signal = Arc::clone(&wake);
        let mut config = Config::new(host.session.clone());
        config.clock = Arc::new(now);
        config.bank = Some(Arc::clone(&host.bank));
        config.store = Some(Arc::clone(&input.1));
        config.workers = host.workers;
        let queue = (!input.are_local()).then(|| Arc::new(scandal::scan::ReaderQueue::default()));
        if queue.is_some() {
            config.reads = usize::MAX;
            config.link = input.2.estimate();
        } else {
            config.reads = host.workers;
        }
        config.objects = Sources::Pinned(Arc::clone(&input.0.pinned));
        if let Some(rows) = batch_rows {
            config.batch_rows = rows;
        }
        config.notify = Arc::new(move || signal.notify_waiters());
        let ordered = match &job {
            Job::Scan(query) => query.ordered,
            Job::Take(..) => true,
        };
        let scan = Arc::new(job.open(plan, config)?);
        let remote = queue.is_some();
        let export = Field::new_struct("", schema.fields, false);
        let capacity = if ordered {
            host.workers
        } else {
            host.workers * 3
        };
        let (send, receive) = mpsc::channel(capacity);
        let mut tasks = JoinSet::new();
        for _ in 0..host.workers {
            let scan = Arc::clone(&scan);
            let wake = Arc::clone(&wake);
            let input = Arc::clone(&input);
            let queue = queue.clone();
            let send = send.clone();
            let export = export.clone();
            let mut ctx = ExecutionCtx::new(host.session.clone());
            tasks.spawn_on(
                async move {
                    let mut worker = scan.worker();
                    let mut reads = driver::Reads {
                        input,
                        scan: Arc::clone(&scan),
                        queue,
                        tasks: JoinSet::new(),
                        local: Default::default(),
                    };
                    let opts = ArrowExportOptions::default().with(CompactBuffers(false));
                    while let Some((sequence, array)) = worker.next(&mut reads, &wake).await? {
                        let frame = array.export_struct(&export, &opts, &mut ctx)?;
                        if frame.null_count() != 0 {
                            return Err(vortex_err!("null struct rows in scan output"));
                        }
                        if ordered {
                            // One outstanding export per seat also bounds the reorder buffer.
                            let (consumed, ack) = oneshot::channel();
                            if send
                                .send((sequence, (frame, Some(consumed))))
                                .await
                                .is_err()
                                || ack.await.is_err()
                            {
                                break;
                            }
                        } else if send.send((sequence, (frame, None))).await.is_err() {
                            break;
                        }
                    }
                    Ok(())
                },
                host.pools.for_input(remote).handle(),
            );
        }
        Ok(Batches {
            host: Arc::clone(host),
            scan,
            receive,
            tasks,
            checks,
            remote,
            ordered,
            pending: BTreeMap::new(),
            sequence: 0,
            patience: 0,
            publishers: join::Publishers::default(),
            mask: None,
            residual,
        })
    }
}

type Delivery = (ArrayRef, Option<oneshot::Sender<()>>);

pub struct Batches {
    host: Arc<Host>,
    scan: Arc<Running>,
    receive: mpsc::Receiver<(u64, Delivery)>,
    tasks: JoinSet<VortexResult<()>>,
    checks: Vec<LocalCheck>,
    remote: bool,
    ordered: bool,
    pending: BTreeMap<u64, Delivery>,
    sequence: u64,
    /// Rows the next group may wait for.
    patience: usize,
    publishers: join::Publishers,
    /// Indices of the original conjuncts Polars must evaluate.
    pub residual: Vec<usize>,
    pub mask: Option<String>,
}

impl Batches {
    pub fn validate(&self) -> VortexResult<()> {
        self.checks.iter().try_for_each(LocalCheck::validate)
    }

    pub fn stats(&self) -> Stats {
        self.scan.stats()
    }

    pub fn take_next(&mut self) -> VortexResult<Option<ArrayRef>> {
        self.take_group(0).map(|mut group| group.pop())
    }

    /// Group complete exports up to the host's requested row count. A consumer
    /// that may stop early never waits for more rows than it has already
    /// taken. A join build always drains, so it waits for full groups.
    /// Only successful EOF, including file validation, completes a key set.
    pub fn take_group(&mut self, limit: usize) -> VortexResult<Vec<ArrayRef>> {
        let host = Arc::clone(&self.host);
        let mut rows = limit.min(self.patience);
        let mut chunks = Vec::new();
        let end = host.pools.for_input(self.remote).block_on(async {
            loop {
                if self.ordered
                    && let Some((frame, consumed)) = self.pending.remove(&self.sequence)
                {
                    if let Some(consumed) = consumed {
                        let _ = consumed.send(());
                    }
                    self.sequence += 1;
                    self.patience = self.patience.saturating_add(frame.len());
                    rows = rows.saturating_sub(frame.len());
                    chunks.push(frame);
                    if rows == 0 {
                        return Ok(false);
                    }
                    continue;
                }
                tokio::select! {
                    Some(result) = self.tasks.join_next(), if !self.tasks.is_empty() => {
                        result.map_err(|e| vortex_err!("scan worker: {e}"))??;
                    }
                    Some((index, delivery)) = self.receive.recv() => {
                        if self.ordered {
                            self.pending.insert(index, delivery);
                        } else {
                            let (frame, _permit) = delivery;
                            self.patience = self.patience.saturating_add(frame.len());
                            rows = rows.saturating_sub(frame.len());
                            chunks.push(frame);
                            if rows == 0 {
                                return Ok(false);
                            }
                        }
                    }
                    else => {
                        if !self.pending.is_empty() {
                            return Err(vortex_err!("missing output batch {}", self.sequence));
                        }
                        self.validate()?;
                        return Ok(true);
                    }
                }
            }
        })?;
        self.publishers.observe(&chunks, &host.session);
        if end {
            self.publishers.finish();
        }
        Ok(chunks)
    }
}

impl Drop for Batches {
    fn drop(&mut self) {
        self.scan.cancel();
        self.tasks.abort_all();
    }
}

#[cfg(test)]
mod tests {
    use super::Pools;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn local_read_does_not_block_network_progress() -> Result<(), Box<dyn std::error::Error>> {
        let pools = Pools::new(1)?;
        let (release, wait) = mpsc::channel::<()>();
        let (started, busy) = mpsc::channel();
        let local = pools.for_input(false).spawn(async move {
            let _ = started.send(());
            let _ = wait.recv();
        });
        busy.recv()?;
        let (reply, ready) = mpsc::channel();
        pools.for_input(true).spawn(async move {
            let _ = reply.send(());
        });
        let progress = ready.recv_timeout(Duration::from_secs(5));
        drop(release);
        pools.local.block_on(local)?;
        progress?;
        Ok(())
    }
}
