//! A shared, bounded worker pool behind Polars' single ordered IO iterator.
use std::collections::BTreeMap;
use std::sync::{Arc, LazyLock};
use std::time::Instant;

use arrow_array::ArrayRef;
use arrow_schema::{Field, Schema};
use scandal::fields::Path;
use scandal::files::Reader;
use scandal::format::Formats;
use scandal::kernel::arrow::ScanArrowExt;
use scandal::kernel::wrapping_math::WrappingIntMath;
use scandal::plan::FieldOrdinal;
use scandal::scan::{Config, Memory, Progress, Query, Scan, Sources, Stats, Wanted};
use scandal::values::Store;
use tokio::runtime::{Builder, Runtime};
use tokio::sync::{Notify, mpsc, oneshot};
use tokio::task::JoinSet;
use vortex_array::ExecutionCtx;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

mod files;
#[path = "../../local.rs"]
mod local;
mod predicate;
mod pushdown;
pub use pushdown::Prepared;
mod source;
use files::Input;

fn now() -> u64 {
    static START: LazyLock<Instant> = LazyLock::new(Instant::now);
    START.elapsed().as_nanos().try_into().unwrap_or(u64::MAX)
}

/// Decode one Polars list literal into its constituent Arrow arrays.
pub type DecodeList = fn(&[u8]) -> Option<Vec<ArrayRef>>;

pub struct Host {
    formats: Formats,
    decode_list: DecodeList,
    pub session: VortexSession,
    pool: Runtime,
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
        let pool = Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name("scandal")
            .build()?;
        Ok(Arc::new(Self {
            formats,
            decode_list,
            session,
            pool,
            workers,
            bank: Memory::new(Config::DEFAULT_MEMORY),
            store: Store::with_workers(Config::DEFAULT_MEMORY, workers),
        }))
    }
}

pub struct Table {
    host: Arc<Host>,
    bound: source::Bound,
    pub schema: Schema,
}

impl Table {
    /// The plugin's prefix counts source rows, including rows rejected by a filter.
    /// When both arrive, let Polars filter the exact prefix.
    pub fn scan(
        &self,
        columns: Option<Vec<String>>,
        predicates: &[Option<String>],
        prefix: Option<u64>,
        batch_rows: Option<usize>,
    ) -> VortexResult<Batches> {
        let indices: Vec<_> = match columns {
            None => (0..self.schema.fields.len()).collect(),
            Some(names) => names
                .iter()
                .map(|n| self.schema.index_of(n).map_err(|e| vortex_err!("{e}")))
                .collect::<VortexResult<_>>()?,
        };
        let schema = self
            .schema
            .project(&indices)
            .map_err(|e| vortex_err!("{e}"))?;
        let paths = indices
            .into_iter()
            .map(|i| FieldOrdinal(i).into())
            .collect();
        let dtype = self.bound.dtype();
        let (filter, residual) = if prefix.is_some() {
            (None, (0..predicates.len()).collect())
        } else {
            predicate::bind(predicates, dtype, &self.host.session, self.host.decode_list)
        };
        let query = Query {
            rows: None,
            filter,
            emit: Path::project(dtype, paths)?,
            ordered: true,
            wanted: prefix.map_or(Wanted::All, Wanted::First),
        };
        self.start(query, schema, residual, batch_rows)
    }

    fn start(
        &self,
        query: Query,
        schema: Schema,
        residual: Vec<usize>,
        batch_rows: Option<usize>,
    ) -> VortexResult<Batches> {
        let (input, plan) = self.bound.resolve(&self.host, query.filter.as_ref())?;
        let host = &self.host;
        let wake = Arc::new(Notify::new());
        let signal = Arc::clone(&wake);
        let mut config = Config::new(host.session.clone());
        config.clock = now;
        config.bank = Some(Arc::clone(&host.bank));
        config.store = Some(Arc::clone(&host.store));
        config.workers = host.workers;
        config.reads = host.workers;
        config.objects = Sources::Pinned(Arc::clone(input.pins()));
        if let Some(rows) = batch_rows {
            config.batch_rows = rows;
        }
        config.notify = Arc::new(move || signal.notify_waiters());
        config.reader = Arc::clone(&config.notify);
        let scan = Arc::new(Scan::open(plan, query, config)?);
        let export = Field::new_struct("", schema.fields, false);
        let (send, receive) = mpsc::channel(host.workers);
        let mut tasks = JoinSet::new();
        for _ in 0..host.workers {
            let scan = Arc::clone(&scan);
            let wake = Arc::clone(&wake);
            let input = Arc::clone(&input);
            let send = send.clone();
            let export = export.clone();
            let mut ctx = ExecutionCtx::new(host.session.clone());
            tasks.spawn_on(
                async move {
                    let mut worker = scan.worker();
                    let mut reader = Reader::default();
                    let opts = ArrowExportOptions::default().with(CompactBuffers(false));
                    loop {
                        let progress = wake.notified();
                        let step = worker.step(now)?;
                        match step {
                            Progress::Done => return Ok(()),
                            Progress::Output(batch) => {
                                worker.handoff(None);
                                let frame = batch.array.export_struct(&export, &opts, &mut ctx)?;
                                if frame.null_count() != 0 {
                                    return Err(vortex_err!("null struct rows in scan output"));
                                }
                                // One outstanding export per seat also bounds the reorder buffer.
                                let (consumed, ack) = oneshot::channel();
                                if send
                                    .send((batch.sequence, (frame, consumed)))
                                    .await
                                    .is_err()
                                    || ack.await.is_err()
                                {
                                    return Ok(());
                                }
                            }
                            Progress::Continue | Progress::Idle => {
                                let sent = now();
                                if let Some(read) = scan.next_read(sent) {
                                    let bytes = input
                                        .files
                                        .span(&read)
                                        .and_then(|span| input.read(&mut reader, span));
                                    read.complete_timed(sent, now, bytes);
                                } else if matches!(step, Progress::Idle) {
                                    progress.await;
                                }
                            }
                        }
                    }
                },
                host.pool.handle(),
            );
        }
        Ok(Batches {
            host: Arc::clone(host),
            scan,
            receive,
            tasks,
            pending: BTreeMap::new(),
            sequence: 0,
            residual,
        })
    }
}

type Delivery = (ArrayRef, oneshot::Sender<()>);

pub struct Batches {
    host: Arc<Host>,
    scan: Arc<Scan>,
    receive: mpsc::Receiver<(u64, Delivery)>,
    tasks: JoinSet<VortexResult<()>>,
    pending: BTreeMap<u64, Delivery>,
    sequence: u64,
    /// Indices of the original conjuncts Polars must evaluate.
    pub residual: Vec<usize>,
}

impl Batches {
    pub fn stats(&self) -> Stats {
        self.scan.stats()
    }

    pub fn take_next(&mut self) -> VortexResult<Option<ArrayRef>> {
        let host = Arc::clone(&self.host);
        host.pool.block_on(async {
            loop {
                if let Some((frame, consumed)) = self.pending.remove(&self.sequence) {
                    let _ = consumed.send(());
                    self.sequence += 1;
                    return Ok(Some(frame));
                }
                tokio::select! {
                    Some(result) = self.tasks.join_next(), if !self.tasks.is_empty() => {
                        result.map_err(|e| vortex_err!("scan worker: {e}"))??;
                    }
                    Some((index, frame)) = self.receive.recv() => {
                        self.pending.insert(index,frame);
                    }
                    else => {
                        if !self.pending.is_empty() {
                            return Err(vortex_err!("missing output batch {}", self.sequence));
                        }
                        return Ok(None);
                    }
                }
            }
        })
    }
}

impl Drop for Batches {
    fn drop(&mut self) {
        self.scan.cancel(vortex_err!("Polars closed the iterator"));
        self.tasks.abort_all();
    }
}
