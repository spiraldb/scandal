//! `scandal-next` with its own readers.

use std::sync::Arc;
use std::time::Instant;

use object_store::ObjectStoreExt;
use scandal_next::plan::FieldOrdinal;
use scandal_next::plan::{Cell, Plan, Span};
use scandal_next::scan::{
    Config, LinkEstimate, Query, QueuedReader, ReaderQueue, Scan, Stats, Wanted, Worker,
};
use vortex_array::ExecutionCtx;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexResult, vortex_err};
use vortex_session::VortexSession;

use crate::host::{Bell, Disk, Format, Job, Progress};
use crate::queries::Case;

pub struct New {
    scan: Arc<Scan>,
    readers: ReaderQueue,
    align: Alignment,
    bell: Arc<Bell>,
    start: Instant,
}

/// Vortex copies buffers that are not aligned, and a read of the new engine does not say what
/// it needs.
fn alignment(disk: &Disk) -> Alignment {
    if matches!(disk.format, Format::Vortex) {
        Alignment::new(64)
    } else {
        Alignment::none()
    }
}

pub fn open(
    case: &Case,
    disk: &Disk,
    session: &VortexSession,
    workers: usize,
) -> VortexResult<New> {
    let root: Cell<Arc<Plan>> = match &disk.format {
        Format::Parquet => scandal_next_parquet::open(0, disk.len, session),
        Format::Vortex => scandal_next_vortex::open(0, disk.len, session),
        Format::Lance => scandal_next_lance::open(0, disk.len, session),
        Format::DuckDb { table } => scandal_next_duckdb::open(0, table, session),
    };
    let start = Instant::now();
    let job = |open: &dyn Fn(Config) -> VortexResult<Scan>| -> VortexResult<New> {
        let bell = Arc::<Bell>::default();
        let rung = Arc::clone(&bell);
        let mut config = Config {
            memory: 1 << 30,
            workers,
            reader: Arc::new({
                let bell = Arc::clone(&bell);
                move || bell.ring()
            }),
            notify: Arc::new(move || rung.ring()),
            ..Config::new(session.clone())
        };
        if let Some(remote) = &disk.remote {
            config.link = LinkEstimate {
                bytes_per_s: remote.store.rate,
                ..LinkEstimate::OBJECT_STORE
            };
        }
        Ok(New {
            scan: Arc::new(open(config)?),
            readers: ReaderQueue::default(),
            align: alignment(disk),
            bell,
            start,
        })
    };
    let plan = Arc::clone(&*scandal_next::seam::load(&root, session, |s| {
        let align = alignment(disk);
        if let Some(remote) = &disk.remote {
            let store = &remote.store;
            remote
                .runtime
                .block_on(store.get_range(&store.path, s.offset..s.offset + u64::from(s.len)))
                .map(|data| ByteBuffer::from(data).aligned(align))
                .map_err(|e| vortex_err!("{e}"))
        } else {
            disk.read(s.offset, s.len as usize, align)
                .map_err(Into::into)
        }
    })?);
    let query = || -> VortexResult<Query> {
        Ok(Query {
            rows: None,
            filter: case.filter(plan.dtype(), session)?,
            emit: scandal_next::fields::Path::project(
                plan.dtype(),
                case.columns(plan.dtype())?
                    .into_iter()
                    .map(|field| FieldOrdinal(field).into())
                    .collect(),
            )?,
            ordered: false,
            wanted: Wanted::All,
        })
    };
    job(&|config| Scan::open(Arc::clone(&plan), query()?, config))
}

impl New {
    pub fn stats(&self) -> Stats {
        self.scan.stats()
    }
    fn now(&self) -> u64 {
        u64::try_from(self.start.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }
}

impl Job for New {
    type Worker = Worker;
    type Read = QueuedReader;
    fn readers(&self, capacity: usize) -> Vec<Self::Read> {
        self.readers.fill(&self.scan).take(capacity).collect()
    }
    fn worker(&self) -> Worker {
        self.scan.worker()
    }
    fn bell<'a>(&'a self, _: &'a Worker) -> &'a Bell {
        &self.bell
    }
    fn ring(&self) {
        self.bell.ring();
    }
    fn step(&self, worker: &mut Worker, _: &mut ExecutionCtx) -> VortexResult<Progress> {
        use scandal_next::scan::Progress as P;
        Ok(match worker.step(|| self.now())? {
            P::Output(batch) => Progress::Batch(batch.array),
            P::Continue => Progress::Continue,
            P::Idle => Progress::Idle,
            P::Done => Progress::Done,
        })
    }
    fn serve(&self, reader: QueuedReader, disk: &Disk) {
        if let Some(remote) = &disk.remote {
            let store = Arc::clone(&remote.store);
            let start = self.start;
            let align = self.align;
            let scan = Arc::clone(&self.scan);
            remote.spawn(async move {
                let Some(read) = reader.next_read(
                    &scan,
                    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
                ) else {
                    return;
                };
                let Span { offset, len, .. } = read.span();
                let bytes = store
                    .get_range(&store.path, offset..offset + len as u64)
                    .await
                    .map(|data| ByteBuffer::from(data).aligned(align))
                    .map_err(|e| vortex_err!("{e}"));
                read.complete(
                    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX),
                    bytes,
                );
            });
            return;
        }
        let Some(read) = reader.next_read(&self.scan, self.now()) else {
            return;
        };
        let Span { offset, len, .. } = read.span();
        let bytes = disk.read(offset, len as usize, self.align);
        read.complete(self.now(), bytes.map_err(Into::into));
    }
}
