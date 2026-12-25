//! The current engine with its own readers, configured as the DataFusion integration does.

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use scandal::format::{FileFormat, ScanHints};
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalReadId, PhysicalReadResult};
use scandal::operator::scan::{Scan, ScanOrder, ScanRequest, ScanWorker, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, Plan};
use scandal::sync::WaitRegistration;
use scandal_duckdb_format::DuckDbFormat;
use scandal_parquet::ParquetFormat;
use scandal_vortex::VortexFormat;
use vortex_array::ExecutionCtx;
use vortex_array::buffer::BufferHandle;
use vortex_buffer::ByteBuffer;
use vortex_error::{SharedVortexResult, VortexResult};
use vortex_session::VortexSession;

use crate::host::{Bell, Disk, Format, Job, Progress, ReadAt};
use crate::queries::Case;

pub struct Old {
    scan: Scan,
    len: u64,
    readers: Bell,
}

struct Ring(Arc<Bell>);

impl Wake for Ring {
    fn wake(self: Arc<Self>) {
        self.0.ring();
    }
}

fn take(scheduler: &IoScheduler, len: u64, max: usize) -> Vec<ReadAt> {
    let mut reads = vec![];
    scheduler.take_reads(max, &mut reads);
    let at = |id: PhysicalReadId, read: ByteRead| match read {
        ByteRead::Range { byte_offset, len_bytes, alignment } => {
            ReadAt { id: id.0, offset: byte_offset, len: len_bytes as usize, align: alignment }
        }
        ByteRead::Suffix { len_bytes } => {
            let n = u64::from(len_bytes).min(len);
            ReadAt { id: id.0, offset: len - n, len: n as usize, align: read.alignment() }
        }
    };
    reads.into_iter().map(|read| at(read.id, read.read)).collect()
}

fn complete(scheduler: &IoScheduler, len: u64, read: ReadAt, bytes: SharedVortexResult<ByteBuffer>) {
    let result = bytes.map(|bytes| PhysicalReadResult::new(BufferHandle::new_host(bytes), Some(len)));
    scheduler.complete(PhysicalReadId(read.id), result);
}

pub fn open(case: &Case, disk: &Disk, session: &VortexSession, workers: usize) -> VortexResult<Old> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let spec = ObjectSpec::new(ObjectIdentity::named("file"), 128, None, Some(disk.len));
    scheduler.register(spec.clone());
    let format: Box<dyn FileFormat> = match &disk.format {
        Format::Parquet => Box::new(ParquetFormat::new(session.clone())),
        Format::Vortex => Box::new(VortexFormat::new(session.clone())),
        Format::Lance => Box::new(scandal_lance_file::LanceFormat),
        Format::DuckDb { table } => Box::new(DuckDbFormat::table(table.as_str())),
    };
    let node = {
        let scope = scheduler.scope();
        let mut io_session = scope.session();
        let mut io = IoContext::new(&scope, &mut io_session);
        let mut opening = pin!(format.open(&spec, &mut io));
        loop {
            match opening.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
                Poll::Ready(file) => break file?.into_node(),
                Poll::Pending => {
                    for read in take(&scheduler, disk.len, usize::MAX) {
                        complete(&scheduler, disk.len, read, disk.read(read.offset, read.len, read.align));
                    }
                }
            }
        }
    };
    let dtype = node.dtype().clone();
    let filter = case.filter(&dtype, session)?;
    let columns = ColumnSelection::from_indices(case.columns(&dtype)?.into_iter().map(FieldOrdinal).collect());
    let request = ScanRequest::project_columns_with_session(&dtype, filter, columns, session)?
        .with_hints(ScanHints { expected_workers: workers, ..ScanHints::default() });
    let scan = Scan::builder_with_scheduler(Arc::new(Plan::Lazy(node)), request, scheduler, ScanOrder::Unordered)?
        .with_session(session.clone())
        .with_expected_workers(workers)
        .with_predicate_timing()
        .start();
    Ok(Old { scan, len: disk.len, readers: Bell::default() })
}

impl Job for Old {
    /// The registration lives until the next step.
    type Worker = (ScanWorker, Option<WaitRegistration>, Arc<Bell>);
    fn worker(&self) -> Self::Worker {
        (self.scan.worker(), None, Arc::default())
    }
    fn bell<'a>(&'a self, worker: &'a Self::Worker) -> &'a Bell {
        &worker.2
    }
    fn readers(&self) -> &Bell {
        &self.readers
    }
    fn step(&self, (worker, parked, bell): &mut Self::Worker, _: &mut ExecutionCtx) -> VortexResult<Progress> {
        *parked = None;
        let progress = worker.step_inline()?;
        // This engine does not say when it has reads.
        self.readers.ring();
        Ok(match progress {
            ScanWorkerProgress::Batch(array) => Progress::Batch(array),
            ScanWorkerProgress::Yield => Progress::Continue,
            ScanWorkerProgress::Blocked(waiter) => {
                *parked = waiter.register_scoped(Arc::new(Ring(Arc::clone(bell))).into());
                if parked.is_some() { Progress::Idle } else { Progress::Continue }
            }
            ScanWorkerProgress::Done => Progress::Done,
            ScanWorkerProgress::Compute(_) => unreachable!("an inline step computes"),
        })
    }
    fn take_reads(&self, max: usize) -> Vec<ReadAt> {
        take(self.scan.scheduler(), self.len, max)
    }
    fn complete(&self, read: ReadAt, bytes: SharedVortexResult<ByteBuffer>) {
        complete(self.scan.scheduler(), self.len, read, bytes);
    }
}
