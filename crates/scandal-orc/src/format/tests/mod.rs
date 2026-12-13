//! Tests through the [`FileFormat`] API over files from [`crate::writer`], checked against brute
//! force over the written values.

mod scan;
mod zones;

use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use scandal::compile::EvidenceEvaluator;
use scandal::format::ExpandedFile;
use scandal::format::{ExpansionRequest, FileFormat};
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, WorkerProgress};
use scandal::plan::LazyNode;
use scandal::plan::NodeIo;
use vortex_array::ArrayRef;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::{OrcFile, OrcFormat};
use crate::OrcColumnKind;
use crate::writer::{OrcValues, OrcWriteColumn, encode_orc_stripe};

/// Three strides, the last one short.
const ROWS: usize = 25_003;

/// Where a test column holds nulls.
#[derive(Copy, Clone, Debug)]
enum Nulls {
    None,
    /// Every other row.
    Half,
    All,
    /// Every row of the second stride.
    SecondStride,
}

impl Nulls {
    const ALL: [Self; 4] = [Self::None, Self::Half, Self::All, Self::SecondStride];

    fn keep<T>(self, row: usize, value: T) -> Option<T> {
        let null = match self {
            Self::None => false,
            Self::Half => row % 2 == 1,
            Self::All => true,
            Self::SecondStride => (10_000..20_000).contains(&row),
        };
        (!null).then_some(value)
    }
}

/// A sorted non-null `id`, then one column of every kind nulled per `nulls`. Floats hold both zeros
/// everywhere and `NaN`s in the last stride only.
fn columns(nulls: Nulls) -> Vec<OrcWriteColumn> {
    let rows = 0..ROWS;
    let int = |r: usize| i32::try_from(r * 37 % 1_001).unwrap_or(0) - 500;
    let float = |r: usize| match r % 11 {
        0 => 0.0,
        1 => -0.0,
        2 if r >= 20_000 && r % 97 == 2 => f64::NAN,
        _ => f64::from(int(r)) * 0.25,
    };
    let col = |name: &str, nullable: bool, values: OrcValues| OrcWriteColumn {
        name: name.to_owned(),
        nullable,
        values,
    };
    vec![
        col(
            "id",
            false,
            OrcValues::Int64(rows.clone().map(|r| Some(r as i64)).collect()),
        ),
        col(
            "i",
            true,
            OrcValues::Int32(rows.clone().map(|r| nulls.keep(r, int(r))).collect()),
        ),
        col(
            "f",
            true,
            OrcValues::Float64(rows.clone().map(|r| nulls.keep(r, float(r))).collect()),
        ),
        col(
            "d",
            true,
            OrcValues::Date32(rows.clone().map(|r| nulls.keep(r, int(r) * 3)).collect()),
        ),
        col(
            "s",
            true,
            OrcValues::Utf8(
                rows.clone()
                    .map(|r| nulls.keep(r, format!("k{:04}", int(r) + 500)))
                    .collect(),
            ),
        ),
        col(
            "b",
            true,
            OrcValues::Bool(rows.map(|r| nulls.keep(r, r % 3 == 0)).collect()),
        ),
    ]
}

/// Row `row` of `values` as a scalar, `None` for null.
fn value(values: &OrcValues, row: usize) -> Option<Scalar> {
    match values {
        OrcValues::Int32(v) => v[row].map(Scalar::from),
        OrcValues::Date32(v) => v[row].map(|days| {
            let DType::Extension(ext) = OrcColumnKind::Date32.dtype(Nullability::NonNullable)
            else {
                unreachable!("ORC dates are an extension type")
            };
            Scalar::extension_ref(ext, Scalar::from(days))
        }),
        OrcValues::Int64(v) => v[row].map(Scalar::from),
        OrcValues::Float64(v) => v[row].map(Scalar::from),
        OrcValues::Utf8(v) => v[row].as_deref().map(Scalar::from),
        OrcValues::Bool(v) => v[row].map(Scalar::from),
    }
}

/// One written file on an in-memory scheduler.
struct Fixture {
    scheduler: Arc<IoScheduler>,
    driver: MemoryObjectDriver,
    object: ObjectId,
    columns: Vec<OrcWriteColumn>,
}

impl Fixture {
    fn new(columns: Vec<OrcWriteColumn>) -> VortexResult<Self> {
        let bytes: Bytes = encode_orc_stripe(&columns)?;
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let object = scheduler.register(ObjectSpec::new(
            ObjectIdentity::named("mem://test.orc"),
            16,
            None,
            Some(bytes.len() as u64),
        ));
        let driver = MemoryObjectDriver::new();
        driver.insert(object, bytes);
        Ok(Self {
            scheduler,
            driver,
            object,
            columns,
        })
    }

    /// Completes every read the scheduler has queued.
    fn pump(&self) {
        let mut reads: Vec<PhysicalRead> = Vec::new();
        self.scheduler.take_reads(64, &mut reads);
        for read in reads {
            let id = read.id;
            if let Some(result) = self.driver.execute_read_sync(read) {
                self.scheduler.complete(id, result);
            }
        }
    }

    /// Runs `f` with a fresh `NodeIo` on this fixture's scheduler.
    fn with_io<R>(&self, f: impl FnOnce(&mut NodeIo<'_>) -> R) -> R {
        let scope = self.scheduler.scope();
        let mut session = scope.session();
        let mut io = NodeIo::new(&scope, &mut session);
        f(&mut io)
    }

    /// Polls `fut`, pumping reads, until it resolves.
    fn block_on<T>(&self, fut: impl Future<Output = VortexResult<T>>) -> VortexResult<T> {
        let mut fut = pin!(fut);
        let mut cx = Context::from_waker(Waker::noop());
        for _ in 0..1_000 {
            if let Poll::Ready(res) = fut.as_mut().poll(&mut cx) {
                return res;
            }
            self.pump();
        }
        vortex_bail!("ORC future did not resolve")
    }

    fn spec(&self) -> VortexResult<ObjectSpec> {
        self.scheduler
            .object_spec(self.object)
            .ok_or_else(|| vortex_err!("the object is not registered"))
    }

    fn open(&self) -> VortexResult<Arc<dyn LazyNode>> {
        let spec = self.spec()?;
        self.with_io(|io| self.block_on(OrcFormat.open(&spec, io)))
    }

    fn open_concrete(&self) -> VortexResult<OrcFile> {
        let spec = self.spec()?;
        self.with_io(|io| self.block_on(OrcFile::open(&spec, io)))
    }

    fn plan(&self, file: &dyn LazyNode, request: &ExpansionRequest) -> VortexResult<ExpandedFile> {
        self.with_io(|io| self.block_on(ExpandedFile::expand(file, request, io)))
    }

    /// Scans `plan` with `host_request`, in row order.
    fn scan(&self, plan: &ExpandedFile, host_request: &ScanRequest) -> VortexResult<Vec<ArrayRef>> {
        let scan = Scan::open_with_scheduler(
            Arc::clone(&plan.plan),
            host_request.clone(),
            Arc::clone(&self.scheduler),
            ScanOrder::RowOrdered,
        )?;
        let mut worker = scan.worker();
        let mut batches = Vec::new();
        loop {
            match worker.step()? {
                WorkerProgress::Batch(batch) => batches.push(batch),
                WorkerProgress::Done => return Ok(batches),
                WorkerProgress::Yield | WorkerProgress::Blocked(_) => self.pump(),
            }
        }
    }
}

fn exec_ctx() -> vortex_array::ExecutionCtx {
    EvidenceEvaluator::pruning_execution_ctx()
}
