#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::clone_on_ref_ptr,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! The same scans on this reader and on the current one, which decodes with Lance's own scheduler
//! and decoder. The rows must be equal. Prints the reads and bytes of each, the footer included.

#[path = "../../scandal-next-parquet/tests/common/mod.rs"]
#[allow(dead_code)]
mod common;
#[allow(dead_code)]
mod support;

use std::cell::Cell as Count;
use std::future::Future;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::types::Float32Type;
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use lance_file::version::ConcreteFileVersion;
use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectIdentity, ObjectSpec, PhysicalReadResult,
};
use scandal::operator::scan::{Scan as OldScan, ScanOrder, ScanRequest, ScanWorkerProgress};
use scandal::plan::{ColumnSelection, FieldOrdinal, IoContext, LazyNode, Plan as OldPlan};
use scandal_next::plan::{Object, Span};
use scandal_next::scan::{Config, LinkEstimate, Progress, Query, Scan, Wanted};
use vortex_array::buffer::BufferHandle;
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::VortexResult;
use vortex_expr::{Expression, and, col, eq, lit, lt};
use vortex_session::VortexSession;

use crate::common::{Rng, concat, expected, same_rows};
use crate::support::{Options, layouts, write};

struct Disk {
    file: Bytes,
    reads: Count<u64>,
    bytes: Count<u64>,
}

impl Disk {
    fn read(&self, offset: u64, len: usize) -> ByteBuffer {
        self.reads.set(self.reads.get() + 1);
        self.bytes.set(self.bytes.get() + len as u64);
        ByteBuffer::from(self.file.slice(offset as usize..offset as usize + len))
    }
}

type Batches = Vec<vortex_array::ArrayRef>;

/// Every read of a round trip completes before the next begins. The clock follows the bytes, so that the
/// measured link is the expected one.
fn drive(scan: &Scan, disk: &Disk, link: LinkEstimate) -> VortexResult<Batches> {
    let clock = Count::new(0);
    let (mut worker, mut batches, mut flying) = (scan.worker(), vec![], vec![]);
    loop {
        let action = worker.step(|| clock.get())?;
        if matches!(action, Progress::Continue | Progress::Idle)
            && let Some(read) = scan.next_read(clock.get())
        {
            flying.push(read);
            continue;
        }
        match action {
            Progress::Output(batch) => batches.push(batch.array),

            Progress::Continue => {}
            Progress::Done => return Ok(batches),
            Progress::Idle => {
                assert!(!flying.is_empty(), "idle with nothing in flight");
                clock.set(clock.get() + link.latency_ns);
                for read in flying.drain(..) {
                    let Span { offset, len, .. } = read.span();
                    clock.set(clock.get() + u64::from(len) * 1_000_000_000 / link.bytes_per_s);
                    read.complete(clock.get(), Ok(disk.read(offset, len as usize)));
                }
            }
        }
    }
}

fn new(
    disk: &Disk,
    filter: Option<&Expression>,
    projection: &[usize],
    link: LinkEstimate,
    session: &VortexSession,
) -> VortexResult<Batches> {
    let config = || Config {
        link,
        objects: vec![Object {
            name: b"file".to_vec(),
            revision: vec![],
        }]
        .into(),

        ..Config::new(session.clone())
    };
    let root = scandal_next_lance::open(0, disk.file.len() as u64, session);
    let plan = Arc::clone(&*scandal_next::seam::load(&root, session, |s| {
        Ok(disk.read(s.offset, s.len as usize))
    })?);
    let query = Query {
        rows: None,
        filter: filter.map(|filter| filter.bind(plan.dtype())).transpose()?,
        emit: scandal_next::fields::Path::project(
            plan.dtype(),
            projection
                .iter()
                .map(|&field| FieldOrdinal(field).into())
                .collect(),
        )?,
        ordered: true,
        wanted: Wanted::All,
    };
    drive(
        &Scan::open(
            plan,
            query,
            Config {
                memory: 1 << 30,
                ..config()
            },
        )?,
        disk,
        link,
    )
}

fn serve(scheduler: &IoScheduler, disk: &Disk) -> usize {
    let mut reads = vec![];
    scheduler.take_reads(usize::MAX, &mut reads);
    let len = disk.file.len() as u64;
    for read in &reads {
        let (offset, size) = match read.read {
            ByteRead::Range {
                byte_offset,
                len_bytes,
                ..
            } => (byte_offset, len_bytes as usize),
            ByteRead::Suffix { len_bytes } => {
                let n = u64::from(len_bytes).min(len);
                (len - n, n as usize)
            }
        };
        let bytes = ByteBuffer::copy_from_aligned(disk.read(offset, size), Alignment::new(64));
        scheduler.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(bytes),
                Some(len),
            )),
        );
    }
    reads.len()
}

fn old(
    disk: &Disk,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
) -> VortexResult<Batches> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build()?;
    let _entered = runtime.enter();
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let spec = ObjectSpec::new(
        ObjectIdentity::unique("file"),
        16,
        None,
        Some(disk.file.len() as u64),
    );
    scheduler.register(spec.clone());
    let file = {
        let scope = scheduler.scope();
        let mut io_session = scope.session();
        let mut io = IoContext::new(&scope, &mut io_session);
        let mut opening = pin!(scandal_lance_file::LanceFormat.open_file(&spec, &mut io));
        loop {
            match opening
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
            {
                Poll::Ready(file) => break file?,
                Poll::Pending => {
                    serve(&scheduler, disk);
                }
            }
        }
    };
    let filter = filter.map(|filter| filter.bind(file.dtype())).transpose()?;
    let columns = ColumnSelection::from_indices(
        projection
            .iter()
            .map(|&field| FieldOrdinal(field))
            .collect(),
    );
    let request =
        ScanRequest::project_columns_with_session(file.dtype(), filter, columns, session)?;
    let scan = OldScan::builder_with_scheduler(
        Arc::new(OldPlan::Lazy(file)),
        request,
        scheduler,
        ScanOrder::RowOrdered,
    )?
    .with_session(session.clone())
    .start();
    let (mut worker, mut batches) = (scan.worker(), vec![]);
    loop {
        match worker.step_inline()? {
            ScanWorkerProgress::Batch(array) => batches.push(array),
            ScanWorkerProgress::Done => return Ok(batches),
            // Its decoder runs on threads of Tokio, so there may be nothing to read for now.
            _ => {
                if serve(scan.scheduler(), disk) == 0 {
                    std::thread::sleep(std::time::Duration::from_micros(200))
                }
            }
        }
    }
}

const ROWS: usize = 20_000;

fn table() -> RecordBatch {
    let mut rng = Rng(7);
    let random: Vec<u64> = (0..ROWS).map(|_| rng.next()).collect();
    let nullable = |i: usize| i % 11 != 3;
    let vectors = random.iter().enumerate().map(|(i, &r)| {
        (i < ROWS).then(|| {
            (0..256)
                .map(move |j| Some((r.rotate_left(j) % 1000) as f32 / 7.0))
                .collect::<Vec<_>>()
        })
    });
    let columns: Vec<(&str, ArrayRef)> = vec![
        ("id", Arc::new(Int64Array::from_iter_values(0..ROWS as i64))),
        (
            "key",
            Arc::new(Int64Array::from_iter_values(
                random.iter().map(|r| (r % 1000) as i64),
            )),
        ),
        (
            "tag",
            Arc::new(StringArray::from_iter((0..ROWS).map(|i| {
                nullable(i).then(|| format!("tag {}", random[i / 4000] % 50 + i as u64 % 5))
            }))),
        ),
        (
            "text",
            Arc::new(StringArray::from_iter((0..ROWS).map(|i| {
                nullable(i).then(|| format!("{:x} and {:x}", random[i], random[ROWS - 1 - i]))
            }))),
        ),
        (
            "body",
            Arc::new(StringArray::from_iter((0..ROWS).map(|i| {
                nullable(i).then(|| format!("{:016x}", random[i]).repeat(20 + i % 60))
            }))),
        ),
        (
            "vector",
            Arc::new(FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(vectors, 256)),
        ),
    ];
    let fields: Vec<_> = columns
        .iter()
        .map(|(name, array)| match array.data_type() {
            DataType::FixedSizeList(item, size) => Field::new(
                *name,
                DataType::FixedSizeList(
                    Arc::new(Field::new(item.name(), DataType::Float32, true)),
                    *size,
                ),
                true,
            ),
            dtype => Field::new(*name, dtype.clone(), true),
        })
        .collect();
    RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns.into_iter().map(|(_, array)| array).collect(),
    )
    .unwrap()
}

#[test]
fn same_rows_as_the_current_reader() -> VortexResult<()> {
    let session = scandal::session::new_scan_session();
    let batch = table();
    let id = |compare: fn(_, _) -> _, value: i64| compare(col("id"), lit(value));
    let cases: Vec<(&str, Option<Expression>, Vec<usize>)> = vec![
        ("all ids and text", None, vec![0, 3]),
        ("all bodies", None, vec![4]),
        ("one row, text", Some(id(eq, 12_345)), vec![3]),
        ("one row, body", Some(id(eq, 12_345)), vec![4]),
        ("one row, vector", Some(id(eq, 12_345)), vec![5]),
        ("first 200, text and body", Some(id(lt, 200)), vec![3, 4]),
        (
            "1 in 1000, text",
            Some(eq(col("key"), lit(7_i64))),
            vec![0, 3],
        ),
        (
            "1 in 1000, body and vector",
            Some(eq(col("key"), lit(7_i64))),
            vec![0, 4, 5],
        ),
        (
            "a tag in some pages",
            Some(eq(col("tag"), lit("tag 3"))),
            vec![0],
        ),
        (
            "a tag that is nowhere",
            Some(eq(col("tag"), lit("tag 999"))),
            vec![0, 4],
        ),
        (
            "one row in a tag",
            Some(and(eq(col("tag"), lit("tag 3")), id(lt, 100))),
            vec![3],
        ),
    ];
    let local = LinkEstimate {
        latency_ns: 100_000,
        bytes_per_s: 3_000_000_000,
    };
    let remote = LinkEstimate {
        latency_ns: 30_000_000,
        bytes_per_s: 1_000_000_000,
    };
    for version in [ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2] {
        let file = write(
            &batch,
            &Options {
                version,
                rows: 4000,
                page: 8 << 20,
                settings: vec![],
            },
        );
        let mut kinds = Default::default();
        layouts(&file, &mut kinds);
        println!(
            "\nversion {version}, {} KB, {kinds:?}\n{:28} {:>20} {:>20} {:>20}",
            file.len() >> 10,
            "reads / KB",
            "current",
            "new, local",
            "new, remote"
        );
        for (name, filter, projection) in &cases {
            let want = expected(&batch, filter.as_ref(), projection, &session);
            print!("{name:28}");
            for engine in 0..3 {
                let disk = Disk {
                    file: file.clone(),
                    reads: Count::new(0),
                    bytes: Count::new(0),
                };
                let got = match engine {
                    0 => old(&disk, filter.as_ref(), projection, &session)?,
                    1 => new(&disk, filter.as_ref(), projection, local, &session)?,
                    _ => new(&disk, filter.as_ref(), projection, remote, &session)?,
                };
                let got = concat(got, &want, &session);
                assert!(
                    got.len() == want.len() && same_rows(&got, &want),
                    "{name}, version {version}, engine {engine}"
                );
                print!(
                    " {:>20}",
                    format!("{} / {}", disk.reads.get(), disk.bytes.get() >> 10)
                );
            }
            println!();
        }
    }
    Ok(())
}
