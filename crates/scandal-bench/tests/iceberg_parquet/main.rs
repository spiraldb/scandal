//! Iceberg planning against a physical Parquet adapter, using only public APIs.
#![allow(clippy::tests_outside_test_module)]

mod deletes;
mod files;
mod table;

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::task::{Context, Poll, Waker};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use futures::FutureExt as _;
use futures::future::BoxFuture;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use roaring::RoaringTreemap;
use rustc_hash::FxHashMap;
use scandal::compile::ZoneStats;
use scandal::format::ExpandedFile;
use scandal::format::{FileFormat, ScanRequirements};
use scandal::io::{
    ByteRead, IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalReadResult,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::LazyNode;
use scandal::plan::{
    AggRequest, AggregateEmptyOptions, AggregateFnVTableExt, FieldOrdinal, IoContext,
    NumericalAggregateOpts, Plan, ValueBound, bound,
};
use scandal_parquet::{ParquetFormat, ParquetSession};
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::scalar::Scalar;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use scandal_iceberg::{IcebergDataFile, IcebergDeletes, IcebergManifestEntry, PuffinDvLocation};
use scandal_iceberg::{IcebergTable, PosDeleteSource, PuffinDv};

const ROWS: i64 = 1_000;
const ROW_GROUP_ROWS: usize = 250;

/// In-memory objects behind one query's scheduler, counting the reads each receives.
struct Store {
    scheduler: Arc<IoScheduler>,
    objects: FxHashMap<ObjectId, (Bytes, usize)>,
}

impl Store {
    fn new() -> Self {
        Self {
            scheduler: Arc::new(IoScheduler::new(IoLimits::unlimited(), None)),
            objects: FxHashMap::default(),
        }
    }

    fn put(&mut self, spec: ObjectSpec, bytes: Bytes) -> ObjectId {
        let id = self.scheduler.register(spec);
        self.objects.insert(id, (bytes, 0));
        id
    }

    fn gets(&self, id: ObjectId) -> usize {
        self.objects.get(&id).map_or(0, |(_, gets)| *gets)
    }

    fn pump(&mut self) {
        pump(&self.scheduler, &mut self.objects);
    }

    /// Opens the file `object` through `format`.
    fn open(
        &mut self,
        format: &dyn FileFormat,
        object: &ObjectSpec,
    ) -> VortexResult<Arc<dyn LazyNode>> {
        let scheduler = Arc::clone(&self.scheduler);
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        drive(&scheduler, &mut self.objects, format.open(object, &mut io))?.map(|f| f.into_node())
    }

    /// Plans `request` against `file`.
    fn plan(&mut self, file: &dyn LazyNode, request: &ScanRequest) -> VortexResult<ExpandedFile> {
        let scheduler = Arc::clone(&self.scheduler);
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        drive(
            &scheduler,
            &mut self.objects,
            ExpandedFile::expand(
                file,
                &request.for_expansion(scandal::compile::EvidenceEvaluator::default_session()),
                &mut io,
            )
            .boxed(),
        )?
    }

    /// Plans `request` against `node` in parts, as `(rows, planned rows)`.
    fn parts(
        &mut self,
        node: &dyn LazyNode,
        request: &ScanRequest,
    ) -> VortexResult<Vec<(Range<u64>, u64)>> {
        let scheduler = Arc::clone(&self.scheduler);
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let parts = drive(
            &scheduler,
            &mut self.objects,
            node.expand_parts(
                &request.for_expansion(scandal::compile::EvidenceEvaluator::default_session()),
                &mut io,
            )
            .ok_or_else(|| vortex_err!("Iceberg must supply file parts"))?,
        )??;
        Ok(parts
            .into_iter()
            .map(|part| {
                (
                    part.parent_row_range,
                    part.plan.row_domain().estimated_rows(),
                )
            })
            .collect())
    }

    /// Scans `plan` with `request`, returning the `id` column in row order.
    fn scan_ids(&mut self, plan: Arc<Plan>, request: ScanRequest) -> VortexResult<Vec<i64>> {
        let [ids] = self.scan_columns::<1>(plan, request)?;
        Ok(ids)
    }

    /// Scans `plan` with `request`, returning `(ids, static_zones_pruned)` from scan telemetry.
    fn scan_ids_and_static_pruned(
        &mut self,
        plan: Arc<Plan>,
        request: ScanRequest,
    ) -> VortexResult<(Vec<i64>, u64)> {
        let scan = Scan::open_with_scheduler(
            plan,
            request,
            Arc::clone(&self.scheduler),
            ScanOrder::RowOrdered,
        )?;
        let mut worker = scan.worker();
        let mut ctx = ExecutionCtx::new(ParquetSession::new());
        let mut ids = Vec::new();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(batch) => {
                    let batch = batch.execute::<StructArray>(&mut ctx)?;
                    let col = batch
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    ids.extend_from_slice(col.as_slice::<i64>());
                }
                ScanWorkerProgress::Done => {
                    return Ok((ids, scan.telemetry().static_zones_pruned));
                }
                ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => self.pump(),
            }
        }
    }

    fn scan_columns<const N: usize>(
        &mut self,
        plan: Arc<Plan>,
        request: ScanRequest,
    ) -> VortexResult<[Vec<i64>; N]> {
        let scan = Scan::open_with_scheduler(
            plan,
            request,
            Arc::clone(&self.scheduler),
            ScanOrder::RowOrdered,
        )?;
        let mut worker = scan.worker();
        let mut ctx = ExecutionCtx::new(ParquetSession::new());
        let mut columns = std::array::from_fn(|_| Vec::new());
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(batch) => {
                    let batch = batch.execute::<StructArray>(&mut ctx)?;
                    for (index, values) in columns.iter_mut().enumerate() {
                        let col = batch
                            .unmasked_field(index)
                            .clone()
                            .execute::<PrimitiveArray>(&mut ctx)?;
                        values.extend_from_slice(col.as_slice::<i64>());
                    }
                }
                ScanWorkerProgress::Done => return Ok(columns),
                ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => self.pump(),
            }
        }
    }
}

/// Serves every queued read from `objects`, counting reads per object.
fn pump(scheduler: &IoScheduler, objects: &mut FxHashMap<ObjectId, (Bytes, usize)>) {
    let mut reads = Vec::new();
    scheduler.take_reads(usize::MAX, &mut reads);
    for read in reads {
        let result = objects
            .get_mut(&read.object)
            .ok_or_else(|| Arc::new(vortex_err!("unknown object {:?}", read.object)))
            .map(|(bytes, gets)| {
                *gets += 1;
                let len = bytes.len() as u64;
                let (start, end) = match read.read {
                    ByteRead::Range {
                        byte_offset: offset,
                        len_bytes: len,
                        ..
                    } => (offset, offset + u64::from(len)),
                    ByteRead::Suffix { len_bytes: n } => (len - u64::from(n).min(len), len),
                };
                let at = |pos: u64| usize::try_from(pos).unwrap_or(usize::MAX);
                let slice = bytes.slice(at(start)..at(end));
                let buf = ByteBuffer::from(slice).aligned(read.read.alignment());
                PhysicalReadResult::new(BufferHandle::new_host(buf), Some(len))
            });
        scheduler.complete(read.id, result);
    }
}

/// Polls `fut` to completion, serving its reads between polls.
fn drive<T>(
    scheduler: &IoScheduler,
    objects: &mut FxHashMap<ObjectId, (Bytes, usize)>,
    mut fut: BoxFuture<'_, T>,
) -> VortexResult<T> {
    let mut cx = Context::from_waker(Waker::noop());
    for _ in 0..1_024 {
        if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            return Ok(out);
        }
        pump(scheduler, objects);
    }
    vortex_bail!("future did not finish")
}

/// `id = 0..1000` in four row groups of 250 rows.
fn data_file() -> VortexResult<Bytes> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let ids = Int64Array::from_iter_values(0..ROWS);
    let batch =
        RecordBatch::try_new(schema, vec![Arc::new(ids)]).map_err(|e| vortex_err!("{e}"))?;
    write_groups(&batch)
}

fn write_groups(batch: &RecordBatch) -> VortexResult<Bytes> {
    let schema = batch.schema();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(ROW_GROUP_ROWS))
        .build();
    let mut buf = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut buf, schema, Some(props)).map_err(|e| vortex_err!("{e}"))?;
    writer.write(batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(buf))
}

/// The table type: the data file's own type, read once on a throwaway scheduler.
fn table_dtype(format: &Arc<dyn FileFormat>, bytes: &Bytes) -> VortexResult<DType> {
    let mut store = Store::new();
    store.put(data_spec(bytes), bytes.clone());
    let opened = store.open(format.as_ref(), &data_spec(bytes))?;
    Ok(opened.dtype().clone())
}

fn data_spec(bytes: &Bytes) -> ObjectSpec {
    ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/data/0.parquet", "v1"),
        16,
        None,
        Some(bytes.len() as u64),
    )
}

fn manifest() -> IcebergManifestEntry {
    let stats = ZoneStats::from_raw_bounds(
        Some(Scalar::from(0_i64)),
        Some(Scalar::from(ROWS - 1)),
        Some(0),
        None,
        true,
        &DType::Primitive(vortex_array::dtype::PType::I64, Nullability::NonNullable),
    );
    IcebergManifestEntry::new(ROWS as u64).with_column_bounds(FieldOrdinal(0), stats)
}

fn request(dtype: &DType, min_id: i64) -> ScanRequest {
    let filter = bound::gt_eq(bound::col("id", dtype.clone()), bound::lit(min_id));
    ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(dtype))
}

fn parquet() -> Arc<dyn FileFormat> {
    Arc::new(ParquetFormat::new(ParquetSession::new()))
}
