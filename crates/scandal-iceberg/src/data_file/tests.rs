use std::ops::Range;
use std::sync::atomic::AtomicUsize;
use std::sync::{Arc, OnceLock};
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

use super::{IcebergDataFile, IcebergDeletes, IcebergManifestEntry, PuffinDvLocation};
use crate::{IcebergTable, PosDeleteSource, PuffinDv};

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
        drive(&scheduler, &mut self.objects, format.open(object, &mut io))?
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

#[test]
fn renamed_nullable_column_needs_iceberg_identity() -> VortexResult<()> {
    let bytes = data_file()?;
    let dtype = DType::Struct(
        [("renamed", Scalar::from(0_i64).dtype().as_nullable())]
            .into_iter()
            .collect(),
        Nullability::NonNullable,
    );
    let file = IcebergDataFile::new(data_spec(&bytes), manifest(), dtype.clone(), parquet());
    let mut store = Store::new();
    store.put(data_spec(&bytes), bytes);
    let host = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype));
    let Err(error) = store.plan(&file, &host) else {
        vortex_bail!("missing name incorrectly accepted as a column of nulls");
    };
    assert!(error.to_string().contains("Iceberg field IDs"), "{error}");
    Ok(())
}

#[test]
fn manifest_pruned_file_reads_neither_data_nor_deletes() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter([1_u64, 2]))?);
    let dv_spec = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/dv.puffin", "v1"),
        4,
        None,
        None,
    );
    let location = PuffinDvLocation {
        object: dv_spec.clone(),
        offset: 0,
        length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
    };
    let file = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::PuffinDv(location)),
        dtype.clone(),
        format,
    );

    let mut store = Store::new();
    let data = store.put(data_spec(&bytes), bytes);
    let dv_obj = store.put(dv_spec, dv);
    let req = request(&dtype, ROWS);
    let file: Arc<dyn LazyNode> = Arc::new(file);
    let scan = Scan::open(
        Arc::new(Plan::Lazy(Arc::clone(&file))),
        req.clone(),
        ScanOrder::Unordered,
    )?;
    let mut worker = scan.worker();
    let mut issued = false;
    for _ in 0..32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = std::thread::spawn(move || work.execute())
                    .join()
                    .map_err(|_| vortex_err!("manifest worker panicked"))?;
                assert!(matches!(
                    worker.step()?,
                    ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
                ));
                issued = true;
                worker.complete(result)?;
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Done => break,
            other => vortex_bail!("manifest rejection after issue={issued} produced {other:?}"),
        }
    }
    assert!(issued && matches!(worker.step()?, ScanWorkerProgress::Done));
    let planned = store.plan(file.as_ref(), &req)?;
    assert!(matches!(planned.plan.as_ref(), Plan::Empty { .. }));
    assert_eq!(
        store.scan_ids(planned.plan, req.clone())?,
        Vec::<i64>::new()
    );
    assert_eq!((store.gets(data), store.gets(dv_obj)), (0, 0));
    Ok(())
}

#[test]
fn puffin_dv_deletes_match_brute_force_past_pruned_row_groups() -> VortexResult<()> {
    for reordered in [false, true] {
        check_file_relative_deletes(reordered)?;
    }
    Ok(())
}

fn check_file_relative_deletes(reordered: bool) -> VortexResult<()> {
    // In the evolved layout the table's filter column is second on disk. Using the table ordinal
    // for Parquet pruning would reject every group based on negative payloads.
    let schema = Arc::new(Schema::new(vec![
        Field::new("payload", DataType::Int64, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let payload = |id: i64| -1 - id;
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values((0..ROWS).map(payload))),
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let batch = if reordered {
        batch
    } else {
        batch.project(&[1, 0]).map_err(|e| vortex_err!("{e}"))?
    };
    let bytes = write_groups(&batch)?;
    let int = Scalar::from(0_i64).dtype().clone();
    let dtype = DType::Struct(
        [("id", int.clone()), ("payload", int)]
            .into_iter()
            .collect(),
        Nullability::NonNullable,
    );
    // Repeat local ordinals in different groups, with asymmetric neighbors
    // so a delete source accidentally rebased after pruning changes the rows.
    let deleted = [1_u64, 249, 250, 251, 499, 500, 502, 749, 750, 751, 998];
    let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter(
        deleted.iter().copied(),
    ))?);
    // The vector sits mid-object, as in a `.puffin` file holding several blobs.
    let mut puffin = vec![0_u8; 32];
    puffin.extend_from_slice(&dv);
    let dv_spec = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/dv.puffin", "v1"),
        4,
        None,
        None,
    );
    let location = PuffinDvLocation {
        object: dv_spec.clone(),
        offset: 32,
        length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
    };
    let file = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::PuffinDv(location)),
        dtype.clone(),
        parquet(),
    );

    let cases = [(500, 2), (251, 3), (999, 1), (0, 4)];
    for (pass, (min_id, groups)) in cases.into_iter().enumerate() {
        let mut store = Store::new();
        // Occupy the cold scheduler's data ID on warm opens.
        let decoy = (pass != 0).then(|| {
            store.put(
                ObjectSpec::nvme("decoy", Some(bytes.len() as u64)),
                bytes.clone(),
            )
        });
        let data = store.put(data_spec(&bytes), bytes.clone());
        let dv_obj = store.put(dv_spec.clone(), Bytes::from(puffin.clone()));
        let req = request(&dtype, min_id);
        let planned = store.plan(&file, &req)?;
        // The name-remapped projection may retain extra groups for
        // residual evaluation. Require a real pruning witness on the
        // identical ordered schema and identical answers on both.
        if !reordered {
            assert_eq!(
                planned.plan.row_domain().estimated_rows(),
                groups * ROW_GROUP_ROWS as u64
            );
        }
        assert_eq!(store.gets(dv_obj), 0, "planning fetched deletes");
        let [ids, payloads] = store.scan_columns::<2>(planned.plan, req.clone())?;
        let expected: Vec<_> = (min_id..ROWS)
            .filter(|&id| !deleted.contains(&(id as u64)))
            .collect();
        assert_eq!(ids, expected, "min_id = {min_id}");
        assert_eq!(
            payloads,
            expected.into_iter().map(payload).collect::<Vec<_>>()
        );
        assert_eq!(store.gets(dv_obj), usize::from(pass == 0));
        assert!(store.gets(data) > 0);
        if let Some(id) = decoy {
            assert_eq!(store.gets(id), 0);
        }
    }
    Ok(())
}

/// Deletes reach the inner format with the request, so it still prunes row groups by their
/// statistics: the plan covers only the row groups the filter keeps, and those are all it reads.
#[test]
fn puffin_dv_file_still_prunes_row_groups() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter([3_u64, 900]))?);
    let dv_spec = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/dv.puffin", "v1"),
        4,
        None,
        None,
    );
    let location = PuffinDvLocation {
        object: dv_spec.clone(),
        offset: 0,
        length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
    };
    let with_dv = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::PuffinDv(location)),
        dtype.clone(),
        Arc::clone(&format),
    );
    let without_dv = IcebergDataFile::new(data_spec(&bytes), manifest(), dtype.clone(), format);

    let req = request(&dtype, 800);
    let mut data_gets = Vec::new();
    for file in [&with_dv, &without_dv] {
        let mut store = Store::new();
        let data = store.put(data_spec(&bytes), bytes.clone());
        let dv_obj = store.put(dv_spec.clone(), dv.clone());
        let planned = store.plan(file, &req)?;
        // Only the last row group (rows 750..1000) can hold `id >= 800`.
        assert_eq!(
            planned.plan.row_domain().estimated_rows(),
            ROW_GROUP_ROWS as u64
        );
        let got = store.scan_ids(planned.plan, req.clone())?;
        let expected: Vec<i64> = (800..ROWS)
            .filter(|&id| !(std::ptr::eq(file, &with_dv) && id == 900))
            .collect();
        assert_eq!(got, expected);
        assert_eq!(
            store.gets(dv_obj),
            usize::from(std::ptr::eq(file, &with_dv))
        );
        data_gets.push(store.gets(data));
    }
    assert_eq!(data_gets[0], data_gets[1], "the vector costs no data reads");
    Ok(())
}

#[test]
fn count_star_observes_puffin_deletes_under_row_group_evidence() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let deleted = RoaringTreemap::from_iter([1_u64, 2, 250, 499, 500, 750, 999]);
    let dv = Bytes::from(PuffinDv::encode(&deleted)?);
    let object = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/dv.puffin", "v1"),
        4,
        None,
        None,
    );
    let location = PuffinDvLocation {
        object: object.clone(),
        offset: 0,
        length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
    };
    for (lazy, external) in [(true, false), (false, false), (true, true)] {
        let mut store = Store::new();
        store.put(data_spec(&bytes), bytes.clone());
        let dv_obj = store.put(object.clone(), dv.clone());
        let file = IcebergDataFile::new(
            data_spec(&bytes),
            manifest().with_deletes(IcebergDeletes::PuffinDv(location.clone())),
            dtype.clone(),
            Arc::clone(&format),
        );
        let cached = Arc::clone(&file.deletion_vector);
        let mut request = ScanRequest::new(
            None,
            scandal::plan::Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        );
        let plan = if external {
            let root = store.open(format.as_ref(), &data_spec(&bytes))?;
            request = request.with_deletes(Arc::new(PosDeleteSource::from_positions(
                deleted.iter().collect(),
                Arc::new(AtomicUsize::new(0)),
            )));
            Arc::new(Plan::Lazy(root))
        } else if lazy {
            Arc::new(Plan::Lazy(Arc::new(file)))
        } else {
            store.plan(&file, &request)?.plan
        };
        let scan = Scan::open_with_scheduler(
            plan,
            request,
            Arc::clone(&store.scheduler),
            ScanOrder::Unordered,
        )?;
        let mut worker = scan.worker();
        let mut accepted_after_read = false;
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    let result = work.execute();
                    if lazy && store.gets(dv_obj) != 0 && !accepted_after_read {
                        // Executing the parse cannot publish into a cache shared by other scans.
                        assert!(cached.get().is_none());
                        accepted_after_read = true;
                    }
                    worker.complete(result)?;
                }
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => store.pump(),
                ScanWorkerProgress::Batch(_) => vortex_bail!("unexpected batch in aggregate scan"),
            }
        }
        if lazy && !external {
            assert!(accepted_after_read && cached.get().is_some());
        }
        let count = worker.take_accumulators()?.finish()?;
        assert_eq!(
            count,
            vec![Scalar::from(993_u64)],
            "lazy = {lazy}, external = {external}"
        );
        assert_eq!(store.gets(dv_obj), usize::from(!external));
    }
    Ok(())
}

#[test]
fn positional_deletes_match_brute_force() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let deleted = vec![0_u64, 1, 249, 250, 500, 777, 999];
    let source = PosDeleteSource::from_positions(deleted.clone(), Arc::new(AtomicUsize::new(0)));
    let file = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::Positional(Arc::new(source))),
        dtype.clone(),
        format,
    );

    let mut store = Store::new();
    store.put(data_spec(&bytes), bytes);
    let req = request(&dtype, 300);
    let planned = store.plan(&file, &req)?;
    let got = store.scan_ids(planned.plan, req.clone())?;
    let expected: Vec<i64> = (300..ROWS)
        .filter(|&id| !deleted.contains(&(id as u64)))
        .collect();
    assert_eq!(got, expected);
    Ok(())
}

#[test]
fn summarize_answers_from_the_manifest_and_only_bounds_under_deletes() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let ask = |file: &IcebergDataFile, func| -> VortexResult<Option<Scalar>> {
        Ok(file.exact_summary(&AggRequest::top_field(&dtype, FieldOrdinal(0), func)?))
    };
    let min = || Min.bind(NumericalAggregateOpts::default());
    let nulls = || NullCount.bind(AggregateEmptyOptions);
    let lower = ValueBound::top_field(&dtype, FieldOrdinal(0), false)?;
    let upper = ValueBound::top_field(&dtype, FieldOrdinal(0), true)?;

    let plain = IcebergDataFile::new(
        data_spec(&bytes),
        manifest(),
        dtype.clone(),
        Arc::clone(&format),
    );
    let rows = Scalar::primitive(ROWS as u64, Nullability::NonNullable);
    assert_eq!(plain.exact_summary(&AggRequest::row_count()), Some(rows));
    assert_eq!(
        ask(&plain, min())?,
        Some(Scalar::from(0_i64).into_nullable())
    );
    assert_eq!(
        ask(&plain, nulls())?,
        Some(Scalar::primitive(0_u64, Nullability::NonNullable))
    );
    assert_eq!(
        plain.value_bound(&upper),
        Some(Scalar::from(ROWS - 1).into_nullable())
    );

    let source = PosDeleteSource::preloaded(scandal::plan::RowSet::from_indices(vec![0])?);
    let deleted = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::Positional(Arc::new(source))),
        dtype.clone(),
        format,
    );
    assert_eq!(deleted.exact_summary(&AggRequest::row_count()), None);
    assert_eq!(ask(&deleted, min())?, None);
    assert_eq!(ask(&deleted, nulls())?, None);
    assert_eq!(
        deleted.value_bound(&lower),
        Some(Scalar::from(0_i64).into_nullable())
    );
    Ok(())
}

/// Physical addresses can jump over entire files and repeated empty extents. Only the
/// distinct files holding winners should incur footer reads, in table order.
#[test]
fn table_expands_only_addressed_files() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let n = ROWS as u64;
    let mut store = Store::new();
    let mut objects = Vec::new();
    let mut files = Vec::new();
    for i in 0..10_000 {
        let count = if matches!(i, 0 | 9996 | 9997 | 9999) {
            0
        } else {
            n
        };
        let spec = ObjectSpec::new(
            ObjectIdentity::immutable(format!("s3://tbl/data/{i}.parquet"), "v1"),
            16,
            None,
            Some(bytes.len() as u64),
        );
        // Unselected files have no transport route. An eager open must fail.
        if matches!(i, 1 | 9998) {
            objects.push(store.put(spec.clone(), bytes.clone()));
        }
        files.push(Arc::new(IcebergDataFile::new(
            spec,
            IcebergManifestEntry::new(count),
            dtype.clone(),
            Arc::clone(&format),
        )));
    }
    let table = IcebergTable::try_new(dtype.clone(), files)?;
    assert!(table.locate_rows(&[0, 9996 * n]).is_none());
    let plan = Arc::new(Plan::Lazy(Arc::new(table)));
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype))
        .with_requirements(ScanRequirements {
            row_address: true,
            ..ScanRequirements::default()
        });
    let scheduler = Arc::clone(&store.scheduler);
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let last = 9995 * n;
    let winners = [
        last,
        n - 1,
        last,
        0,
        last + n - 1,
        1,
        last + 2,
        2,
        last + 3,
        3,
    ];
    let parts = drive(
        &scheduler,
        &mut store.objects,
        plan.expand_addressed_parts(
            &winners,
            &request.for_expansion(scandal::compile::EvidenceEvaluator::default_session()),
            &mut io,
            2,
        )
        .boxed(),
    )??;
    assert_eq!(
        parts
            .into_iter()
            .map(|part| (
                part.parent_row_range,
                part.plan.row_domain().estimated_rows()
            ))
            .collect::<Vec<_>>(),
        [(0..n, n), (last..last + n, n)]
    );
    for object in objects {
        assert!(store.gets(object) > 0);
    }
    Ok(())
}

/// A table expands only the files its manifests keep: a file the manifest prunes costs no reads,
/// neither its data nor its deletes, and is credited as a statically pruned zone; the table's
/// files are its reorderable zones, answered from the manifests alone.
#[test]
fn table_prunes_files_by_manifest_without_reading_them() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter([1_u64]))?);
    let dv_spec = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/dv.puffin", "v1"),
        4,
        None,
        None,
    );
    let location = PuffinDvLocation {
        object: dv_spec.clone(),
        offset: 0,
        length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
    };
    // The second file's manifest puts every id below zero, so `id >= 500` prunes it.
    let negative = ZoneStats::from_raw_bounds(
        Some(Scalar::from(-2 * ROWS)),
        Some(Scalar::from(-ROWS - 1)),
        Some(0),
        None,
        true,
        &DType::Primitive(vortex_array::dtype::PType::I64, Nullability::NonNullable),
    );
    let pruned_spec = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/data/1.parquet", "v1"),
        16,
        None,
        Some(bytes.len() as u64),
    );
    let kept = IcebergDataFile::new(
        data_spec(&bytes),
        manifest(),
        dtype.clone(),
        Arc::clone(&format),
    );
    let pruned = IcebergDataFile::new(
        pruned_spec.clone(),
        IcebergManifestEntry::new(ROWS as u64)
            .with_column_bounds(FieldOrdinal(0), negative)
            .with_deletes(IcebergDeletes::PuffinDv(location)),
        dtype.clone(),
        format,
    );
    let table = IcebergTable::try_new(dtype.clone(), vec![Arc::new(kept), Arc::new(pruned)])?;

    let mut store = Store::new();
    let kept_obj = store.put(data_spec(&bytes), bytes.clone());
    let pruned_obj = store.put(pruned_spec, bytes);
    let dv_obj = store.put(dv_spec, dv);
    let req = request(&dtype, 500);
    let planned = store.plan(&table, &req)?;
    // The pruned file, and the kept file's two row groups below 500.
    assert_eq!(planned.static_zones_pruned, 3);
    assert_eq!(
        store.scan_ids(planned.plan, req.clone())?,
        (500..ROWS).collect::<Vec<_>>()
    );
    assert!(store.gets(kept_obj) > 0);
    assert_eq!((store.gets(pruned_obj), store.gets(dv_obj)), (0, 0));

    // In parts, each file keeps its place in the table's rows; the pruned one is still unread.
    let rows = ROWS as u64;
    assert_eq!(
        store.parts(&table, &req)?,
        [(0..rows, rows / 2), (rows..2 * rows, 0)]
    );
    assert_eq!((store.gets(pruned_obj), store.gets(dv_obj)), (0, 0));
    Ok(())
}

/// A single admitted file may expand into many row groups, but an Iceberg
/// table is a directory. Its siblings have no route and must stay unopened.
#[test]
fn streaming_table_limit_opens_only_the_admitted_file() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let mut store = Store::new();
    let first = store.put(data_spec(&bytes), bytes.clone());
    let files = (0..32)
        .map(|i| {
            let spec = if i == 0 {
                data_spec(&bytes)
            } else {
                ObjectSpec::new(
                    ObjectIdentity::immutable(format!("s3://unbound/{i}"), "v1"),
                    16,
                    None,
                    Some(bytes.len() as u64),
                )
            };
            Arc::new(IcebergDataFile::new(
                spec,
                IcebergManifestEntry::new(ROWS as u64),
                dtype.clone(),
                Arc::clone(&format),
            ))
        })
        .collect();
    let table = IcebergTable::try_new(dtype.clone(), files)?;
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(table))),
        ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype)),
        Arc::clone(&store.scheduler),
        ScanOrder::Unordered,
    )?
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .with_row_limit(1)
    .start();
    let mut worker = scan.worker();
    let mut rows = 0;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => rows += batch.len(),
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => store.pump(),
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(rows, 1);
    assert!(store.gets(first) > 0);
    assert_eq!(scan.resource_snapshot().peak_expansion_permits, 1);
    Ok(())
}

#[test]
fn cancelling_a_puffin_read_releases_its_only_slot_on_acknowledgement() {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::new(64, 1), None));
    let source = IcebergDeletes::PuffinDv(PuffinDvLocation {
        object: ObjectSpec::nvme("deletes.puffin", Some(64)),
        offset: 0,
        length: 64,
    })
    .source(&Arc::new(OnceLock::new()), 100, None);
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut reads = Vec::new();
    {
        let mut io = IoContext::new(&scope, &mut session);
        let rows = scandal::plan::RowSet::from_range(0..100);
        let mut future = source.fetch_deleted(&rows, &mut io);
        assert!(
            future
                .as_mut()
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(scheduler.take_reads(1, &mut reads), 1);
        assert!(!scheduler.retire_if_unused(reads[0].id));
    }
    drop(scope);
    let id = reads[0].id;
    assert!(scheduler.retire_if_unused(id));
    assert_eq!(scheduler.in_flight_reads(), 1);
    scheduler.complete(id, Err(Arc::new(vortex_err!("cancelled"))));
    assert_eq!(scheduler.in_flight_reads(), 0);
}

#[derive(Debug)]
struct TransientFormat(DType);

impl FileFormat for TransientFormat {
    fn name(&self) -> &'static str {
        "transient"
    }
    fn extension(&self) -> &'static str {
        ""
    }

    fn open<'a>(
        &'a self,
        _: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn LazyNode>>> {
        let node = TransientNode(self.0.clone(), Arc::clone(io.scheduler()));
        Box::pin(async move { Ok(Arc::new(node) as Arc<dyn LazyNode>) })
    }
}

#[derive(Debug)]
struct TransientNode(DType, Arc<IoScheduler>);

impl LazyNode for TransientNode {
    fn dtype(&self) -> &DType {
        &self.0
    }
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(1)
    }
    fn expand<'a>(
        &'a self,
        _: &'a scandal::format::ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            if !Arc::ptr_eq(&self.1, io.scheduler()) {
                vortex_bail!("cached a node from a different scheduler");
            }
            Ok(Arc::new(Plan::Empty {
                dtype: self.0.clone(),
            }))
        })
    }
}

#[test]
fn reusable_manifest_reopens_transient_metadata_and_rejects_opaque_deletes() -> VortexResult<()> {
    let dtype = DType::Struct(
        [("id", Scalar::from(0_i64).dtype().clone())]
            .into_iter()
            .collect(),
        Nullability::NonNullable,
    );
    let file = |entry| {
        IcebergDataFile::new(
            ObjectSpec::nvme("physical", None),
            entry,
            dtype.clone(),
            Arc::new(TransientFormat(dtype.clone())),
        )
    };
    let manifest = IcebergManifestEntry::new(1);
    let data = file(manifest.clone());
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype));
    assert!(data.is_reusable_metadata());
    Store::new().plan(&data, &request)?;
    Store::new().plan(&data, &request)?;

    let deletes = IcebergDeletes::Positional(Arc::new(PosDeleteSource::preloaded(
        scandal::plan::RowSet::from_indices(vec![0])?,
    )));
    let bound = file(manifest.with_deletes(deletes));
    assert!(!bound.is_reusable_metadata());
    Ok(())
}

#[test]
fn malformed_vectors_fail_before_intersection_and_cache_insertion() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let req = request(&dtype, 800);
    for (positions, cardinality, message) in [
        ([3, 900], 1, "cardinality mismatch"),
        ([3, 1000], 2, "outside file"),
    ] {
        let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter(positions))?);
        let spec = ObjectSpec::nvme("invalid.puffin", Some(dv.len() as u64));
        let location = PuffinDvLocation {
            object: spec.clone(),
            offset: 0,
            length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
        };
        let file = IcebergDataFile::new(
            data_spec(&bytes),
            manifest().with_deletes(IcebergDeletes::PuffinDv(location)),
            dtype.clone(),
            Arc::clone(&format),
        )
        .with_dv_cardinality(cardinality);
        let mut store = Store::new();
        store.put(data_spec(&bytes), bytes.clone());
        store.put(spec, dv);
        let result = store
            .plan(&file, &req)
            .and_then(|p| store.scan_ids(p.plan, req.clone()));
        assert!(
            result
                .as_ref()
                .is_err_and(|e| e.to_string().contains(message)),
            "{result:?}"
        );
        assert!(file.deletion_vector.get().is_none());
    }
    Ok(())
}
