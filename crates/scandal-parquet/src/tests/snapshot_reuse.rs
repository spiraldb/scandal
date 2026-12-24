//! Reusing opened metadata must preserve neither a query's pruning nor a host's object ids.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use arrow_array::{Int64Array, RecordBatch};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use scandal::format::Directory;
use scandal::host::{HostIoDriver, MemoryObjectDriver};
use scandal::io::{IoLimits, IoScheduler, ObjectId, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ColumnSelection, CompareOperator, FieldOrdinal, IoContext, LazyNode, Plan, bound, col, dynamic,
};
use vortex_array::VortexSessionExecute;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::run_sans_io;
use crate::metadata::pq_err;
use crate::{ParquetFile, ParquetMetadataLoader, ParquetSession};

fn write_file() -> VortexResult<Bytes> {
    let keys = Int64Array::from_iter_values(0..128);
    let values = Int64Array::from_iter_values((0..128).map(|k| 7 * k));
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(keys) as arrow_array::ArrayRef),
        ("v", Arc::new(values) as arrow_array::ArrayRef),
    ])
    .map_err(|e| vortex_err!("{e}"))?;
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(32))
        .build();
    let mut out = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).map_err(pq_err)?;
    writer.write(&batch).map_err(pq_err)?;
    writer.close().map_err(pq_err)?;
    Ok(Bytes::from(out))
}

fn collect(
    scan: &Scan,
    object: ObjectId,
    spec: &ObjectSpec,
    bytes: &Bytes,
) -> VortexResult<Vec<i64>> {
    let driver = MemoryObjectDriver::new();
    driver.insert(object, bytes.clone());
    let mut worker = scan.worker();
    let session = ParquetSession::new();
    let mut ctx = session.create_execution_ctx();
    let mut values = Vec::new();
    let mut reads = Vec::new();
    let mut saw_read = false;
    for _ in 0..1024 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => {
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                let column = fields
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                values.extend_from_slice(column.as_slice::<i64>());
            }
            ScanWorkerProgress::Done => {
                assert!(saw_read);
                return Ok(values);
            }
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => {}
        }
        scan.scheduler().take_reads(32, &mut reads);
        for read in reads.drain(..) {
            assert_eq!(read.object, object);
            assert_eq!(read.identity, spec.identity);
            saw_read = true;
            let id = read.id;
            let result = driver
                .execute_read_sync(&read)
                .ok_or_else(|| vortex_err!("missing Parquet object"))?;
            scan.scheduler().complete(id, result);
        }
    }
    vortex_bail!("scan stalled while reusing opened Parquet metadata")
}

#[test]
fn short_tail_waits_for_decode_before_requesting_the_footer() -> VortexResult<()> {
    let bytes = write_file()?;
    let len = bytes.len() as u64;
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let object = scheduler.register(ObjectSpec::nvme("short-tail.parquet", Some(len)));
    let driver = MemoryObjectDriver::new();
    driver.insert(object, bytes);
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        [("k", int.clone()), ("v", int)].into_iter().collect(),
        Nullability::NonNullable,
    );
    #[derive(Debug)]
    struct ShortTailLazy {
        object: ObjectId,
        len: u64,
        dtype: DType,
    }
    impl LazyNode for ShortTailLazy {
        fn row_domain(&self) -> scandal::RowDomain {
            scandal::RowDomain::Exact(128)
        }
        fn dtype(&self) -> &DType {
            &self.dtype
        }
        fn expand<'a>(
            &'a self,
            _: &'a scandal::format::ExpansionRequest,
            io: &'a mut IoContext<'_>,
        ) -> futures::future::BoxFuture<'a, VortexResult<Arc<Plan>>> {
            Box::pin(async move {
                let _ = ParquetMetadataLoader::new(self.object, self.len)
                    .with_tail_prefetch(8)
                    .load_footer_with_tail(io)
                    .await?;
                Ok(Arc::new(Plan::Empty {
                    dtype: self.dtype.clone(),
                }))
            })
        }
    }
    let node = ShortTailLazy {
        object,
        len,
        dtype: dtype.clone(),
    };
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(node))),
        ScanRequest::project_columns(
            &dtype,
            None,
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
        )?,
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?;
    let mut worker = scan.worker();
    let mut reads = Vec::new();
    let mut fetched_tail = false;
    let mut accepted_tail = false;
    for _ in 0..64 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = work.execute();
                if fetched_tail {
                    assert_eq!(scheduler.take_reads(1, &mut reads), 0);
                    assert!(matches!(
                        worker.step()?,
                        ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
                    ));
                    assert_eq!(scheduler.take_reads(1, &mut reads), 0);
                    accepted_tail = true;
                }
                worker.complete(result)?;
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            _ => vortex_bail!("scan advanced without reading the footer"),
        }
        if scheduler.take_reads(1, &mut reads) == 1 {
            let read = reads
                .pop()
                .ok_or_else(|| vortex_err!("missing metadata read"))?;
            let id = read.id;
            let result = driver
                .execute_read_sync(&read)
                .ok_or_else(|| vortex_err!("missing Parquet object"))?;
            scheduler.complete(id, result);
            if fetched_tail {
                assert!(
                    accepted_tail,
                    "footer requested before tail decode completion"
                );
                scan.cancel();
                return Ok(());
            }
            fetched_tail = true;
        }
    }
    vortex_bail!("short-tail expansion stalled")
}

#[test]
fn opened_snapshot_rebinds_objects_and_isolates_requests() -> VortexResult<()> {
    let bytes = write_file()?;
    let spec = ObjectSpec::new(
        ObjectIdentity::unique("data.parquet"),
        16,
        None,
        Some(u64::try_from(bytes.len()).unwrap_or(0)),
    );
    let file = {
        let opener = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        opener.register(spec.clone());
        let scope = opener.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let open = ParquetFile::open(&spec, ParquetSession::new(), &mut io);
        run_sans_io(&opener, &bytes, open)?.0
    };
    let dtype = file.dtype().clone();
    let snapshot = Directory::new(dtype.clone())
        .opened(Arc::new(file.clone()))
        .into_snapshot()?;
    let query = |lo: i64, hi: i64, field, order| -> VortexResult<_> {
        let key = || bound::col("k", dtype.clone());
        let filter = bound::and(
            bound::gt_eq(key(), bound::lit(lo)),
            bound::lt_eq(key(), bound::lit(hi)),
        );
        let projection = ColumnSelection::from_indices(vec![field]);
        let request = ScanRequest::project_columns(&dtype, Some(filter), projection)?;
        snapshot.prepare(request, order)
    };
    let early = query(3, 35, FieldOrdinal(1), ScanOrder::RowOrdered)?;
    let late = query(93, 121, FieldOrdinal(0), ScanOrder::RowOrdered)?;

    // A stale id from the opener or the first scan points at an unrelated object on host B.
    let a = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let b = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let other = ObjectSpec::new(
        ObjectIdentity::unique("other"),
        16,
        None,
        spec.object_len_bytes,
    );
    let id_a = a.register(spec.clone());
    a.register(other.clone());
    assert_eq!(b.register(other), id_a);
    let id_b = b.register(spec.clone());
    assert_ne!(id_a, id_b);

    // Direct trees have no DirectorySnapshot::prepare call to set positional requirements.
    // Rejecting the first three groups must still advance the ordered buffer.
    let filter = bound::gt_eq(bound::col("k", dtype.clone()), bound::lit(99_i64));
    let request = ScanRequest::project_columns(
        &dtype,
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::open_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(file))),
        request,
        Arc::clone(&a),
        ScanOrder::RowOrdered,
    )?;
    assert_eq!(
        collect(&scan, id_a, &spec, &bytes)?,
        (99..128).collect::<Vec<_>>()
    );

    let first = early.start(Arc::clone(&a));
    let second = late.start(Arc::clone(&b));
    let cancelled = early.start(Arc::clone(&b));
    cancelled.cancel();
    assert_eq!(
        collect(&second, id_b, &spec, &bytes)?,
        (93..=121).collect::<Vec<_>>()
    );
    assert_eq!(
        collect(&first, id_a, &spec, &bytes)?,
        (3..=35).map(|k| k * 7).collect::<Vec<_>>()
    );

    // A proof compiled at 5 must not discard groups needed on a later
    // execution. Each execution uses the bound current at expansion time.
    let limit = Arc::new(AtomicI64::new(5));
    let value = Arc::clone(&limit);
    let filter = dynamic(
        CompareOperator::Lt,
        move || Scalar::from(value.load(Ordering::Relaxed)).into_value(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("k"),
    )
    .bind(&dtype)?;
    let request = ScanRequest::project_columns(
        &dtype,
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let live = snapshot.prepare(request, ScanOrder::Unordered)?;
    for (scheduler, id, cutoff) in [(&a, id_a, 120), (&b, id_b, 10), (&a, id_a, 85)] {
        let scan = live.start(Arc::clone(scheduler));
        limit.store(cutoff, Ordering::Relaxed);
        let mut actual = collect(&scan, id, &spec, &bytes)?;
        actual.sort_unstable();
        assert_eq!(actual, (0..cutoff).collect::<Vec<_>>());
    }

    // Unordered scans can discard entire row groups during file expansion.
    let early = query(3, 35, FieldOrdinal(1), ScanOrder::Unordered)?;
    let late = query(93, 121, FieldOrdinal(0), ScanOrder::Unordered)?;
    let early_scan = early.start(Arc::clone(&a));
    // The new filter needs groups the original query can discard.
    let replacement = ScanRequest::new(
        Some(bound::gt_eq(
            bound::col("k", dtype.clone()),
            bound::lit(120_i64),
        )),
        early_scan.emit().clone(),
    );
    let replaced = snapshot
        .prepare(replacement, ScanOrder::Unordered)?
        .start(a);
    for (scan, object, expected) in [
        (
            early_scan,
            id_a,
            (3..=35).map(|k| k * 7).collect::<Vec<_>>(),
        ),
        (late.start(b), id_b, (93..=121).collect()),
        (replaced, id_a, (120..128).map(|k| k * 7).collect()),
    ] {
        let mut actual = collect(&scan, object, &spec, &bytes)?;
        actual.sort_unstable();
        assert_eq!(actual, expected);
        assert!(scan.telemetry().static_zones_pruned > 0);
    }
    Ok(())
}
