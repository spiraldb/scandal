//! A listed Parquet file whose length isn't known: one suffix read resolves the length and
//! carries the footer, so the lazy node costs the same reads as one opened with a known length.
#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::plan::{FieldMask, IoCx, LazyNode, Plan};
use scandal_parquet::{ParquetIoPump, ParquetLazyFileNode, ParquetMetadataLoader, ParquetSession};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

const ROWS: i64 = 5_000;

fn parquet_file() -> VortexResult<Bytes> {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let ids = Int64Array::from_iter_values(0..ROWS);
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids)])
        .map_err(|e| vortex_err!("{e}"))?;
    let mut buf = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut buf, schema, None).map_err(|e| vortex_err!("{e}"))?;
    writer.write(&batch).map_err(|e| vortex_err!("{e}"))?;
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(buf))
}

fn id_dtype(ptype: PType) -> DType {
    DType::Struct(
        StructFields::new(
            FieldNames::from(["id"]),
            vec![DType::Primitive(ptype, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    )
}

/// Expands `node` against an in-memory object, returning the plan and the reads it issued.
fn expand(
    node: &ParquetLazyFileNode,
    scheduler: &Arc<IoScheduler>,
    file: &Bytes,
) -> VortexResult<(Arc<Plan>, usize)> {
    let scope = scheduler.scope();
    let mut session = scheduler.session(&scope);
    let mut io = IoCx::new(scheduler, &mut session, Some(&scope));
    let mut fut = node.expand(&[FieldMask::All], &mut io);
    let mut cx = Context::from_waker(Waker::noop());
    let mut reads = 0;
    for _ in 0..1_024 {
        match fut.as_mut().poll(&mut cx) {
            Poll::Ready(plan) => return Ok((plan?, reads)),
            Poll::Pending => reads += ParquetIoPump::pump_in_memory(scheduler, file).0,
        }
    }
    vortex_bail!("expansion did not finish")
}

fn scheduler_with(len: Option<u64>) -> (Arc<IoScheduler>, scandal::io::ObjectId) {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let id = scheduler.register(ObjectSpec::new(
        ObjectIdentity::named("ids.parquet"),
        16,
        None,
        len,
    ));
    (scheduler, id)
}

#[test]
fn unknown_length_resolves_in_the_footer_read() -> VortexResult<()> {
    let file = parquet_file()?;
    let len = file.len() as u64;
    let dtype = id_dtype(PType::I64);

    let (known_sched, known_id) = scheduler_with(Some(len));
    let known = ParquetLazyFileNode::new(
        ParquetMetadataLoader::new(known_id, len),
        ROWS as u64,
        dtype.clone(),
        Arc::from([]),
        ParquetSession::new(),
    );
    let (known_plan, known_reads) = expand(&known, &known_sched, &file)?;

    let (sched, id) = scheduler_with(None);
    let unknown = ParquetLazyFileNode::with_unknown_len(
        id,
        dtype,
        Arc::from([]),
        ParquetSession::new(),
    );
    assert_eq!(
        unknown.row_count(),
        0,
        "row count is unknown before expansion"
    );
    let (plan, reads) = expand(&unknown, &sched, &file)?;

    assert_eq!(sched.object_len(id), Some(len));
    assert_eq!(plan.row_count(), ROWS as u64);
    assert_eq!(plan.dtype(), known_plan.dtype());
    assert_eq!(
        reads, known_reads,
        "resolving the length must not add a read"
    );
    Ok(())
}

#[test]
fn unknown_length_file_with_another_schema_is_rejected() -> VortexResult<()> {
    let file = parquet_file()?;
    let (sched, id) = scheduler_with(None);
    let node = ParquetLazyFileNode::with_unknown_len(
        id,
        id_dtype(PType::I32),
        Arc::from([]),
        ParquetSession::new(),
    );
    let err = expand(&node, &sched, &file).map(|_| ());
    assert!(
        err.as_ref()
            .is_err_and(|e| e.to_string().contains("does not match the table schema")),
        "{err:?}"
    );
    Ok(())
}
