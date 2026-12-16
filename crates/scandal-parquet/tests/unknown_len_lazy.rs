//! A listed Parquet file whose length isn't known: one suffix read resolves the length and
//! carries the footer, so the lazy node costs the same reads as one opened with a known length.
#![allow(clippy::tests_outside_test_module)]

use std::sync::Arc;
use std::task::{Context, Poll, Waker};

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal::format::{ExpansionRequest, ScanRequirements};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::plan::{FieldMask, FieldPath, IoContext, LazyNode, Plan, col, eq, gt_eq, lit};
use scandal_parquet::{ParquetIoPump, ParquetLazyFileNode, ParquetMetadataLoader, ParquetSession};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

const ROWS: i64 = 5_000;

fn parquet_file() -> VortexResult<Bytes> {
    write_parquet(None)
}

fn write_parquet(props: Option<WriterProperties>) -> VortexResult<Bytes> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("v", DataType::Int64, false),
    ]));
    let ids = Int64Array::from_iter_values(0..ROWS);
    let vs = Int64Array::from_iter_values((0..ROWS).map(|i| i * 3));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::new(ids), Arc::new(vs)])
        .map_err(|e| vortex_err!("{e}"))?;
    let mut buf = Vec::new();
    let mut writer =
        ArrowWriter::try_new(&mut buf, schema, props).map_err(|e| vortex_err!("{e}"))?;
    let half = batch.num_rows() / 2;
    for offset in [0, half] {
        writer
            .write(&batch.slice(offset, half))
            .map_err(|e| vortex_err!("{e}"))?;
        writer.flush().map_err(|e| vortex_err!("{e}"))?;
    }
    writer.close().map_err(|e| vortex_err!("{e}"))?;
    Ok(Bytes::from(buf))
}

fn table_dtype(id: PType) -> DType {
    DType::Struct(
        StructFields::new(
            FieldNames::from(["id", "v"]),
            vec![
                DType::Primitive(id, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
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
    expand_with_demand(
        node,
        ScanRequest::project_masks(node.dtype(), None, &[FieldMask::All])?
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session()),
        scheduler,
        file,
    )
}

fn expand_with_demand(
    node: &ParquetLazyFileNode,
    request: ExpansionRequest,
    scheduler: &Arc<IoScheduler>,
    file: &Bytes,
) -> VortexResult<(Arc<Plan>, usize)> {
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let mut fut = node.expand(&request, &mut io);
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
    let dtype = table_dtype(PType::I64);

    let (known_sched, known_id) = scheduler_with(Some(len));
    let known = ParquetLazyFileNode::new(
        ParquetMetadataLoader::new(known_id, len),
        ROWS as u64,
        dtype.clone(),
        ParquetSession::new(),
    );
    let (known_plan, known_reads) = expand(&known, &known_sched, &file)?;

    let (sched, id) = scheduler_with(None);
    let unknown = ParquetLazyFileNode::with_unknown_len(id, dtype, ParquetSession::new());
    assert_eq!(
        unknown.row_domain().estimated_rows(),
        0,
        "row count is unknown before expansion"
    );
    let (plan, reads) = expand(&unknown, &sched, &file)?;

    assert_eq!(sched.object_len(id), Some(len));
    assert_eq!(plan.row_domain().estimated_rows(), ROWS as u64);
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
    let node =
        ParquetLazyFileNode::with_unknown_len(id, table_dtype(PType::I32), ParquetSession::new());
    let err = expand(&node, &sched, &file).map(|_| ());
    assert!(
        err.as_ref()
            .is_err_and(|e| e.to_string().contains("does not match the table schema")),
        "{err:?}"
    );
    Ok(())
}

#[test]
fn unknown_length_file_projecting_some_columns_fits_the_table() -> VortexResult<()> {
    // The physical id is I64. Its type can differ when only v is requested.
    let file = parquet_file()?;
    let (sched, id) = scheduler_with(None);
    let node =
        ParquetLazyFileNode::with_unknown_len(id, table_dtype(PType::I32), ParquetSession::new());
    let query = ScanRequest::project_masks(
        node.dtype(),
        None,
        &[FieldMask::Exact(FieldPath::from_name("v"))],
    )?
    .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let (plan, _) = expand_with_demand(&node, query, &sched, &file)?;
    assert_eq!(plan.row_domain().estimated_rows(), ROWS as u64);

    // The projection doesn't hide a type mismatch in a column the scan decodes.
    let (sched, id) = scheduler_with(None);
    let node =
        ParquetLazyFileNode::with_unknown_len(id, table_dtype(PType::I32), ParquetSession::new());
    let query = ScanRequest::project_masks(
        node.dtype(),
        None,
        &[FieldMask::Exact(FieldPath::from_name("id"))],
    )?
    .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let err = expand_with_demand(&node, query, &sched, &file).map(|_| ());
    assert!(
        err.as_ref()
            .is_err_and(|e| e.to_string().contains("does not match the table schema")),
        "{err:?}"
    );
    Ok(())
}

#[test]
fn lazy_file_prunes_only_when_the_request_can_compact_rows() -> VortexResult<()> {
    let file = parquet_file()?;
    let (sched, id) = scheduler_with(None);
    let dtype = table_dtype(PType::I64);
    let filter = gt_eq(col("id"), lit(ROWS / 2)).bind(&dtype)?;
    let query = ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(&dtype));
    let node = ParquetLazyFileNode::with_unknown_len(id, dtype, ParquetSession::new());

    // The first row group cannot match. Dropping it would shift the second
    // group's file ordinals under an enclosing delete mask.
    let (pruned, _) = expand_with_demand(
        &node,
        query.for_expansion(scandal::compile::EvidenceEvaluator::default_session()),
        &sched,
        &file,
    )?;
    assert_eq!(pruned.row_domain().estimated_rows(), ROWS as u64 / 2);
    let (aligned, _) = expand_with_demand(
        &node,
        query
            .with_requirements(ScanRequirements {
                row_address: true,
                ..ScanRequirements::default()
            })
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session()),
        &sched,
        &file,
    )?;
    assert_eq!(aligned.row_domain().estimated_rows(), ROWS as u64);
    Ok(())
}

#[test]
fn preloaded_footer_defers_bloom_and_page_reads() -> VortexResult<()> {
    let props = WriterProperties::builder()
        .set_column_bloom_filter_fpp(ColumnPath::from("id"), 1e-6)
        .set_column_bloom_filter_max_ndv(ColumnPath::from("id"), 2_500)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_data_page_row_count_limit(512)
        .set_write_batch_size(512)
        .build();
    let file = write_parquet(Some(props))?;
    let footer = ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .map_err(|e| vortex_err!("{e}"))?;
    let key = footer.row_group(0).column(0);
    assert!(key.bloom_filter_offset().is_some());
    assert!(key.column_index_range().is_some());
    let len = file.len() as u64;
    let (sched, id) = scheduler_with(Some(len));
    let dtype = table_dtype(PType::I64);
    let filter = eq(col("id"), lit(42_i64)).bind(&dtype)?;
    let query = ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(&dtype))
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let node = ParquetLazyFileNode::with_preloaded_footer(
        id,
        len,
        Arc::new(footer),
        ROWS as u64,
        dtype,
        ParquetSession::new(),
    );
    let (plan, reads) = expand_with_demand(&node, query, &sched, &file)?;
    // The footer eliminates group 1. Group 0 still has a legal Bloom probe,
    // so neither its page indexes nor its Bloom filter are needed at open.
    assert_eq!(plan.row_domain().estimated_rows(), ROWS as u64 / 2);
    assert_eq!(reads, 0);
    Ok(())
}
