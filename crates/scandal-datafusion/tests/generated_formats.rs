//! Compare the same generated nullable inputs through native readers, a direct
//! lazy scan and a DataFusion self-union. These files have no delete sidecar.
//! Neither file order nor a winning LIMIT subset is part of this test.
#![allow(clippy::tests_outside_test_module, clippy::expect_used)]

#[path = "../../scandal/tests/model/common/mod.rs"]
mod common;
#[path = "../../scandal/tests/model/generate/mod.rs"]
pub mod generate;
#[path = "../../scandal/tests/model/oracle.rs"]
mod oracle;
pub use common::*;

use std::error::Error;
use std::path::Path;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type, UInt32Type};
use arrow_array::{Array, BooleanArray, Int32Array, RecordBatch, StructArray, UInt32Array};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use futures::TryStreamExt;
use parquet::arrow::arrow_reader::{
    ArrowPredicateFn, ArrowReaderOptions, ParquetRecordBatchReaderBuilder, RowFilter,
};
use parquet::arrow::{ArrowWriter, ProjectionMask};
use parquet::basic::Encoding;
use parquet::file::metadata::PageIndexPolicy;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::reader::{FileReader, SerializedFileReader};
use scandal::format::Directory;
use scandal::host::{HostIoDriver, LocalFileDriver, MemoryObjectDriver, SyncArrayScanner};
use scandal::io::{IoLimits, IoScheduler, ObjectIdentity, ObjectSpec};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder};
use scandal::plan::{ColumnSelection, Expression, FieldOrdinal, col, gt_eq, lit, lt};
use scandal_datafusion::{
    ScandalFormat, ScandalTableConfig, ScandalTableProvider, SessionStateBuilderExt,
    default_scandal_session,
};
use tempfile::TempDir;
use vortex::VortexSessionDefault;
use vortex::expr::{root, select};
use vortex_array::ExecutionCtx;
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBufferMut;
use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_layout::layouts::zoned::Zoned;
use vortex_session::VortexSession;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

fn ints(column: &Column) -> Int32Array {
    Int32Array::from_iter(column.values.iter().map(|v| match v {
        Some(Value::I32(x)) => Some(*x),
        _ => None,
    }))
}

fn input(c: &Case) -> Result<RecordBatch> {
    let schema = Schema::new(vec![
        Field::new("score", DataType::Int32, true),
        Field::new("id", DataType::UInt32, false),
        Field::new("payload", DataType::Int32, true),
    ]);
    Ok(RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(ints(&c.columns[0])),
            Arc::new(UInt32Array::from_iter_values((0_u32..).take(c.rows()))),
            Arc::new(ints(&c.columns[1])),
        ],
    )?)
}

fn columns(c: &Case) -> Vec<usize> {
    if c.ordinal { vec![1, 2] } else { vec![2] }
}

fn expression(c: &Case) -> Expression {
    match c.predicate {
        Predicate::Cmp(0, Op::Lt, Value::I32(x)) => lt(col("score"), lit(x)),
        Predicate::Cmp(0, Op::Ge, Value::I32(x)) => gt_eq(col("score"), lit(x)),
        _ => unreachable!("two complementary range predicates"),
    }
}

fn outputs(c: &Case, batches: &[RecordBatch]) -> Result<Vec<Output>> {
    let expected = input(c)?.schema().project(&columns(c))?;
    let mut rows = Vec::new();
    for batch in batches {
        assert_eq!(batch.schema().fields(), expected.fields());
        let ids = c
            .ordinal
            .then(|| batch.column(0).as_primitive::<UInt32Type>());
        let payload = batch
            .column(usize::from(c.ordinal))
            .as_primitive::<Int32Type>();
        for (i, value) in payload.iter().enumerate() {
            rows.push(Output {
                ordinal: ids.map(|a| {
                    assert!(a.is_valid(i));
                    a.value(i)
                }),
                values: vec![value.map(Value::I32)],
            });
        }
    }
    Ok(rows)
}

fn check(c: &Case, rows: &[Output], stage: &str) -> Result<()> {
    oracle::check(c, rows, oracle::Stop::Finished).map_err(|failure| {
        format!(
            "{stage}, seed {}, {:?}: {}",
            c.seed, c.predicate, failure.detail
        )
        .into()
    })
}

fn parquet(batch: &RecordBatch, indexed: bool) -> Result<Bytes> {
    let group = if indexed { 48 } else { 96 };
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(group))
        .set_dictionary_enabled(indexed)
        .set_write_batch_size(8)
        .set_data_page_row_count_limit(if indexed { 16 } else { 32 })
        .set_statistics_enabled(if indexed {
            EnabledStatistics::Page
        } else {
            EnabledStatistics::Chunk
        })
        .set_offset_index_disabled(!indexed)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props))?;
    writer.write(batch)?;
    let bytes = Bytes::from(writer.into_inner()?);
    let reader = ParquetRecordBatchReaderBuilder::try_new_with_options(
        bytes.clone(),
        ArrowReaderOptions::new().with_page_index_policy(PageIndexPolicy::Optional),
    )?;
    let metadata = reader.metadata();
    assert_eq!(metadata.num_row_groups(), batch.num_rows().div_ceil(group));
    let score = metadata.row_group(0).column(0);
    assert_eq!(score.dictionary_page_offset().is_some(), indexed);
    assert_eq!(score.column_index_offset().is_some(), indexed);
    assert_eq!(score.offset_index_offset().is_some(), indexed);
    let physical = SerializedFileReader::new(bytes.clone())?;
    let mut pages = physical.get_row_group(0)?.get_column_page_reader(0)?;
    let mut counts = Vec::new();
    while let Some(page) = pages.get_next_page()? {
        if page.is_data_page() {
            assert_eq!(
                page.encoding(),
                if indexed {
                    Encoding::RLE_DICTIONARY
                } else {
                    Encoding::PLAIN
                }
            );
            counts.push(page.num_values());
        }
    }
    assert_eq!(counts, if indexed { [16; 3] } else { [32; 3] });
    if indexed {
        let pages = metadata
            .page_index()
            .and_then(|p| p.page_locations(0, 0))
            .expect("score pages");
        assert_eq!(
            pages.iter().map(|p| p.first_row_index).collect::<Vec<_>>(),
            [0, 16, 32]
        );
    }
    Ok(bytes)
}

async fn vortex_bytes(batch: &RecordBatch, zone: usize) -> Result<Bytes> {
    let session = VortexSession::default().with_tokio();
    let field = Field::new_struct("root", batch.schema().fields().clone(), false);
    let rows = session
        .arrow()
        .from_arrow_array(Arc::new(StructArray::from(batch.clone())), &field)?;
    let strategy = WriteStrategyBuilder::from_session(&session)
        .with_row_block_size(zone)
        .with_data_block_target_bytes(None)
        .build();
    let mut buffer = ByteBufferMut::empty();
    session
        .write_options()
        .disable_editions()
        .with_strategy(strategy)
        .write(&mut buffer, rows.to_array_stream())
        .await?;
    let bytes = buffer.freeze();
    let file = session.open_options().open_buffer(bytes.clone())?;
    let score = file.footer().layout().slot(1)?.expect("score layout");
    let map = score.as_opt::<Zoned>().expect("zoned score");
    assert_eq!(map.zone_maps()[0].zone_len(), zone);
    assert_eq!(
        score.slot(1)?.expect("zone table").row_count(),
        batch.num_rows().div_ceil(zone) as u64
    );
    Ok(Bytes::copy_from_slice(bytes.as_slice()))
}

async fn native(c: &Case, format: ScandalFormat, bytes: Bytes) -> Result<Vec<RecordBatch>> {
    if format == ScandalFormat::Parquet {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
        let projection = ProjectionMask::roots(reader.parquet_schema(), columns(c));
        let score = ProjectionMask::roots(reader.parquet_schema(), [0]);
        let predicate = c.predicate.clone();
        let order = c.float_order;
        let filter = ArrowPredicateFn::new(score, move |batch| {
            Ok(BooleanArray::from_iter(
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .iter()
                    .map(|score| {
                        let row = |_| score.map(Value::I32);
                        oracle::evaluate(order, &predicate, &row)
                    }),
            ))
        });
        return Ok(reader
            .with_projection(projection)
            .with_row_filter(RowFilter::new(vec![Box::new(filter)]))
            .build()?
            .collect::<std::result::Result<_, _>>()?);
    }
    let session = VortexSession::default().with_tokio();
    let file = session.open_options().open_buffer(bytes)?;
    let projection = if c.ordinal {
        select(["id", "payload"], root())
    } else {
        select(["payload"], root())
    };
    let schema = Arc::new(input(c)?.schema().project(&columns(c))?);
    Ok(file
        .scan()?
        .with_filter(expression(c).bind(file.dtype())?)
        .with_projection(projection.bind(file.dtype())?)
        .into_record_batch_stream(schema)?
        .try_collect()
        .await?)
}

fn direct(
    c: &Case,
    format: ScandalFormat,
    bytes: &Bytes,
    local: Option<&Path>,
) -> Result<Vec<RecordBatch>> {
    let session = default_scandal_session();
    let dtype = session.arrow().from_arrow_schema(&input(c)?.schema())?;
    let adapter = format.file_format(&session, &ScandalTableConfig::new())?;
    let io = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let id = io.register(ObjectSpec::new(
        ObjectIdentity::named("generated"),
        4,
        None,
        Some(bytes.len() as u64),
    ));
    let driver: Arc<dyn HostIoDriver> = if let Some(path) = local {
        let driver = LocalFileDriver::new();
        driver.register_file(id, path)?;
        Arc::new(driver)
    } else {
        let driver = MemoryObjectDriver::new();
        driver.insert(id, bytes.clone());
        Arc::new(driver)
    };
    let root = Directory::new(dtype.clone())
        .unopened(io.object_spec(id).expect("registered object"), adapter)
        .into_plan()?;
    let mask =
        ColumnSelection::from_indices(columns(c).into_iter().map(FieldOrdinal).collect::<Vec<_>>());
    let request = ScanRequest::project_columns(&dtype, Some(expression(c).bind(&dtype)?), mask)?;
    let scan = Scan::builder_with_scheduler(root, request, io, ScanOrder::Unordered)?;
    let scan = scan.with_session(session.clone()).start();
    let mut scanner = SyncArrayScanner::try_new(Arc::new(scan), 2, driver)?;
    let mut ctx = ExecutionCtx::new(session);
    let mut batches = Vec::new();
    while let Some(array) = scanner.next_array()? {
        let arrow = array.execute_arrow(None, &mut ctx)?;
        batches.push(RecordBatch::from(arrow.as_struct()));
    }
    Ok(batches)
}

async fn sql(cases: &[Case; 2], path: &Path, format: ScandalFormat, rules: bool) -> Result<()> {
    let builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(2))
        .with_default_features();
    let state = if rules {
        builder.with_scandal_optimizer_rules()
    } else {
        builder
    };
    let ctx = SessionContext::new_with_state(state.build());
    let table =
        ScandalTableProvider::try_from_local_path(format, path, ScandalTableConfig::new()).await?;
    ctx.register_table("scores", Arc::new(table))?;

    // The tag makes a binding swap observable even when the union is unchanged.
    let projection = if cases[0].ordinal {
        "id, payload"
    } else {
        "payload"
    };
    let query = format!(
        "SELECT {projection}, false AS upper_half FROM scores WHERE score < 4
         UNION ALL
         SELECT {projection}, true AS upper_half FROM scores WHERE score >= 4"
    );
    let plan = ctx.sql(&query).await?.create_physical_plan().await?;
    let explain = displayable(plan.as_ref()).indent(true).to_string();
    let pushed = explain
        .lines()
        .filter(|line| {
            (line.contains("ScandalExec:") || line.contains("ScandalProjectExec:"))
                && line.contains(", filters=1")
        })
        .count();
    assert_eq!(pushed, 2, "{explain}");
    let batches = collect(plan, ctx.task_ctx()).await?;
    let mut results = [Vec::new(), Vec::new()];
    for batch in batches {
        let last = batch.num_columns() - 1;
        let tags = batch.column(last).as_boolean();
        let rows = outputs(&cases[0], &[batch.project(&(0..last).collect::<Vec<_>>())?])?;
        for (tag, row) in tags.iter().zip(rows) {
            results[usize::from(tag.expect("non-null tag"))].push(row);
        }
    }
    for (case, rows) in cases.iter().zip(results) {
        check(case, &rows, "DataFusion UNION ALL")?;
    }

    let plan = ctx
        .sql("SELECT count(*), count(payload), sum(payload) FROM scores WHERE score < 4")
        .await?
        .create_physical_plan()
        .await?;
    let explain = displayable(plan.as_ref()).indent(true).to_string();
    assert_eq!(explain.contains("ScandalAggExec"), rules, "{explain}");
    let mut actual = Vec::new();
    for batch in collect(plan, ctx.task_ctx()).await? {
        assert_eq!(batch.num_columns(), 3);
        for row in 0..batch.num_rows() {
            actual.push([0, 1, 2].map(|idx| {
                let column = batch.column(idx).as_primitive::<Int64Type>();
                column.is_valid(row).then(|| column.value(row))
            }));
        }
    }
    let eligible = oracle::eligible(&cases[0]);
    let values: Vec<_> = eligible
        .iter()
        .filter_map(|r| match r.values[0] {
            Some(Value::I32(x)) => Some(i64::from(x)),
            _ => None,
        })
        .collect();
    assert_eq!(
        actual,
        [[
            Some(i64::try_from(eligible.len())?),
            Some(i64::try_from(values.len())?),
            (!values.is_empty()).then(|| values.iter().sum()),
        ]]
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn generated_formats() -> Result<()> {
    let dir = TempDir::new()?;
    // Shuffled values with ordinals and repeated values without ordinals.
    for (seed, ordinal) in [(1, true), (19, false)] {
        let mut c = generate::flat(seed);
        if std::env::var_os("SCANDAL_LARGE_FORMATS").is_some() {
            // Cross many page, row-group and zone boundaries, with a ragged
            // tail. Give repeated values different payloads in later groups.
            let original = c.rows();
            for (k, column) in c.columns.iter_mut().enumerate() {
                let cycled = column.values.iter().cycle().take(1021).enumerate();
                column.values = cycled
                    .map(|(i, v)| match v {
                        Some(Value::I32(p)) if k == 1 && i >= original => {
                            Some(Value::I32(p + i32::try_from(i).expect("bounded fixture")))
                        }
                        v => v.clone(),
                    })
                    .collect();
            }
            c.plan = Node::leaf(1021);
        }
        c.ordinal = ordinal;
        c.limit = None;
        c.direction = Direction::Unordered;
        let range = |op| Predicate::Cmp(0, op, Value::I32(4));
        let cases = [range(Op::Lt), range(Op::Ge)].map(|predicate| Case {
            predicate,
            ..c.clone()
        });
        for case in &cases {
            case.validate().expect("valid model");
            assert!(
                !oracle::eligible(case).is_empty(),
                "both scans must return rows"
            );
        }
        let input = input(&c)?;
        for fine in [false, true] {
            for format in [ScandalFormat::Parquet, ScandalFormat::Vortex] {
                eprintln!(
                    "seed={seed}, rows={}, format={format:?}, fine={fine}",
                    c.rows()
                );
                let bytes = if format == ScandalFormat::Vortex {
                    vortex_bytes(&input, if fine { 16 } else { 64 }).await?
                } else {
                    parquet(&input, fine)?
                };
                let path = dir
                    .path()
                    .join(format!("{seed}-{fine}.{}", format.extension()));
                std::fs::write(&path, &bytes)?;
                for case in &cases {
                    let batches = native(case, format, bytes.clone()).await?;
                    check(case, &outputs(case, &batches)?, "native")?;
                    for (stage, local) in [("memory", None), ("local", Some(path.as_path()))] {
                        let batches = direct(case, format, &bytes, local)?;
                        check(case, &outputs(case, &batches)?, stage)?;
                    }
                }
                for rules in [false, true] {
                    eprintln!("DataFusion rules={rules}");
                    sql(&cases, &path, format, rules).await?;
                }
            }
        }
    }
    Ok(())
}
