//! Compare generated nullable rows against native readers and DataFusion UNION ALL.
//! Neither file order nor a winning LIMIT subset is part of this test.
#![allow(clippy::tests_outside_test_module, clippy::expect_used)]

#[path = "generated_formats/expressions.rs"]
mod expressions;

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
use scandal_next_datafusion::{NextTable, register_rules};
use tempfile::TempDir;
use vortex::VortexSessionDefault;
use vortex::expr::{root, select};
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_expr::{Expression, col, gt_eq, lit, lt};
use vortex_file::{OpenOptionsSessionExt, WriteOptionsSessionExt, WriteStrategyBuilder};
use vortex_io::session::RuntimeSessionExt;
use vortex_layout::layouts::zoned::Zoned;
use vortex_session::VortexSession;

type Result<T> = std::result::Result<T, Box<dyn Error + Send + Sync>>;

#[derive(Clone)]
struct Case {
    seed: u64,
    score: Vec<Option<i32>>,
    payload: Vec<Option<i32>>,
    ordinal: bool,
    upper: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Output {
    ordinal: Option<u32>,
    value: Option<i32>,
}

struct Choices(u64);
impl Choices {
    pub fn pick(&mut self, count: usize) -> usize {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut n = self.0;
        n = (n ^ (n >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        n = (n ^ (n >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        usize::try_from((n ^ (n >> 31)) % count as u64).expect("bounded choice")
    }
    pub fn flip(&mut self) -> bool {
        self.pick(2) == 0
    }
}

fn flat(seed: u64, ordinal: bool) -> Case {
    let mut d = Choices(seed ^ 0x666c_6174);
    let n = 96 + d.pick(161);
    let shuffled = d.flip();
    let mut scores: Vec<_> = (0..n).collect();
    for i in (1..n).rev() {
        scores.swap(i, d.pick(i + 1));
    }
    let mut int = |p: usize, v: usize| (d.pick(p) != 0).then(|| i32::try_from(v).expect("small"));
    let score = (0..n)
        .map(|i| int(6, if shuffled { scores[i] } else { i % 7 }))
        .collect();
    let payload = (0..n).map(|i| int(5, i % 11)).collect();

    Case {
        seed,
        score,
        payload,
        ordinal,
        upper: false,
    }
}

fn eligible(c: &Case) -> Vec<Output> {
    c.score
        .iter()
        .zip(&c.payload)
        .enumerate()
        .filter_map(|(i, (&score, &value))| {
            if (score? >= 4) != c.upper {
                return None;
            }
            Some(Output {
                ordinal: c.ordinal.then(|| u32::try_from(i).expect("small")),
                value,
            })
        })
        .collect()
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
            Arc::new(Int32Array::from(c.score.clone())),
            Arc::new(UInt32Array::from_iter_values((0_u32..).take(c.score.len()))),
            Arc::new(Int32Array::from(c.payload.clone())),
        ],
    )?)
}

fn columns(c: &Case) -> Vec<usize> {
    if c.ordinal { vec![1, 2] } else { vec![2] }
}

fn expression(c: &Case) -> Expression {
    if c.upper {
        gt_eq(col("score"), lit(4_i32))
    } else {
        lt(col("score"), lit(4_i32))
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
                value,
            });
        }
    }
    Ok(rows)
}

fn check(c: &Case, rows: &[Output], stage: &str) -> Result<()> {
    let mut expected = eligible(c);
    let mut actual = rows.to_vec();
    expected.sort_unstable();
    actual.sort_unstable();
    assert_eq!(
        actual, expected,
        "{stage} seed {}, upper={}",
        c.seed, c.upper
    );
    Ok(())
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

async fn write_vortex(batch: &RecordBatch, zone: usize) -> Result<Bytes> {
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
    Ok(Bytes::copy_from_slice(buffer.freeze().as_slice()))
}

async fn vortex_bytes(batch: &RecordBatch, zone: usize) -> Result<Bytes> {
    let bytes = write_vortex(batch, zone).await?;
    let session = VortexSession::default().with_tokio();
    let file = session
        .open_options()
        .open_buffer(vortex_buffer::ByteBuffer::from(bytes.clone()))?;
    let score = file.footer().layout().slot(1)?.expect("score layout");
    let map = score.as_opt::<Zoned>().expect("zoned score");
    assert_eq!(map.zone_maps()[0].zone_len(), zone);
    assert_eq!(
        score.slot(1)?.expect("zone table").row_count(),
        batch.num_rows().div_ceil(zone) as u64
    );
    Ok(bytes)
}

async fn native(c: &Case, format: &str, bytes: Bytes) -> Result<Vec<RecordBatch>> {
    if format == "parquet" {
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes)?;
        let projection = ProjectionMask::roots(reader.parquet_schema(), columns(c));
        let score = ProjectionMask::roots(reader.parquet_schema(), [0]);
        let upper = c.upper;
        let filter = ArrowPredicateFn::new(score, move |batch| {
            Ok(BooleanArray::from_iter(
                batch
                    .column(0)
                    .as_primitive::<Int32Type>()
                    .iter()
                    .map(|score| score.map(|s| (s >= 4) == upper)),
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

async fn sql(cases: &[Case; 2], path: &Path, rules: bool) -> Result<()> {
    let builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(2))
        .with_default_features();
    let state = if rules {
        register_rules(builder)
    } else {
        builder
    };
    let ctx = SessionContext::new_with_state(state.build());
    let table = NextTable::open([path.to_path_buf()], scandal_next_formats::defaults()).await?;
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
        .filter(|line| line.contains("NextExec:") && line.contains(", filters=["))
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
    assert_eq!(explain.contains("emit=aggregate("), rules, "{explain}");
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
    let eligible = eligible(&cases[0]);
    let values: Vec<_> = eligible
        .iter()
        .filter_map(|r| r.value.map(i64::from))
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
        let mut c = flat(seed, ordinal);
        if std::env::var_os("SCANDAL_LARGE_FORMATS").is_some() {
            let original = c.score.len();
            c.score = c.score.iter().copied().cycle().take(1021).collect();
            c.payload = c
                .payload
                .iter()
                .copied()
                .cycle()
                .take(1021)
                .enumerate()
                .map(|(i, v)| {
                    if i >= original {
                        v.map(|v| v + i32::try_from(i).expect("bounded fixture"))
                    } else {
                        v
                    }
                })
                .collect();
        }
        let cases = [false, true].map(|upper| Case { upper, ..c.clone() });
        for case in &cases {
            assert!(!eligible(case).is_empty(), "both scans must return rows");
        }
        let input = input(&c)?;
        for fine in [false, true] {
            for format in ["parquet", "vortex"] {
                eprintln!(
                    "seed={seed}, rows={}, format={format:?}, fine={fine}",
                    c.score.len()
                );
                let bytes = if format == "vortex" {
                    vortex_bytes(&input, if fine { 16 } else { 64 }).await?
                } else {
                    parquet(&input, fine)?
                };
                let path = dir.path().join(format!("{seed}-{fine}.{}", format));
                std::fs::write(&path, &bytes)?;
                for case in &cases {
                    let batches = native(case, format, bytes.clone()).await?;
                    check(case, &outputs(case, &batches)?, "native")?;
                }
                for rules in [false, true] {
                    eprintln!("DataFusion rules={rules}");
                    sql(&cases, &path, rules).await?;
                }
            }
        }
    }
    Ok(())
}
