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
//! Paired work counts for the projection below ClickBench Q28's aggregation.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, UInt64Type};
use arrow_array::{Array, StructArray};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use scandal::plan::Emit;
use scandal_next::scan::{Config, Progress, Query, Scan, Wanted};
use vortex_array::VortexSessionExecute;
use vortex_array::dtype::Nullability;
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{col, lit, not_eq, pack};
use vortex_functions::expr::byte_length;

fn drive(
    scan: &Scan,
    file: &Bytes,
    mut output: impl FnMut(vortex_array::ArrayRef) -> VortexResult<()>,
) -> VortexResult<()> {
    let mut worker = scan.worker();
    loop {
        match worker.step(|| 0, 8)? {
            Progress::Output(batch) => output(batch.array)?,
            Progress::Reads(reads) => {
                for read in reads {
                    let span = read.span();
                    let start = span.offset as usize;
                    read.complete(
                        0,
                        Ok(ByteBuffer::from(
                            file.slice(start..start + span.len as usize),
                        )),
                    );
                }
            }
            Progress::Done => return Ok(()),
            Progress::Continue => {}
            Progress::Idle => panic!("no outstanding reads"),
        }
    }
}

#[test]
#[ignore = "SCANDAL_HITS points at clickbench_sql_10000000/parquet/hits.parquet"]
fn url_lengths() -> VortexResult<()> {
    let file = Bytes::from(std::fs::read(std::env::var("SCANDAL_HITS").unwrap()).unwrap());
    let session = scandal::session::new_scan_session();
    let root = scandal_next_parquet::open(0, file.len() as u64, &session);
    let plan = Arc::clone(&*scandal_next::seam::load(&root, &session, |span| {
        let start = span.offset as usize;
        Ok(ByteBuffer::from(
            file.slice(start..start + span.len as usize),
        ))
    })?);
    let filter = not_eq(col("url"), lit("")).bind(plan.dtype())?;
    for push in [false, true] {
        let value = if push {
            byte_length(col("url"))
        } else {
            col("url")
        };
        let expr = pack(
            [("counter_id", col("counter_id")), ("v", value)],
            Nullability::NonNullable,
        )
        .bind(plan.dtype())?;
        let query = Query {
            rows: None,
            filter: Some(filter.clone()),
            emit: Emit::Project(expr),
            ordered: true,
            wanted: Wanted::All,
        };
        let scan = Scan::open(
            plan.clone(),
            query,
            Config {
                engine: scandal_next::scan::Engine::Cursor,
                objects: (0..1u8)
                    .map(|i| scandal_next::plan::Object {
                        name: vec![i],
                        revision: vec![],
                    })
                    .collect(),
                ..Config::new(session.clone())
            },
        )?;
        let (mut rows, mut bytes, mut exported) = (0, 0, 0);
        let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
        let cols = ["counter_id", "url"].map(|name| reader.schema().index_of(name).unwrap());
        let mask = ProjectionMask::roots(reader.parquet_schema(), cols);
        let mut expected = reader
            .with_projection(mask)
            .build()
            .unwrap()
            .flat_map(|batch| {
                let batch = batch.unwrap();
                let ids = batch
                    .column_by_name("counter_id")
                    .unwrap()
                    .as_primitive::<Int32Type>();
                let urls = batch.column_by_name("url").unwrap().as_string::<i32>();
                ids.iter()
                    .zip(urls.iter())
                    .filter_map(|(id, url)| {
                        let url = url.filter(|v| !v.is_empty())?;
                        Some((id, url.len() as u64))
                    })
                    .collect::<Vec<_>>()
            });
        let mut ctx = session.create_execution_ctx();
        drive(&scan, &file, |array| {
            rows += array.len();
            bytes += array.nbytes();
            let schema = session.arrow().to_arrow_schema(array.dtype())?;
            let target = Field::new("", DataType::Struct(schema.fields().clone()), false);
            let output = array.execute_arrow(Some(&target), &mut ctx)?;
            exported += output.get_buffer_memory_size();
            let batch: &StructArray = output.as_struct();
            let ids = batch.column(0).as_primitive::<Int32Type>();
            let values = arrow_cast::cast(
                batch.column(1),
                if push {
                    &DataType::UInt64
                } else {
                    &DataType::Utf8
                },
            )
            .unwrap();
            for (row, id) in ids.iter().enumerate() {
                let length = if push {
                    values.as_primitive::<UInt64Type>().value(row)
                } else {
                    values.as_string::<i32>().value(row).len() as u64
                };
                assert!(!values.is_null(row));
                assert_eq!(Some((id, length)), expected.next());
            }
            Ok(())
        })?;
        assert!(expected.next().is_none());
        let stats = scan.stats();
        println!(
            "push={push} reads={} bytes={} rows={rows} encoded={bytes} arrow={exported}",
            stats.reads, stats.bytes_read
        );
    }
    Ok(())
}
