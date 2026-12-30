#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::clone_on_ref_ptr,
        clippy::expect_used,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Lists of plain values planned as offsets and elements, against the rows that arrow-rs holds.

#[allow(dead_code)]
mod common;
#[allow(dead_code)]
#[path = "common/seam.rs"]
mod on_seam;

use std::sync::Arc;

use crate::on_seam::{Counts, image};
use arrow_array::{Int32Array, ListArray, RecordBatch, UInt64Array};
use arrow_buffer::{NullBuffer, OffsetBuffer, i256};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding};
use parquet::data_type::{ByteArrayType, FixedLenByteArrayType};
use parquet::file::metadata::ParquetMetaData;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use scandal::kernel::RowSet;
use scandal::plan::{AggRequest, Emit};
use scandal::plan::{Cell, Children, Plan, Shape};
use scandal::scan::{Query, Wanted};
use scandal_parquet::{data_page_encodings, open};
use vortex_array::ExecutionCtx;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_buffer::ByteBuffer;
use vortex_expr::{Expression, and, col, gt_eq, is_not_null, lit, lt, not};
use vortex_functions::expr::list_length;
use vortex_session::VortexSession;

use crate::common::{Rng, concat, expected, resolve, same_rows};

/// Each row has an id and a list of values from the flat column generator.
fn table(
    rng: &mut Rng,
    rows: usize,
    longest: usize,
    nulls: [bool; 2],
    dtype: &DataType,
) -> RecordBatch {
    let valid: Vec<bool> = (0..rows).map(|_| !nulls[0] || rng.below(5) > 0).collect();
    let offsets = OffsetBuffer::<i32>::from_lengths(
        valid
            .iter()
            .map(|&valid| if valid { rng.below(longest + 1) } else { 0 }),
    );
    let count = usize::try_from(offsets[offsets.len() - 1]).unwrap();
    let values = if dtype.is_unsigned_integer() {
        // Exercise the sign bit of the physical integer, including on delta pages.
        let shift = 64 - 8 * dtype.primitive_width().unwrap();
        let values = UInt64Array::from_iter(
            (0..count).map(|_| (!nulls[1] || rng.below(6) > 0).then(|| rng.next() >> shift)),
        );
        arrow_cast::cast(&values, dtype).unwrap()
    } else {
        let source = match dtype {
            DataType::Int16 => &DataType::Int8,
            DataType::Utf8View | DataType::LargeUtf8 => &DataType::Utf8,
            DataType::BinaryView | DataType::LargeBinary => &DataType::Binary,
            _ => dtype,
        };
        let column = common::column(rng, source, count, nulls[1]);
        if source == dtype {
            column
        } else {
            arrow_cast::cast(&column, dtype).unwrap()
        }
    };
    let item = Arc::new(Field::new("item", values.data_type().clone(), nulls[1]));
    let lists = ListArray::new(
        item.clone(),
        offsets,
        values,
        nulls[0].then(|| NullBuffer::from(valid)),
    );
    let schema = Schema::new(vec![
        Field::new("id", DataType::Int32, false),
        Field::new("l", DataType::List(item), nulls[0]),
    ]);
    RecordBatch::try_new(
        Arc::new(schema),
        vec![
            Arc::new(Int32Array::from_iter_values(0..rows as i32)),
            Arc::new(lists),
        ],
    )
    .unwrap()
}

fn write(batch: &RecordBatch, properties: WriterProperties) -> Bytes {
    write_with_metadata(batch, properties).0
}

fn write_with_metadata(
    batch: &RecordBatch,
    properties: WriterProperties,
) -> (Bytes, ParquetMetaData) {
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(properties)).unwrap();
    writer.write(batch).unwrap();
    let metadata = writer.close().unwrap();
    (out.into(), metadata)
}

/// The plan of the file with every refinement of a column taken, so that a column is its pages.
fn paged(file: &Bytes, rng: &mut Rng, session: &VortexSession) -> Option<Arc<Plan>> {
    let plan = resolve(&open(0, file.len() as u64, session), file, rng, session).unwrap();
    let Shape::Concat { row_ends, .. } = plan.shape() else {
        panic!("a file is its groups")
    };
    let (mut groups, mut changed) = (vec![], false);
    for i in 0..row_ends.len() {
        let group = plan.get(i).unwrap();
        let columns = (0..group.dtype().as_struct_fields().nfields())
            .map(|j| {
                let field = group.field(j).unwrap();
                match field.refinement() {
                    Some(index) => {
                        changed = true;
                        resolve(index, file, rng, session).unwrap()
                    }
                    None => field,
                }
            })
            .collect();
        groups.push(Arc::new(
            Plan::group(
                group.rows(),
                group.dtype().clone(),
                Children::resident(columns),
            )
            .unwrap(),
        ));
    }
    changed.then(|| Arc::new(Plan::concat(plan.dtype().clone(), groups).unwrap()))
}

fn null(list: bool) -> Expression {
    if list {
        not(is_not_null(col("l")))
    } else {
        is_not_null(col("l"))
    }
}

#[test]
fn lists_in_parts_are_the_lists_of_arrow() {
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let session = scandal::session::new_scan_session();
    let (mut total, mut queries, mut by_page) = (Counts::default(), 0, 0);
    let mut types = common::types();
    types.extend([
        DataType::Int16,
        DataType::UInt8,
        DataType::UInt32,
        DataType::Utf8View,
        DataType::BinaryView,
        DataType::LargeUtf8,
        DataType::LargeBinary,
    ]);
    let mut mixed = 0;
    for seed in env("SCANDAL_SEED", 0)..env("SCANDAL_SEED", 0) + env("SCANDAL_CASE_COUNT", 60) {
        let mut rng = Rng(seed);
        let rows = rng.pick(&[1, 40, 300, 3000]);
        let longest = if rows <= 40 && rng.below(5) == 0 {
            4151
        } else {
            rng.pick(&[0, 1, 3, 20])
        };
        let nulls = [rng.below(2) == 0, rng.below(2) == 0];
        let dtype = rng.pick(&types);
        let batch = table(&mut rng, rows, longest, nulls, &dtype);
        let properties = WriterProperties::builder()
            .set_max_row_group_row_count(Some(rng.pick(&[97, 1000, 5000])))
            .set_data_page_row_count_limit(rng.pick(&[13, 200, 1500]))
            .set_write_batch_size(rng.pick(&[7, 64]))
            .set_dictionary_enabled(rng.below(2) > 0)
            .set_dictionary_page_size_limit(rng.pick(&[40, 2000, 1 << 20]))
            .set_statistics_enabled(rng.pick(&[EnabledStatistics::Chunk, EnabledStatistics::Page]))
            .set_compression(rng.pick(&[Compression::UNCOMPRESSED, Compression::SNAPPY]))
            .set_writer_version(rng.pick(&[WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0]))
            .set_offset_index_disabled(rng.below(3) == 0)
            .build();
        let (file, metadata) = write_with_metadata(&batch, properties);
        for group in metadata.row_groups() {
            let column = group.column(1);
            if data_page_encodings(column).any(|e| e == Encoding::RLE_DICTIONARY)
                && data_page_encodings(column).any(|e| e != Encoding::RLE_DICTIONARY)
            {
                mixed += 1;
            }
        }
        let pages = paged(&file, &mut rng, &session);
        // ScanDAL exposes unannotated fixed-size binary as binary.
        let batch = if matches!(dtype, DataType::FixedSizeBinary(_)) {
            let ty = DataType::new_list(DataType::Binary, nulls[1]);
            let lists = arrow_cast::cast(batch.column(1), &ty).unwrap();
            RecordBatch::try_from_iter_with_nullable([
                ("id", batch.column(0).clone(), false),
                ("l", lists, nulls[0]),
            ])
            .unwrap()
        } else {
            batch
        };
        for _ in 0..5 {
            let cutoff = rng.below(rows + 1) as i32;
            let filter = match rng.below(5) {
                0 => None,
                1 => Some(lt(col("id"), lit(cutoff))),
                2 => Some(and(
                    gt_eq(col("id"), lit(cutoff)),
                    lt(col("id"), lit(cutoff + 3)),
                )),
                3 => Some(null(true)),
                _ => Some(null(false)),
            };
            let projection = rng.pick(&[vec![1], vec![0, 1], vec![0], vec![1, 0]]);
            let context = format!(
                "seed {seed}, filter {filter:?}, projection {projection:?}\n{:?}",
                batch.schema()
            );
            let want = expected(&batch, filter.as_ref(), &projection, &session);
            let at_once = rng.below(2) == 0;
            let (got, counts) = on_seam::ordered(
                &mut rng,
                open,
                &file,
                filter.as_ref(),
                &projection,
                &session,
                at_once,
            )
            .unwrap_or_else(|e| panic!("{e}\n{context}"));
            let got = concat(got, &want, &session);
            assert!(
                got.as_ref() == want.as_ref() || same_rows(&got, &want),
                "{context}"
            );
            total += counts;
            queries += 1;
            if let Some(pages) = &pages {
                let (got, _) = on_seam::on(
                    &mut rng,
                    Arc::clone(pages),
                    &file,
                    filter.as_ref(),
                    &projection,
                    &session,
                    at_once,
                )
                .unwrap_or_else(|e| panic!("by page: {e}\n{context}"));
                let got = concat(got, &want, &session);
                assert!(
                    got.as_ref() == want.as_ref() || same_rows(&got, &want),
                    "by page: {context}"
                );
                by_page += 1;
            }
        }
    }
    println!(
        "{queries} queries, {by_page} also by page, {mixed} chunks with dictionary fallback, {total:?}"
    );
    assert!(by_page > 0);
}

/// What a query reads of 40,000 lists of four integers on average, 1,000 to a page, with every
/// column by page.
#[test]
fn a_query_reads_the_pages_and_decodes_the_parts_it_needs() {
    let session = scandal::session::new_scan_session();
    let mut rng = Rng(7);
    let batch = table(&mut rng, 40_000, 8, [true, false], &DataType::UInt64);
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(40_000))
        .set_data_page_row_count_limit(1000)
        .set_write_batch_size(1000)
        .set_dictionary_enabled(false)
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .build();
    let file = write(&batch, properties);
    let pages = paged(&file, &mut rng, &session).unwrap();
    let mut run = |name: &str, filter: Option<Expression>, projection: &[usize]| {
        let want = expected(&batch, filter.as_ref(), projection, &session);
        let (got, counts) = on_seam::on(
            &mut rng,
            Arc::clone(&pages),
            &file,
            filter.as_ref(),
            projection,
            &session,
            true,
        )
        .unwrap();
        let got = concat(got, &want, &session);
        assert!(
            got.as_ref() == want.as_ref() || same_rows(&got, &want),
            "{name}"
        );
        println!(
            "{name}: {} rows, {} reads, {} bytes, {} decodes",
            want.len(),
            counts.reads,
            counts.bytes,
            counts.decodes
        );
        counts
    };
    let all = run("every list", None, &[1]);
    let one = run(
        "the list of one row",
        Some(and(
            gt_eq(col("id"), lit(23_417)),
            lt(col("id"), lit(23_418)),
        )),
        &[1],
    );
    let ids = run("the ids alone", None, &[0]);
    let nulls = run("the ids of the null lists", Some(null(true)), &[0]);
    // One row needs the ids, to find it, and one page of the lists.
    assert!(
        one.bytes - ids.bytes < (all.bytes) / 20,
        "{one:?} {ids:?} {all:?}"
    );
    // Whether a list is null needs the bytes of its page, and no element is decoded.
    assert!(
        nulls.bytes <= all.bytes + ids.bytes && nulls.decodes < all.decodes + ids.decodes,
        "{nulls:?} {all:?} {ids:?}"
    );
}

#[path = "common/list_queries.rs"]
mod list_queries;

#[test]
fn arrow_list_queries() {
    let session = scandal::session::new_scan_session();
    let count = std::env::var("LIST_FILES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(3);
    for seed in 0..=count {
        let measure = seed == 0;
        let batch = list_queries::data(&mut Rng(seed), if measure { 32768 } else { 19 });
        let file = write(
            &batch,
            WriterProperties::builder()
                .set_dictionary_enabled(seed % 2 == 0)
                .set_data_page_row_count_limit(11)
                .set_write_batch_size(4)
                .build(),
        );
        list_queries::check(open, &file, &batch, &session, seed, 50, measure);
    }
}

#[test]
fn one_survivor_limit_crosses_groups_and_workers() {
    let session = scandal::session::new_scan_session();
    let batch = table(&mut Rng(15), 500, 7, [true, true], &DataType::Int32);
    let file = write(
        &batch,
        WriterProperties::builder()
            .set_max_row_group_row_count(Some(29))
            .build(),
    );
    let plan = resolve(
        &open(0, file.len() as u64, &session),
        &file,
        &mut Rng(2),
        &session,
    )
    .unwrap();
    let deleted = RowSet::from_range(40..62);
    let plan = Arc::new(Plan::deleting(plan, Cell::ready(deleted)).unwrap());
    let lists = batch
        .column(1)
        .as_any()
        .downcast_ref::<ListArray>()
        .unwrap();
    let expected = lists
        .iter()
        .enumerate()
        .skip(13)
        .filter(|(i, _)| !(40..62).contains(i))
        .filter_map(|(_, a)| a)
        .map(|a| a.len() as u64)
        .filter(|&n| n >= 4)
        .take(53)
        .sum::<u64>();
    for workers in [1, 2, 8, 32] {
        let dt = plan.dtype();
        let len = list_length(col("l"));
        let sum = AggRequest::expr(len.bind(dt).unwrap(), Sum.bind(Default::default()));
        let query = Query {
            filter: Some(
                and(gt_eq(col("id"), lit(13i32)), gt_eq(len, lit(4u64)))
                    .bind(dt)
                    .unwrap(),
            ),
            emit: Emit::scalar_aggregate(vec![AggRequest::row_count(), sum]),
            wanted: Wanted::First(53),
            ordered: true,
            rows: None,
        };
        let setup = image::Setup {
            sources: image::one(b"file"),
            workers,
            batch: 8,
            ..Default::default()
        };
        let out = image::scan(plan.clone(), query, &session, setup, |_, s| {
            Ok(ByteBuffer::from(
                file.slice(s.start as usize..s.end as usize),
            ))
        })
        .unwrap();
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut total = [0, 0];
        for batch in out.batches {
            let a = batch.array.execute::<StructArray>(&mut ctx).unwrap();
            for (i, n) in total.iter_mut().enumerate() {
                *n += a
                    .unmasked_field(i)
                    .execute_scalar(0, &mut ctx)
                    .unwrap()
                    .as_primitive()
                    .as_::<u64>()
                    .unwrap();
            }
        }
        assert_eq!(total, [53, expected], "workers {workers}");
    }
}

/// ArrowWriter chooses the smallest decimal storage. Generate sign-extended
/// values directly, with matching flat and two-level LIST columns.
#[test]
fn decimal_bytes() -> Result<(), Box<dyn std::error::Error>> {
    let session = scandal::session::new_scan_session();
    let mut rng = Rng(0);
    let fixed = [(8, 7), (16, 15), (32, 30), (32, 60)];
    let cases = fixed.map(|(n, p)| (Some(n), p));
    for (width, p) in cases.into_iter().chain([(None, 15), (None, 60)]) {
        let ty = match width {
            Some(n) => format!("FIXED_LEN_BYTE_ARRAY({n})"),
            None => "BYTE_ARRAY".into(),
        };
        let schema = parse_message_type(&format!(
            "message test {{
            REQUIRED {ty} d (DECIMAL({p},2));
            REQUIRED GROUP l (LIST) {{ REPEATED {ty} item (DECIMAL({p},2)); }}
        }}"
        ))?;
        let schema = Arc::new(schema);
        for (encoding, dict) in [
            (Encoding::PLAIN, false),
            (Encoding::PLAIN, true),
            (Encoding::DELTA_BYTE_ARRAY, false),
            (Encoding::BYTE_STREAM_SPLIT, false),
        ] {
            if width.is_none() && encoding == Encoding::BYTE_STREAM_SPLIT {
                continue;
            }
            let props = WriterProperties::builder()
                .set_dictionary_enabled(dict)
                .set_encoding(encoding)
                .build();
            let mut writer =
                SerializedFileWriter::new(Vec::new(), schema.clone(), Arc::new(props))?;
            let mut group = writer.next_row_group()?;
            for reps in [None, Some(&[0, 1, 0, 0, 1, 1][..])] {
                let mut c = group.next_column()?.unwrap();
                let defs = reps.map(|_| &[1; 6][..]);
                let bytes = (0..reps.map_or(3, <[_]>::len)).map(|_| {
                    let v = i256::from_i128(i128::from(rng.next() % 1_000_000) - 500_000)
                        * i256::from_i128(10).wrapping_pow(p - 7);
                    let n = width.unwrap_or(if p > 38 { 32 } else { 16 });
                    v.to_be_bytes()[32 - n..].to_vec()
                });
                if width.is_some() {
                    let data: Vec<_> = bytes.map(Into::into).collect();
                    c.typed::<FixedLenByteArrayType>()
                        .write_batch(&data, defs, reps)?;
                } else {
                    let data: Vec<_> = bytes.map(Into::into).collect();
                    c.typed::<ByteArrayType>().write_batch(&data, defs, reps)?;
                }
                c.close()?;
            }
            group.close()?;
            let file: Bytes = writer.into_inner()?.into();
            let batch = ParquetRecordBatchReaderBuilder::try_new(file.clone())?
                .build()?
                .next()
                .unwrap()?;
            let want = expected(&batch, None, &[0, 1], &session);
            let (got, _) = common::scan(&mut rng, open, &file, None, &[0, 1], &session)?;
            assert_eq!(concat(got, &want, &session).as_ref(), want.as_ref());
        }
    }
    Ok(())
}
