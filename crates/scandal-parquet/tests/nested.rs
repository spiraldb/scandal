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
#[allow(dead_code)]
mod common;
#[allow(dead_code)]
#[path = "common/nested.rs"]
mod oracle;
#[path = "nested/points.rs"]
mod points;
#[path = "nested/random.rs"]
mod random;
#[path = "common/readers.rs"]
mod readers;
#[path = "../../scandal/tests/support/shards.rs"]
mod shards;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{Array, Int32Array, ListArray, RecordBatch};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::metadata::{KeyValue, ParquetMetaDataReader};
use parquet::file::properties::WriterVersion;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::file::writer::SerializedFileWriter;
use parquet::schema::parser::parse_message_type;
use scandal::plan::Span;
use scandal::plan::{FieldOrdinal, Names, SchemaEvolution, TargetField};
use scandal::scan::{Stats, Wanted};
use scandal_parquet::{open, open_projected};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, get_item, lit, lt};
use vortex_functions::expr::is_null;
use vortex_session::VortexSession;

use common::{Rng, concat, expected, scan};

#[test]
fn list_states() {
    let session = scandal::session::new_scan_session();
    let lists = ListArray::from_iter_primitive::<Int32Type, _, _>([
        None,
        Some(vec![]),
        Some(vec![None]),
        Some(vec![Some(4), None]),
    ]);
    let batch =
        RecordBatch::try_from_iter([("items", Arc::new(lists) as arrow_array::ArrayRef)]).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let file = writer.into_inner().unwrap().into();
    let (out, _) = scan(&mut Rng(0), open, &file, None, &[0], &session).unwrap();
    let want = expected(&batch, None, &[0], &session);
    assert_eq!(concat(out, &want, &session).as_ref(), want.as_ref());
}

fn project(
    file: &Bytes,
    leaves: Vec<usize>,
    columns: Vec<usize>,
    filter: &Expression,
    session: &VortexSession,
    rng: &mut Rng,
) -> VortexResult<(Vec<vortex_array::ArrayRef>, Stats, Vec<Span>)> {
    let cell = open_projected(0, file.len() as u64, session, leaves);
    let plan = common::resolve(&cell, file, rng, session)?;
    let paths = columns
        .into_iter()
        .map(|i| FieldOrdinal(i).into())
        .collect();
    let mut spans = vec![];
    let (batches, stats) = common::run(
        |span| spans.push(span),
        rng,
        plan,
        std::slice::from_ref(file),
        Some(filter),
        paths,
        Wanted::All,
        session,
    )?;
    Ok((batches.into_iter().map(|b| b.array).collect(), stats, spans))
}

#[test]
fn child_path_masks_null_ancestors() {
    let session = scandal::session::new_scan_session();
    let batch = random::table(&mut Rng(55), 200);
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let path = scandal::fields::Path::from(&[FieldOrdinal(1), FieldOrdinal(1)][..]);
    let (out, _) =
        common::scan_paths(&mut Rng(2), open, &file, None, vec![path], &session).unwrap();
    let pair = batch.column(1).as_struct();
    assert!((1..pair.len()).contains(&pair.null_count()));
    let y = pair.column(1).as_primitive::<Int32Type>();
    let masked = Int32Array::from_iter(
        y.iter()
            .enumerate()
            .map(|(i, v)| if pair.is_valid(i) { v } else { None }),
    );
    let reference =
        RecordBatch::try_from_iter([("y", Arc::new(masked) as arrow_array::ArrayRef)]).unwrap();
    let want = expected(&reference, None, &[0], &session);
    assert_eq!(concat(out, &want, &session).as_ref(), want.as_ref());
}

#[test]
fn validity_and_projected_child_share_one_chunk() {
    let session = scandal::session::new_scan_session();
    let batch = random::table(&mut Rng(55), 200);
    let props = WriterProperties::builder()
        .set_key_value_metadata(Some(vec![KeyValue::new("pad".into(), "x".repeat(65536))]))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .unwrap();
    let filter = lt(col("id"), lit(201_i32));
    let (out, stats, spans) =
        project(&file, vec![0, 2], vec![1], &filter, &session, &mut Rng(3)).unwrap();
    assert_eq!(out.iter().map(|a| a.len()).sum::<usize>(), 200);
    let hits = |spans: &[Span], i| {
        let (start, len) = meta.row_group(0).column(i).byte_range();
        spans
            .iter()
            .filter(|s| s.offset < start + len && start < s.offset + u64::from(s.len))
            .count()
    };
    assert_eq!((hits(&spans, 1), hits(&spans, 2)), (0, 1));
    assert_eq!(stats.bytes_overlapping, 0);

    // Bind the complete file. Either reordered child must supply its own
    // parent validity, even when both physical streams are available.
    let file_plan = common::resolve(
        &open(0, file.len() as u64, &session),
        &file,
        &mut Rng(1),
        &session,
    )
    .unwrap();
    let wide = DType::Primitive(PType::I64, Nullability::Nullable);
    let mut field = TargetField::new(
        "s",
        DType::struct_(
            [("second", wide.clone()), ("first", wide)],
            Nullability::Nullable,
        ),
    );
    field.children[0].physical_name = Some("y".into());
    field.children[1].physical_name = Some("x".into());
    let table = SchemaEvolution::from_fields(vec![field], Nullability::NonNullable);
    let mapped = table.bind_file(&file_plan, Names::Exact, &[]).unwrap();
    for index in 0..2 {
        let mut reads = vec![];
        let path = scandal::fields::Path::from(&[FieldOrdinal(0), FieldOrdinal(index)][..]);
        let (batches, stats) = common::run(
            |s| reads.push(s),
            &mut Rng(3),
            mapped.clone(),
            std::slice::from_ref(&file),
            None,
            vec![path],
            Wanted::All,
            &session,
        )
        .unwrap();
        assert_eq!(batches.iter().map(|b| b.array.len()).sum::<usize>(), 200);
        assert_eq!((hits(&reads, index + 1), hits(&reads, 2 - index)), (0, 1));
        assert_eq!(stats.bytes_overlapping, 0);
    }
}

fn nested_file(rng: &mut Rng) -> (RecordBatch, Bytes) {
    let original = random::table(rng, 193);
    let lists = ListArray::from_iter_primitive::<Int32Type, _, _>((0..193).map(|i| match i % 4 {
        0 => None,
        1 => Some(vec![]),
        _ => Some(vec![Some(i), None]),
    }));
    let mut columns: Vec<_> = original
        .schema()
        .fields()
        .iter()
        .zip(original.columns())
        .map(|(field, array)| (field.name().clone(), array.clone()))
        .collect();
    columns.push(("list".to_owned(), Arc::new(lists)));
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let props = WriterProperties::builder()
        .set_max_row_group_row_count(Some(31))
        .set_write_batch_size(5)
        .set_data_page_row_count_limit(11)
        .set_dictionary_enabled(rng.below(2) == 0)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(rng.below(2) == 0)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    (batch, Bytes::from(writer.into_inner().unwrap()))
}

fn nested_queries(seeds: std::ops::Range<u64>, fields: &[usize]) {
    let session = scandal::session::new_scan_session();
    let mut total = readers::Totals::default();
    for seed in seeds {
        eprintln!("seed {seed}");
        let mut rng = Rng(seed);
        let (batch, file) = nested_file(&mut rng);
        let filter = lt(col("id"), lit(1 + rng.below(193) as i32));
        let mut projection = fields.to_vec();
        projection.rotate_left(rng.below(fields.len()));
        let want = expected(&batch, Some(&filter), &projection, &session);
        total.check(&mut rng, open, &file, &filter, &projection, &session, &want);
    }
    println!("{total:?}");
}

shards::tests!(serial_lists_and_maps, 0_u64..100);

fn serial_lists_and_maps(seeds: std::ops::Range<u64>) {
    nested_queries(seeds, &[2, 3, 4, 5]);
}

#[test]
fn serial_nullable_struct() {
    let session = scandal::session::new_scan_session();
    let mut rng = Rng(55);
    let (batch, file) = nested_file(&mut rng);
    assert!(batch.schema().field(1).is_nullable());
    let filter = lt(col("id"), lit(87_i32));
    let want = expected(&batch, Some(&filter), &[1], &session);
    readers::Totals::default().check(&mut rng, open, &file, &filter, &[1], &session, &want);
}

shards::tests!(serial_structs, 0_u64..100);

fn serial_structs(seeds: std::ops::Range<u64>) {
    nested_queries(seeds, &[1, 2, 3, 4]);
}

#[test]
fn split_points_against_arrow() {
    let session = scandal::session::new_scan_session();
    let count = std::env::var("NESTED_FILES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(32);
    let first = std::env::var("SCANDAL_SEED").map_or(0u64, |s| s.parse().unwrap());
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let n = 1 + rng.below(100);
        let batch = random::table(&mut rng, n);
        let batch = RecordBatch::try_from_iter_with_nullable([
            ("pairs", batch.column(2).clone(), true),
            ("s", batch.column(1).clone(), true),
            (
                "id",
                Arc::new(Int32Array::from_iter_values(0..n as i32)),
                false,
            ),
        ])
        .unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(seed & 1 == 0)
            .set_offset_index_disabled(seed & 2 == 0)
            .set_write_batch_size(5)
            .set_data_page_row_count_limit(11)
            .set_writer_version(if seed & 4 == 0 {
                parquet::file::properties::WriterVersion::PARQUET_1_0
            } else {
                parquet::file::properties::WriterVersion::PARQUET_2_0
            })
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());
        oracle::projections(
            scandal_parquet::open,
            &bytes,
            &batch,
            &session,
            seed,
            &mut rng,
            false,
        );
    }
}

#[test]
fn nested_null_test_never_opens_the_v2_value_suffix() {
    let session = scandal::session::new_scan_session();
    let batch = random::table(&mut Rng(55), 200).project(&[0, 1]).unwrap();
    let props = WriterProperties::builder()
        .set_writer_version(WriterVersion::PARQUET_2_0)
        .set_compression(Compression::SNAPPY)
        .set_dictionary_enabled(false)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&file)
        .unwrap();
    let (start, len) = meta.row_group(0).column(2).byte_range();
    let raw = file.slice(start as usize..(start + len) as usize);
    let page = scandal_parquet::FastPageDecompressor::v2_levels(&raw)
        .unwrap()
        .unwrap();
    // Keep both level streams intact but make the encoded values unreadable.
    let at = page.buffer().as_ptr() as usize - file.as_ptr() as usize + page.buffer().len();
    let mut bytes = file.to_vec();
    bytes[at..(start + len) as usize].fill(0xff);
    let damaged = Bytes::from(bytes);
    let filter = is_null(get_item("y", col("s")));
    let want = expected(&batch, Some(&filter), &[0], &session);
    let (out, _) = scan(&mut Rng(2), open, &damaged, Some(&filter), &[0], &session).unwrap();
    assert_eq!(concat(out, &want, &session).as_ref(), want.as_ref());
    assert!(scan(&mut Rng(2), open, &damaged, None, &[1], &session).is_err());
}

#[path = "common/nested_stats.rs"]
mod nested_stats;

#[test]
fn footer_includes_null_structs_in_leaf_statistics() {
    let session = scandal::session::new_scan_session();
    let batch = nested_stats::batch(true);
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    nested_stats::check(
        open,
        writer.into_inner().unwrap().into(),
        &session,
        true,
        true,
    );
}

#[test]
fn repeated_ids_follow_logical_elements() {
    let schema = parse_message_type("message test {
        optional group xs (LIST) = 1 { repeated group array { optional int32 a = 3; optional int32 b = 4; } }
        optional group ys (LIST) = 5 { repeated group ys_tuple { optional int32 a = 6; } }
        optional group zs (LIST) = 7 { repeated group list = 99 { optional int32 element = 8; } }
        optional group m (MAP) = 9 { repeated group key_value = 98 { required int32 key = 10; optional int32 value = 11; } }
        repeated group legacy = 12 { optional int32 a = 13; optional int32 b = 14; }
        repeated int32 ids = 15;
    }").unwrap();
    let writer =
        SerializedFileWriter::new(Vec::new(), Arc::new(schema), Default::default()).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let session = scandal::session::new_scan_session();
    let plan = common::resolve(
        &open(0, file.len() as u64, &session),
        &file,
        &mut Rng(2),
        &session,
    )
    .unwrap();
    let ids = plan.field_ids().unwrap();
    let children =
        |node: &scandal::plan::FieldIds| node.children.iter().map(|c| c.id).collect::<Vec<_>>();
    assert_eq!(
        ids.iter().map(children).collect::<Vec<_>>(),
        [
            vec![None],
            vec![None],
            vec![Some(8)],
            vec![Some(10), Some(11)],
            vec![None],
            vec![None]
        ]
    );
    assert_eq!(children(&ids[0].children[0]), [Some(3), Some(4)]);
    assert_eq!(children(&ids[1].children[0]), [Some(6)]);
}
