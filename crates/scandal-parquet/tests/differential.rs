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
//! Random files and queries against parquet-rs.

#[path = "differential/allocator.rs"]
mod allocator;
mod common;
#[path = "differential/dremel/mod.rs"]
mod dremel;
#[path = "common/readers.rs"]
mod readers;
#[path = "differential/serial.rs"]
mod serial;

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::*;
use arrow_schema::extension::{EXTENSION_TYPE_NAME_KEY, Json, Uuid};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::schema::types::ColumnPath;
use parquet::variant::{VariantArrayBuilder, VariantBuilderExt};
use scandal::fields::Path;
use scandal::plan::AggRequest;
use scandal::plan::FieldOrdinal;
use scandal::plan::RowSet;
use scandal::plan::{
    ColumnPlan, Directory, Evidence, Inputs, Need, Object, Piece, Plan, Shape, Step,
};
use scandal::scan::{Config, Query, Scan, Wanted};
use scandal::values::Store;
use scandal_parquet::open_with;
use scandal_parquet::{FastPageDecompressor, open};
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::{
    AggregateFnVTableExt,
    fns::{count::Count, max::Max, min::Min, sum::Sum},
};
use vortex_arrow::ExecuteArrowExt;
use vortex_expr::{col, gt, lit};
use vortex_session::VortexSession;

use crate::common::{
    Rng, column, concat, expected, predicate, same_rows, scan, scan_directory, types,
};

#[test]
fn parquet_extensions_match_parquet_rs() {
    let mut variants = VariantArrayBuilder::new(2);
    variants.new_object().with_field("n", 7_i32).finish();
    variants.append_null();
    let variants = variants.build();
    let mut uuid = Field::new("id", DataType::FixedSizeBinary(16), false);
    uuid.try_with_extension_type(Uuid).unwrap();
    let mut json = Field::new("doc", DataType::Utf8, false);
    json.try_with_extension_type(Json::default()).unwrap();
    let schema = Arc::new(Schema::new(vec![
        uuid,
        json,
        variants.field("v").with_nullable(true),
    ]));
    let ids = FixedSizeBinaryArray::try_from_iter([[1_u8; 16], [2; 16]].into_iter()).unwrap();
    let docs = StringArray::from(vec![r#"{"a":1}"#, "null"]);
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(ids), Arc::new(docs), variants.into()],
    )
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let expected = ParquetRecordBatchReaderBuilder::try_new(file.clone())
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let target = Field::new(
        "",
        DataType::Struct(expected.schema().fields().clone()),
        false,
    );
    let prepared = scandal::session::new_scan_session();
    vortex_uuid::initialize(&prepared);
    vortex_parquet_variant::initialize(&prepared);
    for session in [
        VortexSession::empty(),
        scandal::session::new_scan_session(),
        prepared,
    ] {
        let (got, _) = scan(&mut Rng(0), open, &file, None, &[0, 1, 2], &session).unwrap();
        let ty = got[0].dtype().as_struct_fields();
        assert!(
            ty.field_by_index(0)
                .unwrap()
                .as_extension()
                .is::<vortex_uuid::Uuid>()
        );
        assert!(ty.field_by_index(1).unwrap().is_extension());
        assert!(ty.field_by_index(2).unwrap().is_variant());
        let mut ctx = session.create_execution_ctx();
        let arrays = got
            .into_iter()
            .map(|a| a.execute_arrow(Some(&target), &mut ctx).unwrap())
            .collect::<Vec<_>>();
        let refs = arrays.iter().map(|a| a.as_ref()).collect::<Vec<_>>();
        let values = arrow_select::concat::concat(&refs).unwrap();
        assert_eq!(values.as_struct(), &StructArray::from(expected.clone()));
    }
}

#[test]
fn unknown_fixed_width_extension_keeps_binary_storage() {
    let field = Field::new("opaque", DataType::FixedSizeBinary(3), false).with_metadata([(
        EXTENSION_TYPE_NAME_KEY.to_owned(),
        "custom.opaque".to_owned(),
    )]);
    let ids = FixedSizeBinaryArray::try_from_iter([[1_u8; 3], [2; 3]].into_iter()).unwrap();
    let batch =
        RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![Arc::new(ids)]).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let session = scandal::session::new_scan_session();
    let (got, _) = scan(&mut Rng(0), open, &file, None, &[0], &session).unwrap();
    let array = common::arrow(got[0].clone(), &session);
    assert_eq!(
        array.as_struct().column(0).as_binary_view().value(1),
        &[2; 3]
    );
}

/// Of a small file, read at once.
const TAIL: usize = scandal::plan::Span::TRAILER_BYTES as usize;

fn write(rng: &mut Rng, batch: &RecordBatch) -> (Bytes, String) {
    let mut properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rng.pick(&[97, 1000, 5000])))
        .set_data_page_row_count_limit(rng.pick(&[13, 200, 1500]))
        .set_write_batch_size(rng.pick(&[7, 64]))
        .set_dictionary_page_size_limit(rng.pick(&[40, 2000, 1 << 20]))
        .set_dictionary_enabled(rng.below(4) > 0)
        .set_statistics_truncate_length(rng.pick(&[None, Some(9)]))
        .set_column_index_truncate_length(rng.pick(&[None, Some(9)]))
        .set_compression(rng.pick(&[
            Compression::UNCOMPRESSED,
            Compression::SNAPPY,
            Compression::ZSTD(ZstdLevel::try_new(1).unwrap()),
        ]))
        .set_writer_version(rng.pick(&[WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0]))
        .set_statistics_enabled(rng.pick(&[
            EnabledStatistics::None,
            EnabledStatistics::Chunk,
            EnabledStatistics::Page,
            EnabledStatistics::Page,
        ]))
        .set_offset_index_disabled(rng.below(3) == 0);
    if rng.below(4) > 0 {
        // The end of the file, which is read first, then has no pages in it.
        properties = properties
            .set_key_value_metadata(Some(vec![KeyValue::new("pad".into(), "x".repeat(TAIL))]));
    }
    for field in batch.schema().fields() {
        let encoding = match field.data_type() {
            DataType::Int32 | DataType::Int64 => Encoding::DELTA_BINARY_PACKED,
            DataType::Utf8 => rng.pick(&[
                Encoding::DELTA_BYTE_ARRAY,
                Encoding::DELTA_LENGTH_BYTE_ARRAY,
            ]),
            DataType::Float64 => Encoding::BYTE_STREAM_SPLIT,
            _ => continue,
        };
        if rng.below(6) == 0 {
            let path = ColumnPath::from(field.name().as_str());
            properties = properties
                .set_column_dictionary_enabled(path.clone(), false)
                .set_column_encoding(path, encoding);
        }
    }
    let properties = properties.build();
    let label = format!("{properties:?}");
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(properties)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    (out.into(), label)
}

/// Vortex has no fixed-size binary type.
fn plain(batch: &RecordBatch) -> RecordBatch {
    let convert = |(field, column): (&Arc<Field>, &ArrayRef)| match field.data_type() {
        DataType::FixedSizeBinary(_) => {
            let binary = arrow_cast::cast(column, &DataType::Binary).unwrap();
            (
                Arc::new(Field::new(
                    field.name(),
                    DataType::Binary,
                    field.is_nullable(),
                )),
                binary,
            )
        }
        _ => (Arc::clone(field), Arc::clone(column)),
    };
    let (fields, columns): (Vec<_>, Vec<_>) = batch
        .schema()
        .fields()
        .iter()
        .zip(batch.columns())
        .map(convert)
        .unzip();
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

#[test]
fn matches_parquet_rs() {
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let session = scandal::session::new_scan_session();
    let (first, count) = (env("SCANDAL_SEED", 0), env("SCANDAL_CASE_COUNT", 300));
    let (mut skipped, mut refined, mut selected, mut fallback) = (0, 0, 0, 0);
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let rows = rng.pick(&[1, 300, 3000, 6000]);
        let mut fields = vec![];
        let mut columns = vec![];
        for i in 0..1 + rng.below(4) {
            let (dtype, nullable) = (rng.pick(&types()), rng.below(3) > 0);
            columns.push(column(&mut rng, &dtype, rows, nullable));
            fields.push(Field::new(format!("c{i}"), dtype, nullable));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let (file, label) = write(&mut rng, &batch);
        let batch = plain(&batch);
        common::audit(open, &file, &batch, &session, seed);
        // Compete for the same small store across four different queries.
        // Reopen the plan each time so only physical values can survive.
        let store = Store::new(1024);
        for _ in 0..4 {
            let filter = (rng.below(8) > 0).then(|| predicate(&mut rng, &batch, &session, 2));
            let mut projection: Vec<_> = (0..batch.num_columns())
                .filter(|_| rng.below(3) > 0)
                .collect();
            if projection.is_empty() {
                projection.push(0);
            }
            let context = format!(
                "seed {seed}, filter {filter:?}, projection {projection:?}\n{:?}\n{label}",
                batch.schema()
            );

            let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
            let groups = reader.metadata().num_row_groups();
            let reader = reader.with_batch_size(rows).build().unwrap();
            let whole = plain(&reader.map(Result::unwrap).next().unwrap());
            let want = expected(&whole, filter.as_ref(), &projection, &session);

            let plan = common::load(&mut rng, open, &file, &session).unwrap();
            let query = Query {
                rows: None,
                filter: filter.as_ref().map(|e| e.bind(plan.dtype()).unwrap()),
                emit: Path::project(
                    plan.dtype(),
                    projection.iter().map(|&i| FieldOrdinal(i).into()).collect(),
                )
                .unwrap(),
                ordered: true,
                wanted: Wanted::All,
            };
            let mut config = Config::new(session.clone());
            config.memory = 1 << 24;
            config.objects = vec![Object {
                name: vec![0],
                revision: vec![1],
            }]
            .into();
            config.store = Some(store.clone());
            let scan = Scan::open(plan, query, config).unwrap();
            let batches = common::drive(|_| {}, &mut rng, &scan, std::slice::from_ref(&file))
                .unwrap_or_else(|e| panic!("{e}\n{context}"));
            let stats = scan.stats();
            let got = batches.into_iter().map(|b| b.array).collect();
            let got = concat(got, &want, &session);
            assert_eq!(got.len(), want.len(), "{context}");
            assert!(same_rows(&got, &want), "{context}");
            assert!(
                file.len() > TAIL || stats.bytes_read == 0,
                "{} bytes read again of {}\n{context}",
                stats.bytes_read,
                file.len()
            );
            selected += usize::from(!want.is_empty() && want.len() < rows);
            skipped += usize::from(stats.bytes_read == 0 && filter.is_some());
            refined += usize::from(stats.pages_decoded as usize > batch.num_columns() * groups);
            assert_eq!(stats.bytes_overlapping, 0, "{context}");
            fallback += usize::from(label.contains("DELTA") || label.contains("STREAM_SPLIT"));
        }
    }
    println!(
        "{count} files: {selected} selective queries, {skipped} answered from the footer, {refined} by page, {fallback} with other encodings"
    );
}

/// Files of one type and different lengths, whose footers the scan reads itself.
#[test]
fn several_files_match_parquet_rs() {
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let session = scandal::session::new_scan_session();
    let (first, count) = (env("SCANDAL_SEED", 0), env("SCANDAL_CASE_COUNT", 150));
    let (mut limited, mut selected) = (0, 0);
    for seed in first..first + count {
        let mut rng = Rng(seed ^ 0xD1);
        let fields: Vec<_> = (0..1 + rng.below(3))
            .map(|i| Field::new(format!("c{i}"), rng.pick(&types()), rng.below(3) > 0))
            .collect();
        let schema = Arc::new(Schema::new(fields));
        let (mut files, mut batches) = (vec![], vec![]);
        for _ in 0..1 + rng.below(6) {
            let rows = rng.pick(&[0, 1, 300, 3000]);
            let columns = schema
                .fields()
                .iter()
                .map(|field| column(&mut rng, field.data_type(), rows, field.is_nullable()))
                .collect();
            let batch = RecordBatch::try_new(Arc::clone(&schema), columns).unwrap();
            let file = write(&mut rng, &batch).0;
            let batch = plain(&batch);
            common::audit(open, &file, &batch, &session, seed);
            files.push(file);
            batches.push(batch);
        }
        let whole = arrow_select::concat::concat_batches(&batches[0].schema(), &batches).unwrap();
        for _ in 0..4 {
            let filter = (whole.num_rows() > 0 && rng.below(4) > 0)
                .then(|| predicate(&mut rng, &whole, &session, 2));
            let projection: Vec<_> = (0..1 + rng.below(whole.num_columns())).collect();
            let limit = (rng.below(3) == 0).then(|| rng.pick(&[1, 10, 1000]));
            let rows: Vec<_> = batches.iter().map(RecordBatch::num_rows).collect();
            let context = format!(
                "seed {seed}, files of {rows:?} rows, filter {filter:?}, projection {projection:?}, limit {limit:?}"
            );
            let want = expected(&whole, filter.as_ref(), &projection, &session);
            let want = want.slice(
                0,
                limit.map_or(want.len(), |limit| want.len().min(limit as usize)),
            );
            let (got, stats) = scan_directory(
                &mut rng,
                scandal_parquet::open,
                &files,
                filter.as_ref(),
                &projection,
                limit,
                &session,
            )
            .unwrap_or_else(|e| panic!("{e}\n{context}"));
            for batch in &got {
                let (file, row) = Directory::locate(batch.start);
                assert!(
                    (row as usize) < rows[file],
                    "row {row} of file {file}\n{context}"
                );
            }
            let got = concat(
                got.into_iter().map(|batch| batch.array).collect(),
                &want,
                &session,
            );
            assert_eq!(got.len(), want.len(), "{context}");
            assert!(same_rows(&got, &want), "{context}");
            assert_eq!(stats.bytes_overlapping, 0, "{context}");
            limited += usize::from(limit.is_some());
            selected += usize::from(!want.is_empty() && want.len() < whole.num_rows());
        }
    }
    println!(
        "{count} directories: {selected} queries for some of the rows, {limited} with a limit"
    );
}

#[test]
fn a_flat_filter_can_project_a_nested_column() {
    let session = scandal::session::new_scan_session();
    let list = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([
        Some(vec![Some(1)]),
        None,
        Some(vec![]),
    ]);
    let flat = Int32Array::from(vec![1, 2, 3]);
    let batch = RecordBatch::try_from_iter([
        ("flat", Arc::new(flat) as ArrayRef),
        ("list", Arc::new(list) as ArrayRef),
    ])
    .unwrap();
    let mut file = vec![];
    let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file = Bytes::from(file);
    let filter = gt(col("flat"), lit(1_i32));
    let (rows, _) = scan(&mut Rng(0), open, &file, Some(&filter), &[0], &session).unwrap();
    assert_eq!(rows.iter().map(|batch| batch.len()).sum::<usize>(), 2);
    let (rows, _) = scan(&mut Rng(0), open, &file, Some(&filter), &[1], &session).unwrap();
    let want = expected(&batch, Some(&filter), &[1], &session);
    assert_eq!(concat(rows, &want, &session).as_ref(), want.as_ref());
}

#[test]
fn held_tail_crossing_chunk() {
    let session = scandal::session::new_scan_session();
    let values = Arc::new(Int64Array::from_iter_values(0..10000)) as ArrayRef;
    let batch = RecordBatch::try_from_iter([("x", values)]).unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .build();
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file = Bytes::from(out);
    common::audit(open, &file, &batch, &session, 0);
    let want = expected(&batch, None, &[0], &session);
    let (got, stats) = scan(&mut Rng(0), open, &file, None, &[0], &session).unwrap();
    assert!(same_rows(&concat(got, &want, &session), &want));
    // The chunk starts after PAR1 and crosses the start of the footer read.
    assert_eq!(
        (stats.reads, stats.bytes_read),
        (1, (file.len() - TAIL - 4) as u64)
    );
}

/// pyarrow 3 compared the bytes of decimals as signed, so the bounds in its files are wrong.
#[test]
fn decimals_of_old_writers_match_parquet_rs() {
    let session = scandal::session::new_scan_session();
    for name in ["plain", "dict"] {
        let path = format!(
            "{}/tests/data/pyarrow3_decimal9_{name}.parquet",
            env!("CARGO_MANIFEST_DIR")
        );
        let file = Bytes::from(std::fs::read(path).unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone())
            .unwrap()
            .with_batch_size(100)
            .build()
            .unwrap();
        let batch = plain(
            &arrow_select::concat::concat_batches(
                &reader.schema(),
                &reader.map(Result::unwrap).collect::<Vec<_>>(),
            )
            .unwrap(),
        );
        common::audit(open, &file, &batch, &session, 0);
        for seed in 0..100 {
            let mut rng = Rng(seed);
            let filter = predicate(&mut rng, &batch, &session, 1);
            let want = expected(&batch, Some(&filter), &[0, 1], &session);
            let (got, _) = scan(&mut rng, open, &file, Some(&filter), &[0, 1], &session).unwrap();
            assert!(
                same_rows(&concat(got, &want, &session), &want),
                "{name}, seed {seed}, {filter:?}"
            );
        }
    }
}

#[test]
fn footer_zones_are_scan_work() {
    let session = scandal::session::new_scan_session();
    let batch =
        RecordBatch::try_from_iter([("a", Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef)])
            .unwrap();
    let mut bytes = vec![];
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let root = open(0, bytes.len() as u64, &session);
    let plan = common::resolve(&root, &bytes.into(), &mut Rng(1), &session).unwrap();
    let Evidence::Zones(get) = &plan.evidence()[0] else {
        panic!()
    };
    let zones = get(&[FieldOrdinal(0)]).unwrap();
    assert!(
        zones.resident().is_none(),
        "asking for the recipe decoded the bounds"
    );
    assert!(
        Arc::ptr_eq(&zones.erase(), &get(&[FieldOrdinal(0)]).unwrap().erase()),
        "lookup lost its key"
    );

    // Keep the real footer proof and make opening any rejected group observable.
    let root = Plan::groups(plan.dtype().clone(), [2].into(), |_| {
        panic!("opened a row group excluded by the footer")
    })
    .unwrap()
    .with_evidence(Evidence::Zones(Arc::clone(get)));
    let root = Plan::unopened(
        2,
        root.dtype().clone(),
        scandal::plan::Cell::ready(Arc::new(root)),
    );
    let query = Query {
        rows: None,
        filter: Some(gt(col("a"), lit(2_i32)).bind(root.dtype()).unwrap()),
        emit: Path::project(root.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        ordered: true,
        wanted: Wanted::All,
    };
    let scan = Scan::open(Arc::new(root), query, Config::new(session)).unwrap();
    let batches = common::drive(|_| {}, &mut Rng(1), &scan, &[]).unwrap();
    assert!(batches.is_empty());
}

#[test]
fn independent_indexes_and_shared_dictionary() {
    let session = scandal::session::new_scan_session();
    let column =
        StringArray::from_iter_values((0..1024).map(|i| if i % 2 == 0 { "a" } else { "b" }));
    let batch = RecordBatch::try_from_iter([("text", Arc::new(column) as ArrayRef)]).unwrap();
    let props = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_write_batch_size(64)
        .set_data_page_row_count_limit(128)
        .build();
    let mut bytes = vec![];
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file = Bytes::from(bytes);
    let root = open(0, file.len() as u64, &session);
    let mut rng = Rng(2);
    let plan = common::resolve(&root, &file, &mut rng, &session).unwrap();
    let chunk = plan.get(0).unwrap().field(0).unwrap();
    let refine = chunk.refinement().unwrap();
    let recipe = refine.erase();
    let [Need::Value(offset)] = recipe.inputs() else {
        panic!("refinement needs only offsets")
    };
    let Evidence::Zones(get) = &chunk.evidence()[0] else {
        panic!()
    };
    let zones = get(&[]).unwrap().erase();
    let [Need::Value(shared), Need::Value(column)] = zones.inputs() else {
        panic!("indexes not independent")
    };
    assert!(Arc::ptr_eq(offset, shared));
    let [Need::Bytes(a)] = offset.inputs() else {
        panic!()
    };
    let [Need::Bytes(b)] = column.inputs() else {
        panic!()
    };
    assert_ne!(a, b);
    let pages = common::resolve(refine, &file, &mut rng, &session).unwrap();
    let mut shared = None;
    for i in [0, 1] {
        let page = pages.get(i).unwrap();
        let page = match page.shape() {
            Shape::Packed(cell) => common::resolve(cell, &file, &mut rng, &session).unwrap(),
            _ => page,
        };
        let Shape::Dict { codes, values } = page.shape() else {
            panic!("{page:?}")
        };
        assert!(codes.dtype().is_unsigned_int());
        assert_eq!(codes.rows(), 128);
        assert!(Arc::ptr_eq(
            shared.get_or_insert_with(|| values.clone()),
            values
        ));
        let actual =
            common::resolve(values.refinement().unwrap(), &file, &mut rng, &session).unwrap();
        assert_eq!(actual.rows(), 2);
    }
}

#[test]
fn coarse_mixed_headers_do_not_need_a_decompressed_dictionary() {
    let session = scandal::session::new_scan_session();
    let column = StringArray::from_iter_values((0..1024).map(|i| {
        if i < 256 {
            "same".to_owned()
        } else {
            format!("distinct value {i}")
        }
    }));
    let batch = RecordBatch::try_from_iter([("text", Arc::new(column) as ArrayRef)]).unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_page_size_limit(128)
        .set_write_batch_size(64)
        .set_data_page_row_count_limit(128)
        .build();
    let mut bytes = vec![];
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file = Bytes::from(bytes);
    let root = open(0, file.len() as u64, &session);
    let mut rng = Rng(2);
    let plan = common::resolve(&root, &file, &mut rng, &session).unwrap();
    let chunk = plan.get(0).unwrap().field(0).unwrap();
    let Shape::Packed(parts) = chunk.shape() else {
        panic!("{chunk:?}")
    };
    assert!(matches!(parts.erase().inputs(), [Need::Bytes(_)]));
    let pages = common::resolve(parts, &file, &mut rng, &session).unwrap();
    let Shape::Concat { row_ends, .. } = pages.shape() else {
        panic!()
    };
    assert_eq!(row_ends.len(), 2);
    assert!(matches!(pages.get(0).unwrap().shape(), Shape::Dict { .. }));
    assert!(matches!(
        pages.get(row_ends.len() - 1).unwrap().shape(),
        Shape::Leaf(..)
    ));
}

#[test]
fn resident_selection_skips_a_damaged_body_and_preserves_page_addresses() {
    let session = scandal::session::new_scan_session();
    let batch = RecordBatch::try_from_iter([(
        "x",
        Arc::new(Int32Array::from_iter_values(0..384)) as ArrayRef,
    )])
    .unwrap();
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::default()))
        .set_dictionary_enabled(false)
        .set_data_page_row_count_limit(128)
        .set_write_batch_size(128)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let mut bytes = writer.into_inner().unwrap();
    let mut rng = Rng(1);
    let plan = common::load(&mut rng, open, &Bytes::copy_from_slice(&bytes), &session).unwrap();
    let chunk = plan.get(0).unwrap().field(0).unwrap();
    let Shape::Packed(parts) = chunk.shape() else {
        panic!()
    };
    let input = parts.erase();
    let [Need::Bytes(span)] = input.inputs() else {
        panic!()
    };
    let first = span.offset as usize;
    let middle = first
        + FastPageDecompressor::page_head(&bytes[first..])
            .unwrap()
            .len;
    let last = middle
        + FastPageDecompressor::page_head(&bytes[middle..])
            .unwrap()
            .len;
    // Leave the header intact. Overwrite the Zstd magic in the second body.
    let magic = bytes[middle..last]
        .windows(4)
        .position(|w| w == [0x28, 0xb5, 0x2f, 0xfd])
        .unwrap();
    bytes[middle + magic] ^= 255;
    let file = Bytes::from(bytes);
    let coarse = common::resolve(parts, &file, &mut rng, &session).unwrap();
    let fine = common::resolve(coarse.refinement().unwrap(), &file, &mut rng, &session).unwrap();
    let decode = |plan: &ColumnPlan, mask: RowSet| {
        let Shape::Leaf(leaf) = plan.shape() else {
            panic!()
        };
        let Step::Ready(opened, _) = leaf.open(&Inputs(&[])).unwrap() else {
            panic!()
        };
        let pieces = [Piece {
            opened,
            rows: 0..plan.rows(),
            mask,
        }];
        let mut ctx = session.create_execution_ctx();
        leaf.codec()
            .decode_erased(&pieces, &mut ctx)?
            .execute_arrow(None, &mut ctx)
    };
    assert!(decode(&coarse, RowSet::from_range(0..384)).is_err());
    let rows = RowSet::from_indices(vec![0, 127, 256, 383]).unwrap();
    let got = decode(&coarse, rows).unwrap();
    assert_eq!(
        got.as_primitive::<Int32Type>().values().as_ref(),
        [0, 127, 256, 383]
    );
    let tail = decode(&fine.get(2).unwrap(), RowSet::from_range(0..128)).unwrap();
    assert_eq!(
        tail.as_primitive::<Int32Type>().values().as_ref(),
        (256..384).collect::<Vec<_>>()
    );
}

#[test]
fn audit_truncated_unicode_and_dictionary_fallback() {
    let session = scandal::session::new_scan_session();
    let text =
        StringArray::from_iter_values((0..256).map(|i| format!("é猫\u{10ffff}suffix{i:03}")));
    let floats = Float64Array::from_iter(
        (0..256).map(|i| [None, Some(-0.0), Some(0.0), Some(f64::NAN)][i % 4]),
    );
    let batch = RecordBatch::try_from_iter([
        ("text", Arc::new(text) as ArrayRef),
        ("numbers", Arc::new(floats)),
        ("missing", Arc::new(Int32Array::new_null(256))),
    ])
    .unwrap();
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(true)
        .set_dictionary_page_size_limit(128)
        .set_data_page_row_count_limit(16)
        .set_write_batch_size(8)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_statistics_truncate_length(Some(7))
        .set_column_index_truncate_length(Some(7))
        .build();
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(properties)).unwrap();
    writer.write(&batch).unwrap();
    let metadata = writer.close().unwrap();
    let chunk = metadata.row_group(0).column(0);
    let encodings = scandal_parquet::data_page_encodings(chunk).collect::<Vec<_>>();
    assert!(
        encodings.contains(&Encoding::RLE_DICTIONARY) && encodings.contains(&Encoding::PLAIN),
        "{encodings:?}"
    );
    assert!(!chunk.statistics().unwrap().max_is_exact());
    let rows = scandal::audit::file(open(0, out.len() as u64, &session), &out, &session).unwrap();
    assert!(same_rows(
        &common::arrow(rows, &session),
        &expected(&batch, None, &[0, 1, 2], &session)
    ));
}

#[path = "../../scandal-parquet/tests/common/exact.rs"]
mod exact;

#[test]
fn exact_constant_i32() {
    let session = scandal::session::new_scan_session();
    exact::constant(open, &session, |_seed, batch| {
        write(&mut Rng(_seed), batch).0
    });
}

#[test]
fn exact_random_files() {
    let session = scandal::session::new_scan_session();
    exact::random(open, &session, |_rng, batch| write(_rng, batch).0);
}

#[test]
#[ignore = "requires EXACT_FILE, EXACT_FIELD and EXACT_MID"]
fn exact_reads() {
    exact::measure(open, &scandal::session::new_scan_session())
}

#[test]
fn exact_numeric_flags_are_independent() {
    let session = scandal::session::new_scan_session();
    let batch =
        RecordBatch::try_from_iter([("x", Arc::new(Int32Array::from(vec![17, 41])) as ArrayRef)])
            .unwrap();
    let mut file = vec![];
    let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    // Compact Thrift fields 5 and 6 (PLAIN max, min), then true, true.
    let pattern = [0x18, 4, 17, 0, 0, 0, 0x11, 0x11];
    let start = file
        .windows(pattern.len())
        .rposition(|w| w == pattern)
        .unwrap();
    let (answers, stats) = exact::aggregate(
        open,
        &Bytes::copy_from_slice(&file),
        &session,
        "x",
        None,
        false,
    );
    assert_eq!(stats.pages_decoded, 0);
    for side in [6, 7] {
        let mut bounded = file.clone();
        bounded[start + side] = 0x12; // false
        // Move only the inexact side outwards.
        if side == 7 {
            bounded[start + 2] = 16;
        } else {
            assert_eq!(&bounded[start - 5..start], &[4, 41, 0, 0, 0]);
            bounded[start - 4] = 42;
        }
        // An older writer can also populate the deprecated column offset.
        // No binder may see a false flag promoted to exact on that path.
        let mut legacy = bounded.clone();
        let offset = legacy[..start]
            .windows(4)
            .rposition(|w| w == [0x26, 0, 0x1c, 0x15])
            .unwrap();
        legacy[offset + 1] = 8;
        let legacy = Bytes::from(legacy);
        let root = open_with(0, legacy.len() as u64, &session, move |file| {
            let column = file.metadata().row_group(0).column(0);
            assert_eq!(column.file_offset(), 4);
            let stats = column.statistics().unwrap();
            assert!(
                !(if side == 7 {
                    stats.min_is_exact()
                } else {
                    stats.max_is_exact()
                })
            );
            scandal::plan::Plan::concat(file.dtype().clone(), vec![])
        });
        common::resolve(&root, &legacy, &mut Rng(9), &session).unwrap();

        let bounded = Bytes::from(bounded);
        // A binder reading the parsed metadata must see the same precision as the scan.
        let root = open_with(0, bounded.len() as u64, &session, move |file| {
            let stats = file.metadata().row_group(0).column(0).statistics().unwrap();
            assert_eq!(
                (stats.min_is_exact(), stats.max_is_exact()),
                (side != 7, side != 6)
            );
            scandal::plan::Plan::concat(file.dtype().clone(), vec![])
        });
        common::resolve(&root, &bounded, &mut Rng(9), &session).unwrap();
        let plan = common::load(&mut Rng(9), open, &bounded, &session).unwrap();
        let (func, expected) = if side == 7 {
            (Max.bind(Default::default()), 41i32)
        } else {
            (Min.bind(Default::default()), 17i32)
        };
        let req = AggRequest::top_field(plan.dtype(), FieldOrdinal(0), func).unwrap();
        let (v, stats) = aggregate::reduce(
            plan,
            &session,
            std::slice::from_ref(&bounded),
            vec![req],
            None,
            None,
        );
        assert_eq!(v, [expected.into()]);
        assert_eq!(stats.pages_decoded, 0);
        let (actual, stats) = exact::aggregate(open, &bounded, &session, "x", None, false);
        assert_eq!(actual, answers);
        assert!(stats.pages_decoded > 0);
    }
}

#[path = "../../scandal/tests/support/aggregate.rs"]
mod aggregate;
#[path = "../../scandal/tests/support/extremes.rs"]
mod extremes;

#[test]
fn exact_extremes_and_repeated_file() {
    let session = scandal::session::new_scan_session();
    extremes::check(&session, |batch| {
        let props = WriterProperties::builder()
            .set_statistics_truncate_length(Some(9))
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let file = Bytes::from(writer.into_inner().unwrap());
        let plan = common::load(&mut Rng(9), open, &file, &session).unwrap();
        (plan, file.to_vec())
    });
}

#[test]
fn decimal_sum_across_dictionary_pages() {
    let session = scandal::session::new_scan_session();
    let amounts: Vec<i128> = (0..4097).map(|i| i128::from((i * 19) % 37 - 13)).collect();
    let values = Decimal128Array::from(amounts.clone())
        .with_precision_and_scale(15, 2)
        .unwrap();
    let keep = Int32Array::from_iter_values((0..4097).map(|i| i % 3));
    let batch = RecordBatch::try_from_iter([
        ("amount", Arc::new(values) as ArrayRef),
        ("keep", Arc::new(keep) as ArrayRef),
    ])
    .unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(true)
        .set_write_batch_size(32)
        .set_data_page_row_count_limit(128)
        .set_max_row_group_row_count(Some(1024))
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    for filtered in [false, true] {
        let plan = common::load(&mut Rng(7), open, &file, &session).unwrap();
        let req =
            AggRequest::top_field(plan.dtype(), FieldOrdinal(0), Sum.bind(Default::default()))
                .unwrap();
        let filter = filtered.then(|| gt(col("keep"), lit(0i32)));
        let (v, _) = aggregate::reduce(plan, &session, &[&file], vec![req], None, filter);
        let expected = amounts
            .iter()
            .enumerate()
            .filter(|(i, _)| !filtered || i % 3 != 0)
            .map(|(_, amount)| amount)
            .sum::<i128>();
        assert_eq!(
            v[0].as_decimal().decimal_value().unwrap().cast::<i128>(),
            Some(expected)
        );
    }
}

#[test]
fn exact_list_count_uses_parent_rows() {
    let session = scandal::session::new_scan_session();
    let values = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![None, None, None]),
        None,
        Some(vec![]),
        Some(vec![Some(9)]),
    ]);
    let batch = RecordBatch::try_from_iter([("xs", Arc::new(values) as ArrayRef)]).unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let plan = common::load(&mut Rng(7), open, &file, &session).unwrap();
    let request = AggRequest::top_field(
        plan.dtype(),
        FieldOrdinal(0),
        Count.bind(Default::default()),
    )
    .unwrap();
    let (v, stats) = aggregate::reduce(plan, &session, &[file], vec![request], None, None);
    assert_eq!(v, [3u64.into()]);
    assert!(stats.pages_decoded > 0);
}

#[test]
fn large_file_does_not_reserve_megabytes_for_a_small_footer() {
    let session = scandal::session::new_scan_session();
    let cell = open(0, 1 << 30, &session);
    let root = cell.erase();
    let mut needs = root.inputs();
    while let [Need::Value(shared)] = needs {
        needs = shared.inputs();
    }
    let [Need::Bytes(span)] = needs else {
        panic!("expected one suffix")
    };
    assert_eq!(span.offset + u64::from(span.len), 1 << 30);
    assert!(span.len <= TAIL as u32, "initial read {span:?}");
}

#[test]
fn membership_can_exclude_a_key_inside_the_range_without_pages() {
    let session = scandal::session::new_scan_session();
    // Keep the Bloom filter cheaper than opening the plain column so the
    // scan has a reason to consult it even on a cold start.
    let distinct = 600_000;
    let values = Int64Array::from_iter_values((0..distinct).map(|x| 2 * x));
    let batch = RecordBatch::try_from_iter([("key", Arc::new(values) as ArrayRef)]).unwrap();
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_offset_index_disabled(true)
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_fpp(0.0001)
        .build();
    let mut file = vec![];
    let mut writer = ArrowWriter::try_new(&mut file, batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let file = Bytes::from(file);
    for key in [102_i64, 101] {
        let filter = vortex_expr::eq(col("key"), lit(key));
        let (rows, stats) = scan(&mut Rng(0), open, &file, Some(&filter), &[0], &session).unwrap();
        assert_eq!(
            rows.iter().map(|batch| batch.len()).sum::<usize>(),
            usize::from(key == 102)
        );
        assert_eq!(stats.pages_decoded == 0, key == 101);
    }
}

#[test]
fn one_data_page_is_the_decoded_shape_of_the_chunk() {
    let session = scandal::session::new_scan_session();
    let column = Int32Array::from_iter_values(0..128);
    let batch = RecordBatch::try_from_iter([("id", Arc::new(column) as ArrayRef)]).unwrap();
    for dictionary in [false, true] {
        let props = WriterProperties::builder()
            .set_dictionary_enabled(dictionary)
            .build();
        let mut bytes = vec![];
        let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let file = Bytes::from(bytes);
        let root = open(0, file.len() as u64, &session);
        let mut rng = Rng(1);
        let plan = common::resolve(&root, &file, &mut rng, &session).unwrap();
        let chunk = plan.get(0).unwrap().field(0).unwrap();
        let data = match chunk.shape() {
            Shape::Dict { codes, .. } => codes,
            _ => &chunk,
        };
        let Shape::Packed(cell) = data.shape() else {
            panic!("{data:?}")
        };
        let page = common::resolve(cell, &file, &mut rng, &session).unwrap();
        assert_eq!(page.rows(), 128);
        assert_eq!(page.dtype(), data.dtype());
        assert!(matches!(page.shape(), Shape::Leaf(_)), "{page:?}");
    }
}

#[path = "../../scandal/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_source() {
    let session = scandal::session::new_scan_session();
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from_iter_values(
                (0..9000).map(|x| x * 7919 % 9001),
            )) as ArrayRef,
        ),
        (
            "s",
            Arc::new(StringArray::from_iter(
                (0..9000).map(|x| (x % 5 != 0).then(|| format!("text {}", x % 700))),
            )),
        ),
        (
            "d",
            Arc::new(Float64Array::from_iter_values(
                (0..9000).map(|x| f64::from(x) / 3.0),
            )),
        ),
    ])
    .unwrap();
    for dictionary in [false, true] {
        let props = WriterProperties::builder()
            .set_dictionary_enabled(dictionary)
            .set_max_row_group_row_count(Some(4000))
            .set_data_page_row_count_limit(500)
            .set_write_batch_size(100)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let file = Bytes::from(writer.into_inner().unwrap());
        let plan = common::load(&mut Rng(0), open, &file, &session).unwrap();
        shares::check(
            || Arc::clone(&plan),
            &shares::file(&file),
            &session,
            "k",
            &[0, 1, 2],
            shares::triples(),
        );
    }
}

#[test]
fn timestamp_bounds_can_be_witnessed_in_other_groups() {
    for statistics in [EnabledStatistics::Chunk, EnabledStatistics::Page] {
        timestamp_bounds(statistics);
    }
}

fn timestamp_bounds(statistics: EnabledStatistics) {
    let session = scandal::session::new_scan_session();
    let mut bytes = vec![];
    let batch = |lo, hi| {
        let values = TimestampMicrosecondArray::from(vec![lo, hi]);
        RecordBatch::try_from_iter([("ts", Arc::new(values) as ArrayRef)]).unwrap()
    };
    let properties = WriterProperties::builder()
        .set_statistics_enabled(statistics)
        .build();
    let mut writer =
        ArrowWriter::try_new(&mut bytes, batch(1, 1).schema(), Some(properties)).unwrap();
    for (lo, hi) in [(1, 1), (9, 9), (1, 9)] {
        writer.write(&batch(lo, hi)).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    // The mixed group supplies two directional bounds, neither certified.
    let pattern = [0x18, 8, 1, 0, 0, 0, 0, 0, 0, 0, 0x11, 0x11];
    let at = bytes
        .windows(pattern.len())
        .rposition(|w| w == pattern)
        .unwrap();
    bytes[at + 10..at + 12].fill(0x12);
    let run = |file: &[u8]| {
        exact::aggregate(
            open,
            &Bytes::copy_from_slice(file),
            &session,
            "ts",
            None,
            false,
        )
    };
    let (expected, stats) = run(&bytes);
    assert_eq!(stats.pages_decoded, 0);
    // A wider footer bound needs another witness. The page index can supply it.
    bytes[at + 2] = 0;
    let (actual, stats) = run(&bytes);
    assert_eq!(expected, actual);
    assert_eq!(
        stats.pages_decoded == 0,
        statistics == EnabledStatistics::Page,
        "{statistics:?}"
    );
}
