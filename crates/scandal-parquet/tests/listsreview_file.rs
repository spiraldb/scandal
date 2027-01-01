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
//! Real Parquet paths, with the same counters as tests/lists.rs.
#[allow(dead_code)]
mod common;
#[allow(dead_code)]
#[path = "common/list_queries.rs"]
mod list_queries;
use arrow_array::{
    Array, ArrayRef, Int32Array, ListArray, RecordBatch, StructArray, types::Int32Type,
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::KeyValue;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal::plan::Plan;
use scandal::plan::{Emit, UnnestNullHandling, UnnestSpec};
use scandal::scan::{Query, Wanted};
use scandal_parquet::open;
use std::sync::Arc;
use vortex_array::dtype::FieldPath;
use vortex_array::dtype::{Field as VField, Nullability::NonNullable};
use vortex_expr::{Lambda, col, eq, get_item, gt, lit, pack, var};
use vortex_functions::expr::{is_null, list_transform};
use vortex_session::VortexSession;

fn file(batch: RecordBatch, s: &VortexSession) -> (Arc<Plan>, Bytes) {
    write(batch, s, None)
}

fn write(
    batch: RecordBatch,
    s: &VortexSession,
    metadata: Option<Vec<KeyValue>>,
) -> (Arc<Plan>, Bytes) {
    let props = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_key_value_metadata(metadata)
        .set_data_page_row_count_limit(64)
        .set_write_batch_size(64)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let bytes = Bytes::from(writer.into_inner().unwrap());
    let p = common::resolve(
        &open(0, bytes.len() as u64, s),
        &bytes,
        &mut common::Rng(5),
        s,
    )
    .unwrap();
    (p, bytes)
}

#[test]
fn unnest_path() {
    let s = scandal::session::new_scan_session();
    let l = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(10), Some(11)]),
        Some(vec![]),
        Some(vec![Some(12)]),
    ]);
    let fields = vec![
        Arc::new(Field::new("l", l.data_type().clone(), true)),
        Arc::new(Field::new("other", DataType::Int32, false)),
    ];
    let st = StructArray::new(
        fields.into(),
        vec![Arc::new(l), Arc::new(Int32Array::from(vec![1, 2, 3]))],
        Some(NullBuffer::from(vec![false, true, true])),
    );
    let batch = RecordBatch::try_from_iter([("s", Arc::new(st) as ArrayRef)]).unwrap();
    let (p, bytes) = file(batch, &s);
    let path = FieldPath::from(vec![VField::Name("s".into()), VField::Name("l".into())]);
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, UnnestNullHandling::Drop).unwrap();
    let emit = Emit::unnest(UnnestSpec::new(
        path,
        pack([("x", get_item("l", col("s")))], NonNullable)
            .bind(&row)
            .unwrap(),
    ));
    let q = Query {
        rows: None,
        filter: None,
        emit,
        ordered: true,
        wanted: Wanted::All,
    };
    let (out, _) = list_queries::scan(&p, &bytes, &s, q, 100);
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].as_primitive().as_::<i32>(), Some(12));
}

#[test]
fn parent_filter() {
    filtered(None);
}

#[test]
#[ignore = "the scan does not offer external indexes for output-only columns"]
fn parent_filter_external_indexes() {
    filtered(Some(vec![KeyValue::new(
        "padding".to_owned(),
        "x".repeat(131072),
    )]));
}

fn filtered(metadata: Option<Vec<KeyValue>>) {
    let s = scandal::session::new_scan_session();
    let l = ListArray::from_iter_primitive::<Int32Type, _, _>(
        (0..4096).map(|i| Some((0..16).map(|j| Some(i * 16 + j)).collect::<Vec<_>>())),
    );
    let id = Int32Array::from_iter_values(0..4096);
    let batch =
        RecordBatch::try_from_iter([("id", Arc::new(id) as ArrayRef), ("l", Arc::new(l))]).unwrap();
    let (p, bytes) = write(batch, &s, metadata);
    let mut sparse = 0;
    for (cutoff, field, n) in [
        (-1, "l", 4096),
        (4095, "l", 0),
        (4094, "l", 1),
        (4094, "id", 1),
    ] {
        let emit = Emit::Project(
            pack([("x", col(field))], NonNullable)
                .bind(p.dtype())
                .unwrap(),
        );
        let filter = Some(gt(col("id"), lit(cutoff)).bind(p.dtype()).unwrap());
        let q = Query {
            rows: None,
            filter,
            emit,
            ordered: true,
            wanted: Wanted::All,
        };
        let (out, work) = list_queries::scan(&p, &bytes, &s, q, 0);
        eprintln!("id > {cutoff}, {field}, {} rows {work:?}", out.len());
        assert_eq!(out.len(), n);
        if n == 0 {
            assert_eq!(work[0], 0);
        }
        if field == "l" && n == 1 {
            sparse = work[1];
        }
        if field == "id" {
            assert!(sparse <= work[1] + 5000, "read more than one page");
        }
        if field == "l" && n == 1 {
            assert_eq!(
                out[0].as_list().elements().unwrap()[0]
                    .as_primitive()
                    .as_::<i32>(),
                Some(65520)
            );
        }
    }
    // Select the last parent of a page well outside the held tail.
    let mut baseline = [0; 3];
    for field in ["id", "l"] {
        let emit = Emit::Project(
            pack([("x", col(field))], NonNullable)
                .bind(p.dtype())
                .unwrap(),
        );
        let filter = Some(eq(col("id"), lit(2047)).bind(p.dtype()).unwrap());
        let q = Query {
            rows: None,
            filter,
            emit,
            ordered: true,
            wanted: Wanted::All,
        };
        let (out, work) = list_queries::scan(&p, &bytes, &s, q, 0);
        eprintln!("id = 2047, {field}, {} rows {work:?}", out.len());
        assert_eq!(out.len(), 1);
        if field == "id" {
            baseline = work;
        } else {
            assert_eq!(
                out[0].as_list().elements().unwrap()[15]
                    .as_primitive()
                    .as_::<i32>(),
                Some(32767)
            );
            assert_eq!(work[0], baseline[0] + 1);
            assert!((4096..5000).contains(&(work[1] - baseline[1])));
            assert_eq!(work[2], baseline[2] + 3);
        }
    }
}

#[test]
fn requested_leaf_also_supplies_repeated_levels() {
    let session = scandal::session::new_scan_session();
    let n = 32768;
    let fields = ["x", "y"].map(|name| Arc::new(Field::new(name, DataType::Int32, false)));
    let points = StructArray::new(
        fields.to_vec().into(),
        vec![
            Arc::new(Int32Array::from_iter_values(0..n)),
            Arc::new(Int32Array::from_iter_values(n..2 * n)),
        ],
        Some(NullBuffer::from_iter((0..n).map(|i| i % 7 != 0))),
    );
    for nested in [false, true] {
        let points = if nested {
            StructArray::from(vec![(
                Arc::new(Field::new("coordinates", points.data_type().clone(), true)),
                Arc::new(points.clone()) as ArrayRef,
            )])
        } else {
            points.clone()
        };
        let lists = ListArray::new(
            Arc::new(Field::new("item", points.data_type().clone(), true)),
            arrow_buffer::OffsetBuffer::from_lengths(std::iter::repeat_n(4, n as usize / 4)),
            Arc::new(points),
            None,
        );
        let batch = RecordBatch::try_from_iter([("points", Arc::new(lists) as ArrayRef)]).unwrap();
        // Without a page index both columns are independent packed level streams.
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .set_offset_index_disabled(true)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());
        let p = common::resolve(
            &open(0, bytes.len() as u64, &session),
            &bytes,
            &mut common::Rng(5),
            &session,
        )
        .unwrap();
        for (name, base) in [("x", 0), ("y", n)] {
            let point = if nested {
                get_item("coordinates", var("p"))
            } else {
                var("p")
            };
            let value = list_transform(
                col("points"),
                Lambda::new(["p"], get_item(name, point)).unwrap(),
            );
            let query = Query {
                rows: None,
                filter: None,
                emit: Emit::Project(pack([("v", value)], NonNullable).bind(p.dtype()).unwrap()),
                ordered: true,
                wanted: Wanted::All,
            };
            let (values, work) = list_queries::scan(&p, &bytes, &session, query, 0);
            assert_eq!(values.len(), n as usize / 4);
            for (i, list) in values.iter().enumerate() {
                for (j, item) in list.as_list().elements().unwrap().iter().enumerate() {
                    let k = (i * 4 + j) as i32;
                    assert_eq!(
                        item.as_primitive().as_::<i32>(),
                        (k % 7 != 0).then_some(base + k)
                    );
                }
            }
            assert!(
                work[1] * 2 < bytes.len() as u64 + 1,
                "{name} {work:?} of {}",
                bytes.len()
            );
        }
    }
}

#[test]
fn separate_point_fields_and_cheap_struct_flags() {
    let session = scandal::session::new_scan_session();
    let n = 4096;
    let x = Arc::new(Int32Array::from_iter_values(0..n * 4)) as ArrayRef;
    let y = Arc::new(Int32Array::from_iter_values(100..100 + n * 4)) as ArrayRef;
    let lines = ListArray::from_iter_primitive::<Int32Type, _, _>(
        (0..n * 4).map(|i| Some([Some(i), None, Some(i + 1)])),
    );
    let points = StructArray::from(vec![
        (Arc::new(Field::new("x", DataType::Int32, false)), x),
        (Arc::new(Field::new("y", DataType::Int32, false)), y),
        (
            Arc::new(Field::new("lines", lines.data_type().clone(), false)),
            Arc::new(lines) as ArrayRef,
        ),
    ]);
    let item = Arc::new(Field::new("item", points.data_type().clone(), false));
    let offsets = arrow_buffer::OffsetBuffer::from_lengths(std::iter::repeat_n(4, n as usize));
    let lists = Arc::new(ListArray::new(item, offsets, Arc::new(points), None)) as ArrayRef;
    let flags = NullBuffer::from((0..n).map(|i| i % 3 != 0).collect::<Vec<_>>());
    let parent = StructArray::new(
        vec![
            Arc::new(Field::new("big", lists.data_type().clone(), false)),
            Arc::new(Field::new("id", DataType::Int32, false)),
        ]
        .into(),
        vec![lists.clone(), Arc::new(Int32Array::from_iter_values(0..n))],
        Some(flags),
    );
    let pad = Arc::new(arrow_array::StringArray::from_iter_values(
        (0..n).map(|_| "a".repeat(24)),
    )) as ArrayRef;
    let batch =
        RecordBatch::try_from_iter([("points", lists), ("s", Arc::new(parent)), ("pad", pad)])
            .unwrap();
    let (p, bytes) = file(batch, &session);
    let project = |expr| {
        let emit = Emit::Project(pack([("v", expr)], NonNullable).bind(p.dtype()).unwrap());
        let query = Query {
            rows: None,
            filter: None,
            emit,
            ordered: true,
            wanted: Wanted::All,
        };
        list_queries::scan(&p, &bytes, &session, query, 0)
    };
    let (all, both) = project(col("points"));
    let get_x = Lambda::new(["p"], get_item("x", var("p"))).unwrap();
    let (xs, one) = project(list_transform(col("points"), get_x));
    let (ids, cheap) = project(get_item("id", col("s")));
    eprintln!("points {both:?}, x {one:?}, s.id {cheap:?}");
    assert_eq!(all.len(), n as usize);
    assert!(one[1] < both[1] && one[2] < both[2]);
    assert!(cheap[1] < one[1]);
    for i in 0..n {
        assert_eq!(
            ids[i as usize].as_primitive().as_::<i32>(),
            (i % 3 != 0).then_some(i)
        );
        let values = xs[i as usize].as_list().elements().unwrap();
        assert_eq!(values[3].as_primitive().as_::<i32>(), Some(4 * i + 3));
    }
}

#[test]
fn parent_with_only_a_list() {
    let session = scandal::session::new_scan_session();
    let list = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(1)]),
        None,
        Some(vec![]),
        Some(vec![None, Some(4)]),
    ]);
    let field = Arc::new(Field::new("l", list.data_type().clone(), true));
    let parent = StructArray::new(
        vec![field].into(),
        vec![Arc::new(list)],
        Some(NullBuffer::from(vec![false, true, true, true])),
    );
    let batch = RecordBatch::try_from_iter([("s", Arc::new(parent) as ArrayRef)]).unwrap();
    let (p, bytes) = file(batch, &session);
    let project = |expr| {
        let emit = Emit::Project(pack([("v", expr)], NonNullable).bind(p.dtype()).unwrap());
        let query = Query {
            rows: None,
            filter: None,
            emit,
            ordered: true,
            wanted: Wanted::All,
        };
        list_queries::scan(&p, &bytes, &session, query, 0)
    };
    let (flags, probe) = project(is_null(col("s")));
    let (values, whole) = project(get_item("l", col("s")));
    eprintln!("struct flags {probe:?}, list {whole:?}");
    assert!(probe[2] < whole[2]);
    assert_eq!(
        flags
            .iter()
            .map(|v| v.as_bool().value().unwrap())
            .collect::<Vec<_>>(),
        [true, false, false, false]
    );
    assert!(values[0].is_null() && values[1].is_null());
    assert!(values[2].as_list().elements().unwrap().is_empty());
    let last = values[3].as_list().elements().unwrap();
    assert!(last[0].is_null());
    assert_eq!(last[1].as_primitive().as_::<i32>(), Some(4));
}
