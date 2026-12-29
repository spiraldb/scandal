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
#[path = "../../scandal-next-parquet/tests/common/mod.rs"]
mod common;
#[path = "../../scandal-next-parquet/tests/common/nested.rs"]
mod nested;

use std::sync::Arc;

use arrow_array::{
    ArrayRef, FixedSizeBinaryArray, FixedSizeListArray, Int32Array, LargeListArray,
    LargeListViewArray, ListViewArray, RecordBatch, StructArray, types::Int32Type,
};
use arrow_ipc::CompressionType;
use arrow_ipc::writer::{FileWriter, IpcWriteOptions};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use scandal_next::plan::{Cell, ColumnPlan, Plan};
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability::NonNullable};
use vortex_session::VortexSession;

use common::Rng;

fn open(id: u32, size: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    scandal_next_arrow::open(id, size, session.clone()).unwrap()
}

fn write(batch: &RecordBatch, compression: Option<CompressionType>) -> Bytes {
    let options = IpcWriteOptions::default()
        .try_with_compression(compression)
        .unwrap();
    let mut writer =
        FileWriter::try_new_with_options(Vec::new(), &batch.schema(), options).unwrap();
    writer.write(batch).unwrap();
    writer.into_inner().unwrap().into()
}

#[test]
fn random_nested() {
    let session = scandal_next::session::new_scan_session();
    let count = std::env::var("NESTED_FILES")
        .ok()
        .and_then(|n| n.parse().ok())
        .unwrap_or(32);
    let first = std::env::var("SCANDAL_SEED").map_or(0u64, |s| s.parse().unwrap());
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let n = if seed == 0 { 8192 } else { 1 + rng.below(60) };
        let batch = nested::data(&mut rng, n);
        let file = write(
            &batch,
            rng.pick(&[
                None,
                Some(CompressionType::ZSTD),
                Some(CompressionType::LZ4_FRAME),
            ]),
        );
        nested::projections(open, &file, &batch, &session, seed, &mut rng, seed == 0);
    }
}

#[test]
fn large_fixed_and_overlapping_views() {
    let session = scandal_next::session::new_scan_session();
    let item = Arc::new(Field::new("item", DataType::Int32, true));
    let values = Arc::new(Int32Array::from(vec![Some(1), None, Some(3), Some(4)]));
    let view = ListViewArray::new(
        item.clone(),
        vec![2, 0, 1].into(),
        vec![2, 3, 0].into(),
        values.clone(),
        None,
    );
    let wide = LargeListViewArray::new(
        item,
        vec![2, 0, 1].into(),
        vec![2, 3, 0].into(),
        values,
        Some(vec![true, true, false].into()),
    );
    let large = LargeListArray::from_iter_primitive::<Int32Type, _, _>([
        None,
        Some(vec![]),
        Some(vec![Some(2), None]),
    ]);
    let fixed = FixedSizeListArray::from_iter_primitive::<Int32Type, _, _>(
        [
            None,
            Some(vec![Some(1), None]),
            Some(vec![Some(2), Some(3)]),
        ],
        2,
    );
    let batch = RecordBatch::try_from_iter([
        ("view", Arc::new(view) as ArrayRef),
        ("wide", Arc::new(wide)),
        ("large", Arc::new(large)),
        ("fixed", Arc::new(fixed)),
    ])
    .unwrap();
    nested::check(
        open,
        &write(&batch, None),
        &batch,
        &session,
        0,
        &[0, 1, 2, 3],
        0,
    );
}

#[test]
fn unsupported_before_id() {
    let session = scandal_next::session::new_scan_session();
    let binary = FixedSizeBinaryArray::try_from_iter([b"ab", b"cd"].into_iter()).unwrap();
    let id = Arc::new(Int32Array::from(vec![10, 11])) as ArrayRef;
    let unsupported = Arc::new(binary) as ArrayRef;
    let pair = StructArray::from(vec![
        (
            Arc::new(Field::new("binary", DataType::FixedSizeBinary(2), false)),
            unsupported.clone(),
        ),
        (
            Arc::new(Field::new("id", DataType::Int32, false)),
            id.clone(),
        ),
    ]);
    let batch =
        RecordBatch::try_from_iter([("binary", unsupported), ("s", Arc::new(pair)), ("id", id)])
            .unwrap();
    let file = write(&batch, None);
    let plan = common::resolve(
        &open(0, file.len() as u64, &session),
        &file,
        &mut Rng(0),
        &session,
    )
    .unwrap();
    assert!(plan.get(0).unwrap().field(0).is_err());
    let pair = plan.get(0).unwrap().field(1).unwrap();
    assert!(pair.field(0).is_err());
    assert_eq!(pair.field(1).unwrap().rows(), 2);
    let flat = RecordBatch::try_from_iter([("id", batch.column(2).clone())]).unwrap();
    let (rows, _) = common::scan(&mut Rng(0), open, &file, None, &[2], &session).unwrap();
    let want = common::expected(&flat, None, &[0], &session);
    assert_eq!(
        common::concat(rows, &want, &session).as_ref(),
        want.as_ref()
    );
}

#[test]
#[ignore = "ColumnPlan::list rejects a fixed-size dtype"]
fn fixed_list_with_implicit_offsets() {
    let offsets = ColumnPlan::resident(PrimitiveArray::from_iter([0u32, 2, 4]).into_array());
    let values = ColumnPlan::resident(PrimitiveArray::from_iter([1i32, 2, 3, 4]).into_array());
    let dtype = DType::FixedSizeList(Arc::new(values.dtype().clone()), 2, NonNullable);
    ColumnPlan::list(dtype, offsets, values, None).unwrap();
}
