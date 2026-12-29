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
#[path = "../../scandal-next-parquet/tests/common/readers.rs"]
mod readers;

use std::sync::Arc;

use arrow_array::{
    ArrayRef, DictionaryArray, Int8Array, Int32Array, RecordBatch, StringArray, types::Int8Type,
};
use arrow_ipc::CompressionType;
use arrow_ipc::writer::{FileWriter, IpcWriteOptions};
use bytes::Bytes;
use scandal_next::plan::{Cell, Plan};
use vortex_expr::{col, gt, is_not_null, lit, not};
use vortex_session::VortexSession;

use common::{Rng, expected};

fn open(id: u32, size: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    scandal_next_arrow::open(id, size, session.clone()).unwrap()
}

fn write(rng: &mut Rng) -> (Bytes, RecordBatch) {
    let n = 100 + rng.below(500);
    let ids: Int32Array = (0..n).map(|_| Some(rng.below(100) as i32)).collect();
    let mut columns = vec![("id".to_string(), Arc::new(ids) as ArrayRef)];
    for i in 0..6 {
        let keys: Int8Array = (0..n)
            .map(|_| (rng.below(10) > 0).then(|| rng.below(3) as i8))
            .collect();
        let values = StringArray::from_iter_values((0..3).map(|j| format!("entry {i} {j}")));
        let dict = DictionaryArray::<Int8Type>::new(keys, Arc::new(values));
        columns.push((format!("d{i}"), Arc::new(dict)));
    }
    // A number that may be null: its values and its validity are plans of their own.
    let numbers: Int32Array = (0..n)
        .map(|_| (rng.below(4) > 0).then(|| rng.below(1000) as i32))
        .collect();
    columns.push(("n".to_string(), Arc::new(numbers)));
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let compression = rng.pick(&[
        None,
        Some(CompressionType::LZ4_FRAME),
        Some(CompressionType::ZSTD),
    ]);
    let options = IpcWriteOptions::default()
        .try_with_compression(compression)
        .unwrap();
    let mut writer =
        FileWriter::try_new_with_options(Vec::new(), &batch.schema(), options).unwrap();
    let step = 40 + rng.below(60);
    for at in (0..n).step_by(step) {
        writer.write(&batch.slice(at, step.min(n - at))).unwrap()
    }
    (writer.into_inner().unwrap().into(), batch)
}

#[test]
fn random_ipc() {
    let session = scandal_next::session::new_scan_session();
    let mut total = readers::Totals::default();
    let first = std::env::var("SCANDAL_SEED").map_or(0u64, |s| s.parse().unwrap());
    let count = std::env::var("SCANDAL_CASE_COUNT").map_or(100, |s| s.parse().unwrap());
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let (file, batch) = write(&mut rng);
        let filter = match rng.below(4) {
            0 => not(is_not_null(col("n"))),
            1 => is_not_null(col("n")),
            _ => gt(col("id"), lit(rng.below(100) as i32)),
        };
        let projection = [1 + rng.below(3), 4 + rng.below(3), rng.pick(&[0, 7])];
        let want = expected(&batch, Some(&filter), &projection, &session);
        total.check(&mut rng, open, &file, &filter, &projection, &session, &want);
    }
    println!("{total:?}");
}
