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
mod support;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::{
    ArrayRef, FixedSizeListArray, Int32Array, RecordBatch, StringArray, types::Float32Type,
};
use bytes::Bytes;
use lance_file::version::ConcreteFileVersion;
use scandal_next_lance::open;
use vortex_expr::{col, gt, lit};

use common::{Rng, expected};
use support::{Options, layouts, write};

fn file(rng: &mut Rng) -> (Bytes, RecordBatch) {
    let n = 500 + rng.below(2500);
    let ids = Int32Array::from_iter_values((0..n).map(|_| rng.below(1000) as i32));
    let letters = StringArray::from_iter_values((0..n).map(|_| format!("symbol {}", rng.below(4))));
    let long = StringArray::from_iter(
        (0..n).map(|_| (rng.below(5) != 0).then(|| format!("{:016x}", rng.next()).repeat(20))),
    );
    let constant = Int32Array::from(vec![rng.next() as i32; n]);
    let stored = StringArray::from_iter_values((0..n).map(|_| "stored constant".repeat(16)));
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        (0..n).map(|_| Some([Some(rng.below(100) as f32), Some(1.0)])),
        2,
    );
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(ids) as ArrayRef),
        ("letters", Arc::new(letters)),
        ("text", Arc::new(long)),
        ("constant", Arc::new(constant)),
        ("nulls", Arc::new(Int32Array::new_null(n))),
        ("vector", Arc::new(vectors)),
        ("stored", Arc::new(stored)),
    ])
    .unwrap();
    let settings = ["fullzip", "miniblock", "fullzip"].map(|kind| {
        [
            ("lance-encoding:structural-encoding".into(), kind.into()),
            ("lance-encoding:dict-divisor".into(), "2".into()),
        ]
        .into()
    });
    let options = Options {
        version: rng.pick(&[ConcreteFileVersion::V2_1, ConcreteFileVersion::V2_2]),
        rows: rng.pick(&[300, 1000, 3000]),
        page: rng.pick(&[65536, 8 << 20]),
        settings: settings.into(),
    };
    (write(&batch, &options), batch)
}

#[test]
fn random_pages() {
    let session = scandal_next::session::new_scan_session();
    let mut total = readers::Totals::default();
    let mut seen = BTreeMap::new();
    let first = std::env::var("SCANDAL_SEED").map_or(0u64, |s| s.parse().unwrap());
    let count = std::env::var("SCANDAL_CASE_COUNT").map_or(100, |s| s.parse().unwrap());
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let (file, batch) = file(&mut rng);
        layouts(&file, &mut seen);
        let filter = gt(col("id"), lit(rng.below(999) as i32));
        let mut projection = vec![1, 2, 3, 4, 5, 6];
        projection.rotate_left(rng.below(6));
        let want = expected(&batch, Some(&filter), &projection, &session);
        total.check(&mut rng, open, &file, &filter, &projection, &session, &want);
    }
    println!("{total:?} {seen:?}");
    for kind in [
        "constant 0",
        "constant 1",
        "constant inline",
        "chunks FixedSizeList",
        "dictionary",
        "zipped Flat",
        "index",
    ] {
        assert!(seen.keys().any(|k| k.contains(kind)), "missing {kind}");
    }
}
