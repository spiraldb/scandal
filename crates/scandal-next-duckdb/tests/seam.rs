//! Checkpointed tables without deletes. The same expressions generate the written values here
//! and in DuckDB, including overflow strings larger than a block.
#[allow(dead_code)]
#[path = "../../scandal-next-parquet/tests/common/mod.rs"]
mod common;
#[path = "../../scandal-next-parquet/tests/common/readers.rs"]
mod readers;
#[allow(dead_code)]
#[path = "../../scandal-next-parquet/tests/common/seam.rs"]
mod on_seam;

use std::process::Command;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use bytes::Bytes;
use scandal_next::plan::{Cell, Plan};
use vortex_expr::{col, gt, is_not_null, lit, not};
use vortex_session::VortexSession;

use common::{Rng, expected};

fn open(id: u32, _: u64, session: &VortexSession) -> Cell<Arc<Plan>> {
    scandal_next_duckdb::open(id, "t", session)
}

fn write(rng: &mut Rng, long: bool) -> (Bytes, RecordBatch) {
    let n = 2500 + rng.below(5000);
    let k = 3 + rng.below(19);
    let width = if long { 20000 + rng.below(20000) } else { 4 };
    let compression = if long { "uncompressed" } else { rng.pick(&["auto", "dictionary", "bitpacking", "rle"]) };
    let sql = format!(
        "SET threads=1; SET force_compression='{compression}';
         ATTACH 'sample.duckdb' AS f (BLOCK_SIZE 16384, ROW_GROUP_SIZE 2048);
         CREATE TABLE f.t AS SELECT i AS id, i % {k} AS tag,
            CASE WHEN i % 11 = 1 THEN NULL WHEN i % 2048 = 0 THEN repeat('z', {width})
                 ELSE 's' || (i % {k}) END AS label,
            CASE WHEN i % 7 = 3 OR i < 2048 THEN NULL ELSE i * {k} END AS amount FROM range({n}) t(i);
         CHECKPOINT f; DETACH f;"
    );
    let dir = tempfile::tempdir().unwrap();
    let bin = std::env::var("DUCKDB_BIN").unwrap_or_else(|_| "duckdb".into());
    let result = Command::new(bin).args(["-bail", "-c", &sql]).current_dir(dir.path()).output().unwrap();
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    let file = std::fs::read(dir.path().join("sample.duckdb")).unwrap();
    let ids = Int64Array::from_iter_values(0..n as i64);
    let tags = Int64Array::from_iter_values((0..n).map(|i| (i % k) as i64));
    let labels = StringArray::from_iter((0..n).map(|i| {
        (i % 11 != 1).then(|| if i % 2048 == 0 { "z".repeat(width) } else { format!("s{}", i % k) })
    }));
    // A number that may be null: its values and its validity are plans of their own.
    let amounts = Int64Array::from_iter((0..n).map(|i| (i % 7 != 3 && i >= 2048).then_some((i * k) as i64)));
    let batch = RecordBatch::try_from_iter([
        ("id", Arc::new(ids) as ArrayRef), ("tag", Arc::new(tags)), ("label", Arc::new(labels)), ("amount", Arc::new(amounts)),
    ]).unwrap();
    (file.into(), batch)
}

#[test]
fn declarations_across_processes() {
    readers::tree(open, &scandal::session::new_scan_session(), || write(&mut Rng(0), true).0);
}

#[test]
fn random_tables() {
    let session = scandal::session::new_scan_session();
    let mut total = readers::Totals::default();
    for seed in 0..100 {
        let mut rng = Rng(seed);
        let (file, batch) = write(&mut rng, seed % 4 == 0);
        let filter = match rng.below(4) {
            0 => not(is_not_null(col("amount"))),
            1 => is_not_null(col("amount")),
            _ => gt(col("id"), lit(rng.below(batch.num_rows()) as i64)),
        };
        let projection = [2, rng.pick(&[0, 1, 3, 3])];
        let want = expected(&batch, Some(&filter), &projection, &session);
        total.check(&mut rng, open, &file, &filter, &projection, &session, &want);
    }
    println!("{total:?}");
}

/// Reads and bytes of one column of a real table with validity apart and joined.
/// `TAXI_DUCKDB=<file with a table taxi> cargo test --test seam -- --ignored --nocapture`.
#[test]
#[ignore = "measures a file that is not in the repository"]
fn validity_apart_and_joined_on_a_real_table() {
    // `ROUNDS` is how often the two ways take turns for the time each runs: many, in a release build.
    let rounds = std::env::var("ROUNDS").map_or(1, |rounds| rounds.parse().unwrap());
    let Ok(path) = std::env::var("TAXI_DUCKDB") else { return };
    let (file, session) = (Bytes::from(std::fs::read(path).unwrap()), scandal::session::new_scan_session());
    let taxi: common::Open = |id, _, session| scandal_next_duckdb::open(id, "taxi", session);
    // passenger_count has nulls, fare_amount has none.
    for (name, field) in [("passenger_count", 3), ("fare_amount", 10)] {
        let queries = [("projection", None, vec![field]), ("is null", Some(not(is_not_null(col(name)))), vec![]), ("count", Some(is_not_null(col(name))), vec![])];
        for (query, filter, projection) in queries {
            let [apart, joined] = on_seam::paired(taxi, &file, filter.as_ref(), &projection, &session, rounds).unwrap();
            let rows = |batches: &[vortex_array::ArrayRef]| batches.iter().map(|batch| batch.len()).sum::<usize>();
            let count = rows(&joined.0);
            assert_eq!(rows(&apart.0), count);
            if !projection.is_empty() {
                let want = common::arrow(apart.0[0].clone(), &session);
                assert!(common::same_rows(&common::concat(apart.0, &want, &session), &common::concat(joined.0, &want, &session)));
            }
            println!("{name} {query}: rows {count} apart {:?} joined {:?} ran {:.3}", apart.1, joined.1, apart.2 as f64 / joined.2 as f64);
        }
    }
}
