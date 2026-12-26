#[allow(dead_code)]
#[path = "../../scandal-next-parquet/tests/common/mod.rs"]
mod common;
#[path = "../../scandal-next-parquet/tests/common/readers.rs"]
mod readers;
#[allow(dead_code)]
#[path = "../../scandal-next-parquet/tests/common/seam.rs"]
mod on_seam;

use std::sync::Arc;

use arrow_array::{ArrayRef, DictionaryArray, Int8Array, Int32Array, RecordBatch, StringArray, types::Int8Type};
use arrow_ipc::CompressionType;
use arrow_ipc::writer::{FileWriter, IpcWriteOptions};
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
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
        let keys: Int8Array = (0..n).map(|_| (rng.below(10) > 0).then(|| rng.below(3) as i8)).collect();
        let values = StringArray::from_iter_values((0..3).map(|j| format!("entry {i} {j}")));
        let dict = DictionaryArray::<Int8Type>::new(keys, Arc::new(values));
        columns.push((format!("d{i}"), Arc::new(dict)));
    }
    // A number that may be null: its values and its validity are plans of their own.
    let numbers: Int32Array = (0..n).map(|_| (rng.below(4) > 0).then(|| rng.below(1000) as i32)).collect();
    columns.push(("n".to_string(), Arc::new(numbers)));
    let batch = RecordBatch::try_from_iter(columns).unwrap();
    let compression = rng.pick(&[None, Some(CompressionType::LZ4_FRAME), Some(CompressionType::ZSTD)]);
    let options = IpcWriteOptions::default().try_with_compression(compression).unwrap();
    let mut writer = FileWriter::try_new_with_options(Vec::new(), &batch.schema(), options).unwrap();
    let step = 40 + rng.below(60);
    for at in (0..n).step_by(step) { writer.write(&batch.slice(at, step.min(n - at))).unwrap() }
    (writer.into_inner().unwrap().into(), batch)
}

#[test]
fn declarations_across_processes() {
    readers::tree(open, &scandal::session::new_scan_session(), || write(&mut Rng(5)).0);
}

#[test]
fn random_ipc() {
    let session = scandal::session::new_scan_session();
    let mut total = readers::Totals::default();
    for seed in 0..100 {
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

/// Reads and bytes of one column of a real table with validity apart and joined. The table is
/// read from Parquet and written as an uncompressed IPC file of batches of 65,536 rows.
/// `TAXI_PARQUET=<file> cargo test --test seam -- --ignored --nocapture`.
#[test]
#[ignore = "measures a file that is not in the repository"]
fn validity_apart_and_joined_on_a_real_table() {
    // `ROUNDS` is how often the two ways take turns for the time each runs: many, in a release build.
    let rounds = std::env::var("ROUNDS").map_or(1, |rounds| rounds.parse().unwrap());
    let Ok(path) = std::env::var("TAXI_PARQUET") else { return };
    let builder = ParquetRecordBatchReaderBuilder::try_new(std::fs::File::open(path).unwrap()).unwrap();
    let schema = builder.schema().clone();
    // passenger_count has nulls, fare_amount has none.
    let names = ["passenger_count", "fare_amount"];
    let mask = ProjectionMask::roots(builder.parquet_schema(), names.map(|name| schema.index_of(name).unwrap()));
    let reader = builder.with_projection(mask).with_batch_size(65536).build().unwrap();
    let mut writer = None;
    for batch in reader {
        let batch = batch.unwrap();
        let writer = writer.get_or_insert_with(|| FileWriter::try_new(Vec::new(), &batch.schema()).unwrap());
        writer.write(&batch).unwrap();
    }
    let (file, session) = (Bytes::from(writer.unwrap().into_inner().unwrap()), scandal::session::new_scan_session());
    for (field, name) in names.into_iter().enumerate() {
        let queries = [("projection", None, vec![field]), ("is null", Some(not(is_not_null(col(name)))), vec![]), ("count", Some(is_not_null(col(name))), vec![])];
        for (query, filter, projection) in queries {
            let [apart, joined] = on_seam::paired(open, &file, filter.as_ref(), &projection, &session, rounds).unwrap();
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
