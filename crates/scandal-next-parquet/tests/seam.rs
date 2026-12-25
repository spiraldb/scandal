//! The naive frontier on the serial runner of the seam against the present engine, on Parquet files.

#[allow(dead_code)]
mod common;
#[path = "common/seam.rs"]
mod on_seam;

use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use scandal_next::seam::core::serial::Counts;
use scandal_next_parquet::open;

use crate::common::{Rng, column, concat, expected, predicate, same_rows, scan, types};

fn write(rng: &mut Rng, batch: &RecordBatch) -> Bytes {
    let properties = WriterProperties::builder()
        .set_max_row_group_row_count(Some(rng.pick(&[97, 1000, 5000])))
        .set_data_page_row_count_limit(rng.pick(&[13, 200, 1500]))
        .set_write_batch_size(rng.pick(&[7, 64]))
        .set_dictionary_enabled(rng.below(4) > 0)
        .set_compression(rng.pick(&[Compression::UNCOMPRESSED, Compression::SNAPPY]))
        .set_offset_index_disabled(rng.below(3) == 0)
        .build();
    let mut out = vec![];
    let mut writer = ArrowWriter::try_new(&mut out, batch.schema(), Some(properties)).unwrap();
    writer.write(batch).unwrap();
    writer.close().unwrap();
    out.into()
}

#[test]
fn a_filter_and_a_projection_return_the_rows_of_the_present_engine() {
    let env = |name: &str, or: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or);
    let session = scandal::session::new_scan_session();
    let (mut total, mut queries, mut selected) = (Counts::default(), 0, 0);
    let types: Vec<_> = types().into_iter().filter(|dtype| !matches!(dtype, DataType::FixedSizeBinary(_))).collect();
    for seed in env("SCANDAL_SEED", 0)..env("SCANDAL_SEED", 0) + env("SCANDAL_CASE_COUNT", 40) {
        let mut rng = Rng(seed);
        let rows = rng.pick(&[1, 300, 3000, 6000]);
        let (mut fields, mut columns) = (vec![], vec![]);
        for i in 0..1 + rng.below(4) {
            let (dtype, nullable) = (rng.pick(&types), rng.below(3) > 0);
            columns.push(column(&mut rng, &dtype, rows, nullable));
            fields.push(Field::new(format!("c{i}"), dtype, nullable));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let file = write(&mut rng, &batch);
        for _ in 0..4 {
            let filter = (rng.below(8) > 0).then(|| predicate(&mut rng, &batch, &session, 2));
            let mut projection: Vec<_> = (0..batch.num_columns()).filter(|_| rng.below(3) > 0).collect();
            if projection.is_empty() { projection.push(0); }
            let context = format!("seed {seed}, filter {filter:?}, projection {projection:?}\n{:?}", batch.schema());
            let want = expected(&batch, filter.as_ref(), &projection, &session);
            let (present, _) = scan(&mut rng, open, &file, filter.as_ref(), &projection, &session).unwrap_or_else(|e| panic!("{e}\n{context}"));
            let (got, counts) = on_seam::scan(&mut rng, open, &file, filter.as_ref(), &projection, &session).unwrap_or_else(|e| panic!("{e}\n{context}"));
            let (present, got) = (concat(present, &want, &session), concat(got, &want, &session));
            assert_eq!(got.len(), present.len(), "{context}");
            assert!(same_rows(&got, &present) && same_rows(&got, &want), "{context}");
            (total.reads, total.bytes, total.recipes, total.hits) = (total.reads + counts.reads, total.bytes + counts.bytes, total.recipes + counts.recipes, total.hits + counts.hits);
            (total.regions, total.laid, total.asked) = (total.regions + counts.regions, total.laid + counts.laid, total.asked + counts.asked);
            (queries, selected) = (queries + 1, selected + usize::from(want.len() > 0 && want.len() < rows));
        }
    }
    println!("{queries} queries, {selected} selective: {total:?}");
}
