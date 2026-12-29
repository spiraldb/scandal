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
//! The scan against the source batch, on Parquet files.

#[allow(dead_code)]
mod common;
#[path = "common/seam.rs"]
mod on_seam;

use std::sync::Arc;

use crate::on_seam::Counts;
use arrow_array::RecordBatch;
use arrow_array::cast::AsArray;
use arrow_array::types::Int64Type;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::Compression;
use parquet::file::metadata::KeyValue;
use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::properties::EnabledStatistics;
use parquet::file::properties::WriterProperties;
use scandal_next::kernel::RowSet;
use scandal_next_parquet::open;
use vortex_expr::{col, eq, lit, or};

use crate::common::{Rng, column, concat, expected, predicate, same_rows, types};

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
fn a_filter_and_a_projection_match_the_source_batch() {
    let env = |name: &str, or: u64| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(or)
    };
    let session = scandal_next::session::new_scan_session();
    let (mut total, mut queries, mut selected) = (Counts::default(), 0, 0);
    let types: Vec<_> = types()
        .into_iter()
        .filter(|dtype| !matches!(dtype, DataType::FixedSizeBinary(_)))
        .collect();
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
            let mut projection: Vec<_> = (0..batch.num_columns())
                .filter(|_| rng.below(3) > 0)
                .collect();
            if projection.is_empty() {
                projection.push(0);
            }
            let context = format!(
                "seed {seed}, filter {filter:?}, projection {projection:?}\n{:?}",
                batch.schema()
            );
            let want = expected(&batch, filter.as_ref(), &projection, &session);
            let (got, counts) = on_seam::scan(
                &mut rng,
                open,
                &file,
                filter.as_ref(),
                &projection,
                &session,
            )
            .unwrap_or_else(|e| panic!("{e}\n{context}"));
            let got = concat(got, &want, &session);
            assert!(same_rows(&got, &want), "{context}");
            total += counts;
            (queries, selected) = (
                queries + 1,
                selected + usize::from(!want.is_empty() && want.len() < rows),
            );
        }
    }
    println!("{queries} queries, {selected} selective: {total:?}");
}

/// Re-encode one batch so that the test needs no particular page layout on disk.
#[test]
#[ignore = "set SCANDAL_HITS to a ClickBench Parquet file"]
fn clustered_hits() {
    let source = std::fs::File::open(std::env::var("SCANDAL_HITS").unwrap()).unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(source).unwrap();
    let columns = ["WatchID", "URL"].map(|name| reader.schema().index_of(name).unwrap());
    let mask = ProjectionMask::roots(reader.parquet_schema(), columns);
    let batch = reader
        .with_projection(mask)
        .with_batch_size(32768)
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    let key = arrow_cast::cast(batch.column_by_name("WatchID").unwrap(), &DataType::Int64).unwrap();
    let url = arrow_cast::cast(batch.column_by_name("URL").unwrap(), &DataType::Utf8).unwrap();
    let filter = (0..4)
        .map(|i| {
            eq(
                col("WatchID"),
                lit(key.as_primitive::<Int64Type>().value(i)),
            )
        })
        .reduce(or)
        .unwrap();
    let batch = RecordBatch::try_from_iter([("WatchID", key), ("URL", url)]).unwrap();
    let session = scandal_next::session::new_scan_session();
    let want = expected(&batch, Some(&filter), &[1], &session);
    assert_eq!(want.len(), 4);
    // First let the suffix pay for the index, then force a separate request.
    for cold in [false, true] {
        let props = WriterProperties::builder()
            .set_data_page_row_count_limit(1024)
            .set_dictionary_enabled(false)
            .set_compression(Compression::SNAPPY)
            .set_statistics_enabled(EnabledStatistics::Page)
            .set_offset_index_disabled(false)
            .set_key_value_metadata(cold.then(|| {
                vec![KeyValue::new(
                    "pad".into(),
                    "x".repeat(scandal_next::plan::Span::TRAILER_BYTES as usize),
                )]
            }))
            .build();
        let mut writer = ArrowWriter::try_new(vec![], batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let file = Bytes::from(writer.into_inner().unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
        let ids = reader.metadata().row_group(0).column(0);
        println!(
            "WatchID {:?} column index {:?} offset index {:?}",
            ids.byte_range(),
            ids.column_index_range(),
            ids.offset_index_range()
        );
        let urls = reader.metadata().row_group(0).column(1);
        let offset = urls.offset_index_range().unwrap();
        assert_eq!(
            offset.end <= file.len() as u64 - scandal_next::plan::Span::TRAILER_BYTES,
            cold
        );
        let index = decode_offset_index(&file[offset.start as usize..offset.end as usize]).unwrap();
        let (start, len) = urls.byte_range();
        let first = &index.page_locations()[0];
        let page = first.offset as u64..first.offset as u64 + first.compressed_page_size as u64;
        // The initial suffix can already include the tail of the URL chunk.
        let suffix = file.len() as u64 - scandal_next::plan::Span::TRAILER_BYTES..file.len() as u64;
        let data = RowSet::from_range(start..start + len);
        let expected = RowSet::from_ranges(vec![page, suffix]).intersect(&data);
        let mut reads = vec![];
        let (got, counts) = on_seam::measured(
            &mut reads,
            None,
            &mut Rng(1),
            open,
            &file,
            Some(&filter),
            &[1],
            &session,
        )
        .unwrap();
        let fetched = RowSet::from_ranges(reads.clone());
        assert_eq!(
            fetched.len(),
            reads.iter().map(|r| r.end - r.start).sum::<u64>()
        );
        assert_eq!(fetched.intersect(&data), expected);
        assert!(
            RowSet::from_range(offset.clone())
                .difference(&fetched)
                .is_empty()
        );
        assert!(same_rows(&concat(got, &want, &session), &want));
        println!(
            "cold={cold} rows={} URL={} fetched={} pages={} first={} index={offset:?} {counts:?}",
            want.len(),
            urls.compressed_size(),
            expected.len(),
            index.page_locations().len(),
            first.compressed_page_size
        );
    }
}
