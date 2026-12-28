use std::sync::Arc;

use arrow_array::builder::{Int32Builder, ListBuilder, StructBuilder};
use arrow_array::{ArrayRef, Int32Array, RecordBatch};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::file::metadata::ParquetMetaDataReader;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use parquet::schema::types::ColumnPath;
use scandal_parquet::pages::decompress::FastPageDecompressor;
use vortex_expr::{col, eq, lit};

use super::project;
use crate::common::{Rng, concat, expected};
use scandal::plan::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::scan::{Config, Query, Scan, Wanted};
use scandal_next_parquet::open_projected;

#[test]
fn point_pages() {
    let session = scandal::session::new_scan_session();
    let rows = 40_000;
    let point = 23_417;
    let fields = ["x", "y"].map(|name| Field::new(name, DataType::Int32, false));
    let mut lists = ListBuilder::new(StructBuilder::from_fields(fields.to_vec(), rows));
    for i in 0..rows {
        for j in 0..4 {
            let pair = lists.values();
            for k in 0..2 {
                pair.field_builder::<Int32Builder>(k)
                    .unwrap()
                    .append_value((i * 10 + j + k) as i32);
            }
            pair.append(true);
        }
        lists.append(true);
    }
    let ids = Arc::new(Int32Array::from_iter_values(0..rows as i32)) as ArrayRef;
    // Leave all measured pages outside the footer read.
    let batch = RecordBatch::try_from_iter([
        ("id", ids.clone()),
        ("pairs", Arc::new(lists.finish())),
        ("pad", ids),
    ])
    .unwrap();
    let predicate = eq(col("id"), lit(point as i32));
    for (indexed, dictionary) in [(true, false), (false, false), (true, true)] {
        let props = WriterProperties::builder()
            .set_dictionary_enabled(dictionary)
            .set_dictionary_page_size_limit(1 << 20)
            .set_write_batch_size(100)
            .set_data_page_row_count_limit(1000)
            .set_column_data_page_row_count_limit(
                ColumnPath::from(vec![
                    "pairs".into(),
                    "list".into(),
                    "item".into(),
                    "y".into(),
                ]),
                2000,
            )
            .set_statistics_enabled(if indexed {
                EnabledStatistics::Page
            } else {
                EnabledStatistics::Chunk
            })
            .set_offset_index_disabled(!indexed)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let file = Bytes::from(writer.into_inner().unwrap());
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&file)
            .unwrap();
        for leaves in [vec![0, 1, 2], vec![0, 2]] {
            let (out, stats, spans) = project(
                &file,
                leaves.clone(),
                vec![1],
                &predicate,
                &session,
                &mut Rng(7),
            )
            .unwrap();
            let reader = parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(
                file.clone(),
            )
            .unwrap();
            let mask = parquet::arrow::ProjectionMask::leaves(
                reader.parquet_schema(),
                leaves.iter().copied(),
            );
            let reference = reader
                .with_projection(mask)
                .with_batch_size(rows)
                .build()
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            let want = expected(&reference.slice(point, 1), None, &[1], &session);
            assert_eq!(concat(out, &want, &session).as_ref(), want.as_ref());
            // One read can bridge from the selected pages of x to the dictionary
            // of y. Check every byte of that gap against a run with no latency.
            let spans = if stats.bytes_bridged == 0 {
                spans
            } else {
                let mut rng = Rng(7);
                let cell = open_projected(0, file.len() as u64, &session, leaves.clone());
                let plan = crate::common::resolve(&cell, &file, &mut rng, &session).unwrap();
                let query = Query {
                    rows: None,
                    filter: Some(predicate.clone().bind(plan.dtype()).unwrap()),
                    emit: Path::project(plan.dtype(), vec![FieldOrdinal(1).into()]).unwrap(),
                    ordered: true,
                    wanted: Wanted::All,
                };
                let mut config = Config {
                    objects: (0..1u8)
                        .map(|i| scandal_next::plan::Object {
                            name: vec![i],
                            revision: vec![],
                        })
                        .collect(),
                    ..Config::new(session.clone())
                };
                config.link.latency_ns = 0;
                let scan = Scan::open(plan, query, config).unwrap();
                let mut exact = vec![];
                crate::common::drive(
                    |s| exact.push(s),
                    &mut rng,
                    &scan,
                    std::slice::from_ref(&file),
                )
                .unwrap();
                assert_eq!(scan.stats().bytes_bridged, 0);
                assert_eq!(
                    scan.stats().bytes_read + stats.bytes_bridged,
                    stats.bytes_read
                );
                for s in &exact {
                    assert!(spans.iter().any(|r| r.offset <= s.offset
                        && s.offset + u64::from(s.len) <= r.offset + u64::from(r.len)));
                }
                exact
            };
            let mut pages = vec![];
            for i in [1, 2] {
                let column = meta.row_group(0).column(i);
                let overlaps = |start: u64, len: u64| {
                    spans
                        .iter()
                        .filter(|s| s.offset < start + len && start < s.offset + u64::from(s.len))
                        .count()
                };
                assert_eq!(column.offset_index_range().is_some(), indexed);
                // Walk actual headers independently of the index under test.
                let (mut at, len) = column.byte_range();
                let end = at + len;
                let (mut read, mut total) = (0, 0);
                while at < end {
                    let page =
                        FastPageDecompressor::page_head(&file[at as usize..end as usize]).unwrap();
                    let hits = overlaps(at, page.len as u64);
                    if page.values.is_some() {
                        total += 1;
                        read += hits;
                    } else {
                        assert_eq!(hits, usize::from(leaves.contains(&i)));
                    }
                    at += page.len as u64;
                }
                assert_eq!(at, end);
                pages.push((read, total));
            }
            eprintln!(
                "indexed={indexed} dict={dictionary} leaves={leaves:?} selected_pages={pages:?} reads={} bytes={} bridged={}",
                stats.reads, stats.bytes_read, stats.bytes_bridged
            );
            let x = if !leaves.contains(&1) {
                0
            } else if indexed {
                1 // Repetition histograms locate each element column independently.
            } else {
                40
            };
            assert_eq!(pages, [(x, 40), (if indexed { 1 } else { 20 }, 20)]);
        }
    }
}
