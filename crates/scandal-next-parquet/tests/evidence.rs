#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::clone_on_ref_ptr,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Charge the exact ranges after opening the footer. Keep all indexes outside its tail.
#[allow(dead_code)]
mod common;

use arrow_array::{ArrayRef, Int64Array, ListArray, RecordBatch, StringArray, types::Int64Type};
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::bloom_filter::Sbbf;
use parquet::file::metadata::{
    ParquetMetaData, ParquetMetaDataReader, ParquetMetaDataWriter, SortingColumn,
};
use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal_next::fields::Path;
use scandal_next::kernel::RowSet;
use scandal_next::operator::scan::Cardinality;
use scandal_next::plan::FieldOrdinal;
use scandal_next::plan::{Cell, Evidence, NullsOrder, Plan, SortDirection};
use scandal_next::scan::{Config, Query, Scan, Wanted};
use scandal_next_parquet::{open, open_projected};
use std::ops::Range;
use std::sync::Arc;
use vortex_array::VortexSessionExecute;
use vortex_expr::{col, eq, lit};

const GROUP: usize = 600_000;

fn file(groups: usize, constant: bool) -> (Bytes, ParquetMetaData) {
    fixture(groups, constant, false, false)
}

fn fixture(
    groups: usize,
    constant: bool,
    dictionary: bool,
    pages: bool,
) -> (Bytes, ParquetMetaData) {
    fixture_with_limit(groups, constant, dictionary, pages, 1 << 20)
}

fn fixture_with_limit(
    groups: usize,
    constant: bool,
    dictionary: bool,
    pages: bool,
    limit: usize,
) -> (Bytes, ParquetMetaData) {
    let props = WriterProperties::builder()
        .set_dictionary_page_size_limit(limit)
        .set_dictionary_enabled(dictionary)
        .set_statistics_enabled(if constant {
            EnabledStatistics::None
        } else if pages {
            EnabledStatistics::Page
        } else {
            EnabledStatistics::Chunk
        })
        .set_offset_index_disabled(false)
        .set_data_page_row_count_limit(50_000)
        .set_write_batch_size(50_000)
        .set_bloom_filter_enabled(true)
        .set_bloom_filter_fpp(0.0001)
        .build();
    let mut bytes = vec![];
    let values = Int64Array::from_iter_values((0..GROUP as i64).map(|i| {
        if constant {
            102
        } else if dictionary {
            i % 1024
        } else {
            2 * i
        }
    }));
    let batch = RecordBatch::try_from_iter([("x", Arc::new(values) as ArrayRef)]).unwrap();
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), Some(props)).unwrap();
    for _ in 0..groups {
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();
    let meta = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(&bytes))
        .unwrap();
    bytes.resize(bytes.len() + (1 << 16), 0);
    ParquetMetaDataWriter::new(&mut bytes, &meta)
        .finish()
        .unwrap();
    (bytes.into(), meta)
}

fn ranges(
    file: &Bytes,
    rows: Option<RowSet>,
    key: Option<i64>,
    latency: u64,
    expected: usize,
) -> Vec<Range<u64>> {
    ranges_with(file, rows, key, latency, expected, None)
}

fn ranges_with(
    file: &Bytes,
    rows: Option<RowSet>,
    key: Option<i64>,
    latency: u64,
    expected: usize,
    store: Option<Arc<scandal_next::values::Store>>,
) -> Vec<Range<u64>> {
    let session = scandal_next::session::new_scan_session();
    let mut rng = common::Rng(1);
    let plan = common::load(&mut rng, open, file, &session).unwrap();
    // Keep groups below the file, including when the footer was loaded by the host.
    let plan = Arc::new(Plan::unopened(
        plan.rows(),
        plan.dtype().clone(),
        Cell::ready(plan),
    ));
    let query = Query {
        rows,
        filter: key.map(|v| eq(col("x"), lit(v)).bind(plan.dtype()).unwrap()),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        ordered: true,
        wanted: Wanted::All,
    };
    let mut config = Config::new(session);
    config.link.latency_ns = latency;
    config.store = store;
    config.objects = vec![scandal_next::plan::Object {
        name: vec![1],
        revision: vec![1],
    }]
    .into();
    config.reads = 1;
    let scan = Scan::open(plan, query, config).unwrap();
    let mut reads = vec![];
    let batches = common::drive(
        |s| reads.push(s.offset..s.offset + u64::from(s.len)),
        &mut rng,
        &scan,
        std::slice::from_ref(file),
    )
    .unwrap();
    assert_eq!(
        batches.iter().map(|b| b.array.len()).sum::<usize>(),
        expected
    );
    assert_eq!(scan.stats().reads, reads.len() as u64);
    assert_eq!(
        scan.stats().bytes_read,
        reads.iter().map(|r| r.end - r.start).sum::<u64>()
    );
    reads
}

#[test]
#[expect(
    clippy::single_range_in_vec_init,
    reason = "One interval, including its boundaries, is the input."
)]
fn a_sparse_selection_buys_the_index_and_only_its_page() {
    let (file, meta) = file(1, false);
    let chunk = meta.row_group(0).column(0);
    let index = chunk.offset_index_range().unwrap();
    let pages = decode_offset_index(&file[index.start as usize..index.end as usize]).unwrap();
    let page = &pages.page_locations()[1];
    let start = page.offset as u64;
    let row = page.first_row_index as u64;
    let (offset, len) = chunk.byte_range();
    for latency in [10_000, 100_000, 1_000_000] {
        assert_eq!(
            ranges(&file, None, None, latency, GROUP),
            [offset..offset + len]
        );
        assert_eq!(
            ranges(
                &file,
                Some(RowSet::from_range(row..row + 1)),
                None,
                latency,
                1
            ),
            [
                index.clone(),
                start..start + page.compressed_page_size as u64
            ]
        );
    }
    // The intervening pages are neither visited nor included in a read.
    let last = pages.page_locations().last().unwrap();
    let other = last.first_row_index as u64;
    let end = last.offset as u64;
    let sparse = RowSet::from_ranges([row..row + 1, other..other + 1]);
    assert_eq!(
        ranges(&file, Some(sparse), None, 100_000, 2),
        [
            index,
            start..start + page.compressed_page_size as u64,
            end..end + last.compressed_page_size as u64
        ]
    );
    // Waiting for an index over this link costs more than the entire payload.
    assert_eq!(
        ranges(
            &file,
            Some(RowSet::from_range(row..row + 1)),
            None,
            30_000_000,
            1
        ),
        [offset..offset + len]
    );
}

#[test]
fn lengthless_bloom_matches_parquet_rs_in_one_read() {
    let (bytes, meta) = file(1, false);
    let group = meta.row_group(0).clone();
    let column = group
        .column(0)
        .clone()
        .into_builder()
        .set_bloom_filter_length(None)
        .build()
        .unwrap();
    let start = column.bloom_filter_offset().unwrap() as u64;
    let group = group
        .into_builder()
        .set_column_metadata(vec![column])
        .build()
        .unwrap();
    let meta = meta.into_builder().set_row_groups(vec![group]).build();
    let mut file = bytes.to_vec();
    ParquetMetaDataWriter::new(&mut file, &meta)
        .finish()
        .unwrap();
    let file = Bytes::from(file);
    let reader = ParquetRecordBatchReaderBuilder::try_new(file.clone()).unwrap();
    let column = reader.metadata().row_group(0).column(0);
    assert!(column.bloom_filter_length().is_none());
    let filter = Sbbf::read_from_column_chunk(column, &file)
        .unwrap()
        .unwrap();
    assert!(!filter.check(&101_i64));
    assert!(filter.check(&102_i64));
    let reads = ranges(&file, None, Some(101), 100_000, 0);
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0].start, start);
    assert_eq!(reads[0].end, column.offset_index_offset().unwrap() as u64);
    // When the extra wait costs more than scanning, the engine skips the filter.
    let (offset, size) = column.byte_range();
    let reads = ranges(&file, None, Some(101), 30_000_000, 0);
    assert_eq!(reads.len(), 1);
    assert_eq!(reads[0], offset..offset + size);
    let expected = reader
        .build()
        .unwrap()
        .map(|batch| {
            batch
                .unwrap()
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .values()
                .iter()
                .filter(|&&n| n == 102)
                .count()
        })
        .sum();
    ranges(&file, None, Some(102), 100_000, expected);
}

#[test]
#[expect(
    clippy::single_range_in_vec_init,
    reason = "One interval, including its boundaries, is the input."
)]
fn a_missing_key_costs_only_the_filter() {
    let (file, meta) = file(1, false);
    let chunk = meta.row_group(0).column(0);
    let start = chunk.bloom_filter_offset().unwrap() as u64;
    let len = chunk.bloom_filter_length().unwrap() as u64;
    assert_eq!(
        ranges(&file, None, Some(101), 100_000, 0),
        [start..start + len]
    );
    let (offset, size) = chunk.byte_range();
    assert_eq!(
        ranges(&file, None, Some(101), 30_000_000, 0),
        [offset..offset + size]
    );
}

#[test]
fn an_unselective_equality_stops_buying_indexes() {
    let (file, meta) = file(4, true);
    let chunks: Vec<_> = meta
        .row_groups()
        .iter()
        .map(|g| {
            let (start, len) = g.column(0).byte_range();
            start..start + len
        })
        .collect();
    for latency in [100_000, 600_000] {
        let reads = ranges(&file, None, Some(102), latency, 4 * GROUP);
        let mut reads = reads.iter().peekable();
        let mut probes = 0;
        for (i, chunk) in chunks.iter().enumerate() {
            let filter = meta.row_group(i).column(0);
            let start = filter.bloom_filter_offset().unwrap() as u64;
            let range = start..start + filter.bloom_filter_length().unwrap() as u64;
            if reads.next_if_eq(&&range).is_some() {
                probes += 1;
            }
            assert_eq!(reads.next(), Some(chunk));
        }
        assert!(reads.next().is_none());
        // Exercise both the initial purchase and learning to skip a
        // useless filter, without specifying when a retry earns credit.
        assert!(
            (1..chunks.len()).contains(&probes),
            "{latency}: {probes} probes"
        );
    }
}

#[test]
fn logical_sort_keys_match_parquet_rs() {
    let session = scandal_next::session::new_scan_session();
    let columns: [ArrayRef; 3] = [
        Arc::new(arrow_array::Date32Array::from(vec![
            None,
            Some(7),
            Some(-1),
        ])),
        Arc::new(arrow_array::TimestampMicrosecondArray::from(vec![
            None,
            Some(7),
            Some(-1),
        ])),
        Arc::new(
            arrow_array::Decimal128Array::from(vec![None, Some(7), Some(-1)])
                .with_precision_and_scale(24, 3)
                .unwrap(),
        ),
    ];
    for values in columns {
        let batch = RecordBatch::try_from_iter([("x", values)]).unwrap();
        let props = WriterProperties::builder()
            .set_sorting_columns(Some(vec![SortingColumn {
                column_idx: 0,
                descending: true,
                nulls_first: true,
            }]))
            .build();
        let mut writer = ArrowWriter::try_new(vec![], batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes.clone()).unwrap();
        let sorted = &reader.metadata().row_group(0).sorting_columns().unwrap()[0];
        let file = common::load(&mut common::Rng(1), open, &bytes, &session).unwrap();
        let group = file.get(0).unwrap();
        let key = group
            .evidence()
            .iter()
            .find_map(|e| match e {
                Evidence::Sorted(key) => Some(key),
                _ => None,
            })
            .unwrap();
        assert_eq!(key.field, FieldOrdinal(sorted.column_idx as usize));
        assert_eq!(
            key.direction == SortDirection::Descending,
            sorted.descending
        );
        assert_eq!(key.nulls == Some(NullsOrder::First), sorted.nulls_first);
        let expected = reader.build().unwrap().next().unwrap().unwrap();
        common::audit(open, &bytes, &expected, &session, 0);
    }
}

#[test]
fn projection_keeps_only_the_leading_sort_keys() {
    let session = scandal_next::session::new_scan_session();
    let mut rng = common::Rng(1);
    let props = WriterProperties::builder()
        .set_sorting_columns(Some(vec![
            SortingColumn {
                column_idx: 1,
                descending: true,
                nulls_first: false,
            },
            SortingColumn {
                column_idx: 2,
                descending: false,
                nulls_first: true,
            },
        ]))
        .build();
    let column = |values: [i64; 4]| Arc::new(Int64Array::from(values.to_vec())) as ArrayRef;
    let batch = RecordBatch::try_from_iter([
        ("id", column([3, 2, 0, 1])),
        ("x", column([2, 2, 1, 1])),
        ("y", column([1, 2, 1, 2])),
    ])
    .unwrap();
    let mut writer = ArrowWriter::try_new(vec![], batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let bytes = Bytes::from(writer.into_inner().unwrap());
    for (leaves, count) in [(vec![1, 2], 1), (vec![1], 1), (vec![2], 0)] {
        let root = open_projected(0, bytes.len() as u64, &session, leaves);
        let file = common::resolve(&root, &bytes, &mut rng, &session).unwrap();
        let group = file.get(0).unwrap();
        let keys = group
            .evidence()
            .iter()
            .find_map(|e| match e {
                Evidence::Sorted(key) => Some(std::slice::from_ref(key)),
                _ => None,
            })
            .unwrap_or_default();
        assert_eq!(keys.len(), count);
        if let Some(key) = keys.first() {
            assert_eq!(key.field, FieldOrdinal(0));
            assert_eq!(key.direction, SortDirection::Descending);
            assert_eq!(key.nulls, Some(NullsOrder::Last));
        }
    }
}

#[test]
fn second_sparse_scan_reads_only_the_selected_page() {
    let (file, meta) = file(1, false);
    let store = scandal_next::values::Store::new(1 << 24);
    let run = || {
        ranges_with(
            &file,
            Some(RowSet::from_range(50_001..50_002)),
            None,
            100_000,
            1,
            Some(store.clone()),
        )
    };
    let cold = run();
    assert_eq!(cold.len(), 2);
    assert_eq!(
        cold[0],
        meta.row_group(0).column(0).offset_index_range().unwrap()
    );
    assert_eq!(run(), cold[1..]);
}

#[test]
fn cached_filter_proves_absence_without_a_read() {
    let (file, meta) = file(1, false);
    let store = scandal_next::values::Store::new(1 << 24);
    let run = || ranges_with(&file, None, Some(101), 100_000, 0, Some(store.clone()));
    let column = meta.row_group(0).column(0);
    let start = column.bloom_filter_offset().unwrap() as u64;
    assert_eq!(
        run(),
        std::iter::once(start..start + column.bloom_filter_length().unwrap() as u64)
            .collect::<Vec<_>>()
    );
    assert!(run().is_empty());
}

#[test]
fn mixed_chunk_shares_its_dictionary_without_an_extra_cold_read() {
    let (file, meta) = fixture_with_limit(1, false, true, true, 128);
    let store = scandal_next::values::Store::new(1 << 24);
    let run = || ranges_with(&file, None, None, 100_000, GROUP, Some(store.clone()));
    let column = meta.row_group(0).column(0);
    let (start, len) = column.byte_range();
    let data = column.data_page_offset() as u64;
    assert!(data > start);
    assert_eq!(
        run().as_slice(),
        std::slice::from_ref(&(start..start + len))
    );
    let sparse = ranges_with(
        &file,
        Some(RowSet::from_range(1..2)),
        None,
        10_000,
        1,
        Some(store),
    );
    assert!(sparse.iter().any(|r| r.start == data));
    assert!(!sparse.iter().any(|r| r.start < data && start < r.end));
}

#[test]
fn cached_dictionary_skips_the_dictionary_range() {
    let (file, meta) = fixture(1, false, true, true);
    let store = scandal_next::values::Store::new(1 << 24);
    let run = || {
        ranges_with(
            &file,
            Some(RowSet::from_range(50_001..50_002)),
            None,
            10_000,
            1,
            Some(store.clone()),
        )
    };
    let column = meta.row_group(0).column(0);
    let start = column.dictionary_page_offset().unwrap() as u64;
    let data = column.data_page_offset() as u64;
    let cold = run();
    let hot = run();
    eprintln!("dictionary {cold:?} {hot:?}, range {start}..{data}");
    assert!(cold.contains(&(start..data)));
    assert!(!hot.iter().any(|r| r.start < data && start < r.end));
    assert_eq!(hot.len(), 1);
}

#[test]
fn page_zones_rebind_both_physical_indexes() {
    let (file, meta) = fixture(1, false, true, true);
    let column = meta.row_group(0).column(0);
    let len = |range: Range<u64>| range.end - range.start;
    let size =
        len(column.column_index_range().unwrap()) + len(column.offset_index_range().unwrap());
    let store = scandal_next::values::Store::new(1 << 20);
    for expected in [size, 0] {
        let session = scandal_next::session::new_scan_session();
        let plan = common::load(&mut common::Rng(1), open, &file, &session).unwrap();
        let x = plan.get(0).unwrap().field(0).unwrap();
        let zones = x
            .evidence()
            .iter()
            .find_map(|e| match e {
                Evidence::Zones(zones) => zones(&[]),
                _ => None,
            })
            .unwrap();
        let mut bytes = 0;
        let objects = [scandal_next::plan::Object {
            name: vec![1],
            revision: vec![1],
        }];
        let table = scandal_next::seam::Load::new(&zones, &session, &objects)
            .with_store(
                Some(store.clone()),
                scandal_next::scan::LinkEstimate::LOCAL_DISK,
                || 0,
                Default::default(),
            )
            .run(
                |span| {
                    bytes += u64::from(span.len);
                    let at = span.offset as usize;
                    Ok(vortex_buffer::ByteBuffer::copy_from(
                        &file[at..at + span.len as usize],
                    ))
                },
                || unreachable!(),
            )
            .unwrap();
        assert_eq!(bytes, expected);
        assert!(table.row_ends().len() > 1);
        assert_eq!(table.row_ends().last(), Some(&(GROUP as u64)));
    }
}

#[test]
fn warm_page_indexes_still_prune_each_group() {
    let (file, meta) = fixture(2, false, false, true);
    let store = scandal_next::values::Store::new(1 << 24);
    let run = || ranges_with(&file, None, Some(102), 10_000, 2, Some(store.clone()));
    for reads in [run(), run()] {
        for group in meta.row_groups() {
            let index = group.column(0).offset_index_range().unwrap();
            let pages =
                decode_offset_index(&file[index.start as usize..index.end as usize]).unwrap();
            let count = pages
                .page_locations()
                .iter()
                .filter(|p| reads.iter().any(|r| r.contains(&(p.offset as u64))))
                .count();
            assert_eq!(count, 1, "{reads:?}");
        }
    }
}

#[test]
fn unsigned_legacy_order_is_not_a_sort_proof() {
    let session = scandal_next::session::new_scan_session();
    let props = WriterProperties::builder()
        .set_sorting_columns(Some(vec![SortingColumn {
            column_idx: 0,
            descending: false,
            nulls_first: false,
        }]))
        .build();
    let values = arrow_array::UInt32Array::from(vec![u32::MAX, 0]);
    let batch = RecordBatch::try_from_iter([("x", Arc::new(values) as ArrayRef)]).unwrap();
    let mut writer = ArrowWriter::try_new(vec![], batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let mut bytes = writer.into_inner().unwrap();
    // parquet-rs always writes column_orders. Remove the final Thrift
    // field (list of one empty TYPE_ORDER struct) and adjust footer size.
    let end = bytes.len() - 8;
    let len = u32::from_le_bytes(bytes[end..end + 4].try_into().unwrap());
    assert_eq!(&bytes[end - 6..end], &[0x19, 0x1c, 0x1c, 0, 0, 0]);
    bytes[end..end + 4].copy_from_slice(&(len - 5).to_le_bytes());
    bytes.drain(end - 6..end - 1);
    let file = common::load(&mut common::Rng(1), open, &bytes.into(), &session).unwrap();
    assert!(
        !file
            .get(0)
            .unwrap()
            .evidence()
            .iter()
            .any(|e| matches!(e, Evidence::Sorted(_)))
    );
}

#[test]
fn nested_repeat_reads_only_the_selected_page() {
    let values = ListArray::from_iter_primitive::<Int64Type, _, _>(
        (0..GROUP).map(|i| Some([Some((i % 12000) as i64)])),
    );
    let batch = RecordBatch::try_from_iter([("x", Arc::new(values) as ArrayRef)]).unwrap();
    let props = WriterProperties::builder()
        .set_data_page_row_count_limit(4096)
        .build();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
    writer.write(&batch).unwrap();
    let file = Bytes::from(writer.into_inner().unwrap());
    let store = scandal_next::values::Store::new(1 << 24);
    let run = || {
        ranges_with(
            &file,
            Some(RowSet::from_range(300001..300002)),
            None,
            1,
            1,
            Some(store.clone()),
        )
    };
    let cold = run();
    let warm = run();
    assert!(cold.len() > warm.len(), "{cold:?} {warm:?}");
    assert_eq!(warm.len(), 1);
    assert!(cold.contains(&warm[0]));
}

#[test]
fn packed_codes_suggest_a_domain_but_long_runs_hide_the_width() {
    let rows = 25 * 4096;
    let strings = |key: fn(u32) -> u32| {
        Arc::new(StringArray::from_iter_values(
            (0..rows).map(|i| format!("category-{:02}", key(i))),
        )) as ArrayRef
    };
    let batch = RecordBatch::try_from_iter([
        ("packed", strings(|i| i % 25)),
        ("runs", strings(|i| i / 4096)),
    ])
    .unwrap();
    let mut bytes = vec![];
    let mut writer = ArrowWriter::try_new(&mut bytes, batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();

    let session = scandal_next::session::new_scan_session();
    let plan = common::load(&mut common::Rng(1), open, &bytes.into(), &session).unwrap();
    let domain = |i| {
        plan.column_facts(FieldOrdinal(i), &mut session.create_execution_ctx())
            .distinct(Cardinality::Exact(u64::from(rows)))
    };
    assert_eq!(domain(0), Some(Cardinality::Estimate(24)));
    assert_eq!(domain(1), None);
}
