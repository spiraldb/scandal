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
//! Files whose footer or indexes disagree with their pages, or that are too large to write whole.

#[allow(dead_code)]
mod common;

use std::sync::Arc;

use arrow_array::*;
use bytes::Bytes;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Encoding, PageType};
use parquet::file::metadata::{
    ColumnChunkMetaData, PageEncodingStats, ParquetMetaData, ParquetMetaDataReader,
    ParquetMetaDataWriter,
};
use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::properties::{EnabledStatistics, WriterProperties};
use scandal_next_parquet::open;
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, eq, lit};

use crate::common::{Rng, concat, expected, same_rows, scan};

/// Pages are large enough to be worth reading on their own.
const PAGE: usize = 50_000;
const ROWS: usize = 6 * PAGE;

fn batch() -> RecordBatch {
    let a: Float64Array = (0..ROWS).map(|row| Some(row as f64 * 1.5)).collect();
    let b: Int64Array = (0..ROWS).map(|row| Some(row as i64)).collect();
    RecordBatch::try_from_iter([
        ("a", Arc::new(a) as ArrayRef),
        ("b", Arc::new(b) as ArrayRef),
    ])
    .unwrap()
}

fn write(encoding: Encoding, index: bool) -> (Vec<u8>, ParquetMetaData) {
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_column_encoding("a".into(), encoding)
        .set_data_page_row_count_limit(PAGE)
        .set_write_batch_size(PAGE)
        .set_statistics_enabled(EnabledStatistics::Page)
        .set_offset_index_disabled(!index)
        .build();
    let mut file = vec![];
    let mut writer = ArrowWriter::try_new(&mut file, batch().schema(), Some(properties)).unwrap();
    writer.write(&batch()).unwrap();
    writer.close().unwrap();
    let metadata = ParquetMetaDataReader::new()
        .parse_and_finish(&Bytes::copy_from_slice(&file))
        .unwrap();
    (file, metadata)
}

fn locations(file: &[u8], column: &ColumnChunkMetaData) -> Vec<PageLocation> {
    let range = column.offset_index_range().unwrap();
    decode_offset_index(&file[range.start as usize..range.end as usize])
        .unwrap()
        .page_locations()
        .clone()
}

/// An offset index in Thrift's compact protocol.
fn encode(pages: &[PageLocation]) -> Vec<u8> {
    fn number(out: &mut Vec<u8>, value: i64) {
        let mut left = (value << 1) as u64;
        while left > 0x7f {
            out.push(left as u8 | 0x80);
            left >>= 7;
        }
        out.push(left as u8);
    }
    let mut out = vec![0x19, (pages.len() as u8) << 4 | 0x0c];
    for page in pages {
        for (field, value) in [
            (0x16, page.offset),
            (0x15, page.compressed_page_size.into()),
            (0x16, page.first_row_index),
        ] {
            out.push(field);
            number(&mut out, value);
        }
        out.push(0);
    }
    out.push(0);
    out
}

/// `data` with a new footer. Column `a` has the offset index `pages`, if there are any.
fn finish(
    mut data: Vec<u8>,
    metadata: ParquetMetaData,
    pages: &[PageLocation],
    edit: impl Fn(ColumnChunkMetaData) -> ColumnChunkMetaData,
) -> Bytes {
    let index = encode(pages);
    let at = data.len() as i64;
    let mut group = metadata.row_group(0).clone();
    let mut columns: Vec<_> = group.columns().iter().cloned().map(edit).collect();
    if !pages.is_empty() {
        let first = columns[0].clone().into_builder();
        columns[0] = first
            .set_offset_index_offset(Some(at))
            .set_offset_index_length(Some(index.len() as i32))
            .build()
            .unwrap();
        data.extend(index);
    }
    group = group
        .into_builder()
        .set_column_metadata(columns)
        .build()
        .unwrap();
    let metadata = metadata.into_builder().set_row_groups(vec![group]).build();
    let mut footer = vec![];
    ParquetMetaDataWriter::new(&mut footer, &metadata)
        .finish()
        .unwrap();
    data.extend(footer);
    data.into()
}

/// Whether the rows are those that were written.
fn check(file: &Bytes, filter: Option<Expression>) -> VortexResult<bool> {
    let session = scandal_next::session::new_scan_session();
    let (got, stats) = scan(&mut Rng(1), open, file, filter.as_ref(), &[0, 1], &session)?;
    // Whatever the footer says, the scan holds no more than the two columns.
    assert!(
        stats.peak_bytes < 8 * ROWS * 8,
        "{} bytes",
        stats.peak_bytes
    );
    let want = expected(&batch(), filter.as_ref(), &[0, 1], &session);
    let got = concat(got, &want, &session);
    Ok(got.len() == want.len() && same_rows(&got, &want))
}

#[test]
fn a_page_with_other_rows_than_the_offset_index_says() {
    let (file, metadata) = write(Encoding::PLAIN, true);
    let pages = locations(&file, metadata.row_group(0).column(0));
    assert_eq!(pages.len(), 6);
    let whole = finish(file.clone(), metadata.clone(), &pages, |column| column);
    let mut shifted = pages;
    shifted[1].first_row_index -= 10;
    let shifted = finish(file, metadata, &shifted, |column| column);
    let mut errors = 0;
    for row in [5, PAGE - 5, PAGE + 20, ROWS - 1] {
        let filter = || Some(eq(col("b"), lit(row as i64)));
        assert!(check(&whole, filter()).unwrap());
        match check(&shifted, filter()) {
            Ok(right) => assert!(right, "row {row}"),
            Err(error) => {
                assert!(error.to_string().contains("offset index"), "{error}");
                errors += 1;
            }
        }
    }
    // Only pages 0 and 1 have other rows than listed.
    assert_eq!(errors, 3);
}

#[test]
fn a_page_in_an_encoding_that_the_footer_does_not_list() {
    for index in [false, true] {
        let (file, metadata) = write(Encoding::BYTE_STREAM_SPLIT, index);
        let pages = if index {
            locations(&file, metadata.row_group(0).column(0))
        } else {
            vec![]
        };
        let file = finish(file, metadata, &pages, |column| {
            let stats = PageEncodingStats {
                page_type: PageType::DATA_PAGE,
                encoding: Encoding::PLAIN,
                count: 6,
            };
            column
                .into_builder()
                .set_encodings(vec![Encoding::PLAIN])
                .set_page_encoding_stats(vec![stats])
                .build()
                .unwrap()
        });
        for filter in [None, Some(eq(col("b"), lit(120_000_i64)))] {
            let error = check(&file, filter).expect_err("not PLAIN").to_string();
            assert!(error.contains("BYTE_STREAM_SPLIT"), "{error}");
        }
    }
}

#[test]
fn a_footer_that_overstates_the_size_of_its_chunks() {
    let (file, metadata) = write(Encoding::PLAIN, false);
    let file = finish(file, metadata, &[], |column| {
        column
            .into_builder()
            .set_total_uncompressed_size(i64::MAX)
            .build()
            .unwrap()
    });
    assert!(check(&file, None).unwrap());
    assert!(check(&file, Some(eq(col("b"), lit(120_000_i64)))).unwrap());
}

/// Untouched pages of the hole take no memory.
#[test]
fn a_chunk_over_4_gib() {
    const HOLE: usize = 1 << 32;
    let (file, metadata) = write(Encoding::PLAIN, true);
    let mut pages = locations(&file, metadata.row_group(0).column(0));
    let mut data = vec![0; HOLE + (8 << 20)];
    data[..file.len()].copy_from_slice(&file);
    data[HOLE..HOLE + file.len()].copy_from_slice(&file);
    data.truncate(HOLE + file.len());
    pages[5].offset += HOLE as i64;
    let file = finish(data, metadata, &pages, |column| {
        if column.column_path().string() != "a" {
            return column;
        }
        let size = column.compressed_size() + HOLE as i64;
        column
            .into_builder()
            .set_total_compressed_size(size)
            .set_total_uncompressed_size(size)
            .build()
            .unwrap()
    });
    assert!(check(&file, None).unwrap());
    assert!(check(&file, Some(eq(col("b"), lit(290_000_i64)))).unwrap());
}
