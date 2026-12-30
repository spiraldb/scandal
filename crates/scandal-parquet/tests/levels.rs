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
use std::sync::Arc;

use bytes::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::basic::{Encoding, Type};
use parquet::column::page::{CompressedPage, Page, PageWriter};
use parquet::column::writer::ColumnCloseResult;
use parquet::file::metadata::{
    ColumnChunkMetaData, ColumnIndexBuilder, LevelHistogram, OffsetIndexBuilder,
};
use parquet::file::page_index::offset_index::PageLocation;
use parquet::file::writer::{SerializedFileWriter, SerializedPageWriter, TrackedWrite};
use parquet::schema::parser::parse_message_type;
use parquet::schema::types::SchemaDescriptor;
use scandal::kernel::RowSet;
use scandal_parquet::levels::{Carry, Counts, Node::*, Path, indexed_rows};

fn v1(pairs: &[(u8, u8)]) -> Page {
    let mut buf = Vec::new();
    for rep in [true, false] {
        buf.extend_from_slice(&(pairs.len() as u32 * 2).to_le_bytes());
        for &(r, d) in pairs {
            buf.extend([2, if rep { r } else { d }]);
        }
    }
    Page::DataPage {
        buf: buf.into(),
        num_values: pairs.len() as u32,
        encoding: Encoding::PLAIN,
        def_level_encoding: Encoding::RLE,
        rep_level_encoding: Encoding::RLE,
        statistics: None,
    }
}

#[test]
fn ancestor_holes_and_empty_maps() {
    let path = Path::new(&[Struct(true), Map(true), Struct(false), Leaf(true)]).unwrap();
    let page = v1(&[(0, 0), (0, 1), (0, 2), (0, 3), (1, 4)]);
    let piece = path
        .decode(&page, Carry::default(), &RowSet::from_range(0..4))
        .unwrap();
    assert_eq!(piece.layers[0].valid, [false, true, true, true]);
    assert_eq!(piece.layers[1].valid, [false, false, true, true]);
    assert_eq!(piece.layers[1].offsets, [0, 0, 0, 0, 2]);
    assert_eq!(piece.layers[2].valid, [true, true]);
    assert_eq!(piece.layers[3].valid, [false, true]);
    assert_eq!(piece.values, vec![0..1]);
}

#[test]
fn continuation_at_each_depth_and_rejected_rows() {
    let path = Path::new(&[List(false), List(false), Leaf(false)]).unwrap();
    let pages = [
        v1(&[(0, 2), (2, 2), (0, 2)]),
        v1(&[(2, 2)]),
        v1(&[(1, 2), (0, 2), (2, 2)]),
    ];
    let keep = RowSet::from_range(1..2);
    let a = path.decode(&pages[0], Carry::default(), &keep).unwrap();
    let b = path.decode(&pages[1], a.carry, &keep).unwrap();
    let c = path.decode(&pages[2], b.carry, &keep).unwrap();
    assert_eq!(a.values, vec![2..3]);
    assert_eq!(b.values, vec![0..1]);
    assert_eq!(c.values, vec![0..1]);
    let mut layers = a.layers;
    for piece in [b, c] {
        for (layer, next) in layers.iter_mut().zip(piece.layers) {
            layer.append(next);
        }
    }
    assert_eq!(layers[0].offsets, [0, 2]);
    assert_eq!(layers[1].offsets, [0, 2, 3]);
    assert_eq!(layers[2].valid, [true; 3]);
    assert!(path.decode(&pages[1], Carry::default(), &keep).is_err());
    assert!(
        path.decode(&v1(&[(0, 0), (1, 2)]), Carry::default(), &keep)
            .is_err()
    );
}

#[test]
fn skip_a_billion_elements() {
    let path = Path::new(&[List(false), Leaf(false)]).unwrap();
    let mut page = v1(&[]);
    if let Page::DataPage {
        buf, num_values, ..
    } = &mut page
    {
        *num_values = (1 << 30) + 2;
        *buf = Bytes::from_static(&[
            10, 0, 0, 0, 2, 0, 128, 128, 128, 128, 8, 1, 2, 0, 6, 0, 0, 0, 132, 128, 128, 128, 8, 1,
        ]);
    }
    let p = path
        .decode(&page, Carry::default(), &RowSet::from_range(1..2))
        .unwrap();
    assert_eq!(p.values, vec![1073741825..1073741826]);
    assert_eq!(p.layers[0].offsets, [0, 1]);
}

#[test]
fn only_claim_physical_counts_and_proven_boundaries() {
    let locations = [0, 3].map(|first_row_index| PageLocation {
        first_row_index,
        offset: first_row_index * 10,
        compressed_page_size: 10,
    });
    assert_eq!(indexed_rows(&locations, 0..50, 5).unwrap(), [0..3, 3..5]);
    assert!(indexed_rows(&locations, 0..50, 3).is_err());
    let old = Counts::page(&v1(&[(0, 0), (0, 1), (1, 1)]), true).unwrap();
    assert_eq!(
        (old.rows, old.entries, old.nulls, old.present()),
        (None, 3, None, None)
    );
    let mut page = Page::DataPageV2 {
        buf: Bytes::new(),
        num_values: 7,
        num_rows: 2,
        num_nulls: 3,
        rep_levels_byte_len: 2,
        def_levels_byte_len: 2,
        encoding: Encoding::PLAIN,
        is_compressed: false,
        statistics: None,
    };
    let new = Counts::page(&page, true).unwrap();
    assert_eq!(
        (new.rows, new.entries, new.nulls, new.present()),
        (Some(2), 7, Some(3), Some(4))
    );
    if let Page::DataPageV2 { num_nulls, .. } = &mut page {
        *num_nulls = 8;
    }
    assert!(Counts::page(&page, true).is_err());
}

#[allow(dead_code)]
mod common;
#[path = "levels/files.rs"]
mod files;

#[test]
fn invalid_paths_and_page_boundaries() {
    assert!(Path::new(&[Struct(true)]).is_err());
    assert!(Path::new(&[Leaf(true), Leaf(true)]).is_err());
    let path = Path::new(&[List(false), Leaf(false)]).unwrap();
    let all = RowSet::from_range(0..2);
    let previous = v1(&[(0, 1)]);
    let a = path.decode(&previous, Carry::default(), &all).unwrap();
    let page = Page::DataPageV2 {
        buf: Bytes::from_static(&[2, 1, 2, 1]),
        num_values: 1,
        num_rows: 1,
        num_nulls: 0,
        rep_levels_byte_len: 2,
        def_levels_byte_len: 2,
        encoding: Encoding::PLAIN,
        is_compressed: false,
        statistics: None,
    };
    assert!(path.decode(&page, a.carry, &all).is_err());
    assert!(
        path.decode(&v1(&[(0, 1), (1, 0)]), Carry::default(), &all)
            .is_err()
    );
    let mut broken = v1(&[(0, 1)]);
    if let Page::DataPage { buf, .. } = &mut broken {
        buf.truncate(7);
    }
    assert!(path.decode(&broken, Carry::default(), &all).is_err());
}

#[test]
fn start_at_known_cut_without_reading_preceding_pages() {
    let path = Path::new(&[Struct(true), Leaf(false)]).unwrap();
    let page = v1(&[(0, 0), (0, 1)]);
    // Non-repeated paths omit the repetition stream.
    let Page::DataPage { mut buf, .. } = page else {
        unreachable!()
    };
    let page = Page::DataPage {
        buf: buf.split_off(8),
        num_values: 2,
        encoding: Encoding::PLAIN,
        def_level_encoding: Encoding::RLE,
        rep_level_encoding: Encoding::RLE,
        statistics: None,
    };
    assert_eq!(Counts::page(&page, false).unwrap().rows, Some(2));
    let out = path
        .decode(&page, Carry::at(500), &RowSet::from_range(501..502))
        .unwrap();
    assert_eq!(out.values, vec![0..1]);
    assert_eq!(out.layers[1].valid, [true]);
    assert_eq!(out.carry.next_row(), 502);
}

#[test]
fn header_prefix_stops_at_unindexed_v1() {
    let known = Counts {
        rows: Some(3),
        entries: 9,
        nulls: Some(4),
    };
    assert_eq!(known.row_span(Some(5)).unwrap(), Some(5..8));
    assert_eq!(known.row_span(None).unwrap(), None);
    assert!(known.row_span(Some(u64::MAX)).is_err());
    let v1 = Counts::page(&v1(&[(0, 1), (1, 1)]), true).unwrap();
    assert_eq!(v1.row_span(Some(0)).unwrap(), None);
}

// ArrowWriter cuts at record boundaries. Serialize these pages directly so
// a V1 page can start inside either repeated group.
fn v1_file(pairs: &[(u8, u8)], page_size: usize, indexed: bool, excess: i64) -> Bytes {
    let schema = Arc::new(parse_message_type(
        "message root {
            optional group xs (LIST) { repeated group list { optional group element {
                optional group ys (LIST) { repeated group list { optional int64 element (UINT_64); } }
            } } }
        }",
    ).unwrap());
    let mut out = TrackedWrite::new(Vec::new());
    let mut value = u64::MAX;
    let mut offsets = OffsetIndexBuilder::new();
    let mut index = ColumnIndexBuilder::new(Type::INT64);
    for (i, entries) in pairs.chunks(page_size).enumerate() {
        let mut reps = LevelHistogram::try_new(2).unwrap();
        let mut defs = LevelHistogram::try_new(6).unwrap();
        let max = value;
        let mut page = v1(entries);
        let Page::DataPage { buf, .. } = &mut page else {
            unreachable!()
        };
        let mut bytes = buf.to_vec();
        for &(rep, def) in entries {
            reps.increment_by(rep.into(), 1);
            defs.increment_by(def.into(), 1);
            if def == 6 {
                bytes.extend(value.to_le_bytes());
                value -= 1;
            }
        }
        let len = bytes.len();
        *buf = bytes.into();
        let spec = SerializedPageWriter::new(&mut out)
            .write_page(CompressedPage::new(page, len))
            .unwrap();
        offsets.append_offset_and_size(spec.offset as i64, spec.bytes_written as i32);
        let next = pairs.get((i + 1) * page_size).is_some_and(|p| p.0 != 0);
        offsets.append_row_count(
            reps.get(0).unwrap() + i64::from(entries[0].0 != 0) - i64::from(next),
        );
        if i == 0 {
            defs.increment_by(0, excess);
            if excess == 1 {
                defs.increment_by(6, -1);
            }
        }
        let nulls = entries.len() as i64 - (max - value) as i64;
        index.append(
            max == value,
            value.wrapping_add(1).to_le_bytes().to_vec(),
            max.to_le_bytes().to_vec(),
            nulls,
            None,
        );
        index.append_histograms(&Some(reps), &Some(defs));
    }
    let data = Bytes::from(out.into_inner().unwrap());
    let column = SchemaDescriptor::new(schema.clone()).column(0);
    let metadata = ColumnChunkMetaData::builder(column)
        .set_encodings(vec![Encoding::RLE, Encoding::PLAIN])
        .set_num_values(pairs.len() as i64)
        .set_total_compressed_size(data.len() as i64)
        .set_total_uncompressed_size(data.len() as i64)
        .build()
        .unwrap();
    let mut writer = SerializedFileWriter::new(Vec::new(), schema, Default::default()).unwrap();
    let mut group = writer.next_row_group().unwrap();
    group
        .append_column(
            &data,
            ColumnCloseResult {
                metadata,
                bytes_written: data.len() as u64,
                rows_written: pairs.iter().filter(|p| p.0 == 0).count() as u64,
                bloom_filter: None,
                column_index: indexed.then(|| index.build().unwrap()),
                offset_index: indexed.then(|| offsets.build()),
            },
        )
        .unwrap();
    group.close().unwrap();
    writer.into_inner().unwrap().into()
}

#[test]
fn every_v1_cut_preserves_selected_ancestors() {
    let path = Path::new(&[List(true), Struct(true), List(true), Leaf(true)]).unwrap();
    let pairs = [
        (0, 0),
        (0, 1),
        (0, 2),
        (1, 3),
        (1, 4),
        (1, 5),
        (2, 6),
        (2, 5),
        (1, 6),
        (0, 6),
        (2, 6),
    ];
    let session = scandal::session::new_scan_session();
    let reference =
        ParquetRecordBatchReaderBuilder::try_new(v1_file(&pairs, pairs.len(), false, 0))
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
    let want = common::expected(&reference, None, &[0], &session);
    let scan = |file: Bytes| {
        common::scan(
            &mut common::Rng(0),
            scandal_parquet::open,
            &file,
            None,
            &[0],
            &session,
        )
    };
    for indexed in [false, true] {
        for size in 1..=pairs.len() {
            let file = v1_file(&pairs, size, indexed, 0);
            let (out, _) = scan(file).unwrap();
            let got = common::concat(out, &want, &session);
            assert_eq!(
                got.as_ref(),
                want.as_ref(),
                "page size {size}, indexed {indexed}"
            );
        }
    }
    for extra in [1, 1_000_000_000_000_000, i64::MAX - 3] {
        assert!(scan(v1_file(&pairs, pairs.len(), true, extra)).is_err());
    }
    for mask in 0..16 {
        let keep = RowSet::from_indices((0..4).filter(|i| mask & (1 << i) != 0).collect()).unwrap();
        let page = v1(&pairs);
        let whole = path.decode(&page, Carry::default(), &keep).unwrap();
        for cut in 1..pairs.len() {
            let left = v1(&pairs[..cut]);
            let right = v1(&pairs[cut..]);
            let mut a = path.decode(&left, Carry::default(), &keep).unwrap();
            let b = path.decode(&right, a.carry, &keep).unwrap();
            for (layer, next) in a.layers.iter_mut().zip(b.layers) {
                layer.append(next);
            }
            assert_eq!(a.layers, whole.layers);
            let base = pairs[..cut].iter().filter(|p| p.1 == 6).count();
            let ordinals = a
                .values
                .into_iter()
                .flatten()
                .chain(b.values.into_iter().flatten().map(|v| v + base));
            assert!(ordinals.eq(whole.values.iter().cloned().flatten()));
        }
    }
}

#[test]
fn packed_word_cuts_and_rejected_continuations() {
    let path = Path::new(&[List(false), Leaf(false)]).unwrap();
    // A list crosses the word boundary. A rejected empty parent cannot resume.
    let packed = |empty: u8| {
        let mut buf = vec![10, 0, 0, 0, 19];
        buf.extend([0; 8]);
        buf.push(1);
        buf.extend([10, 0, 0, 0, 19]);
        buf.extend([255; 7]);
        buf.extend([255 ^ empty, 255]);
        Page::DataPage {
            buf: buf.into(),
            num_values: 69,
            encoding: Encoding::PLAIN,
            def_level_encoding: Encoding::RLE,
            rep_level_encoding: Encoding::RLE,
            statistics: None,
        }
    };
    let page = packed(0);
    for rows in [vec![0, 63, 66], vec![63, 64, 65], vec![64], vec![]] {
        let keep = RowSet::from_indices(rows.clone()).unwrap();
        let piece = path.decode(&page, Carry::default(), &keep).unwrap();
        let expected = (0..69).filter(|&i| rows.contains(&(i - u64::from(i >= 64))));
        assert!(
            piece
                .values
                .into_iter()
                .flatten()
                .map(|v| v as u64)
                .eq(expected)
        );
        assert_eq!(piece.carry.next_row(), 68);
    }
    assert!(
        path.decode(&packed(128), Carry::default(), &RowSet::default())
            .is_err()
    );
}

#[test]
fn fully_defined_run_keeps_a_list_crossing_the_page_boundary() {
    let path = Path::new(&[List(true), Struct(true), Leaf(true)]).unwrap();
    let keep = RowSet::from_range(0..100);
    let first = v1(&[(0, 4)]);
    let mut prefix = path.decode(&first, Carry::default(), &keep).unwrap();
    // Two continuations, two new parents, then a run of continuations.
    let page = Page::DataPage {
        buf: Bytes::from_static(&[7, 0, 0, 0, 4, 1, 4, 0, 132, 1, 1, 3, 0, 0, 0, 140, 1, 4]),
        num_values: 70,
        encoding: Encoding::PLAIN,
        def_level_encoding: Encoding::RLE,
        rep_level_encoding: Encoding::RLE,
        statistics: None,
    };
    assert!(path.decode(&page, Carry::default(), &keep).is_err());
    let tail = path.decode(&page, prefix.carry, &keep).unwrap();
    prefix.layers[0].append(tail.layers[0].clone());
    assert_eq!(prefix.layers[0].offsets, [0, 3, 4, 71]);
    assert_eq!(tail.layers[2].valid, vec![true; 70]);
}
