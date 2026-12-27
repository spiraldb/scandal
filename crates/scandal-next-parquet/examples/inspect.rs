#![allow(
    clippy::cast_possible_truncation,
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "Fail fast on invalid inputs to this standalone measurement tool."
)]
//! Prints what a Parquet footer says about each column of the first row group, or for
//! `inspect FILE @OFFSET...` which column chunk and page starts at or covers each offset.
//! `inspect --pages FILE...` walks the page headers of all files: data pages per chunk and values per page.

use std::collections::BTreeMap;
use std::fs::File;
use std::os::unix::fs::FileExt;

use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{FileReader, SerializedFileReader};
use scandal_parquet::pages::decompress::FastPageDecompressor;

fn locate(meta: &ParquetMetaData, at: i64) {
    for (g, group) in meta.row_groups().iter().enumerate() {
        for (c, column) in group.columns().iter().enumerate() {
            let (start, len) = column.byte_range();
            if !(start as i64..(start + len) as i64).contains(&at) {
                continue;
            }
            let pages = meta
                .page_index()
                .and_then(|index| index.offset_index(g, c))
                .map(|index| index.page_locations().as_slice())
                .unwrap_or_default();
            let page = pages.iter().rposition(|page| page.offset <= at);
            let page = page.map_or("before the first data page".to_string(), |i| {
                format!(
                    "page {i} of {}, {} bytes",
                    pages.len(),
                    pages[i].compressed_page_size
                )
            });
            println!(
                "{at}: group {g} {} chunk {start}+{len} dictionary {:?}, {page}",
                column.column_path().string(),
                pages.first().map(|page| page.offset - start as i64)
            );
        }
    }
}

/// Smallest, first decile, median, last decile and largest.
fn spread(values: &mut [u64]) -> String {
    values.sort_unstable();
    let at = |tenth: usize| {
        values
            .get((values.len().max(1) - 1) * tenth / 10)
            .copied()
            .unwrap_or_default()
    };
    format!("{}/{}/{}/{}/{}", at(0), at(1), at(5), at(9), at(10))
}

fn pages(paths: &[String]) {
    #[derive(Default)]
    struct Column {
        /// Per chunk: data pages and compressed bytes.
        chunks: Vec<(u64, u64)>,
        /// Values of each data page, and of those that are not the last of their chunk.
        all: Vec<u64>,
        inner: Vec<u64>,
        bytes: Vec<u64>,
        plain: u64,
    }
    let mut columns = BTreeMap::<(usize, String), Column>::new();
    for path in paths {
        let file = File::open(path).unwrap();
        let meta = ParquetMetaDataReader::new()
            .parse_and_finish(&file)
            .unwrap();
        for (c, chunk) in meta
            .row_groups()
            .iter()
            .flat_map(|group| group.columns().iter().enumerate())
        {
            let (start, len) = chunk.byte_range();
            let mut raw = vec![0; len as usize];
            file.read_exact_at(&mut raw, start).unwrap();
            let column = columns
                .entry((c, chunk.column_path().string()))
                .or_default();
            let (mut at, mut left, mut count) = (0, chunk.num_values() as u64, 0);
            while left > 0 {
                let head = FastPageDecompressor::page_head(&raw[at..]).expect("a page");
                at += head.len;
                let Some(values) = head.values else { continue };
                left -= u64::from(values);
                count += 1;
                column.all.push(u64::from(values));
                column.bytes.push(head.len as u64);
                column.plain += u64::from(!format!("{:?}", head.encoding).contains("DICTIONARY"));
                if left > 0 {
                    column.inner.push(u64::from(values));
                }
            }
            column.chunks.push((count, len));
        }
    }
    println!(
        "min/p10/median/p90/max | chunks | bytes | pages per chunk | values per page | but the last | bytes per page | pages without dictionary"
    );
    for ((_, name), mut column) in columns {
        let bytes: u64 = column.chunks.iter().map(|chunk| chunk.1).sum();
        let mut counts: Vec<_> = column.chunks.iter().map(|chunk| chunk.0).collect();
        let (all, inner, size) = (
            spread(&mut column.all),
            spread(&mut column.inner),
            spread(&mut column.bytes),
        );
        println!(
            "{name} | {} | {bytes} | {} | {all} | {inner} | {size} | {}/{}",
            counts.len(),
            spread(&mut counts),
            column.plain,
            column.all.len()
        );
    }
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|arg| arg == "--pages") {
        return pages(&args[1..]);
    }
    if args.get(1).is_some_and(|arg| arg.starts_with('@')) {
        let meta = ParquetMetaDataReader::new()
            .with_page_index_policy(PageIndexPolicy::Optional)
            .parse_and_finish(&File::open(&args[0]).unwrap())
            .unwrap();
        return args[1..]
            .iter()
            .for_each(|at| locate(&meta, at[1..].parse().unwrap()));
    }
    for path in args {
        let reader = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
        let meta = reader.metadata();
        println!(
            "{path}: {} rows, {} groups, {:?}",
            meta.file_metadata().num_rows(),
            meta.num_row_groups(),
            meta.file_metadata().created_by()
        );
        let group = meta.row_group(0);
        println!("group 0: {} rows", group.num_rows());
        for column in group.columns() {
            println!(
                "  {:18} {:?} {:?} {:?} {}/{} bytes dict={:?} offset_index={:?} column_index={:?} bloom={:?} stats={}",
                column.column_path().string(),
                column.column_type(),
                column.compression(),
                column.encodings().collect::<Vec<_>>(),
                column.compressed_size(),
                column.uncompressed_size(),
                column.dictionary_page_offset(),
                column.offset_index_length(),
                column.column_index_length(),
                column.bloom_filter_length(),
                column.statistics().is_some(),
            );
        }
    }
}
