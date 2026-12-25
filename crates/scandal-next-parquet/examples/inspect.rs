//! Prints what a Parquet footer says about each column of the first row group, or for
//! `inspect FILE @OFFSET...` which column chunk and page starts at or covers each offset.

use std::fs::File;

use parquet::file::metadata::{PageIndexPolicy, ParquetMetaData, ParquetMetaDataReader};
use parquet::file::reader::{FileReader, SerializedFileReader};

fn locate(meta: &ParquetMetaData, at: i64) {
    for (g, group) in meta.row_groups().iter().enumerate() {
        for (c, column) in group.columns().iter().enumerate() {
            let (start, len) = column.byte_range();
            if !(start as i64..(start + len) as i64).contains(&at) {
                continue;
            }
            let pages = meta.page_index().and_then(|index| index.offset_index(g, c)).map(|index| index.page_locations().as_slice()).unwrap_or_default();
            let page = pages.iter().rposition(|page| page.offset <= at);
            let page = page.map_or("before the first data page".to_string(), |i| format!("page {i} of {}, {} bytes", pages.len(), pages[i].compressed_page_size));
            println!("{at}: group {g} {} chunk {start}+{len} dictionary {:?}, {page}", column.column_path().string(), pages.first().map(|page| page.offset - start as i64));
        }
    }
}

fn main() {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args.get(1).is_some_and(|arg| arg.starts_with('@')) {
        let meta = ParquetMetaDataReader::new().with_page_index_policy(PageIndexPolicy::Optional).parse_and_finish(&File::open(&args[0]).unwrap()).unwrap();
        return args[1..].iter().for_each(|at| locate(&meta, at[1..].parse().unwrap()));
    }
    for path in args {
        let reader = SerializedFileReader::new(File::open(&path).unwrap()).unwrap();
        let meta = reader.metadata();
        println!("{path}: {} rows, {} groups, {:?}", meta.file_metadata().num_rows(), meta.num_row_groups(), meta.file_metadata().created_by());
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
