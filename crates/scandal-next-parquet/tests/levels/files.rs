use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use arrow_array::{
    Array, ArrayRef, BooleanArray, Int32Array, ListArray, MapArray, RecordBatch, StructArray,
};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field, FieldRef, Schema};
use arrow_select::filter::filter_record_batch;
use bytes::Bytes;
use parquet::arrow::array_reader::RowGroups;
use parquet::arrow::arrow_reader::{
    ParquetRecordBatchReader, ParquetRecordBatchReaderBuilder, RowSelection,
};
use parquet::arrow::{ArrowWriter, FieldLevels, ProjectionMask, parquet_to_arrow_field_levels};
use parquet::basic::Encoding;
use parquet::column::page::PageIterator;
use parquet::errors::Result as ParquetResult;
use parquet::file::metadata::{ParquetMetaData, RowGroupMetaData};
use parquet::file::page_index::index_reader::decode_offset_index;
use parquet::file::properties::{WriterProperties, WriterVersion};
use scandal::kernel::RowSet;
use scandal_next_parquet::levels::{Carry, Counts, Layer, Node, Path, indexed_rows};
use scandal_parquet::pages::SparseChunkReader;
use scandal_parquet::shredded_pack::nested_pages;

use crate::common::Rng;

fn array(rng: &mut Rng, depth: usize, n: usize) -> (FieldRef, ArrayRef) {
    let optional = rng.below(2) == 0;
    let valid: Vec<_> = (0..n).map(|_| !optional || rng.below(5) != 0).collect();
    let nulls = optional.then(|| NullBuffer::from(valid.clone()));
    let a: ArrayRef = if depth == 0 {
        Arc::new(Int32Array::new(
            (0..n).map(|_| rng.next() as i32).collect(),
            nulls,
        ))
    } else if rng.below(3) == 0 {
        let (f, a) = array(rng, depth - 1, n);
        Arc::new(StructArray::new(vec![f].into(), vec![a], nulls))
    } else {
        let offsets = OffsetBuffer::<i32>::from_lengths(
            valid.iter().map(|&v| if v { rng.below(4) } else { 0 }),
        );
        let count = offsets.last() as usize;
        let (f, a) = array(rng, depth - 1, count);
        if rng.below(2) == 0 {
            Arc::new(ListArray::new(f, offsets, a, nulls))
        } else {
            let key = Arc::new(Field::new("key", DataType::Int32, false));
            let keys = Arc::new(Int32Array::from_iter_values(0..count as i32));
            let entries = StructArray::new(vec![key, f].into(), vec![keys, a], None);
            let field = Arc::new(Field::new("entries", entries.data_type().clone(), false));
            Arc::new(MapArray::new(field, offsets, entries, nulls, false))
        }
    };
    (
        Arc::new(Field::new("item", a.data_type().clone(), optional)),
        a,
    )
}

struct File {
    metadata: Arc<ParquetMetaData>,
    reader: Arc<SparseChunkReader>,
    levels: FieldLevels,
    bytes: Bytes,
}

impl RowGroups for File {
    fn num_rows(&self) -> usize {
        self.metadata.row_group(0).num_rows() as usize
    }
    fn column_chunks(&self, i: usize) -> ParquetResult<Box<dyn PageIterator>> {
        nested_pages(
            self.reader.clone(),
            self.metadata.clone(),
            0,
            i,
            None,
            0..self.num_rows() as u64,
        )
    }
    fn row_groups(&self) -> Box<dyn Iterator<Item = &RowGroupMetaData> + '_> {
        Box::new(std::iter::once(self.metadata.row_group(0)))
    }
    fn metadata(&self) -> &ParquetMetaData {
        &self.metadata
    }
}

impl File {
    fn write(field: FieldRef, a: ArrayRef, version: WriterVersion, limit: usize) -> Self {
        let batch = RecordBatch::try_new(Arc::new(Schema::new(vec![field])), vec![a]).unwrap();
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_encoding(Encoding::PLAIN)
            .set_writer_version(version)
            .set_data_page_row_count_limit(limit)
            .set_write_batch_size(limit)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), Some(props)).unwrap();
        writer.write(&batch).unwrap();
        let bytes = Bytes::from(writer.into_inner().unwrap());
        let len = bytes.len() as u64;
        let reader =
            Arc::new(SparseChunkReader::from_slices(len, &[(0..len, bytes.clone())]).unwrap());
        let builder = ParquetRecordBatchReaderBuilder::try_new(bytes.clone()).unwrap();
        let metadata = builder.metadata().clone();
        let levels = parquet_to_arrow_field_levels(
            builder.parquet_schema(),
            ProjectionMask::all(),
            Some(builder.schema().fields()),
        )
        .unwrap();
        Self {
            metadata,
            reader,
            levels,
            bytes,
        }
    }

    fn shipped(&self) -> RecordBatch {
        ParquetRecordBatchReader::try_new_with_row_groups(&self.levels, self, self.num_rows(), None)
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
    }

    fn check_headers(&self, version: WriterVersion) -> usize {
        let mut pages = 0;
        for (i, col) in self.metadata.row_group(0).columns().iter().enumerate() {
            let range = col.offset_index_range().unwrap();
            let index =
                decode_offset_index(&self.bytes[range.start as usize..range.end as usize]).unwrap();
            let (start, len) = col.byte_range();
            let spans = indexed_rows(
                index.page_locations(),
                start..start + len,
                self.num_rows() as u64,
            )
            .unwrap();
            let mut reader = self.column_chunks(i).unwrap().next().unwrap().unwrap();
            let mut prefix = Some(0);
            for span in spans {
                let page = reader.get_next_page().unwrap().unwrap();
                let repeated = col.column_descr().max_rep_level() > 0;
                let counts = Counts::page(&page, repeated).unwrap();
                let actual = counts.row_span(prefix).unwrap();
                if repeated && version == WriterVersion::PARQUET_1_0 {
                    assert_eq!(actual, None);
                } else {
                    assert_eq!(actual, Some(span));
                }
                prefix = actual.map(|s| s.end);
                pages += 1;
            }
            assert!(reader.get_next_page().unwrap().is_none());
        }
        pages
    }

    fn decode(&self, col: usize, nodes: &[Node], keep: &RowSet) -> (Vec<Layer>, Vec<i32>) {
        let path = Path::new(nodes).unwrap();
        let mut carry = Carry::default();
        let mut layers: Vec<Layer> = vec![];
        let mut values = vec![];
        let mut entries = 0;
        let mut present = 0;
        let mut reader = self.column_chunks(col).unwrap().next().unwrap().unwrap();
        while let Some(page) = reader.get_next_page().unwrap() {
            assert_eq!(page.encoding(), Encoding::PLAIN);
            let piece = path.decode(&page, carry, keep).unwrap();
            carry = piece.carry;
            entries += page.num_values() as u64;
            present += piece.data.len() as u64 / 4;
            for run in piece.values {
                values.extend(
                    piece.data[run.start * 4..run.end * 4]
                        .as_chunks::<4>()
                        .0
                        .iter()
                        .map(|v| i32::from_le_bytes(*v)),
                );
            }
            if layers.is_empty() {
                layers = piece.layers;
            } else {
                for (l, r) in layers.iter_mut().zip(piece.layers) {
                    l.append(r);
                }
            }
        }
        let counts = Counts::chunk(self.metadata.row_group(0), col).unwrap();
        assert_eq!(counts.entries, entries);
        if let Some(n) = counts.present() {
            assert_eq!(n, present);
        }
        assert_eq!(carry.next_row(), self.num_rows() as u64);
        (layers, values)
    }
}

// Compare every physical path independently, including map keys. Required struct
// fields under null parents can have arbitrary Arrow placeholders.
fn check(
    file: &File,
    keep: &RowSet,
    col: &mut usize,
    path: &mut Vec<(Node, Layer)>,
    f: &Field,
    a: &dyn Array,
    parent: Option<&[bool]>,
) {
    let valid: Vec<_> = (0..a.len())
        .map(|i| a.is_valid(i) && parent.is_none_or(|p| p[i]))
        .collect();
    let opt = f.is_nullable();
    let mut push = |node, offsets: &[i32]| {
        path.push((
            node,
            Layer {
                valid: valid.clone(),
                offsets: offsets.iter().map(|&i| i as u64).collect(),
            },
        ));
    };
    match f.data_type() {
        DataType::List(child) => {
            let list = a.as_list::<i32>();
            push(Node::List(opt), list.value_offsets());
            check(file, keep, col, path, child, list.values().as_ref(), None);
        }
        DataType::Map(child, _) => {
            let map = a.as_map();
            push(Node::Map(opt), map.value_offsets());
            check(file, keep, col, path, child, map.entries(), None);
        }
        DataType::Struct(fields) => {
            push(Node::Struct(opt), &[]);
            for (f, c) in fields.iter().zip(a.as_struct().columns()) {
                check(file, keep, col, path, f, c.as_ref(), Some(&valid));
            }
        }
        DataType::Int32 => {
            push(Node::Leaf(opt), &[]);
            let (nodes, want): (Vec<_>, Vec<_>) = path.iter().cloned().unzip();
            let (layers, values) = file.decode(*col, &nodes, keep);
            assert_eq!(layers, want, "{nodes:?}");
            let ints = a.as_primitive::<Int32Type>();
            let expected: Vec<_> = (0..a.len())
                .filter(|&i| valid[i])
                .map(|i| ints.value(i))
                .collect();
            assert_eq!(values, expected);
            *col += 1;
        }
        _ => unreachable!(),
    }
    path.pop();
}

#[test]
fn generated_files() {
    let cases = std::env::var("LEVEL_CASES").map_or(50, |s| s.parse().unwrap());
    let mut pages = 0;
    let first = std::env::var("SCANDAL_SEED").map_or(0u64, |s| s.parse().unwrap());
    for seed in first..first + cases {
        let mut rng = Rng(seed);
        let depth = 1 + rng.below(4);
        let n = if seed % 100 == 0 { 1000 } else { 17 };
        let (field, a) = array(&mut rng, depth, n);
        let version = rng.pick(&[WriterVersion::PARQUET_1_0, WriterVersion::PARQUET_2_0]);
        let file = File::write(field, a, version, rng.pick(&[1, 3, 9]));
        pages += file.check_headers(version);
        let reference = ParquetRecordBatchReaderBuilder::try_new(file.bytes.clone())
            .unwrap()
            .build()
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        assert_eq!(file.shipped(), reference, "seed {seed}");
        for rate in [0, 1, 500, 999, 1000] {
            let mask = BooleanArray::from_iter((0..n).map(|_| Some(rng.below(1000) < rate)));
            let keep = RowSet::from_indices(
                (0..n)
                    .filter(|&i| mask.value(i))
                    .map(|i| i as u64)
                    .collect(),
            )
            .unwrap();
            let batch = filter_record_batch(&reference, &mask).unwrap();
            check(
                &file,
                &keep,
                &mut 0,
                &mut vec![],
                batch.schema().field(0),
                batch.column(0).as_ref(),
                None,
            );
        }
    }
    eprintln!("{cases} files, {pages} data pages");
}

impl File {
    fn list_batch(&self, keep: &RowSet) -> RecordBatch {
        let (mut layers, values) = self.decode(0, &[Node::List(false), Node::Leaf(false)], keep);
        let offsets = layers
            .remove(0)
            .offsets
            .into_iter()
            .map(|v| i32::try_from(v).unwrap())
            .collect();
        let item = Arc::new(Field::new("item", DataType::Int32, false));
        let list = ListArray::new(
            item,
            OffsetBuffer::new(offsets),
            Arc::new(Int32Array::from(values)),
            None,
        );
        RecordBatch::try_from_iter_with_nullable([("root", Arc::new(list) as ArrayRef, false)])
            .unwrap()
    }
}

fn cpu() -> u64 {
    std::fs::read_to_string("/proc/thread-self/schedstat")
        .unwrap()
        .split_whitespace()
        .next()
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
#[ignore = "run with LEVEL_CPU only through quiet.sh after checking counts"]
fn million() {
    for mean in [1, 8, 64] {
        let n = 1_000_000 / mean;
        let mut rng = Rng(901);
        let mut lengths = Vec::new();
        while lengths.len() + 1 < n {
            let len = rng.below(2 * mean + 1);
            lengths.extend([len, 2 * mean - len]);
        }
        lengths.resize(n, mean);
        let item = Arc::new(Field::new("item", DataType::Int32, false));
        let ints = Arc::new(Int32Array::from_iter_values(0..1_000_000));
        let a = ListArray::new(item, OffsetBuffer::from_lengths(lengths), ints, None);
        let field = Arc::new(Field::new("root", a.data_type().clone(), false));
        let file = File::write(field, Arc::new(a), WriterVersion::PARQUET_2_0, 8192);
        let full = file.shipped();
        for rate in [1, 500, 1000] {
            let mask = BooleanArray::from_iter((0..n).map(|_| Some(rng.below(1000) < rate)));
            let keep = RowSet::from_indices(
                (0..n)
                    .filter(|&i| mask.value(i))
                    .map(|i| i as u64)
                    .collect(),
            )
            .unwrap();
            let selection = (rate == 1).then(|| {
                RowSelection::from_consecutive_ranges(
                    keep.to_runs_vec()
                        .into_iter()
                        .map(|r| r.start as usize..r.end as usize),
                    n,
                )
            });
            let decode = |j| match j {
                0 => file.list_batch(&keep),
                _ if rate == 500 => filter_record_batch(&file.shipped(), &mask).unwrap(),
                _ => ParquetRecordBatchReader::try_new_with_row_groups(
                    &file.levels,
                    &file,
                    n,
                    selection.clone(),
                )
                .unwrap()
                .next()
                .unwrap()
                .unwrap(),
            };
            let want = filter_record_batch(&full, &mask).unwrap();
            for j in 0..2 {
                assert_eq!(decode(j).column(0), want.column(0));
            }
            let entries = file.metadata.row_group(0).column(0).num_values();
            eprintln!(
                "mean {mean}, {rate}/1000: {}/{n} rows, {entries} entries, {} bytes",
                keep.len(),
                file.bytes.len()
            );
            if std::env::var_os("LEVEL_CPU").is_none() {
                continue;
            }
            let samples = if rate == 1 { 20 } else { 5 };
            let mut times = [Vec::new(), Vec::new()];
            for i in 0..5 {
                for j in [i % 2, 1 - i % 2] {
                    let start = cpu();
                    for _ in 0..samples {
                        std::hint::black_box(decode(j));
                    }
                    times[j].push((cpu() - start) / samples);
                }
            }
            for v in &mut times {
                v.sort_unstable();
            }
            eprintln!("new, shipped ns {} {}", times[0][2], times[1][2]);
        }
    }
}
