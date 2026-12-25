//! Random files and queries against the rows that were written.

#[path = "../../scandal-next-parquet/tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::*;
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use scandal_next_vortex::open;
use vortex_array::IntoArray;
use vortex_array::arrays::ChunkedArray;
use vortex_arrow::ArrowSessionExt;
use vortex_btrblocks::BtrBlocksCompressorBuilder;
use vortex_buffer::ByteBufferMut;
use vortex_error::VortexResult;
use vortex_expr::{col, gt, lit};
use vortex_file::{Footer, DeserializeStep, WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings};
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::LayoutRef;
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::table::TableStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_session::VortexSession;

use crate::common::{Rng, column, concat, expected, predicate, same_rows, scan, types};

fn session() -> VortexSession {
    let session = scandal::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    register_default_encodings(&session);
    session
}

fn write(rng: &mut Rng, batch: &RecordBatch, session: &VortexSession) -> VortexResult<Bytes> {
    let schema = Field::new("", DataType::Struct(batch.schema().fields().clone()), false);
    let (mut chunks, mut start) = (vec![], 0);
    while start < batch.num_rows() {
        let len = rng.pick(&[1, 50, 700, 100_000]).min(batch.num_rows() - start);
        chunks.push(session.arrow().from_arrow_array(Arc::new(StructArray::from(batch.slice(start, len))), &schema)?);
        start += len;
    }
    let dtype = chunks[0].dtype().clone();
    let array = ChunkedArray::try_new(chunks, dtype)?.into_array();
    block_on(|handle| async {
        let session = session.clone().with_handle(handle);
        let mut options = session.write_options().disable_editions();
        // Flat chunks without statistics or dictionaries, or what a writer does by default.
        options = options.with_strategy(if rng.below(6) == 0 {
            let flat = || Arc::new(ChunkedLayoutStrategy::new(FlatLayoutStrategy::default()));
            Arc::new(TableStrategy::new(flat(), flat()))
        } else {
            WriteStrategyBuilder::from_session(&session)
                .with_btrblocks_builder(BtrBlocksCompressorBuilder::from_session(&session).disable_editions())
                .with_row_block_size(rng.pick(&[13, 256, 2000]))
                .with_data_block_target_bytes(rng.pick(&[None, Some(500), Some(1 << 20)]))
                .with_dict_max_bytes(rng.pick(&[300, 1 << 20]))
                .build()
        });
        if rng.below(3) == 0 {
            options = options.with_file_statistics(vec![]);
        }
        let mut out = ByteBufferMut::empty();
        options.write(&mut out, array.to_array_stream()).await?;
        Ok(Bytes::copy_from_slice(out.freeze().as_slice()))
    })
}

/// Counts what the writer chose, so that the test says what it has covered.
fn layouts(file: &Bytes, session: &VortexSession, seen: &mut BTreeMap<String, usize>) {
    fn visit(layout: &LayoutRef, seen: &mut BTreeMap<String, usize>) {
        *seen.entry(layout.encoding_id().to_string()).or_default() += 1;
        for child in (0..layout.nslots()).filter_map(|slot| layout.slot(slot).unwrap()) {
            visit(&child, seen);
        }
    }
    let bytes = vortex_buffer::ByteBuffer::from(file.clone());
    let mut reader = Footer::deserializer(bytes, session.clone()).with_size(file.len() as u64);
    let DeserializeStep::Done(footer) = reader.deserialize().unwrap() else { panic!("the file is whole") };
    visit(footer.layout(), seen);
}

#[test]
fn matches_what_was_written() {
    let env = |name: &str, or: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or);
    let session = session();
    let (first, count) = (env("SCANDAL_SEED", 0), env("SCANDAL_CASE_COUNT", 300));
    let (mut skipped, mut away, mut selected, mut seen) = (0, 0, 0, BTreeMap::new());
    let types: Vec<_> = types().into_iter().filter(|dtype| !matches!(dtype, DataType::FixedSizeBinary(_))).collect();
    for seed in first..first + count {
        let mut rng = Rng(seed);
        let rows = rng.pick(&[1, 300, 3000, 6000]);
        let (mut fields, mut columns) = (vec![], vec![]);
        for i in 0..1 + rng.below(4) {
            let (dtype, nullable) = (rng.pick(&types), rng.below(3) > 0);
            columns.push(column(&mut rng, &dtype, rows, nullable));
            fields.push(Field::new(format!("c{i}"), dtype, nullable));
        }
        // Columns that do not compress, so that the others do not all come with the footer.
        for i in 0..if rng.below(2) == 0 { 60_000_usize.div_ceil(rows * 8).min(40) } else { 0 } {
            let noise: Int64Array = (0..rows).map(|_| Some(rng.next() as i64)).collect();
            columns.push(Arc::new(noise));
            fields.push(Field::new(format!("noise{i}"), DataType::Int64, false));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap();
        let file = write(&mut rng, &batch, &session).unwrap();
        layouts(&file, &session, &mut seen);
        for _ in 0..4 {
            let filter = (rng.below(8) > 0).then(|| predicate(&mut rng, &batch, &session, 2));
            let mut projection: Vec<_> = (0..batch.num_columns()).filter(|_| rng.below(3) > 0).collect();
            if projection.is_empty() {
                projection.push(0);
            }
            let context = format!("seed {seed}, filter {filter:?}, projection {projection:?}\n{:?}", batch.schema());
            let want = expected(&batch, filter.as_ref(), &projection, &session);
            let (got, stats) = scan(&mut rng, open, &file, filter.as_ref(), &projection, &session).unwrap_or_else(|e| panic!("{e}\n{context}"));
            let got = concat(got, &want, &session);
            assert_eq!(got.len(), want.len(), "{context}");
            assert!(same_rows(&got, &want), "{context}");
            assert_eq!(stats.bytes_overlapping, 0, "{context}");
            selected += usize::from(want.len() > 0 && want.len() < rows);
            skipped += usize::from(stats.leaves_opened == 0 && filter.is_some());
            away += usize::from(stats.bytes_read > 0);
        }
    }
    println!("{count} files: {selected} selective queries, {skipped} that opened no data, {away} that read after the footer; {seen:?}");
}

#[test]
fn a_nested_struct_fails_only_when_read() {
    let session = session();
    let list = ListArray::from_iter_primitive::<arrow_array::types::Int32Type, _, _>([Some(vec![Some(1)]), None, Some(vec![])]);
    let flat: ArrayRef = Arc::new(Int32Array::from(vec![1, 2, 3]));
    let inner = StructArray::from(vec![(Arc::new(Field::new("x", DataType::Int32, false)), Arc::clone(&flat))]);
    let batch = RecordBatch::try_from_iter([("flat", flat), ("list", Arc::new(list) as ArrayRef), ("inner", Arc::new(inner) as ArrayRef)]).unwrap();
    let file = write(&mut Rng(1), &batch, &session).unwrap();
    let filter = gt(col("flat"), lit(1_i32));
    let (rows, _) = scan(&mut Rng(0), open, &file, Some(&filter), &[0], &session).unwrap();
    assert_eq!(rows.iter().map(|batch| batch.len()).sum::<usize>(), 2);
    let error = scan(&mut Rng(0), open, &file, None, &[2], &session).unwrap_err().to_string();
    assert!(error.contains("a nested struct layout is not supported"), "{error}");
    // A list that is one flat layout is like any other array.
    let (rows, _) = scan(&mut Rng(0), open, &file, None, &[1], &session).unwrap();
    let want = expected(&batch, None, &[1], &session);
    let got = concat(rows, &want, &session);
    assert_eq!(got.as_struct().column(0).as_list::<i32>(), want.as_struct().column(0).as_list::<i32>());
}

#[test]
fn ordered_limit_crosses_file_boundaries() {
    let session = session();
    let mut rng = Rng(1);
    let values: ArrayRef = Arc::new(Int32Array::from_iter_values(0..12));
    let batch = RecordBatch::try_from_iter([("x", values)]).unwrap();
    let files = [(0, 2), (2, 3), (5, 7)].map(|(start, len)| write(&mut rng, &batch.slice(start, len), &session).unwrap());
    let filter = gt(col("x"), lit(2_i32));
    let want = expected(&batch, Some(&filter), &[0], &session).slice(0, 4);
    let (got, _) = common::scan_directory(&mut rng, open, &files, Some(&filter), &[0], Some(4), &session).unwrap();
    let got = concat(got.into_iter().map(|batch| batch.array).collect(), &want, &session);
    assert!(same_rows(&got, &want));
}
