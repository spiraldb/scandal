//! The lattice on the serial runner of the seam against the present engine, on Vortex files.

#[allow(dead_code)]
#[path = "../../scandal-next-parquet/tests/common/mod.rs"]
mod common;
#[path = "../../scandal-next-parquet/tests/common/seam.rs"]
mod on_seam;

use std::sync::Arc;

use arrow_array::{RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use scandal_next::seam::core::serial::Counts;
use scandal_next_vortex::open;
use vortex_array::IntoArray;
use vortex_array::arrays::ChunkedArray;
use vortex_arrow::ArrowSessionExt;
use vortex_btrblocks::BtrBlocksCompressorBuilder;
use vortex_buffer::ByteBufferMut;
use vortex_error::VortexResult;
use vortex_file::{WriteOptionsSessionExt, WriteStrategyBuilder, register_default_encodings};
use vortex_io::runtime::single::block_on;
use vortex_io::session::{RuntimeSession, RuntimeSessionExt};
use vortex_layout::layouts::chunked::writer::ChunkedLayoutStrategy;
use vortex_layout::layouts::flat::writer::FlatLayoutStrategy;
use vortex_layout::layouts::table::TableStrategy;
use vortex_session::VortexSession;

use crate::common::{Rng, column, concat, expected, predicate, same_rows, types};

fn session() -> VortexSession {
    let session = scandal::session::new_scan_session().with::<RuntimeSession>();
    vortex_layout::initialize(&session);
    register_default_encodings(&session);
    session
}

/// Flat chunks without statistics or dictionaries, or what a writer does by default.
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
        let mut out = ByteBufferMut::empty();
        options.write(&mut out, array.to_array_stream()).await?;
        Ok(Bytes::copy_from_slice(out.freeze().as_slice()))
    })
}

#[test]
fn a_filter_and_a_projection_return_the_rows_of_the_present_engine() {
    let env = |name: &str, or: u64| std::env::var(name).ok().and_then(|v| v.parse().ok()).unwrap_or(or);
    let session = session();
    let mut baseline = on_seam::Present::default();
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
        let file = write(&mut rng, &batch, &session).unwrap();
        for _ in 0..4 {
            let filter = (rng.below(8) > 0).then(|| predicate(&mut rng, &batch, &session, 2));
            let mut projection: Vec<_> = (0..batch.num_columns()).filter(|_| rng.below(3) > 0).collect();
            if projection.is_empty() { projection.push(0); }
            let context = format!("seed {seed}, filter {filter:?}, projection {projection:?}\n{:?}", batch.schema());
            let want = expected(&batch, filter.as_ref(), &projection, &session);
            let (present,got,counts) = on_seam::compare(&mut baseline,seed,&mut rng,open,&file,
                filter.as_ref(),&projection,&session).unwrap_or_else(|e| panic!("{e}\n{context}"));
            let (present, got) = (concat(present, &want, &session), concat(got, &want, &session));
            assert_eq!(got.len(), present.len(), "{context}");
            assert!(same_rows(&got, &present) && same_rows(&got, &want), "{context}");
            (total.reads, total.bytes, total.recipes, total.hits) = (total.reads + counts.reads, total.bytes + counts.bytes, total.recipes + counts.recipes, total.hits + counts.hits);
            (total.regions, total.laid, total.asked) = (total.regions + counts.regions, total.laid + counts.laid, total.asked + counts.asked);
            (queries, selected) = (queries + 1, selected + usize::from(want.len() > 0 && want.len() < rows));
        }
    }
    println!("{queries} queries, {selected} selective: {total:?} {baseline:?}");
}

#[path = "../../scandal-next/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_the_older_core() {
    use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray};
    let session = session();
    let batch = RecordBatch::try_from_iter([
        ("k", Arc::new(Int64Array::from_iter_values((0..9000).map(|x| x * 7919 % 9001))) as ArrayRef),
        ("s", Arc::new(StringArray::from_iter((0..9000).map(|x| (x % 5 != 0).then(|| format!("text {}", x % 700)))))),
        ("d", Arc::new(Float64Array::from_iter_values((0..9000).map(|x| f64::from(x) / 3.0)))),
    ]).unwrap();
    for seed in 0..6 {
        let file = write(&mut Rng(seed), &batch, &session).unwrap();
        let plan = common::resolve(&open(0, file.len() as u64, &session), &file, &mut Rng(0), &session).unwrap();
        shares::check(|| Arc::clone(&plan), &shares::file(&file), &session, "k", &[0, 1, 2]);
    }
}
