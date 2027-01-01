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
//! The scan against the source batch, on Vortex files.

#[allow(dead_code)]
#[path = "../../scandal-parquet/tests/common/mod.rs"]
mod common;
#[path = "../../scandal-parquet/tests/common/seam.rs"]
mod on_seam;
#[path = "../../scandal/tests/support/shards.rs"]
mod shards;

use std::sync::Arc;

use crate::on_seam::Counts;
use arrow_array::{RecordBatch, StructArray};
use arrow_schema::{DataType, Field, Schema};
use bytes::Bytes;
use scandal_vortex::open;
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
        let len = rng
            .pick(&[1, 50, 700, 100_000])
            .min(batch.num_rows() - start);
        chunks.push(session.arrow().from_arrow_array(
            Arc::new(StructArray::from(batch.slice(start, len))),
            &schema,
        )?);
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
                .with_btrblocks_builder(
                    BtrBlocksCompressorBuilder::from_session(&session).disable_editions(),
                )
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

shards::tests!(a_filter_and_a_projection_match_the_source_batch, 40);

fn a_filter_and_a_projection_match_the_source_batch(seeds: std::ops::Range<u64>) {
    let session = session();
    let (mut total, mut queries, mut selected) = (Counts::default(), 0, 0);
    let types: Vec<_> = types()
        .into_iter()
        .filter(|dtype| !matches!(dtype, DataType::FixedSizeBinary(_)))
        .collect();
    for seed in seeds {
        eprintln!("SCANDAL_SEED={seed}");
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

#[path = "../../scandal/tests/support/shares.rs"]
mod shares;

#[test]
fn shares_match_source() {
    use arrow_array::{ArrayRef, Float64Array, Int64Array, StringArray};
    let session = session();
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from_iter_values(
                (0..9000).map(|x| x * 7919 % 9001),
            )) as ArrayRef,
        ),
        (
            "s",
            Arc::new(StringArray::from_iter(
                (0..9000).map(|x| (x % 5 != 0).then(|| format!("text {}", x % 700))),
            )),
        ),
        (
            "d",
            Arc::new(Float64Array::from_iter_values(
                (0..9000).map(|x| f64::from(x) / 3.0),
            )),
        ),
    ])
    .unwrap();
    for seed in 0..6 {
        let file = write(&mut Rng(seed), &batch, &session).unwrap();
        let plan = common::resolve(
            &open(0, file.len() as u64, &session),
            &file,
            &mut Rng(0),
            &session,
        )
        .unwrap();
        shares::check(
            || Arc::clone(&plan),
            &shares::file(&file),
            &session,
            "k",
            &[0, 1, 2],
            shares::triples(),
        );
    }
}

#[derive(Debug)]
struct Lifetime {
    _token: Arc<()>,
}

impl vortex_session::SessionVar for Lifetime {
    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
    fn as_any_mut(&mut self) -> &mut dyn std::any::Any {
        self
    }
}

#[test]
fn store_keeps_the_plain_schema_but_releases_the_session() -> VortexResult<()> {
    let batch = RecordBatch::try_from_iter([(
        "x",
        Arc::new(arrow_array::Int64Array::from_iter_values(0..32)) as arrow_array::ArrayRef,
    )])?;
    let file = write(&mut Rng(5), &batch, &session())?;
    let store = scandal::values::Store::new(1 << 20);
    let mut reads = 0;
    let mut schema = None;
    for _ in 0..2 {
        let token = Arc::new(());
        {
            let session = session();
            session.register(Lifetime {
                _token: token.clone(),
            });
            let root = open(0, file.len() as u64, &session);
            let plan = scandal::seam::Load::new(
                &root,
                &session,
                &[scandal::plan::Object {
                    name: vec![0],
                    revision: vec![1],
                }],
            )
            .with_store(
                Some(store.clone()),
                scandal::scan::LinkEstimate::LOCAL_DISK,
                Arc::new(|| 0),
                Default::default(),
            )
            .run(
                |span| {
                    reads += 1;
                    let at = span.offset as usize;
                    Ok(vortex_buffer::ByteBuffer::copy_from(
                        &file[at..at + span.len as usize],
                    ))
                },
                || unreachable!(),
            )?;
            assert_eq!(plan.rows(), 32);
            let fields = plan.dtype().as_struct_fields().names().clone();
            let first = schema.get_or_insert_with(|| fields.clone());
            assert!(
                std::ptr::eq(&first[0], &fields[0]),
                "footer schema was parsed again"
            );
            let _ = plan.resident_zones(scandal::plan::FieldOrdinal(0), &session);
        }
        assert_eq!(Arc::strong_count(&token), 1);
        assert_eq!(reads, 1);
    }
    Ok(())
}

#[test]
fn cached_footer_cannot_supply_a_missing_extension() -> VortexResult<()> {
    let batch = RecordBatch::try_from_iter([(
        "day",
        Arc::new(arrow_array::Date32Array::from(vec![1])) as arrow_array::ArrayRef,
    )])?;
    let file = write(&mut Rng(5), &batch, &session())?;
    let read = |session: &VortexSession, store| {
        let root = open(0, file.len() as u64, session);
        scandal::seam::Load::new(
            &root,
            session,
            &[scandal::plan::Object {
                name: vec![0],
                revision: vec![1],
            }],
        )
        .with_store(
            store,
            scandal::scan::LinkEstimate::LOCAL_DISK,
            Arc::new(|| 0),
            Default::default(),
        )
        .run(
            |_| Ok(vortex_buffer::ByteBuffer::from(file.clone())),
            || unreachable!(),
        )
    };
    let bare = VortexSession::empty();
    assert!(read(&bare, None).is_err());
    let store = scandal::values::Store::new(1 << 20);
    read(&session(), Some(Arc::clone(&store)))?;
    assert!(read(&bare, Some(store)).is_err());
    Ok(())
}
