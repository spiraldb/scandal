//! Work after resolving the footer. Expected rows come from Arrow slices.
#[allow(
    clippy::duplicate_mod,
    reason = "Integration tests share the same source through separate module roots."
)]
#[path = "../../../scandal-next/tests/support/image.rs"]
mod image;

use std::sync::Arc;

use arrow_array::{ArrayRef, Int32Array, ListArray, RecordBatch, StructArray, types::Int32Type};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use scandal::FieldOrdinal;
use scandal_next::counters;
use scandal_next::fields::Path;
use scandal_next::scan::{Query, Wanted};
use vortex_buffer::ByteBuffer;
use vortex_expr::{col, gt_eq, lit};
use vortex_session::VortexSession;

use crate::common::{Open, Rng, concat, expected, resolve, same_rows};

pub fn data(rng: &mut Rng, n: usize) -> RecordBatch {
    let id = Arc::new(Int32Array::from_iter_values(0..n as i32)) as ArrayRef;
    let lists = ListArray::from_iter_primitive::<Int32Type, _, _>((0..n).map(|_| {
        (rng.below(5) > 0).then(|| {
            (0..rng.below(9))
                .map(|_| (rng.below(4) > 0).then(|| rng.next() as i32))
                .collect::<Vec<_>>()
        })
    }));
    let x = Int32Array::from_iter((0..n).map(|_| (rng.below(4) > 0).then(|| rng.next() as i32)));
    let fields = vec![
        Arc::new(Field::new("x", DataType::Int32, true)),
        Arc::new(Field::new("y", DataType::Int32, false)),
    ];
    let flags = (0..n).map(|_| rng.below(4) > 0).collect::<Vec<_>>();
    let points = StructArray::new(
        fields.into(),
        vec![Arc::new(x), id.clone()],
        Some(flags.into()),
    );
    RecordBatch::try_from_iter_with_nullable([
        ("l", Arc::new(lists) as ArrayRef, true),
        ("s", Arc::new(points), true),
        ("id", id, false),
    ])
    .unwrap()
}

pub fn projections(
    open: Open,
    file: &Bytes,
    batch: &RecordBatch,
    session: &VortexSession,
    seed: u64,
    rng: &mut Rng,
    measure: bool,
) {
    if measure {
        let plan = resolve(
            &open(0, file.len() as u64, session),
            file,
            &mut Rng(seed),
            session,
        )
        .unwrap();
        shares::lists(
            plan,
            file,
            session,
            "l",
            crate::common::list_source(batch, session),
        );
    }
    let work = [&[0][..], &[1], &[0, 1, 2], &[2]].map(|p| {
        let first = if measure {
            0
        } else {
            rng.below(batch.num_rows() + 1)
        };
        check(open, file, batch, session, seed, p, first)
    });
    if measure {
        let [list, pair, all, id] = work;
        eprintln!("seed {seed}, list {list:?}, struct {pair:?}, all {all:?}, id {id:?}");
        for part in [id, list, pair] {
            assert!(
                part[0] <= all[0] && part[1] < all[1] && part[2] < all[2],
                "{work:?}"
            );
        }
    }
}

pub fn check(
    open: Open,
    file: &Bytes,
    batch: &RecordBatch,
    session: &VortexSession,
    seed: u64,
    projection: &[usize],
    first: usize,
) -> [u64; 3] {
    let plan = resolve(
        &open(0, file.len() as u64, session),
        file,
        &mut Rng(seed),
        session,
    )
    .unwrap();
    let fields = projection.iter().map(|&i| FieldOrdinal(i).into()).collect();
    let query = Query {
        rows: None,
        ordered: true,
        wanted: Wanted::All,
        filter: (first != 0).then(|| {
            gt_eq(col("id"), lit(first as i32))
                .bind(plan.dtype())
                .unwrap()
        }),
        emit: Path::project(plan.dtype(), fields).unwrap(),
    };
    counters::start(|| 0);
    let setup = image::Setup {
        sources: image::one(b"file"),
        ..Default::default()
    };
    let out = image::scan(plan, query, session, setup, |_, span| {
        Ok(ByteBuffer::from(
            file.slice(span.start as usize..span.end as usize),
        ))
    })
    .unwrap_or_else(|e| panic!("seed {seed}, {projection:?}: {e:?}"));
    let got = out.batches.into_iter().map(|b| b.array).collect();
    let want = expected(
        &batch.slice(first, batch.num_rows() - first),
        None,
        projection,
        session,
    );
    let got = concat(got, &want, session);
    assert!(
        got.as_ref() == want.as_ref() || same_rows(&got, &want),
        "seed {seed}, {projection:?} from {first}: {got:?} vs {want:?}"
    );
    [out.reads, out.bytes, counters::take().decodes]
}

#[allow(
    clippy::duplicate_mod,
    reason = "Shared fixtures also compile under other integration test roots."
)]
#[allow(dead_code)]
#[path = "../../../scandal-next/tests/support/shares.rs"]
mod shares;
