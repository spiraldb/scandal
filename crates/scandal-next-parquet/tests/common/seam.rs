//! Compare the same naive frontier on Serial and threaded workers for every reader.

#[path = "../../../scandal-next-core/tests/driver/mod.rs"]
mod driver;
use std::sync::Arc;

use bytes::Bytes;
use scandal::plan::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::plan::Directory;
use scandal_next::scan::{Query, Wanted};
use scandal_next::seam::core::serial::{Counts, Serial};
use scandal_next::seam::core::{Name, Span};
use scandal_next::seam::{Bytes as Buffer, Engine, Naive, Object};
use vortex_array::ArrayRef;
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::Expression;
use vortex_session::VortexSession;

use crate::common::{Open, Rng, resolve};

/// The batches in the order of their rows, and what the run did. Reads land one at a time, in an
/// order that `rng` gives, or each when it is issued.
#[allow(dead_code)]
pub fn scan(
    rng: &mut Rng, open: Open, file: &Bytes, filter: Option<&Expression>, projection: &[usize], session: &VortexSession,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    let at_once = rng.below(2) == 0;
    ordered(rng, open, file, filter, projection, session, at_once)
}

pub fn ordered(
    rng: &mut Rng, open: Open, file: &Bytes, filter: Option<&Expression>, projection: &[usize],
    session: &VortexSession, at_once: bool,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    let footer = open(0, file.len() as u64, session);
    // The type of the table, as if from a catalog.
    let dtype = resolve(&footer, file, rng, session)?.dtype().clone();
    let query = Query {
        rows: None,
        filter: filter.map(|filter| filter.bind(&dtype)).transpose()?,
        emit: Path::project(&dtype, projection.iter().map(|&field| FieldOrdinal(field).into()).collect())?,
        ordered: true,
        wanted: Wanted::All,
    };
    let plan = Arc::new(Directory::plan(dtype, vec![open(0, file.len() as u64, session)]));
    let object = Object { name: b"file".to_vec(), revision: b"0".to_vec() };
    let frontier = Naive::open(b"table", plan, vec![object], query, session.clone())?;
    let mut ranges = vec![];
    let mut fetch = |_: Name<'_>, span: &Span| {
        ranges.push(span.bytes.clone());
        Ok(Buffer(ByteBuffer::from(file.slice(span.bytes.start as usize..span.bytes.end as usize))))
    };
    let mut order = Rng(rng.next());
    let mut pick = |flying: usize| order.below(flying);
    let serial = Serial::<Engine> { fetch: &mut fetch, pick: if at_once { None } else { Some(&mut pick) }, clock: &|| 0 };
    let outcome = serial.run(&frontier).map_err(|broken| vortex_err!("{broken:?}"))?;
    for workers in [1,2,8,32] {
        let (actual,bytes,recipes) = driver::run_order(&frontier,workers,!at_once,|name,span| {
            assert_eq!(name,Name { object: b"file",revision: b"0" });
            Ok(Buffer(ByteBuffer::from(file.slice(span.bytes.start as usize..span.bytes.end as usize))))
        });
        assert_eq!((bytes,recipes),(outcome.counts.bytes,outcome.counts.recipes),"workers {workers}");
        assert_eq!(actual.len(),outcome.batches.len());
        for (got,want) in actual.iter().zip(&outcome.batches) {
            let (got,want) = (got.as_ref().unwrap(),want.as_ref().unwrap());
            assert_eq!(got.rows,want.rows);
            let a = crate::common::arrow(got.value.downcast_ref::<ArrayRef>().unwrap().clone(),session);
            let b = crate::common::arrow(want.value.downcast_ref::<ArrayRef>().unwrap().clone(),session);
            assert!(a.as_ref() == b.as_ref() || crate::common::same_rows(&a, &b), "workers {workers}");
        }
    }
    ranges.sort_by_key(|r| r.start);
    assert!(ranges.windows(2).all(|w| w[0].end <= w[1].start));
    let mut batches = vec![];
    for batch in outcome.batches {
        match batch {
            Ok(batch) => batches.push(batch.value.downcast_ref::<ArrayRef>().ok_or_else(|| vortex_err!("a batch holds no array"))?.clone()),
            Err(failure) => vortex_bail!("{failure:?}"),
        }
    }
    Ok((batches, outcome.counts))
}
