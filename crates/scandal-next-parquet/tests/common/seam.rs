//! A query on the serial runner of the seam, with the naive frontier, for the readers of any format.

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
    run(rng, open, file, filter, projection, session, at_once, false)
}

/// The query on reads that land when issued, with validity read as a plan of its own and with
/// every column under a validity read from its joined plan, as the present engine reads it. The
/// two take turns `rounds` times; the last number of each is how long its thread ran in all of
/// them. The kernel counts that in ticks, so one round says little.
#[allow(dead_code)]
pub fn paired(
    open: Open, file: &Bytes, filter: Option<&Expression>, projection: &[usize], session: &VortexSession, rounds: usize,
) -> VortexResult<[(Vec<ArrayRef>, Counts, u64); 2]> {
    let mut total = [0_u64; 2];
    let mut once = |joined: bool| -> VortexResult<_> {
        let start = ran();
        let (batches, counts) = run(&mut Rng(0), open, file, filter, projection, session, true, joined)?;
        total[usize::from(joined)] += ran() - start;
        Ok((batches, counts))
    };
    let (mut apart, mut joined) = (once(false)?, once(true)?);
    // Who goes first changes each round, so that neither always finds the other's bytes warm.
    for round in 1..rounds {
        if round % 2 == 1 { joined = once(true)?; }
        apart = once(false)?;
        if round % 2 == 0 { joined = once(true)?; }
    }
    Ok([(apart.0, apart.1, total[0]), (joined.0, joined.1, total[1])])
}

/// The nanoseconds this thread has run by the kernel's count, without its waits for a core.
fn ran() -> u64 {
    let stat = std::fs::read_to_string("/proc/thread-self/schedstat").unwrap_or_default();
    stat.split_whitespace().next().and_then(|ns| ns.parse().ok()).unwrap_or(0)
}

#[allow(clippy::too_many_arguments)]
fn run(
    rng: &mut Rng, open: Open, file: &Bytes, filter: Option<&Expression>, projection: &[usize],
    session: &VortexSession, at_once: bool, joined: bool,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    let footer = open(0, file.len() as u64, session);
    // The type of the table, as if from a catalog.
    let dtype = resolve(&footer, file, rng, session)?.dtype().clone();
    let query = Query {
        filter: filter.map(|filter| filter.bind(&dtype)).transpose()?,
        emit: Path::project(&dtype, projection.iter().map(|&field| FieldOrdinal(field).into()).collect())?,
        ordered: true,
        wanted: Wanted::All,
    };
    let plan = Arc::new(Directory::plan(dtype, vec![open(0, file.len() as u64, session)]));
    let object = Object { name: b"file".to_vec(), revision: b"0".to_vec() };
    let frontier = Naive::open(b"table", plan, vec![object], query, session.clone())?;
    let frontier = if joined { frontier.joined() } else { frontier };
    let mut ranges = vec![];
    let mut fetch = |_: Name<'_>, span: &Span| {
        ranges.push(span.bytes.clone());
        Ok(Buffer(ByteBuffer::from(file.slice(span.bytes.start as usize..span.bytes.end as usize))))
    };
    let mut order = Rng(rng.next());
    let mut pick = |flying: usize| order.below(flying);
    let serial = Serial::<Engine> { fetch: &mut fetch, pick: if at_once { None } else { Some(&mut pick) }, clock: &|| 0 };
    let outcome = serial.run(&frontier).map_err(|broken| vortex_err!("{broken:?}"))?;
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
