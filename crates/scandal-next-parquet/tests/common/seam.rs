//! Check each reader on the cursor with one and more workers.

#[allow(
    clippy::duplicate_mod,
    reason = "Integration tests share the same source through separate module roots."
)]
#[path = "../../../scandal-next/tests/support/image.rs"]
pub(super) mod image;

use std::sync::Arc;

use bytes::Bytes;
use scandal::plan::FieldOrdinal;
use scandal_next::counters;
use scandal_next::fields::Path;
use scandal_next::plan::{Directory, Plan};
use scandal_next::scan::{Query, Wanted};
use vortex_array::ArrayRef;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::Expression;
use vortex_session::VortexSession;

use crate::common::{Open, Rng, resolve};

#[derive(Clone, Copy, Debug, Default)]
pub struct Counts {
    pub reads: u64,
    pub bytes: u64,
    pub decodes: u64,
}

impl std::ops::AddAssign for Counts {
    fn add_assign(&mut self, other: Self) {
        (self.reads, self.bytes, self.decodes) = (
            self.reads + other.reads,
            self.bytes + other.bytes,
            self.decodes + other.decodes,
        );
    }
}

/// The batches in the order of their rows, and what the run did. Reads land one at a time, in an
/// order that `rng` gives, or each when it is issued.
#[allow(dead_code)]
pub fn scan(
    rng: &mut Rng,
    open: Open,
    file: &Bytes,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    let at_once = rng.below(2) == 0;
    ordered(rng, open, file, filter, projection, session, at_once)
}

pub fn ordered(
    rng: &mut Rng,
    open: Open,
    file: &Bytes,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
    at_once: bool,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    measured(
        &mut vec![],
        Some(at_once),
        rng,
        open,
        file,
        filter,
        projection,
        session,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep the inputs to a single turn explicit."
)]
pub fn measured(
    fetched: &mut Vec<std::ops::Range<u64>>,
    at_once: Option<bool>,
    rng: &mut Rng,
    open: Open,
    file: &Bytes,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    let footer = open(0, file.len() as u64, session);
    // The type of the table, as if from a catalog.
    let dtype = resolve(&footer, file, rng, session)?.dtype().clone();
    let plan = Arc::new(Directory::plan(
        dtype,
        vec![open(0, file.len() as u64, session)],
    ));
    run_plan(
        rng, plan, file, filter, projection, session, at_once, fetched,
    )
}

#[allow(dead_code)]
pub fn on(
    rng: &mut Rng,
    plan: Arc<Plan>,
    file: &Bytes,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
    at_once: bool,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    run_plan(
        rng,
        plan,
        file,
        filter,
        projection,
        session,
        Some(at_once),
        &mut vec![],
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "Keep the inputs to a single turn explicit."
)]
fn run_plan(
    rng: &mut Rng,
    plan: Arc<Plan>,
    file: &Bytes,
    filter: Option<&Expression>,
    projection: &[usize],
    session: &VortexSession,
    at_once: Option<bool>,
    fetched: &mut Vec<std::ops::Range<u64>>,
) -> VortexResult<(Vec<ArrayRef>, Counts)> {
    let dtype = plan.dtype().clone();
    let at_once = at_once.unwrap_or_else(|| rng.below(2) == 0);
    let mut order = Rng(rng.next());
    let mut first = None;
    for workers in [1, 2, 8, 32] {
        let query = Query {
            rows: None,
            filter: filter.map(|filter| filter.bind(&dtype)).transpose()?,
            emit: Path::project(
                &dtype,
                projection
                    .iter()
                    .map(|&field| FieldOrdinal(field).into())
                    .collect(),
            )?,
            ordered: true,
            wanted: Wanted::All,
        };
        let mut landed = vec![];
        let mut pick = |flying: usize| order.below(flying);
        let setup = image::Setup {
            sources: image::one(b"file"),
            workers,
            pick: if at_once { None } else { Some(&mut pick) },
            ..Default::default()
        };
        counters::start(|| 0);
        let mut answer = image::scan(plan.clone(), query, session, setup, |name, span| {
            assert_eq!(name.name.as_slice(), b"file");
            landed.push(span.clone());
            Ok(ByteBuffer::from(
                file.slice(span.start as usize..span.end as usize),
            ))
        })?;
        let counts = Counts {
            reads: answer.reads,
            bytes: answer.bytes,
            decodes: counters::take().decodes,
        };
        answer.batches.sort_by_key(|batch| batch.sequence);
        let rows: Vec<u64> = answer
            .batches
            .iter()
            .flat_map(|batch| batch.positions())
            .collect();
        let batches: Vec<_> = answer
            .batches
            .into_iter()
            .map(|batch| batch.array)
            .collect();
        let Some((_, _, expected, want, _)) = &first else {
            let array = batches
                .iter()
                .map(|a| crate::common::arrow(a.clone(), session))
                .collect::<Vec<_>>();
            first = Some((batches, counts, rows, array, fetched.extend(landed)));
            continue;
        };
        assert_eq!(&rows, expected, "workers {workers}");
        let got = batches
            .iter()
            .map(|a| crate::common::arrow(a.clone(), session))
            .collect::<Vec<_>>();
        let joined = |parts: &[arrow_array::ArrayRef]| parts.iter().map(|a| a.len()).sum::<usize>();
        assert_eq!(joined(&got), joined(want), "workers {workers}");
        if !got.is_empty() {
            let all = |parts: &[arrow_array::ArrayRef]| {
                arrow_select::concat::concat(&parts.iter().map(|a| a.as_ref()).collect::<Vec<_>>())
                    .unwrap()
            };
            let (a, b) = (all(&got), all(want));
            assert!(
                a.as_ref() == b.as_ref() || crate::common::same_rows(&a, &b),
                "workers {workers}"
            );
        }
    }
    let (batches, counts, ..) = first.unwrap();
    Ok((batches, counts))
}
