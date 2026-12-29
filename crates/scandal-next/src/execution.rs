//! What a scan holds from the query and learns from its files.
pub mod evaluation;
mod rank;
pub(crate) mod topn;

use std::sync::Arc;

use crate::ledger::Ledger;
use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::condition::{ConditionId, ZoneTable};
use crate::plan::{Plan, Shape};
use crate::query::{BoundQuery, Output};
use crate::scan;
use crate::seam::Bytes;
#[cfg(test)]
use crate::seam::Object;

#[derive(Clone, Copy, PartialEq, Eq, Hash)]
enum Question {
    Summaries,
    Elements,
    Work(Goal),
    Evidence((ConditionId, usize, crate::ledger::Kind)),
}

type Book = rustc_hash::FxHashMap<Question, Ledger>;

/// One kind of work of a cursor. A number is a column, a strip or a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Goal {
    Visible,
    Test(ConditionId),
    Advice,
    Rank,
    Winners,
    Groups,
    Host,
    Reduce(usize, usize),
    Emit(usize),
    Describe,
    Field(usize),
    Open(usize),
    Entries,
    Map((usize, usize)),
}

struct VisitKey {
    col: usize,
    descending: bool,
    nulls_first: bool,
}

pub struct Program {
    plan: Arc<Plan>,
    query: BoundQuery,
    decode: Vec<crate::plan::Decode>,
    dynamic_projection: bool,
    projects_positions: bool,
    membership: Option<evaluation::Membership>,
    // An attained integer bound from a seat, in scalar request order.
    extrema: Vec<arc_swap::ArcSwapOption<vortex_array::scalar::Scalar>>,
    limit: u64,
    order: Vec<VisitKey>,
    // Clone the pristine kernel snapshot for each planner turn.
    ctx: ExecutionCtx,
    rates: Book,
    /// Most rows of a projected batch.
    pub batch: u64,
}

impl Program {
    pub fn new(plan: Arc<Plan>, scan: scan::Query, session: VortexSession) -> VortexResult<Self> {
        let (query, limit) = BoundQuery::bind(plan.dtype(), scan)?;
        let membership = evaluation::Membership::bind(&query);
        let extrema = evaluation::extrema(&query, limit);
        Ok(Self {
            rates: Book::default(),
            plan,
            decode: query.decodes(&session),
            projects_positions: matches!(&query.projection,Some((_,Output::Project(e))) if crate::kernel::project::expr_contains_row_idx(e)),
            dynamic_projection: matches!(&query.projection,Some((_,Output::Project(e))) if crate::condition::is_dynamic(e)),
            query,
            membership,
            extrema,
            limit,
            order: vec![],
            ctx: ExecutionCtx::new(session),

            batch: u64::MAX,
        })
    }
}
