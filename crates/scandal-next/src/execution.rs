//! What a scan holds from the query and learns from its files.
pub mod evaluation;
mod rank;
pub(crate) mod topn;

use std::sync::Arc;

use arc_swap::ArcSwap;
use vortex_array::ExecutionCtx;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::condition::{ConditionId, ZoneTable};
use crate::plan::{Plan, Shape};
use crate::query::{BoundQuery, Output};
use crate::scan;
#[cfg(test)]
use crate::seam::Object;
use crate::seam::{Bytes, ScanTypes};

type Book = crate::ledger::Rates<Goal>;

/// One kind of work of a cursor, and the key of its price. A number is a column, a strip or a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Goal {
    Visible(usize),
    Test(ConditionId),
    Advice(ConditionId),
    Rank,
    Winners,
    Groups,
    Reduce(usize, usize),
    Emit(usize),
    Describe,
    Field(usize),
    Open(usize),
    Entries,
    Map,
}

struct VisitKey {
    col: usize,
    descending: bool,
    nulls_first: bool,
}

pub struct Program {
    plan: Arc<Plan>,
    query: BoundQuery,
    membership: Option<evaluation::Membership>,
    // An attained integer bound from a seat, in scalar request order.
    extrema: Vec<arc_swap::ArcSwapOption<vortex_array::scalar::Scalar>>,
    limit: u64,
    order: Vec<VisitKey>,
    fetch: Option<u64>,
    // Clone the pristine kernel snapshot for each planner turn.
    ctx: ExecutionCtx,
    rates: ArcSwap<Book>,
    /// Most rows of a projected batch.
    pub batch: u64,
}

impl Program {
    pub fn new(plan: Arc<Plan>, scan: scan::Query, session: VortexSession) -> VortexResult<Self> {
        let (query, limit) = BoundQuery::bind(plan.dtype(), scan, &session)?;
        let membership = evaluation::Membership::bind(&query, &session);
        let extrema = evaluation::extrema(&query, limit);
        Ok(Self {
            plan,
            query,
            membership,
            extrema,
            limit,
            order: vec![],
            fetch: None,
            ctx: ExecutionCtx::new(session),
            rates: Default::default(),
            batch: u64::MAX,
        })
    }

    fn top_k(&mut self, heap: scan::TopK) {
        if heap.fetch > 0 && self.query.conditions.iter().any(|c| c.is_advice())
            && let Some(col) = self.query.columns.iter().position(|f| f.path[..] == [heap.field])
        {
            self.order.push(VisitKey { col, descending: heap.descending, nulls_first: false });
            self.fetch = Some(heap.fetch);
        }
    }
}
