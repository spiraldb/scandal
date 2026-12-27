//! What a cursor scan holds from the query and learns from its files.
pub mod cursor;
mod rank;

use std::sync::Arc;

use arc_swap::ArcSwap;
use vortex_array::ExecutionCtx;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_session::VortexSession;

use crate::condition::{ConditionId, ZoneTable};
use crate::plan::{Plan, Shape};
use crate::query::{BoundQuery, Output};
use crate::scan;
pub use crate::seam::{Bytes, Engine, Object};

type Book = crate::ledger::Rates<Goal>;

/// One kind of work of a cursor, and the key of its price. A number is a column, a strip or a turn.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum Goal {
    Visible(usize), Test(ConditionId), Advice(ConditionId), Rank, Groups, Reduce(usize), Emit(usize), Describe, Open(usize), Entries,
}

pub struct Lattice {
    plan: Arc<Plan>,
    query: BoundQuery,
    limit: u64,
    order: Option<(crate::fields::Path, bool)>,
    fetch: Option<u64>,
    // Clone the pristine kernel snapshot for each planner turn.
    ctx: ExecutionCtx,
    rates: ArcSwap<Book>,
    /// Most rows of a projected batch.
    pub batch: u64,
    pub sources: Vec<Object>,
}

impl Lattice {
    pub fn new(plan: Arc<Plan>, scan: scan::Query, session: VortexSession) -> VortexResult<Self> {
        let (query, limit) = BoundQuery::bind(plan.dtype(), scan, &session)?;
        Ok(Self { plan, query, limit, order: None, fetch: None, ctx: ExecutionCtx::new(session),
            rates: Default::default(), batch: u64::MAX, sources: vec![] })
    }

    /// What of the query a cursor does not do yet.
    fn gap(&self) -> Option<&'static str> {
        if self.query.expands() { return Some("unnest") }
        if self.query.conditions.iter().any(|c| c.can_fail()) { return Some("fallible test") }
        self.query.columns.iter().any(|f| f.dtype.is_list() || f.dtype.is_fixed_size_list()).then_some("list")
    }

    /// The device knows an object by the number that the host gave it. A plan may only repeat that.
    fn listed(&self, plan: &Plan) -> VortexResult<()> {
        let known = plan.objects().iter().all(|(n, object)| self.sources.get(*n as usize) == Some(object));
        vortex_ensure!(known, "the cursor has no objects that a plan lists yet");
        Ok(())
    }

    /// Prefer the best rows for the host's heap on an unordered scan, once it can give a bound.
    fn top_k(&mut self, heap: scan::TopK) {
        if heap.fetch > 0 && self.query.conditions.iter().any(|c| c.is_advice()) {
            self.order = Some((heap.field.into(), heap.descending));
            self.fetch = Some(heap.fetch);
        }
    }
}
