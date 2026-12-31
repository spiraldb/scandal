use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::{Cell, ColumnPlan, Count, Plan, Span, Step};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

fn delete_positions(span: Span) -> Cell<RowSet> {
    Cell::read(span, |bytes| {
        let text = std::str::from_utf8(bytes).map_err(|e| vortex_err!("bad delete file: {e}"))?;
        let rows = text
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|l| {
                l.trim()
                    .parse::<u64>()
                    .map_err(|e| vortex_err!("bad row position: {e}"))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let set = RowSet::from_indices(rows)?;
        let weight = set.memory_bytes();
        Ok(Step::Ready(set, weight))
    })
}

pub(crate) struct Deletes {
    pub span: Span,
    pub count: u64,
}

impl Deletes {
    pub fn live_count(&self, rows: u64, count: Count) -> VortexResult<Count> {
        vortex_ensure!(self.count <= rows, "delete count exceeds rows");
        Ok(count.deleting(self.count, self.count))
    }

    pub fn apply(&self, file: Arc<Plan>, session: &VortexSession) -> VortexResult<Arc<Plan>> {
        let flags = ColumnPlan::checked_flags(
            file.rows(),
            delete_positions(self.span),
            Some(self.count),
            session,
        )?;
        Ok(Arc::new(Plan::deletes_over_exact(file, Arc::new(flags))?))
    }
}
