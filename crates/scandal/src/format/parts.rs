//! [`PlanPart`]: a plan expanded piece by piece, each piece placed in the plan's row domain.
//!
//! A table is one row domain however many objects hold it: a [`super::Directory`]'s files sit at
//! the prefix sums of their row counts, an Iceberg table's data files at the prefix sums of their
//! manifest record counts. Expanding for a request prunes, so the expanded plan's own rows no
//! longer say where each piece came from; the parts do. A host that addresses the table's rows
//! (row addresses, row-ranged indexes, sorted runs) expands into parts and works in the table's
//! row domain, never with the objects behind it.

use std::ops::Range;
use std::sync::Arc;

use futures::{StreamExt as _, TryStreamExt as _, stream};
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::ScanRequest;
use crate::io::IoScheduler;
use crate::plan::{IoCx, LazyNode, Plan};

/// The plan of one piece of a node's rows, as [`LazyNode::expand_parts`] planned it.
#[derive(Clone, Debug)]
pub struct PlanPart {
    /// The node's rows the piece holds, before the request pruned any.
    pub rows: Range<u64>,
    /// The piece's plan: all of `rows` under [`super::ScanNeeds::row_address`], otherwise
    /// possibly fewer, or none ([`Plan::Empty`]) when the request pruned the whole piece.
    pub plan: Arc<Plan>,
}

impl PlanPart {
    /// The whole of `plan`, a piece of `rows` rows starting at row 0.
    #[must_use]
    pub fn whole(plan: Arc<Plan>, rows: u64) -> Self {
        Self {
            rows: 0..rows,
            plan,
        }
    }

    /// `parts` as one plan of type `dtype`: their plans concatenated in row order, those that
    /// planned no rows dropped.
    #[must_use]
    pub fn into_plan(parts: Vec<Self>, dtype: &DType) -> Arc<Plan> {
        let mut children: Vec<Arc<Plan>> = parts
            .into_iter()
            .map(|part| part.plan)
            .filter(|plan| !plan.is_proven_empty())
            .collect();
        match children.len() {
            0 => Arc::new(Plan::Empty {
                dtype: dtype.clone(),
            }),
            1 => children.remove(0),
            _ => Arc::new(Plan::Concat {
                row_count: children.iter().map(|child| child.row_count()).sum(),
                dtype: children[0].dtype().clone(),
                children,
            }),
        }
    }
}

impl Plan {
    /// This plan expanded for `request` in parts placed in its row domain: a lazy root's parts
    /// ([`LazyNode::expand_parts`]), or each child of a root concatenation expanded into its own
    /// parts at the prefix sum of the children's rows, at most `concurrency` at a time, each on
    /// its own I/O session of `io`'s scheduler. Any other plan is one part; an empty one none.
    pub async fn expand_parts(
        self: &Arc<Self>,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
        concurrency: usize,
    ) -> VortexResult<Vec<PlanPart>> {
        match self.as_ref() {
            Self::Lazy(node) => node.expand_parts(request, io).await,
            Self::Empty { .. } => Ok(Vec::new()),
            Self::Concat { children, .. } => {
                let scheduler = Arc::clone(io.scheduler());
                if request.deletes.is_some() {
                    vortex_error::vortex_bail!(
                        "attach file-relative deletes before concatenating files"
                    );
                }
                let mut start = 0_u64;
                let placed: Vec<(Arc<Self>, u64)> = children
                    .iter()
                    .map(|child| {
                        let at = start;
                        start += child.row_count();
                        (Arc::clone(child), at)
                    })
                    .collect();
                expand_placed(placed, request, &scheduler, concurrency).await
            }
            _ => Ok(vec![PlanPart::whole(Arc::clone(self), self.row_count())]),
        }
    }

    /// Expands the pieces holding `rows` in the original physical row domain. When the
    /// node cannot locate every row exactly, or the request permits pruning, use
    /// ordinary whole-plan expansion. File-owned deletes remain with their nodes.
    /// Parent-relative deletes require an explicit mapping into each addressed file.
    pub async fn expand_addressed_parts(
        self: &Arc<Self>,
        rows: &[u64],
        request: &ScanRequest,
        io: &mut IoCx<'_>,
        concurrency: usize,
    ) -> VortexResult<Vec<PlanPart>> {
        if request.deletes.is_some() {
            vortex_error::vortex_bail!("addressed expansion requires file-relative deletes");
        }
        if request.needs.row_address
            && let Self::Lazy(node) = self.as_ref()
            && let Some(parts) = node.locate_rows(rows)
        {
            let placed = parts
                .into_iter()
                .map(|part| (part.plan, part.rows.start))
                .collect();
            return expand_placed(placed, request, io.scheduler(), concurrency).await;
        }
        self.expand_parts(request, io, concurrency).await
    }

    /// This plan with its lazy root, or each lazy child of its root concatenation, expanded for
    /// `request` now, at most `concurrency` at a time, each on its own I/O session of `io`'s
    /// scheduler; children that expand to no rows are dropped.
    ///
    /// For a host that wants every file planned before the scan starts (to split the plan
    /// among partitions, say) rather than as workers reach each.
    pub async fn expand_files(
        self: &Arc<Self>,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
        concurrency: usize,
    ) -> VortexResult<Arc<Self>> {
        match self.as_ref() {
            Self::Lazy(node) => node.expand(request, io).await,
            Self::Concat { dtype, .. } => Ok(PlanPart::into_plan(
                self.expand_parts(request, io, concurrency).await?,
                dtype,
            )),
            _ => Ok(Arc::clone(self)),
        }
    }
}

async fn expand_placed(
    placed: Vec<(Arc<Plan>, u64)>,
    request: &ScanRequest,
    scheduler: &Arc<IoScheduler>,
    concurrency: usize,
) -> VortexResult<Vec<PlanPart>> {
    let expanded: Vec<Vec<PlanPart>> = stream::iter(placed)
        .map(|(child, start)| expand_child(child, start, request.clone(), Arc::clone(scheduler)))
        .buffered(concurrency.max(1))
        .try_collect()
        .await?;
    Ok(expanded.into_iter().flatten().collect())
}

/// `child`, starting at row `start` of its parent, expanded into parts for `request` on its own
/// session of `scheduler` when lazy.
async fn expand_child(
    child: Arc<Plan>,
    start: u64,
    request: ScanRequest,
    scheduler: Arc<IoScheduler>,
) -> VortexResult<Vec<PlanPart>> {
    let parts = match child.as_ref() {
        Plan::Lazy(node) => {
            let scope = scheduler.scope();
            let mut session = scheduler.session(&scope);
            let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
            node.expand_parts(&request, &mut io).await?
        }
        _ => vec![PlanPart::whole(Arc::clone(&child), child.row_count())],
    };
    Ok(parts
        .into_iter()
        .map(|part| PlanPart {
            rows: part.rows.start + start..part.rows.end + start,
            plan: part.plan,
        })
        .collect())
}

/// Expands `node` for `request` as one part covering all its rows.
pub(crate) async fn expand_whole<N: LazyNode + ?Sized>(
    node: &N,
    request: &ScanRequest,
    io: &mut IoCx<'_>,
) -> VortexResult<Vec<PlanPart>> {
    let plan = node.expand(request, io).await?;
    Ok(vec![PlanPart::whole(plan, node.row_count())])
}

#[cfg(test)]
mod tests;
