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
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::ScanRequest;
use crate::io::IoScheduler;
use crate::plan::{Concat, IoCx, LazyNode, Plan};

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
    pub fn into_plan(parts: Vec<Self>, dtype: &DType) -> VortexResult<Arc<Plan>> {
        let mut children: Vec<Arc<Plan>> = parts
            .into_iter()
            .map(|part| part.plan)
            .filter(|plan| !plan.is_proven_empty())
            .collect();
        match children.len() {
            0 => Ok(Arc::new(Plan::Empty {
                dtype: dtype.clone(),
            })),
            1 => Ok(children.remove(0)),
            _ => Plan::try_concat(children[0].dtype().clone(), children),
        }
    }
}

impl Concat {
    /// Find each requested physical partition once, in storage order. Estimates
    /// cannot establish a mapping, even if the estimate happens to be zero.
    pub fn locate_rows(&self, rows: &[u64]) -> Option<Vec<PlanPart>> {
        let ends = self.ends()?;
        let mut indices = rows
            .iter()
            .map(|&row| self.locate(row).map(|(i, _)| i))
            .collect::<Option<Vec<_>>>()?;
        indices.sort_unstable();
        indices.dedup();
        Some(
            indices
                .into_iter()
                .map(|i| {
                    let end = ends[i];
                    let plan = Arc::clone(&self[i]);
                    PlanPart {
                        rows: end - plan.row_count()..end,
                        plan,
                    }
                })
                .collect(),
        )
    }
}

/// The parent assigns physical addresses. A child can only subdivide its own
/// interval. Check before rebasing so overflowing local ordinals never escape.
fn validate_addresses(parts: &[PlanPart], extent: u64, dense: bool) -> VortexResult<()> {
    let mut end = 0;
    for part in parts {
        if part.rows.start < end
            || (dense && part.rows.start != end)
            || part.rows.end > extent
            || part.rows.end.checked_sub(part.rows.start) != Some(part.plan.row_count())
            || !part.plan.has_exact_row_count()
        {
            vortex_bail!(
                "invalid row-address mapping {:?} for {} rows in domain 0..{extent}",
                part.rows,
                part.plan.row_count()
            );
        }
        end = part.rows.end;
    }
    if dense && end != extent {
        vortex_bail!("row-address mapping ends at {end}, expected {extent}");
    }
    Ok(())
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
        if request.needs.row_address && !self.has_exact_row_count() {
            vortex_bail!("row addresses require exact physical extent before expansion");
        }
        match self.as_ref() {
            Self::Lazy(node) => {
                let parts = node.expand_parts(request, io).await?;
                if request.needs.row_address {
                    validate_addresses(&parts, self.row_count(), true)?;
                }
                Ok(parts)
            }
            Self::Empty { .. } => Ok(Vec::new()),
            Self::Concat(children) => {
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

    /// Expands the pieces holding `rows` in the original physical row domain. A node without
    /// a sparse locator expands in full. Positional requests require exact bounds. File-owned deletes remain with their nodes.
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
        if request.needs.row_address {
            let extent = self
                .row_domain()
                .exact_count()
                .ok_or_else(|| vortex_err!("addressed expansion requires exact physical extent"))?;
            if rows.iter().any(|&row| row >= extent) {
                vortex_bail!("requested row outside physical domain 0..{extent}");
            }
            let located = match self.as_ref() {
                Self::Lazy(node) => node.locate_rows(rows),
                Self::Concat(children) => children.locate_rows(rows),
                _ => None,
            };
            if let Some(parts) = located {
                validate_addresses(&parts, extent, false)?;
                for &row in rows {
                    let i = parts.partition_point(|part| part.rows.end <= row);
                    if parts.get(i).is_none_or(|part| part.rows.start > row) {
                        vortex_bail!("locator omitted requested physical row {row}");
                    }
                }
                let placed = parts
                    .into_iter()
                    .map(|part| (part.plan, part.rows.start))
                    .collect();
                return expand_placed(placed, request, io.scheduler(), concurrency).await;
            }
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
            Self::Lazy(_) if request.needs.row_address => PlanPart::into_plan(
                self.expand_parts(request, io, concurrency).await?,
                self.dtype(),
            ),
            Self::Lazy(node) => node.expand(request, io).await,
            Self::Concat(children) => PlanPart::into_plan(
                self.expand_parts(request, io, concurrency).await?,
                children.dtype(),
            ),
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
    if request.needs.row_address {
        validate_addresses(&parts, child.row_count(), true)?;
    }
    parts
        .into_iter()
        .map(|part| {
            let rebase = |row: u64| {
                row.checked_add(start)
                    .ok_or_else(|| vortex_err!("physical address overflow"))
            };
            Ok(PlanPart {
                rows: rebase(part.rows.start)?..rebase(part.rows.end)?,
                plan: part.plan,
            })
        })
        .collect()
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
