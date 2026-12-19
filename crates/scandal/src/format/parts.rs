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

use super::ExpansionRequest;
use crate::plan::{DeleteSource, IoContext, LazyNode, PartitionSequence, Plan, RowSet, RowSpan};

/// The plan of one piece of a node's rows, as [`LazyNode::expand_parts`] planned it.
#[derive(Clone, Debug)]
pub struct PlanPart {
    /// The node's rows the piece holds, before the request pruned any.
    pub parent_row_range: Range<u64>,
    /// The piece's plan: all of `parent_row_range` under [`super::ScanRequirements::row_address`], otherwise
    /// possibly fewer, or none ([`Plan::Empty`]) when the request pruned the whole piece.
    pub plan: Arc<Plan>,
}

impl PlanPart {
    /// Translate a physical parent position through sorted, disjoint parts.
    /// Sparse gaps and zero-width parts have no address. Offsets precede pruning.
    /// Direct probes require parts expanded with the row-address requirement.
    #[must_use]
    pub fn locate(parts: &[Self], row: u64) -> Option<(usize, u64)> {
        let index = parts.partition_point(|part| part.parent_row_range.end <= row);
        let range = &parts.get(index)?.parent_row_range;
        range.contains(&row).then(|| (index, row - range.start))
    }

    /// The whole of `plan`, a piece of `rows` rows starting at row 0.
    #[must_use]
    pub fn whole(plan: Arc<Plan>, rows: u64) -> Self {
        Self {
            parent_row_range: 0..rows,
            plan,
        }
    }

    /// `parts` as one plan of type `dtype`: their plans concatenated in row order, those that
    /// planned no rows dropped.
    pub fn into_plan(parts: Vec<Self>, dtype: &DType) -> VortexResult<Arc<Plan>> {
        let children = parts
            .into_iter()
            .map(|part| part.plan)
            .filter(|plan| !plan.is_proven_empty())
            .collect();
        Self::concatenate(children, dtype)
    }

    fn concatenate(mut children: Vec<Arc<Plan>>, dtype: &DType) -> VortexResult<Arc<Plan>> {
        match children.len() {
            0 => Ok(Arc::new(Plan::Empty {
                dtype: dtype.clone(),
            })),
            1 => Ok(children.remove(0)),
            _ => Plan::try_from_partitions(children[0].dtype().clone(), children),
        }
    }
}

impl PartitionSequence {
    /// Positions and file discovery are independent. Keep already-open chunks intact.
    pub(crate) fn expand_by_ordinal(&self) -> bool {
        match self {
            Self::Stored(_) => true,
            Self::OnDemand(source) => !source.is_chunk_sequence(),
        }
    }

    fn files(&self) -> impl Iterator<Item = VortexResult<(Arc<Plan>, Option<RowSpan>)>> + '_ {
        (0..self.partition_count()).map(|index| self.discover_with_span(index, None))
    }

    async fn open_files(
        &self,
        request: &ExpansionRequest,
        io: &IoContext<'_>,
        concurrency: usize,
    ) -> VortexResult<Vec<Arc<Plan>>> {
        stream::iter(self.files())
            .map(|file| async move {
                let (child, _) = file?;
                let Plan::Lazy(node) = child.execution_data().as_ref() else {
                    return Ok(child);
                };
                let scope = io.child_scope();
                let mut session = scope.session();
                let mut child_io = IoContext::new(&scope, &mut session);
                request.expand_checked(node.as_ref(), &mut child_io).await
            })
            .buffered(concurrency.max(1))
            .try_filter(|plan| futures::future::ready(!plan.is_proven_empty()))
            .try_collect()
            .await
    }

    /// Resolve requested descriptors once in physical order. A requested
    /// address cannot silently disappear when its partition fails to open.
    pub fn locate_rows(&self, rows: &[u64]) -> VortexResult<Vec<PlanPart>> {
        let selection = RowSet::from_indices(rows.to_vec())?;
        self.selected(&selection)
            .map(|part| {
                let part = part?;
                let (plan, count) = part.resolve(None)?;
                if count != part.parent_row_span.row_count() {
                    vortex_bail!("requested partition {} was pruned", part.index);
                }
                Ok(PlanPart {
                    parent_row_range: part.parent_row_span.parent_row_range(),
                    plan,
                })
            })
            .collect()
    }
}

/// The parent assigns physical addresses. A child can only subdivide its own
/// interval. Check before rebasing so overflowing local ordinals never escape.
fn validate_addresses(parts: &[PlanPart], extent: u64, dense: bool) -> VortexResult<()> {
    let mut end = 0;
    for part in parts {
        let domain = part.plan.row_domain();
        if part.parent_row_range.start > part.parent_row_range.end
            || part.parent_row_range.start < end
            || (dense && part.parent_row_range.start != end)
            || part.parent_row_range.end > extent
            || part
                .parent_row_range
                .end
                .checked_sub(part.parent_row_range.start)
                != domain.exact_rows()
        {
            vortex_bail!(
                "invalid row-address mapping {:?} for {domain:?} in domain 0..{extent}",
                part.parent_row_range
            );
        }
        end = part.parent_row_range.end;
    }
    if dense && end != extent {
        vortex_bail!("row-address mapping ends at {end}, expected {extent}");
    }
    Ok(())
}

impl Plan {
    /// Only a file expansion can translate request deletes to chunk ordinals.
    /// Check the original root before unwrapping or skipping empty plans.
    pub(crate) fn validate_file_deletes(
        &self,
        deletes: Option<&Arc<dyn DeleteSource>>,
    ) -> VortexResult<()> {
        if deletes.is_some() {
            let Self::Lazy(node) = self else {
                vortex_bail!("file-relative deletes require an unexpanded file root");
            };
            if !node.accepts_root_deletes() {
                vortex_bail!("file-relative deletes require an unexpanded file root");
            }
        }
        Ok(())
    }

    /// This plan expanded for `request` in parts placed in its row domain: a lazy root's parts
    /// ([`LazyNode::expand_parts`]), or each child of a root concatenation expanded into its own
    /// parts at the prefix sum of the children's rows, at most `concurrency` at a time, each on
    /// its own I/O session of `io`'s scheduler. Any other plan is one part; an empty one none.
    pub async fn expand_parts(
        self: &Arc<Self>,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
        concurrency: usize,
    ) -> VortexResult<Vec<PlanPart>> {
        self.validate_file_deletes(request.deletes())?;
        self.expand_in_domain(self.row_domain().exact_rows(), request, io, concurrency)
            .await
    }

    async fn expand_in_domain(
        self: &Arc<Self>,
        extent: Option<u64>,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
        concurrency: usize,
    ) -> VortexResult<Vec<PlanPart>> {
        if request.requires_positions() && extent.is_none() {
            vortex_bail!("row addresses require exact physical extent before expansion");
        }
        match self.execution_data().as_ref() {
            Self::Lazy(node) => {
                let parts = expand_node(node.as_ref(), extent, request, io).await?;
                if request.requires_positions()
                    && let Some(rows) = extent
                {
                    validate_addresses(&parts, rows, true)?;
                }
                Ok(parts)
            }
            Self::Empty { .. } => Ok(Vec::new()),
            Self::Concat(sequence) if sequence.expand_by_ordinal() => {
                expand_children(sequence.files(), request, io, concurrency).await
            }
            _ => match extent {
                Some(rows) => Ok(vec![PlanPart::whole(Arc::clone(self), rows)]),
                None => vortex_bail!("cannot place an unresolved physical extent"),
            },
        }
    }

    /// Expands the pieces holding `rows` in the original physical row domain. A node without
    /// a sparse locator expands in full. Positional requests require exact bounds. File-owned deletes remain with their nodes.
    /// Parent-relative deletes require an explicit mapping into each addressed file.
    pub async fn expand_addressed_parts(
        self: &Arc<Self>,
        rows: &[u64],
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
        concurrency: usize,
    ) -> VortexResult<Vec<PlanPart>> {
        if request.deletes().is_some() {
            vortex_bail!("attach deletes to each file before addressed expansion");
        }
        if request.requires_positions() {
            let extent = self
                .row_domain()
                .exact_rows()
                .ok_or_else(|| vortex_err!("addressed expansion requires exact physical extent"))?;
            if rows.iter().any(|&row| row >= extent) {
                vortex_bail!("requested row outside physical domain 0..{extent}");
            }
            let located = match self.execution_data().as_ref() {
                Self::Lazy(node) => {
                    let located = node.locate_rows(rows);
                    if let Some(parts) = &located {
                        validate_addresses(parts, extent, false)?;
                    }
                    located
                }
                // Partition resolution has already checked each child's exact
                // extent against the validated span of the original index.
                Self::Concat(sequence) => Some(sequence.locate_rows(rows)?),
                _ => None,
            };
            if let Some(parts) = located {
                for &row in rows {
                    if PlanPart::locate(&parts, row).is_none() {
                        vortex_bail!("locator omitted requested physical row {row}");
                    }
                }
                let placed = parts
                    .into_iter()
                    .map(|part| Ok((part.plan, Some(RowSpan::new(part.parent_row_range)))));
                return expand_children(placed, request, io, concurrency).await;
            }
            return self
                .expand_in_domain(Some(extent), request, io, concurrency)
                .await;
        }
        self.expand_parts(request, io, concurrency).await
    }

    /// Open each file in order without assigning table offsets. Use
    /// [`Self::expand_parts`] when
    /// a sidecar or row address requires the original physical positions.
    pub async fn expand_file_plans(
        self: &Arc<Self>,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
        concurrency: usize,
    ) -> VortexResult<Vec<Arc<Self>>> {
        self.validate_file_deletes(request.deletes())?;
        if request.requires_positions() {
            vortex_bail!("use expand_parts for row addresses");
        }
        match self.execution_data().as_ref() {
            Self::Concat(sequence) if sequence.expand_by_ordinal() => {
                sequence.open_files(request, io, concurrency).await
            }
            Self::Empty { .. } => Ok(Vec::new()),
            _ => Ok(vec![self.expand_files(request, io, concurrency).await?]),
        }
    }

    /// This plan with its lazy root, or each lazy child of its root concatenation, expanded for
    /// `request` now, at most `concurrency` at a time, each on its own I/O session of `io`'s
    /// scheduler; children that expand to no rows are dropped.
    ///
    /// For a host that wants every file planned before the scan starts (to split the plan
    /// among partitions, say) rather than as workers reach each.
    pub async fn expand_files(
        self: &Arc<Self>,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
        concurrency: usize,
    ) -> VortexResult<Arc<Self>> {
        self.validate_file_deletes(request.deletes())?;
        if request.requires_positions() {
            return PlanPart::into_plan(
                self.expand_parts(request, io, concurrency).await?,
                self.dtype(),
            );
        }
        match self.execution_data().as_ref() {
            Self::Lazy(node) => request.expand_checked(node.as_ref(), io).await,
            Self::Concat(sequence) if sequence.expand_by_ordinal() => {
                let plans = sequence.open_files(request, io, concurrency).await?;
                PlanPart::concatenate(plans, sequence.dtype())
            }
            _ => Ok(Arc::clone(self)),
        }
    }
}

/// Sparse locators supply absolute starts. Otherwise each child's parts must
/// cover its entire physical domain in order, including wholly pruned pieces.
/// Only the ordered drain can assign the next offset after a deferred open.
async fn expand_children(
    children: impl Iterator<Item = VortexResult<(Arc<Plan>, Option<RowSpan>)>>,
    request: &ExpansionRequest,
    io: &IoContext<'_>,
    concurrency: usize,
) -> VortexResult<Vec<PlanPart>> {
    let expanded = stream::iter(children)
        .map(|child| async move {
            let (plan, span) = child?;
            let start = span.map(|s| s.parent_row_range().start);
            let extent = span
                .map(RowSpan::row_count)
                .or_else(|| plan.row_domain().exact_rows());
            let parts = match plan.execution_data().as_ref() {
                Plan::Lazy(node) => {
                    let scope = io.child_scope();
                    let mut session = scope.session();
                    expand_node(
                        node.as_ref(),
                        extent,
                        request,
                        &mut IoContext::new(&scope, &mut session),
                    )
                    .await?
                }
                _ => {
                    let rows = extent.ok_or_else(|| vortex_err!("unknown physical extent"))?;
                    vec![PlanPart::whole(plan, rows)]
                }
            };
            if request.requires_positions() {
                let rows = extent.ok_or_else(|| vortex_err!("unknown physical extent"))?;
                validate_addresses(&parts, rows, true)?;
            }
            Ok::<_, vortex_error::VortexError>((start, extent, parts))
        })
        .buffered(concurrency.max(1));
    futures::pin_mut!(expanded);
    let mut result = Vec::new();
    let mut next = 0;
    while let Some((start, extent, parts)) = expanded.try_next().await? {
        let base = start.unwrap_or(next);
        next = base;
        let mut end = 0;
        for mut part in parts {
            if part.parent_row_range.start != end || part.parent_row_range.end < end {
                vortex_bail!("non-contiguous physical part {:?}", part.parent_row_range);
            }
            end = part.parent_row_range.end;
            part.parent_row_range.start = next;
            next = base
                .checked_add(end)
                .ok_or_else(|| vortex_err!("physical address overflow"))?;
            part.parent_row_range.end = next;
            result.push(part);
        }
        if let Some(rows) = extent
            && rows != end
        {
            vortex_bail!("expanded physical extent {end} disagrees with {rows}");
        }
    }
    Ok(result)
}

/// An ordinary file uses the already observed extent, even across the await.
async fn expand_node(
    node: &dyn LazyNode,
    extent: Option<u64>,
    request: &ExpansionRequest,
    io: &mut IoContext<'_>,
) -> VortexResult<Vec<PlanPart>> {
    if let Some(parts) = node.expand_parts(request, io) {
        return parts.await;
    }
    let Some(rows) = extent else {
        vortex_bail!("an estimated node must establish its physical extent in expand_parts");
    };
    let plan = request.expand_checked(node, io).await?;
    Ok(vec![PlanPart::whole(plan, rows)])
}

#[cfg(test)]
mod tests;
