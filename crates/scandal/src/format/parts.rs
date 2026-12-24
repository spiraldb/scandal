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

use futures::future::BoxFuture;
use futures::{FutureExt as _, StreamExt as _, TryStreamExt as _, stream};
use vortex_array::dtype::DType;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::ExpansionRequest;
use crate::plan::{
    DeleteSource, IoContext, LazyNode, PartitionSequence, Plan, PreloadedDeletes, RowSet, RowSpan,
    RowVisibility,
};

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

/// Whether `plan` has a lazy head directly or beneath visibility/evidence wrappers.
fn has_lazy_head(mut plan: &Plan) -> bool {
    loop {
        match plan {
            Plan::Lazy(_) => return true,
            Plan::Visibility { data, .. }
            | Plan::Zoned { data, .. }
            | Plan::Indexed { data, .. } => plan = data,
            _ => return false,
        }
    }
}

enum ExpandedItem {
    Placed(Vec<PlanPart>),
    Unplaced(Arc<Plan>),
}

impl ExpandedItem {
    fn into_placed(self) -> Vec<PlanPart> {
        match self {
            Self::Placed(parts) => parts,
            Self::Unplaced(_) => unreachable!("placed expansion returned unplaced item"),
        }
    }

    fn into_unplaced(self) -> Arc<Plan> {
        match self {
            Self::Unplaced(plan) => plan,
            Self::Placed(_) => unreachable!("unplaced expansion returned placed item"),
        }
    }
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
            Self::Empty { .. } => Ok(Vec::new()),
            Self::Concat(sequence) if sequence.expand_by_ordinal() => {
                expand_children_placed(sequence.files(), request, io, concurrency).await
            }
            _ => Ok(
                expand_plan_node(Arc::clone(self), extent, true, request, io)
                    .await?
                    .into_placed(),
            ),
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
                return expand_children_placed(placed, request, io, concurrency).await;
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
                expand_children_unplaced(sequence.files(), request, io, concurrency).await
            }
            Self::Empty { .. } => Ok(Vec::new()),
            _ => Ok(vec![
                expand_plan_node(Arc::clone(self), None, false, request, io)
                    .await?
                    .into_unplaced(),
            ]),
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
            Self::Concat(sequence) if sequence.expand_by_ordinal() => {
                let plans =
                    expand_children_unplaced(sequence.files(), request, io, concurrency).await?;
                PlanPart::concatenate(plans, sequence.dtype())
            }
            _ => Ok(expand_plan_node(Arc::clone(self), None, false, request, io)
                .await?
                .into_unplaced()),
        }
    }
}

/// Core checked expansion for one plan item (lazy, wrapped lazy, or already-expanded).
fn expand_plan_node<'a>(
    plan: Arc<Plan>,
    extent: Option<u64>,
    placed: bool,
    request: &'a ExpansionRequest,
    io: &'a mut IoContext<'_>,
) -> BoxFuture<'a, VortexResult<ExpandedItem>> {
    async move {
        let target = plan.execution_data();
        match target.as_ref() {
            Plan::Empty { .. } => Ok(if placed {
                ExpandedItem::Placed(Vec::new())
            } else {
                ExpandedItem::Unplaced(plan)
            }),
            Plan::Lazy(node) => {
                if placed {
                    let parts = expand_node(node.as_ref(), extent, request, io).await?;
                    if request.requires_positions()
                        && let Some(rows) = extent
                    {
                        validate_addresses(&parts, rows, true)?;
                    }
                    Ok(ExpandedItem::Placed(parts))
                } else {
                    let expanded = request.expand_checked(node.as_ref(), io).await?;
                    Ok(ExpandedItem::Unplaced(expanded))
                }
            }
            Plan::Visibility { data, visibility } if has_lazy_head(data) => {
                // Visibility masks address `data`'s original physical positions; disable
                // open-time compaction beneath the wrapper and re-attach visibility after.
                let child_req = request.for_window(data.dtype());
                let inner_extent = extent.or_else(|| data.row_domain().exact_rows());
                let (expanded_data, resolved_extent) = if placed {
                    let parts =
                        expand_plan_node(Arc::clone(data), inner_extent, true, &child_req, io)
                            .await?
                            .into_placed();
                    let end = parts.last().map_or(0, |p| p.parent_row_range.end);
                    let combined = PlanPart::into_plan(parts, data.dtype())?;
                    (combined, inner_extent.or(Some(end)))
                } else {
                    let expanded =
                        expand_plan_node(Arc::clone(data), inner_extent, false, &child_req, io)
                            .await?
                            .into_unplaced();
                    let resolved = inner_extent.or_else(|| expanded.row_domain().exact_rows());
                    (expanded, resolved)
                };
                let visibility = match visibility {
                    RowVisibility::Deferred(deletes)
                        if request.requirements().preload_deletes
                            && matches!(deletes.preloaded(), PreloadedDeletes::Lazy) =>
                    {
                        if let Some(rows) = resolved_extent {
                            RowVisibility::Deferred(deletes.preload(rows, io).await?)
                        } else {
                            RowVisibility::Deferred(Arc::clone(deletes))
                        }
                    }
                    other => other.clone(),
                };
                let wrapped = Arc::new(Plan::Visibility {
                    data: expanded_data,
                    visibility,
                });
                if placed {
                    let rows = resolved_extent
                        .ok_or_else(|| vortex_err!("cannot place an unresolved physical extent"))?;
                    Ok(ExpandedItem::Placed(vec![PlanPart::whole(wrapped, rows)]))
                } else {
                    Ok(ExpandedItem::Unplaced(wrapped))
                }
            }
            Plan::Zoned { data, zones } if has_lazy_head(data) => {
                let bound = zones.partition(data).cloned();
                let preserve_binding = !request.allows_open_pruning() && bound.is_some();
                let orig_rows = if preserve_binding {
                    extent.or_else(|| data.row_domain().exact_rows())
                } else {
                    None
                };
                let result =
                    expand_plan_node(Arc::clone(data), extent, placed, request, io).await?;
                match result {
                    ExpandedItem::Unplaced(expanded) => {
                        let out = if let (Some(source), Some(rows)) = (bound, orig_rows)
                            && expanded.row_domain().exact_rows() == Some(rows)
                        {
                            Arc::new(Plan::zoned(expanded, source))
                        } else {
                            expanded
                        };
                        Ok(ExpandedItem::Unplaced(out))
                    }
                    ExpandedItem::Placed(mut parts) => {
                        if let (Some(source), Some(rows)) = (bound, orig_rows)
                            && let [part] = parts.as_mut_slice()
                            && part.parent_row_range == (0..rows)
                            && part.plan.row_domain().exact_rows() == Some(rows)
                        {
                            part.plan = Arc::new(Plan::zoned(Arc::clone(&part.plan), source));
                        }
                        Ok(ExpandedItem::Placed(parts))
                    }
                }
            }
            Plan::Indexed { data, index } if has_lazy_head(data) => {
                let bound = index.source(data).cloned();
                let preserve_binding = !request.allows_open_pruning() && bound.is_some();
                let orig_rows = if preserve_binding {
                    extent.or_else(|| data.row_domain().exact_rows())
                } else {
                    None
                };
                let result =
                    expand_plan_node(Arc::clone(data), extent, placed, request, io).await?;
                match result {
                    ExpandedItem::Unplaced(expanded) => {
                        let out = if let (Some(source), Some(rows)) = (bound, orig_rows)
                            && expanded.row_domain().exact_rows() == Some(rows)
                        {
                            Arc::new(Plan::indexed(expanded, source))
                        } else {
                            expanded
                        };
                        Ok(ExpandedItem::Unplaced(out))
                    }
                    ExpandedItem::Placed(mut parts) => {
                        if let (Some(source), Some(rows)) = (bound, orig_rows)
                            && let [part] = parts.as_mut_slice()
                            && part.parent_row_range == (0..rows)
                            && part.plan.row_domain().exact_rows() == Some(rows)
                        {
                            part.plan = Arc::new(Plan::indexed(Arc::clone(&part.plan), source));
                        }
                        Ok(ExpandedItem::Placed(parts))
                    }
                }
            }
            _ => {
                if placed {
                    let rows = extent
                        .ok_or_else(|| vortex_err!("cannot place an unresolved physical extent"))?;
                    Ok(ExpandedItem::Placed(vec![PlanPart::whole(plan, rows)]))
                } else {
                    Ok(ExpandedItem::Unplaced(plan))
                }
            }
        }
    }
    .boxed()
}

async fn expand_children_unplaced(
    children: impl Iterator<Item = VortexResult<(Arc<Plan>, Option<RowSpan>)>>,
    request: &ExpansionRequest,
    io: &IoContext<'_>,
    concurrency: usize,
) -> VortexResult<Vec<Arc<Plan>>> {
    stream::iter(children)
        .map(|file| async move {
            let (child, _) = file?;
            if !has_lazy_head(&child) {
                return Ok(child);
            }
            let scope = io.child_scope();
            let mut session = scope.session();
            let mut child_io = IoContext::new(&scope, &mut session);
            Ok(expand_plan_node(child, None, false, request, &mut child_io)
                .await?
                .into_unplaced())
        })
        .buffered(concurrency.max(1))
        .try_filter(|plan| futures::future::ready(!plan.is_proven_empty()))
        .try_collect()
        .await
}

/// Sparse locators supply absolute starts. Otherwise each child's parts must
/// cover its entire physical domain in order, including wholly pruned pieces.
/// Only the ordered drain can assign the next offset after a deferred open.
async fn expand_children_placed(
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
            let parts = if has_lazy_head(&plan) {
                let scope = io.child_scope();
                let mut session = scope.session();
                expand_plan_node(
                    plan,
                    extent,
                    true,
                    request,
                    &mut IoContext::new(&scope, &mut session),
                )
                .await?
                .into_placed()
            } else {
                let rows = extent.ok_or_else(|| vortex_err!("unknown physical extent"))?;
                vec![PlanPart::whole(plan, rows)]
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
