//! Lazy expansion beneath row visibility and evidence wrappers.

use std::sync::Arc;

use smallvec::SmallVec;
use vortex_error::{VortexResult, vortex_bail};

use super::{ExpansionRequest, PlanPart, validate_addresses};
use crate::plan::{IoContext, LazyNode, Plan, RowVisibility, SecondaryIndex, ZoneSource};

/// Peel wrappers once. Visibility retains the original row coordinates. Evidence
/// can follow a replacement only when its entire physical domain is preserved.
enum Wrapper<'a> {
    Visibility(&'a RowVisibility),
    Zones(&'a Arc<dyn ZoneSource>),
    Index(&'a Arc<dyn SecondaryIndex>),
}

pub(super) struct LazyHead<'a> {
    node: &'a dyn LazyNode,
    wrappers: SmallVec<[Wrapper<'a>; 2]>,
    masked: bool,
}

impl<'a> LazyHead<'a> {
    pub(super) fn find(mut plan: &'a Plan, request: &ExpansionRequest) -> Option<Self> {
        let mut wrappers = SmallVec::new();
        let mut masked = false;
        loop {
            plan = match plan {
                Plan::Lazy(node) => {
                    return Some(Self {
                        node: node.as_ref(),
                        wrappers,
                        masked,
                    });
                }
                Plan::Visibility { data, visibility } => {
                    wrappers.push(Wrapper::Visibility(visibility));
                    masked = true;
                    data
                }
                Plan::Zoned { data, zones } => {
                    if (masked || !request.allows_open_pruning())
                        && let Some(source) = zones.partition(data)
                    {
                        wrappers.push(Wrapper::Zones(source));
                    }
                    data
                }
                Plan::Indexed { data, index } => {
                    if (masked || !request.allows_open_pruning())
                        && let Some(source) = index.source(data)
                    {
                        wrappers.push(Wrapper::Index(source));
                    }
                    data
                }
                _ => return None,
            };
        }
    }

    pub(super) async fn unplaced(
        self,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        if self.wrappers.is_empty() {
            return request.expand_checked(self.node, io).await;
        }
        let original = self.node.row_domain().exact_rows();
        let child = self.masked.then(|| request.for_window(self.node.dtype()));
        let plan = child
            .as_ref()
            .unwrap_or(request)
            .expand_checked(self.node, io)
            .await?;
        self.restore(plan, original, request, io).await
    }

    pub(super) async fn placed(
        mut self,
        extent: Option<u64>,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Vec<PlanPart>> {
        let child = self.masked.then(|| request.for_window(self.node.dtype()));
        let request = child.as_ref().unwrap_or(request);
        let mut parts = expand_node(self.node, extent, request, io).await?;
        let rows =
            extent.unwrap_or_else(|| parts.last().map_or(0, |part| part.parent_row_range.end));
        if request.requires_positions() {
            validate_addresses(&parts, rows, true)?;
        }
        if self.wrappers.is_empty() {
            return Ok(parts);
        }
        if !matches!(parts.as_slice(), [part] if part.parent_row_range == (0..rows)) {
            // A split invalidates evidence below the innermost visibility mask.
            // Only that mask needs its pieces joined back into one domain.
            let Some(index) = self
                .wrappers
                .iter()
                .rposition(|w| matches!(w, Wrapper::Visibility(_)))
            else {
                return Ok(parts);
            };
            self.wrappers.truncate(index + 1);
        }
        let plan = match parts.as_slice() {
            [_] => parts.remove(0).plan,
            _ => PlanPart::into_plan(parts, self.node.dtype())?,
        };
        let wrapped = self.restore(plan, extent, request, io).await?;
        Ok(vec![PlanPart::whole(wrapped, rows)])
    }

    async fn restore(
        self,
        mut plan: Arc<Plan>,
        original: Option<u64>,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
    ) -> VortexResult<Arc<Plan>> {
        let expanded = plan.row_domain().exact_rows();
        let preserved = original.is_some() && original == expanded;
        if self.masked && original.is_some() && !preserved {
            vortex_bail!(
                "visibility requires the original physical extent {original:?}, got {expanded:?}"
            );
        }
        let rows = original.or(expanded);
        for wrapper in self.wrappers.into_iter().rev() {
            plan = Arc::new(match wrapper {
                Wrapper::Visibility(visibility) => {
                    let visibility = match (visibility, rows) {
                        (RowVisibility::Deferred(deletes), Some(rows))
                            if request.requirements().preload_deletes =>
                        {
                            RowVisibility::Deferred(deletes.preload(rows, io).await?)
                        }
                        _ => visibility.clone(),
                    };
                    Plan::Visibility {
                        data: plan,
                        visibility,
                    }
                }
                Wrapper::Zones(source) if preserved => Plan::zoned(plan, Arc::clone(source)),
                Wrapper::Index(source) if preserved => Plan::indexed(plan, Arc::clone(source)),
                _ => continue,
            });
        }
        Ok(plan)
    }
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
