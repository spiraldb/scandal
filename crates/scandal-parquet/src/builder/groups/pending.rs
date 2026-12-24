//! Resolve the physical dependencies chosen by the page planner.
use std::ops::ControlFlow;
use std::slice;
use std::sync::Arc;

use futures::future::BoxFuture;

use scandal::format::{ExpansionRequest, RefinementBatch, ResidentBytes};
use scandal::io::{FetchPriority, IoIntent, IoRequest, ReadTarget};
use scandal::plan::{ExpansionScope, FieldOrdinal, IoContext, LazyNode, Plan, ReadPreview, RowSet};
use vortex_array::{ExecutionCtx, dtype::DType};
use vortex_error::VortexResult;

use super::RowGroups;
use crate::ParquetRangeSlicer;
use crate::pages::PageRangePlanner;

/// Refinement preserves the physical group, including file-relative deletes.
/// No page data or child field tables are needed to decline this group.
#[derive(Clone, Debug)]
pub(super) struct PendingPages {
    pub(super) layout: Arc<RowGroups>,
    pub(super) id: usize,
    pub(super) row_count: u64,
    pub(super) pages: Arc<crate::format::PageRefinement>,
    pub(super) refined: Option<Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
    pub(super) completed: Vec<usize>,
}

impl PendingPages {
    fn finish(
        mut self,
        batch: RefinementBatch,
        request: &ExpansionRequest,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Arc<Plan>> {
        if !batch.advance(&mut self.completed, |later| {
            self.pages.satisfied_offsets(
                &self.layout.metadata,
                self.refined.as_ref(),
                self.id,
                later,
            )
        }) {
            return Self::lower_with_pruning(
                &self.layout,
                self.id,
                self.row_count,
                self.refined,
                Some(&batch.projected),
                request,
            );
        }
        let zones = self
            .layout
            .zones(self.id, &self.layout.metadata, self.refined.clone());
        zones.before_refinement(Arc::new(Plan::Lazy(Arc::new(self))), request, ctx)
    }

    fn chunk_targets(&self, leaf: usize) -> Option<Vec<ReadTarget>> {
        let chunk = self.layout.metadata.column_chunk(self.id, leaf).ok()?;
        let range = PageRangePlanner::validate_chunk_bounds(
            chunk,
            self.layout.builder.file_len.unwrap_or(u64::MAX),
        )
        .ok()?;
        ParquetRangeSlicer::build_targets(self.layout.builder.object_id, slice::from_ref(&range))
            .ok()
    }

    /// Lower this group into windows, running pre-window page pruning whenever
    /// page indexes are already available so 0-match groups collapse to
    /// `Plan::Empty` instead of being split into unpruned morsels.
    fn lower_with_pruning(
        layout: &RowGroups,
        id: usize,
        row_count: u64,
        page_index: Option<Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
        projected: Option<&[usize]>,
        request: &ExpansionRequest,
    ) -> VortexResult<Arc<Plan>> {
        let group = layout.zones(id, &layout.metadata, page_index.clone());
        let has_index = page_index.is_some() || layout.metadata.page_index().is_some();
        let filters = request.open_conjuncts();
        let candidate_rows = if has_index && request.allows_open_pruning() && !filters.is_empty() {
            let selection = group.select_pages(filters, Some(request))?;
            request.record_pruned(
                selection.static_zones_pruned,
                selection.dynamic_zones_pruned,
            );
            (selection.candidates.len() < row_count).then_some(selection.candidates)
        } else {
            None
        };
        layout.windows(
            id,
            &layout.metadata,
            page_index,
            projected,
            group,
            true,
            candidate_rows,
        )
    }
}

impl LazyNode for PendingPages {
    fn expansion_scope(&self) -> ExpansionScope {
        ExpansionScope::Inherited
    }

    // Refinement partitions the entire published group. Only embedded
    // file deletes can remove rows before the worker applies its selection.
    fn proves_all_rows_visible(&self) -> bool {
        self.layout.builder.file_deletes.is_none()
    }

    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.row_count)
    }
    fn dtype(&self) -> &DType {
        self.layout.schema_map.vortex_dtype()
    }
    fn preview_reads(
        &self,
        field: FieldOrdinal,
        row_count: u64,
        _rows: &RowSet,
    ) -> Option<ReadPreview> {
        let leaves = self.layout.schema_map.leaf_range(field)?;
        if leaves.len() != 1 || row_count != self.row_count {
            return None;
        }
        let targets = self.chunk_targets(leaves.start)?;
        Some(ReadPreview::Estimate(
            targets
                .into_iter()
                .map(|t| IoRequest::new(t, IoIntent::Fetch(FetchPriority::Normal)))
                .collect(),
        ))
    }

    fn expand<'a>(
        &'a self,
        request: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            if let Some(len) = self.layout.builder.file_len {
                io.check_footer_extent(self.layout.builder.object_id, len)?;
            }

            let mut next = self.clone();
            let snapshot = request.clone();
            let scheduler = Arc::clone(io.scheduler());
            let prepared = io
                .compute(move |ctx| {
                    let layout = &next.layout;
                    let id = next.id;
                    if !snapshot.may_read_page_indexes() {
                        return Self::lower_with_pruning(
                            layout,
                            id,
                            next.row_count,
                            next.refined,
                            layout.projected_leaves.as_deref(),
                            &snapshot,
                        )
                        .map(ControlFlow::Break);
                    }
                    let mut batch = next.pages.select_batch(
                        &layout.metadata,
                        next.refined.as_deref(),
                        &layout.schema_map,
                        &snapshot,
                        id,
                        layout.positions.len(),
                        layout.builder.morsels,
                        &next.completed,
                    );
                    let read = batch.prepare(
                        &snapshot,
                        &scheduler,
                        |projected, visit| {
                            for &leaf in projected {
                                if let Some(targets) = next.chunk_targets(leaf)
                                    && targets.into_iter().any(&mut *visit)
                                {
                                    break;
                                }
                            }
                        },
                        |proofs, fields, optional| {
                            next.pages.group_read(
                                layout.builder.object_id,
                                layout.builder.file_len,
                                &layout.metadata,
                                next.refined.as_ref(),
                                id,
                                proofs,
                                fields,
                                optional,
                            )
                        },
                    )?;
                    if let Some(read) = read {
                        if !read.is_local() {
                            return Ok(ControlFlow::Continue(Box::new((next, batch, read))));
                        }
                        next.refined = read.indexes(Vec::new(), &ResidentBytes::new(&scheduler))?;
                    }
                    next.finish(batch, &snapshot, ctx).map(ControlFlow::Break)
                })
                .await?;
            let (mut next, batch, read) = match prepared {
                ControlFlow::Break(plan) => return Ok(plan),
                ControlFlow::Continue(work) => *work,
            };
            next.pages.announce_neighbors(
                next.layout.builder.object_id,
                &next.layout.metadata,
                &next.layout.positions,
                next.id,
                &batch.later,
                io,
            );
            next.refined = io.fetch_decode(read).await?;
            let snapshot = request.clone();
            io.compute(move |ctx| next.finish(batch, &snapshot, ctx))
                .await
        })
    }
}
