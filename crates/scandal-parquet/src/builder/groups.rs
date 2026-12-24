//! A group keeps its original file ordinal even when the preceding groups
//! have been pruned. Only its position in the output sequence changes.

use std::ops::Range;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use futures::future::BoxFuture;
use parquet::file::metadata::ParquetMetaData;
use scandal::format::{ExpandedFile, ExpansionRequest, FetchDecode, ResidentBytes, SubtreeDemand};
use scandal::io::{FetchPriority, IoIntent, IoRequest};
use scandal::operator::scan::EvidenceAction;
use scandal::plan::{
    EvidenceCost, ExpansionScope, FieldOrdinal, IoContext, LazyNode, MetadataRequest,
    PartitionRowIndex, PartitionSource, Plan, ReadPreview, RowRestriction, RowSet,
};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use super::ParquetPlanBuilder;
use crate::chunk::{ParquetRowGroupFieldSource, ParquetRowGroupShared, SharedRowGroupDictCache};
use crate::format::ParquetRequestExt;
use crate::pages::PageRangePlanner;
use crate::{
    ParquetBloomStore, ParquetRangeSlicer, ParquetSchemaMap, ParquetStatsExtractor,
    ParquetZoneSource,
};

#[derive(Debug)]
pub(super) struct RowGroups {
    pub(super) builder: ParquetPlanBuilder,
    pub(super) metadata: Arc<ParquetMetaData>,
    pub(super) schema_map: Arc<ParquetSchemaMap>,
    pub(super) bloom_store: Arc<ParquetBloomStore>,
    pub(super) positions: Vec<(usize, u64)>,
    pub(super) file_row_offsets: Option<Vec<u64>>,
    pub(super) total_rows: u64,
    pub(super) projected_leaves: Option<Arc<[usize]>>,
    pub(super) next_share_id: Arc<AtomicU64>,
}

#[derive(Debug)]
struct GroupSequence(Arc<RowGroups>, Vec<Option<ResidentGroup>>);

#[derive(Debug, Clone)]
struct ResidentGroup {
    evidence: ParquetZoneSource,
    candidates: Option<RowSet>,
}

impl PartitionSource for GroupSequence {
    fn may_need_expansion_permit(&self) -> bool {
        false
    }

    fn is_chunk_sequence(&self) -> bool {
        true
    }
    fn partition_count(&self) -> usize {
        self.0.positions.len()
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }
    fn dtype(&self) -> &DType {
        self.0.schema_map.vortex_dtype()
    }

    fn partition_ranking_hints(
        &self,
        request: &MetadataRequest,
        ordinals: &[usize],
    ) -> Option<Vec<Option<Scalar>>> {
        let layout = &self.0;
        // Page pruning and file deletes can narrow a group during
        // materialization. Only directional bounds survive that change.
        if !matches!(request, MetadataRequest::Bound(_))
            && (layout.builder.file_deletes.is_some()
                || layout
                    .builder
                    .page_filters
                    .as_ref()
                    .is_some_and(|filters| !filters.is_empty()))
        {
            return None;
        }
        // Sequence positions are dense after pruning. The footer still
        // addresses the original groups, even for a repeated ordinal.
        let groups = ordinals
            .iter()
            .filter_map(|&idx| layout.positions.get(idx))
            .map(|&(group, _)| layout.metadata.row_group(group))
            .collect::<Vec<_>>();
        let mut answers = ParquetStatsExtractor::group_summaries(
            &layout.metadata,
            &layout.schema_map,
            &layout.builder.session,
            request,
            groups.iter().copied(),
        )?
        .into_iter();
        Some(
            ordinals
                .iter()
                .map(|&idx| {
                    layout.positions.get(idx)?;
                    answers.next().flatten()
                })
                .collect(),
        )
    }

    fn partition_plan(
        &self,
        idx: usize,
        _demand: Option<&SubtreeDemand>,
    ) -> VortexResult<Arc<Plan>> {
        let &(group, _) = self
            .0
            .positions
            .get(idx)
            .ok_or_else(|| vortex_err!("unknown group ordinal {idx}"))?;
        self.0.plan_group(group, self.1.get(idx).cloned().flatten())
    }
}

impl PartitionRowIndex for GroupSequence {
    fn row_count(&self) -> u64 {
        self.0.total_rows
    }
    fn partition_row_range(&self, idx: usize) -> Range<u64> {
        self.0.positions[idx].1
            ..self
                .0
                .positions
                .get(idx + 1)
                .map_or(self.0.total_rows, |&(_, start)| start)
    }
}

impl RowGroups {
    pub(super) fn into_plan(
        self,
        request: Option<&ExpansionRequest>,
    ) -> VortexResult<ExpandedFile> {
        // Charge each resident proof once, to the expansion that owns its
        // snapshot. Keep compact selections, never an execution counter in
        // a restartable partition source. Cold groups stay unvisited.
        let mut candidates = Vec::new();
        let mut static_zones_pruned = 0;
        let mut dynamic_zones_pruned = 0;
        let resident_page_index = self.builder.page_index.as_ref();
        if (resident_page_index.is_some() || self.metadata.page_index().is_some())
            && let Some(filters) = self
                .builder
                .page_filters
                .as_deref()
                .filter(|f| !f.is_empty())
        {
            for &(id, _) in &self.positions {
                if self.pending(id) {
                    candidates.push(None);
                    continue;
                }
                let group = self.zones(id, &self.metadata, resident_page_index.cloned());
                let selection = group.select_pages(filters, request)?;
                static_zones_pruned += selection.static_zones_pruned;
                dynamic_zones_pruned += selection.dynamic_zones_pruned;
                let rows = u64::try_from(self.metadata.row_group(id).num_rows())?;
                candidates.push(Some(ResidentGroup {
                    evidence: group,
                    candidates: (selection.candidates.len() < rows).then_some(selection.candidates),
                }));
            }
        }
        let layout = Arc::new(self);
        let plan = if let [(id, _)] = layout.positions.as_slice() {
            layout.plan_group(*id, candidates.pop().flatten())?
        } else {
            Plan::from_partition_source(Arc::new(GroupSequence(layout, candidates)))
        };
        Ok(ExpandedFile {
            plan,
            static_zones_pruned,
            dynamic_zones_pruned,
        })
    }

    fn pending(&self, id: usize) -> bool {
        self.builder
            .pages
            .as_ref()
            .is_some_and(|pages| pages.has_entries(&self.metadata, id))
    }

    fn plan_group(
        self: &Arc<Self>,
        id: usize,
        resident: Option<ResidentGroup>,
    ) -> VortexResult<Arc<Plan>> {
        let data = self.group_data(id, resident)?;
        let proofs = &self.builder.proofs;
        if let Ok(i) = proofs.binary_search_by_key(&id, |(group, _)| *group)
            && proofs[i].1.zone_bounds().covers_plan(&data)
        {
            return Ok(Arc::new(Plan::zoned(data, Arc::clone(&proofs[i].1))));
        }
        Ok(data)
    }

    fn group_data(
        self: &Arc<Self>,
        id: usize,
        resident: Option<ResidentGroup>,
    ) -> VortexResult<Arc<Plan>> {
        if let Some(pages) = &self.builder.pages
            && pages.has_entries(&self.metadata, id)
        {
            let group = PendingPages {
                layout: Arc::clone(self),
                id,
                row_count: u64::try_from(self.metadata.row_group(id).num_rows())?,
                pages: Arc::clone(pages),
                refined: self.builder.page_index.clone(),
                completed: Vec::new(),
            };
            let data = Arc::new(Plan::Lazy(Arc::new(group)));
            let membership = self.builder.has_membership(&self.metadata, id);
            if self.builder.skip_runtime_zone_index {
                return Ok(if membership {
                    Arc::new(Plan::indexed(
                        data,
                        Arc::new(self.zones(id, &self.metadata, self.builder.page_index.clone())),
                    ))
                } else {
                    data
                });
            }
            let evidence = self.zones(id, &self.metadata, self.builder.page_index.clone());
            return Ok(Arc::new(evidence).attach(data, membership));
        }
        let ResidentGroup {
            evidence,
            candidates,
        } = resident.unwrap_or_else(|| ResidentGroup {
            evidence: self.zones(id, &self.metadata, self.builder.page_index.clone()),
            candidates: None,
        });
        self.windows(
            id,
            &self.metadata,
            self.builder.page_index.clone(),
            self.projected_leaves.as_deref(),
            evidence,
            false,
            candidates,
        )
    }

    fn zones(
        &self,
        id: usize,
        metadata: &Arc<ParquetMetaData>,
        page_index: Option<Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
    ) -> ParquetZoneSource {
        ParquetZoneSource::new(
            id,
            Arc::clone(metadata),
            Arc::clone(&self.schema_map),
            self.builder.session.clone(),
            Arc::clone(&self.bloom_store),
        )
        .with_page_index(page_index)
        .with_open_rg_stats(self.builder.open_rg_stats.clone())
    }

    #[allow(clippy::too_many_arguments)]
    fn windows(
        &self,
        rg_idx: usize,
        metadata: &Arc<ParquetMetaData>,
        page_index: Option<Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
        projected_leaves: Option<&[usize]>,
        group: ParquetZoneSource,
        refined: bool,
        candidate_rows: Option<RowSet>,
    ) -> VortexResult<Arc<Plan>> {
        let schema = &self.schema_map;
        let rg_rows = u64::try_from(metadata.row_group(rg_idx).num_rows())?;
        // Once a range has been published it cannot shrink. Worker evidence
        // narrows those rows without renumbering them.
        if candidate_rows.as_ref().is_some_and(RowSet::is_empty) {
            return Ok(Arc::new(Plan::Empty {
                dtype: schema.vortex_dtype().clone(),
            }));
        }
        // Preserve the coordinates of any proof covering the whole group.
        let compact = candidate_rows
            .as_ref()
            .filter(|_| self.positions.len() == 1 && self.builder.proofs.is_empty());
        let windows = self.builder.compute_row_group_windows(
            metadata,
            page_index.as_ref(),
            schema,
            rg_idx,
            rg_rows,
            compact,
            self.positions.len(),
            self.total_rows,
            projected_leaves,
        );
        if windows.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: schema.vortex_dtype().clone(),
            }));
        }

        let field_pages = page_index
            .as_ref()
            .or_else(|| metadata.page_index())
            .is_some();
        let effective_file_len = self.builder.file_len.unwrap_or(u64::MAX);
        let shared_rg = Arc::new(ParquetRowGroupShared {
            object_id: self.builder.object_id,
            object_identity: self.builder.object_identity.clone(),
            file_len: effective_file_len,
            row_group_idx: rg_idx,
            rg_rows,
            metadata: Arc::clone(metadata),
            page_index,
            arrow_meta: schema.arrow_metadata().clone(),
            schema_map: Arc::clone(schema),
            session: self.builder.session.clone(),
            next_share_id: Arc::clone(&self.next_share_id),
            shared_dicts: Arc::new(SharedRowGroupDictCache::new()),
        });

        let seek = shared_rg.seek_hint(projected_leaves);
        let membership = self.builder.has_membership(metadata, rg_idx);
        let runtime_stats = !self.builder.skip_runtime_zone_index;
        let need_evidence = runtime_stats || membership || field_pages;
        let mut win_plans = Vec::with_capacity(windows.len());

        for win in windows {
            let win_len = win.end.saturating_sub(win.start);
            if win_len == 0 {
                continue;
            }
            let first_row = self
                .file_row_offsets
                .as_ref()
                .map_or(0, |offsets| offsets[rg_idx] + win.start);

            let zones = need_evidence.then(|| {
                let zones = group.window(win.clone());
                Arc::new(if refined && let Some(pages) = &self.builder.pages {
                    zones.after_group(Arc::clone(&pages.offered))
                } else {
                    zones
                })
            });

            let table = ParquetRowGroupFieldSource::from_shared(Arc::clone(&shared_rg), win)
                .with_seek_hint(seek)
                .with_sorted_key_col(self.builder.sorted_key_col)
                .with_dictionary_policy(self.builder.dictionary_policy.clone())
                .with_zone_source(zones.as_ref().filter(|_| field_pages).cloned());

            let data_plan = Arc::new(Plan::Struct {
                row_count: win_len,
                fields: Arc::new(table),
            })
            .with_file_deletes(self.builder.file_deletes.as_ref(), first_row)?;

            let data_plan = match zones {
                Some(source) if runtime_stats => source.attach(data_plan, membership),
                Some(index) if membership => Arc::new(Plan::indexed(data_plan, index)),
                _ => data_plan,
            };
            win_plans.push(data_plan);
        }

        if win_plans.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: schema.vortex_dtype().clone(),
            }));
        }
        let rg_plan = if win_plans.len() == 1
            && let Some(only) = win_plans.pop()
        {
            only
        } else {
            Plan::try_from_partitions(schema.vortex_dtype().clone(), win_plans)?
        };
        if compact.is_none()
            && let Some(candidates) = candidate_rows
        {
            return Ok(Arc::new(Plan::selected(
                rg_plan,
                RowRestriction::Include(candidates),
            )));
        }
        Ok(rg_plan)
    }
}

/// Refinement preserves the physical group, including file-relative deletes.
/// No page data or child field tables are needed to decline this group.
#[derive(Debug)]
struct PendingPages {
    layout: Arc<RowGroups>,
    id: usize,
    row_count: u64,
    pages: Arc<crate::format::PageRefinement>,
    refined: Option<Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
    completed: Vec<usize>,
}

impl PendingPages {
    fn row_group_cold_bytes(metadata: &ParquetMetaData, id: usize, projected: &[usize]) -> u64 {
        let group = metadata.row_group(id);
        let projected_bytes: u64 = projected
            .iter()
            .filter_map(|&leaf| group.columns().get(leaf))
            .map(|c| u64::try_from(c.compressed_size()).unwrap_or(0))
            .fold(0_u64, u64::saturating_add);
        if projected_bytes > 0 {
            projected_bytes
        } else {
            u64::try_from(group.compressed_size()).unwrap_or(0)
        }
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
        let chunk = self
            .layout
            .metadata
            .column_chunk(self.id, leaves.start)
            .ok()?;
        let range =
            PageRangePlanner::validate_chunk_bounds(chunk, self.layout.builder.file_len?).ok()?;
        let targets = ParquetRangeSlicer::build_targets(
            self.layout.builder.object_id,
            slice::from_ref(&range),
        )
        .ok()?;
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
            let layout = Arc::clone(&self.layout);
            let id = self.id;
            let row_count = self.row_count;
            let base_pi = self.refined.clone();
            if !request.may_read_page_indexes() {
                let snapshot = request.clone();
                return io
                    .compute(move |_| {
                        Self::lower_with_pruning(
                            &layout,
                            id,
                            row_count,
                            base_pi,
                            layout.projected_leaves.as_deref(),
                            &snapshot,
                        )
                    })
                    .await;
            }

            enum Prepared {
                Done(Arc<Plan>),
                Fetch {
                    read: Box<crate::page_index::IndexRead>,
                    later: Vec<usize>,
                    more_proofs: bool,
                    cold: bool,
                    completed: Vec<usize>,
                    projected: Vec<usize>,
                },
            }

            let pages = Arc::clone(&self.pages);
            let mut completed = self.completed.clone();
            let snapshot = request.clone();
            let scheduler = Arc::clone(io.scheduler());
            let prepared = io
                .compute(move |ctx| {
                    let batch = pages.select_batch(
                        &layout.metadata,
                        base_pi.as_deref(),
                        &layout.schema_map,
                        &snapshot,
                        id,
                        layout.positions.len(),
                        layout.builder.morsels,
                        &completed,
                    );
                    if batch.proofs.is_empty() && batch.fields.is_empty() {
                        return Self::lower_with_pruning(
                            &layout,
                            id,
                            row_count,
                            base_pi,
                            Some(&batch.projected),
                            &snapshot,
                        )
                        .map(Prepared::Done);
                    }
                    if batch.more_proofs || !batch.later.is_empty() {
                        completed.extend_from_slice(&batch.proofs);
                        completed.sort_unstable();
                        completed.dedup();
                    }
                    let optional = if batch.more_proofs {
                        &[][..]
                    } else {
                        &batch.later
                    };
                    let has_proofs = !batch.proofs.is_empty();
                    let mandatory_offsets = (!batch.fields.is_empty() || !batch.later.is_empty())
                        .then(|| {
                            let mut leaves = batch.fields.clone();
                            leaves.extend_from_slice(&batch.later);
                            leaves.sort_unstable();
                            leaves.dedup();
                            leaves
                        });
                    let read = pages.group_read(
                        layout.builder.object_id,
                        layout.builder.file_len,
                        &layout.metadata,
                        base_pi.as_ref(),
                        id,
                        batch.proofs,
                        batch.fields,
                        optional,
                    )?;
                    let Some(read) = read else {
                        // All selected leaves are already decoded in `base_pi`.
                        let satisfied = !batch.more_proofs
                            && pages.satisfied_offsets(
                                &layout.metadata,
                                base_pi.as_ref(),
                                id,
                                &batch.later,
                            );
                        if satisfied {
                            return Self::lower_with_pruning(
                                &layout,
                                id,
                                row_count,
                                base_pi,
                                Some(&batch.projected),
                                &snapshot,
                            )
                            .map(Prepared::Done);
                        }
                        let zones = layout.zones(id, &layout.metadata, base_pi.clone());
                        let next = PendingPages {
                            layout,
                            id,
                            row_count,
                            pages,
                            refined: base_pi,
                            completed,
                        };
                        return zones
                            .before_refinement(Arc::new(Plan::Lazy(Arc::new(next))), &snapshot, ctx)
                            .map(Prepared::Done);
                    };
                    if read.is_local() {
                        // Resident tail decode short-circuits on the same compute turn.
                        let provider = read.indexes(Vec::new(), &ResidentBytes::new(&scheduler))?;
                        let satisfied = !batch.more_proofs
                            && pages.satisfied_offsets(
                                &layout.metadata,
                                provider.as_ref(),
                                id,
                                &batch.later,
                            );
                        if satisfied {
                            return Self::lower_with_pruning(
                                &layout,
                                id,
                                row_count,
                                provider,
                                Some(&batch.projected),
                                &snapshot,
                            )
                            .map(Prepared::Done);
                        }
                        let zones = layout.zones(id, &layout.metadata, provider.clone());
                        let next = PendingPages {
                            layout,
                            id,
                            row_count,
                            pages,
                            refined: provider,
                            completed,
                        };
                        return zones
                            .before_refinement(Arc::new(Plan::Lazy(Arc::new(next))), &snapshot, ctx)
                            .map(Prepared::Done);
                    }
                    let needs_offsets = mandatory_offsets.is_some() && {
                        let cost = crate::PageIndexLeaves::cost(
                            layout.metadata.row_group(id),
                            &batch.projected,
                        );
                        layout
                            .builder
                            .morsels
                            .needs_offsets(layout.positions.len(), std::iter::once(cost))
                    };
                    // Fine order-key pruning and pure mandatory offset reads always proceed.
                    // Otherwise apply the shared cold-evidence ROI gate; if skipped while
                    // mandatory offsets (`batch.fields` / `batch.later`) are required, bypass
                    // cold `ColumnIndex` proofs and fetch only the mandatory `OffsetIndex`es.
                    let skip_roi_gate =
                        snapshot.fine_order_key().is_some() || (needs_offsets && !has_proofs);
                    if !skip_roi_gate {
                        let estimated_bytes: usize = read
                            .targets()
                            .iter()
                            .map(|t| t.read.len())
                            .fold(0usize, usize::saturating_add);
                        let cold_bytes =
                            Self::row_group_cold_bytes(&layout.metadata, id, &batch.projected);
                        let action = EvidenceAction::admit_cold_evidence_for_object(
                            snapshot.evidence_policy(),
                            Some(EvidenceCost::RequiresIo { estimated_bytes }),
                            cold_bytes,
                            layout.builder.object_id,
                            &scheduler,
                        );
                        if !action.should_probe() {
                            if needs_offsets && let Some(offset_leaves) = mandatory_offsets {
                                let offsets_read = pages.group_read(
                                    layout.builder.object_id,
                                    layout.builder.file_len,
                                    &layout.metadata,
                                    base_pi.as_ref(),
                                    id,
                                    Vec::new(),
                                    offset_leaves,
                                    &[][..],
                                )?;
                                match offsets_read {
                                    None => {
                                        return Self::lower_with_pruning(
                                            &layout,
                                            id,
                                            row_count,
                                            base_pi,
                                            Some(&batch.projected),
                                            &snapshot,
                                        )
                                        .map(Prepared::Done);
                                    }
                                    Some(offsets_read) if offsets_read.is_local() => {
                                        let provider = offsets_read
                                            .indexes(Vec::new(), &ResidentBytes::new(&scheduler))?;
                                        return Self::lower_with_pruning(
                                            &layout,
                                            id,
                                            row_count,
                                            provider,
                                            Some(&batch.projected),
                                            &snapshot,
                                        )
                                        .map(Prepared::Done);
                                    }
                                    Some(offsets_read) => {
                                        return Ok(Prepared::Fetch {
                                            read: Box::new(offsets_read),
                                            later: Vec::new(),
                                            more_proofs: false,
                                            cold: true,
                                            completed,
                                            projected: batch.projected,
                                        });
                                    }
                                }
                            }
                            return Self::lower_with_pruning(
                                &layout,
                                id,
                                row_count,
                                base_pi,
                                Some(&batch.projected),
                                &snapshot,
                            )
                            .map(Prepared::Done);
                        }
                    }
                    Ok(Prepared::Fetch {
                        read: Box::new(read),
                        later: batch.later,
                        more_proofs: batch.more_proofs,
                        cold: batch.cold,
                        completed,
                        projected: batch.projected,
                    })
                })
                .await?;

            let Prepared::Fetch {
                read,
                later,
                more_proofs,
                cold,
                completed,
                projected,
            } = prepared
            else {
                let Prepared::Done(plan) = prepared else {
                    unreachable!()
                };
                return Ok(plan);
            };

            if cold {
                self.pages.announce_neighbors(
                    self.layout.builder.object_id,
                    &self.layout.metadata,
                    &self.layout.positions,
                    id,
                    &later,
                    io,
                );
            }
            let page_index = io.fetch_decode(*read).await?;
            let layout = Arc::clone(&self.layout);
            let pages = Arc::clone(&self.pages);
            let snapshot = request.clone();
            io.compute(move |ctx| {
                let satisfied = !more_proofs
                    && pages.satisfied_offsets(&layout.metadata, page_index.as_ref(), id, &later);
                if satisfied {
                    return Self::lower_with_pruning(
                        &layout,
                        id,
                        row_count,
                        page_index,
                        Some(&projected),
                        &snapshot,
                    );
                }
                let zones = layout.zones(id, &layout.metadata, page_index.clone());
                let next = PendingPages {
                    layout,
                    id,
                    row_count,
                    pages,
                    refined: page_index,
                    completed,
                };
                zones.before_refinement(Arc::new(Plan::Lazy(Arc::new(next))), &snapshot, ctx)
            })
            .await
        })
    }
}
