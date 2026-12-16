//! Classify groups using the open footer. Advertise optional membership
//! and defer fine-grained page reads until workers need the group.

use scandal::compile::MembershipClause;
use scandal::format::ExpandedFile;
use scandal::format::ExpansionRequest;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::plan::{ColMask, FieldMask, FieldPath, IoCx};
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::PageRefinement;
use super::ParquetFile;
use super::page_indexes::PageIndexed;
use crate::{ParquetBloomStore, ParquetPlanBuilder, ParquetStatsExtractor};

/// Footer decisions retained across a batched page-index read.
struct GroupPlan {
    builder: ParquetPlanBuilder,
    groups: Vec<usize>,
    static_zones_pruned: u64,
    dynamic_zones_pruned: u64,
}

enum GroupPlanning {
    Ready(ExpandedFile),
    ReadPages(Box<(GroupPlan, PageRefinement)>),
}

impl ParquetFile {
    /// Plans this query's scan of the file, registering it on `io`'s scheduler.
    pub(crate) async fn plan_file(
        &self,
        request: &ExpansionRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<ExpandedFile> {
        let object = io.bind_object(&self.object)?;
        self.plan_bound(object, request, io, None).await
    }

    /// A directly registered file already has its execution-local object id.
    pub(crate) async fn plan_bound(
        &self,
        object: ObjectId,
        request: &ExpansionRequest,
        io: &mut IoCx<'_>,
        identity: Option<ObjectIdentity>,
    ) -> VortexResult<ExpandedFile> {
        let identity = identity.or_else(|| io.scheduler().object_identity(object));
        let file = self.clone();
        let snapshot = request.clone();
        let planning = io
            .compute(move |_| file.plan_groups(object, identity, &snapshot))
            .await?;
        match planning {
            GroupPlanning::Ready(file) => Ok(file),
            GroupPlanning::ReadPages(pending) => {
                let (plan, pages) = *pending;
                let metadata = pages.read(object, &self.metadata, &plan.groups, io).await?;
                let file = self.clone();
                let snapshot = request.clone();
                io.compute(move |_| {
                    let indexed = pages.indexed(&file.schema_map, metadata)?;
                    file.lower_groups(plan, &snapshot, indexed)
                })
                .await
            }
        }
    }

    fn builder(
        &self,
        object: ObjectId,
        request: &ExpansionRequest,
        zone_aggregation: bool,
    ) -> ParquetPlanBuilder {
        let requirements = request.requirements();
        let mut builder = ParquetPlanBuilder::new(self.session.clone(), object)
            .with_membership_leaves(self.membership_leaves(request))
            .with_probe_counters(request.index_probes().cloned())
            .with_projected_cols(self.open_cols(request))
            .with_dictionary_columns(request)
            .with_dynamic_zone_cols(requirements.dynamic_zone_cols.clone())
            .with_skip_runtime_zone_index(!request.needs_runtime_zones(zone_aggregation))
            .with_file_len(self.file_len)
            .with_file_deletes(request.deletes().cloned());
        builder.morsels = request.page_morsels(self.metadata.num_row_groups(), zone_aggregation);
        if let Some(ordered) = requirements.ordered.filter(|order| order.fine_zones) {
            builder = builder.with_sorted_key_col(ordered.column);
        }
        builder
    }

    /// The projected columns plus every column the needs ask zone evidence on.
    pub(super) fn open_cols(&self, request: &ExpansionRequest) -> ColMask {
        let total = request.physical_columns();
        let zone_cols = &request.requirements().dynamic_zone_cols;
        if zone_cols.is_empty() {
            return total;
        }
        if let Some(existing) = total.indices() {
            let mut merged = existing.to_vec();
            merged.extend_from_slice(zone_cols);
            return ColMask::from_indices(merged);
        }
        if let Some(masks) = total.field_masks() {
            let mut merged = masks.to_vec();
            if let DType::Struct(fields, _) = self.schema_map.vortex_dtype() {
                for zone_col in zone_cols {
                    if let Some(name) = fields.names().get(zone_col.0) {
                        merged.push(FieldMask::Prefix(FieldPath::from_name(name.as_ref())));
                    }
                }
            }
            return ColMask::from_masks(merged);
        }
        total
    }

    /// Bind keys once per file. Keeping a predicate for runtime evidence is
    /// independent of permission to compact rows while opening the file.
    fn membership_leaves(&self, request: &ExpansionRequest) -> Vec<usize> {
        let dynamic = request
            .requirements()
            .dynamic_zone_cols
            .iter()
            .filter_map(|&field| ParquetBloomStore::leaf(&self.schema_map, field));
        let current = request
            .open_conjuncts()
            .iter()
            .flat_map(|c| MembershipClause::extract_all(&c.eval))
            .filter_map(|clause| ParquetBloomStore::membership_leaf(&self.schema_map, &clause));
        let mut leaves: Vec<_> = dynamic.chain(current).collect();
        leaves.sort_unstable();
        leaves.dedup();
        leaves
    }

    /// Apply footer proofs and lower immediately unless page reads are needed.
    fn plan_groups(
        &self,
        object: ObjectId,
        identity: Option<ObjectIdentity>,
        request: &ExpansionRequest,
    ) -> VortexResult<GroupPlanning> {
        let zone_aggregation = request.prefers_zone_aggregation(self.schema_map.vortex_dtype());
        let builder = self
            .builder(object, request, zone_aggregation)
            .with_object_identity_opt(identity);
        let prune = request.allows_open_pruning();
        let metadata = &self.metadata;
        let predicates = request.open_conjuncts();
        let (open_rgs, static_zones_pruned, dynamic_zones_pruned, footer) = if prune {
            let mut footer = ParquetStatsExtractor::select_groups(
                metadata,
                &self.schema_map,
                predicates,
                Some(request),
                &self.session,
            )?;
            (
                std::mem::take(&mut footer.kept),
                footer.selection.static_zones_pruned,
                footer.selection.dynamic_zones_pruned,
                Some(footer),
            )
        } else {
            ((0..metadata.num_row_groups()).collect(), 0, 0, None)
        };
        let prefer_zone_aggregation =
            prune && zone_aggregation && !request.requires_field_sources();
        // Page cuts remain useful to the worker even when the file's
        // physical coordinates must survive lowering unchanged.
        let builder = if prefer_zone_aggregation || (!prune && predicates.is_empty()) {
            builder
        } else {
            builder.with_page_filters(predicates, prune)
        };
        let footer_only =
            open_rgs.is_empty() || (prefer_zone_aggregation && metadata.num_row_groups() > 1);
        let mut plan = GroupPlan {
            builder,
            groups: open_rgs,
            static_zones_pruned,
            dynamic_zones_pruned,
        };
        if !footer_only
            && let Some(pages) =
                self.page_refinement(request, plan.groups.len(), plan.builder.morsels)
        {
            // A consumer inspecting the fields synchronously needs the final cuts.
            // Otherwise publish the group first. Its evidence, or cancellation of
            // the scan, may eliminate refinement before any reads are issued.
            if request.requires_field_sources() || pages.resident(metadata, &plan.groups) {
                return Ok(GroupPlanning::ReadPages(Box::new((plan, pages))));
            }
            if request.may_read_page_indexes() {
                let proofs = match footer {
                    Some(footer) if plan.builder.skip_runtime_zone_index => {
                        footer.proofs(request, &self.session)?
                    }
                    _ => Vec::new(),
                };
                plan.builder = plan.builder.with_page_refinement(pages, proofs);
            }
        }
        let indexed = self.resident_pages(footer_only)?;
        self.lower_groups(plan, request, indexed)
            .map(GroupPlanning::Ready)
    }

    fn lower_groups(
        &self,
        group_plan: GroupPlan,
        request: &ExpansionRequest,
        indexed: PageIndexed,
    ) -> VortexResult<ExpandedFile> {
        let mut file = group_plan
            .builder
            .with_surviving_row_groups(group_plan.groups)
            .build_expanded(indexed.metadata, indexed.schema_map, Some(request))?;
        file.static_zones_pruned += group_plan.static_zones_pruned;
        file.dynamic_zones_pruned += group_plan.dynamic_zones_pruned;
        Ok(file)
    }
}
