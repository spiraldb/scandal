//! Classify groups using the open footer. Advertise optional membership
//! and defer fine-grained page reads until workers need the group.

use scandal::compile::MembershipClause;
use scandal::format::ExpandedFile;
use scandal::format::ExpansionRequest;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::kernel::ObjectLatencyProfile;
use scandal::plan::IoContext;
use std::sync::Arc;
use vortex_error::VortexResult;

use super::PageRefinement;
use super::ParquetFile;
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
        io: &mut IoContext<'_>,
    ) -> VortexResult<ExpandedFile> {
        let object = io.bind_object(&self.object)?;
        self.plan_bound(object, request, io, None).await
    }

    /// A directly registered file already has its execution-local object id.
    pub(crate) async fn plan_bound(
        &self,
        object: ObjectId,
        request: &ExpansionRequest,
        io: &mut IoContext<'_>,
        identity: Option<ObjectIdentity>,
    ) -> VortexResult<ExpandedFile> {
        let identity = identity.or_else(|| io.scheduler().object_identity(object));
        let profile = io.scheduler().latency_profile(object);
        let file = self.clone();
        let snapshot = request.clone();
        let planning = io
            .compute(move |_| file.plan_groups(object, identity, &snapshot, profile))
            .await?;
        match planning {
            GroupPlanning::Ready(file) => Ok(file),
            GroupPlanning::ReadPages(pending) => {
                let (plan, pages) = *pending;
                let page_index = pages
                    .read_provider(
                        object,
                        &self.metadata,
                        self.metadata.page_index(),
                        &plan.groups,
                        None,
                        io,
                    )
                    .await?;
                let file = self.clone();
                let snapshot = request.clone();
                io.compute(move |_| file.lower_groups(plan, &snapshot, page_index))
                    .await
            }
        }
    }

    fn builder(
        &self,
        object: ObjectId,
        request: &ExpansionRequest,
        profile: Option<ObjectLatencyProfile>,
    ) -> ParquetPlanBuilder {
        let requirements = request.requirements();
        let mut builder = ParquetPlanBuilder::new(self.session.clone(), object)
            .with_membership_leaves(self.membership_leaves(request))
            .with_probe_counters(request.index_probes().cloned())
            .with_projected_cols(request.open_columns(self.schema_map.vortex_dtype()))
            .with_dictionary_columns(request)
            .with_dynamic_zone_cols(requirements.dynamic_zone_cols.clone())
            .with_skip_runtime_zone_index(!request.needs_runtime_zones())
            .with_file_len(self.file_len)
            .with_file_deletes(request.deletes().cloned());
        builder.morsels = request.page_morsels(self, self.metadata.num_row_groups(), profile);
        if let super::page_indexes::PageIndexes::Leaves {
            tail: Some((tail_range, tail_bytes)),
            ..
        } = &self.page_indexes
            && self.metadata.row_groups().iter().any(|rg| {
                builder.membership_leaves.iter().any(|&leaf| {
                    rg.columns()
                        .get(leaf)
                        .and_then(|chunk| chunk.bloom_filter_offset())
                        .and_then(|off| u64::try_from(off).ok())
                        .is_some_and(|off| off >= tail_range.start && off < tail_range.end)
                })
            })
        {
            builder.tail = Some((tail_range.clone(), tail_bytes.clone()));
        }
        if let Some(key) = request.fine_order_key() {
            builder = builder.with_sorted_key_col(key);
        }
        builder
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
        profile: Option<ObjectLatencyProfile>,
    ) -> VortexResult<GroupPlanning> {
        let mut builder = self
            .builder(object, request, profile)
            .with_object_identity_opt(identity);
        let prune = request.allows_open_pruning();
        let metadata = &self.metadata;
        let predicates = request.open_conjuncts();
        let (open_rgs, static_zones_pruned, dynamic_zones_pruned) = if prune {
            let footer = ParquetStatsExtractor::select_groups(
                metadata,
                &self.schema_map,
                predicates,
                Some(request),
                &self.session,
            )?;
            builder.proofs = footer.proofs;
            if !footer.open_rg_stats.is_empty() {
                builder.open_rg_stats = Some(footer.open_rg_stats);
            }
            (
                footer.kept,
                footer.selection.static_zones_pruned,
                footer.selection.dynamic_zones_pruned,
            )
        } else {
            ((0..metadata.num_row_groups()).collect(), 0, 0)
        };
        let mut plan = GroupPlan {
            builder: builder.with_page_filters(predicates, prune),
            groups: open_rgs,
            static_zones_pruned,
            dynamic_zones_pruned,
        };
        let indexes = request.page_index_plan();
        if !plan.groups.is_empty()
            && let Some(pages) =
                self.page_refinement(request, indexes, plan.groups.len(), plan.builder.morsels)
        {
            if indexes.at_open(|| pages.resident(metadata, &plan.groups)) {
                return Ok(GroupPlanning::ReadPages(Box::new((plan, pages))));
            }
            plan.builder.pages = Some(Arc::new(pages));
        }
        self.lower_groups(plan, request, None)
            .map(GroupPlanning::Ready)
    }

    fn lower_groups(
        &self,
        group_plan: GroupPlan,
        request: &ExpansionRequest,
        page_index: Option<Arc<dyn parquet::file::metadata::page_index::PageIndexProvider>>,
    ) -> VortexResult<ExpandedFile> {
        let mut file = group_plan
            .builder
            .with_page_index(page_index)
            .with_surviving_row_groups(group_plan.groups)
            .build_expanded(
                Arc::clone(&self.metadata),
                self.schema_map.clone(),
                Some(request),
            )?;
        file.static_zones_pruned += group_plan.static_zones_pruned;
        file.dynamic_zones_pruned += group_plan.dynamic_zones_pruned;
        Ok(file)
    }
}
