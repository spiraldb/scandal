//! Classify groups using the open footer. Advertise optional membership
//! and defer fine-grained page reads until workers need the group.

use std::sync::Arc;

use rustc_hash::FxHashSet;
use scandal::compile::MembershipClause;
use scandal::format::FilePlan;
use scandal::format::ScanRequest;
use scandal::io::{ObjectId, ObjectIdentity};
use scandal::plan::{ColMask, FieldMask, FieldPath, IoCx};
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::PageRefinement;
use super::{ParquetFile, dict_pushdown_cols};
use crate::{ParquetBloomStore, ParquetPlanBuilder, ParquetStatsExtractor};

/// Rows per page-index zone assumed when a planning prunes pages rather than whole row groups.
const ROWS_PER_PRUNED_ZONE: u64 = 65_536;

impl ParquetFile {
    /// Plans this query's scan of the file, registering it on `io`'s scheduler.
    pub(crate) async fn plan_file(
        &self,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<FilePlan> {
        let object = io.bind_object(&self.object)?;
        self.plan_bound(object, request, io, None).await
    }

    /// A directly registered file already has its execution-local object id.
    pub(crate) async fn plan_bound(
        &self,
        object: ObjectId,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
        identity: Option<ObjectIdentity>,
    ) -> VortexResult<FilePlan> {
        let builder = self
            .builder(object, request)
            .with_object_identity_opt(identity.or_else(|| io.scheduler().object_identity(object)));
        let (file_plan, zones) = self.plan_groups(builder, object, request, io).await?;
        // Row groups are lowered in file order. Page pruning can still reduce
        // the extent, which with_file_zones checks after lowering.
        Ok(match zones {
            Some(file) => file_plan.with_file_zones(request, || Arc::new(file)),
            None => file_plan,
        })
    }

    fn builder(&self, object: ObjectId, request: &ScanRequest) -> ParquetPlanBuilder {
        let (needs, tuning) = (&request.needs, &request.tuning);
        let blueprint = request.blueprint();
        let one_zone = tuning.zone_aggregation || needs.ordered.is_some();
        let skip_runtime_zones = needs.dynamic_zone_cols.is_empty()
            && needs.zone_order.is_none()
            && !one_zone
            && !needs.row_address
            && !blueprint.is_aggregate();
        let mut builder = ParquetPlanBuilder::new(self.session.clone(), object)
            .with_membership_leaves(self.membership_leaves(request))
            .with_probe_counters(request.index_probes.clone())
            .with_projected_cols(self.open_cols(request))
            .with_expected_workers(tuning.expected_workers)
            .with_dict_pushdown_cols(dict_pushdown_cols(
                request.open_conjuncts(),
                &tuning.dict_cols,
            ))
            .with_dynamic_zone_cols(needs.dynamic_zone_cols.clone())
            .with_skip_runtime_zone_index(skip_runtime_zones)
            .with_file_len(self.file_len)
            .with_file_deletes(request.deletes.clone());
        if let Some(ordered) = needs.ordered {
            builder = if ordered.fine_zones {
                builder.with_sorted_key_col(ordered.column)
            } else {
                builder.with_target_morsel_rows(None)
            };
        } else if tuning.random_access
            || (needs.zone_order.is_some() && self.metadata.num_row_groups() <= 1)
        {
            // Page-sized morsels: the smallest units a zone order or a row lookup addresses.
            builder = builder.with_target_morsel_rows(Some(1));
        } else if one_zone {
            builder = builder.with_target_morsel_rows(None);
        } else if let Some(rows) = tuning.target_morsel_rows {
            builder = builder.with_target_morsel_rows(Some(rows));
        } else if tuning.coarse_morsels {
            builder = builder.with_target_morsel_rows(None);
        }
        builder
    }

    /// The projected columns plus every column the needs ask zone evidence on.
    pub(super) fn open_cols(&self, request: &ScanRequest) -> ColMask {
        let total = request.physical_columns();
        let zone_cols = &request.needs.dynamic_zone_cols;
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
    fn membership_leaves(&self, request: &ScanRequest) -> Vec<usize> {
        let dynamic = request
            .needs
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

    /// Unless an independent probe can avoid the read, let the existing
    /// batched page-index request cover all surviving groups.
    fn deferred_pages(
        &self,
        builder: &ParquetPlanBuilder,
        request: &ScanRequest,
        groups: &[usize],
    ) -> Option<PageRefinement> {
        if request.requires_field_tables()
            || request.blueprint().is_aggregate()
            || builder.membership_leaves.is_empty()
        {
            return None;
        }
        let pages = self.page_refinement(request, request.open_conjuncts(), groups.len())?;
        groups
            .iter()
            .any(|&id| {
                builder.has_membership(&self.metadata, id) && pages.has_entries(&self.metadata, id)
            })
            .then_some(pages)
    }

    /// Apply cheap footer proofs before requesting any page metadata.
    async fn plan_groups(
        &self,
        builder: ParquetPlanBuilder,
        object: ObjectId,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(FilePlan, Option<Self>)> {
        let prune = request.allows_open_pruning();
        let has_open_dyn = prune && request.has_open_dynamic_conjuncts();
        let metadata = &self.metadata;
        let predicates = request.open_conjuncts();
        let open_rgs = if prune {
            ParquetStatsExtractor::prune_row_groups(
                metadata,
                &self.schema_map,
                predicates,
                &self.session,
            )?
        } else {
            (0..metadata.num_row_groups()).collect()
        };
        let (static_zones_pruned, mut dynamic_zones_pruned) = if has_open_dyn {
            let static_rgs = ParquetStatsExtractor::prune_row_groups(
                metadata,
                &self.schema_map,
                request.static_conjuncts(),
                &self.session,
            )?;
            let skipped = self.zones_outside(&static_rgs);
            (
                skipped,
                self.zones_outside(&open_rgs).saturating_sub(skipped),
            )
        } else {
            (self.zones_outside(&open_rgs), 0)
        };
        let fold_zones =
            prune && request.tuning.zone_aggregation && !request.requires_field_tables();
        let footer_only = open_rgs.is_empty() || (fold_zones && metadata.num_row_groups() > 1);
        let complete = (!prune || fold_zones || predicates.is_empty() || open_rgs.len() == 1)
            && open_rgs.iter().copied().eq(0..metadata.num_row_groups());
        let surviving_rows: u64 = open_rgs
            .iter()
            .map(|&rg| u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0))
            .sum();
        let mut zones = None;
        let plan = if footer_only {
            let mut schema = self.schema_map.clone();
            let footer = if metadata.page_index().is_some() {
                // Preserve sharing of the row group and column descriptors.
                let footer = Arc::new(
                    metadata
                        .as_ref()
                        .clone()
                        .into_builder()
                        .set_page_index(None)
                        .build(),
                );
                schema.refresh_metadata(&footer)?;
                footer
            } else {
                Arc::clone(metadata)
            };
            builder
                .with_surviving_row_groups(open_rgs)
                .build_with_schema_map(footer, schema)?
        } else if let Some(pages) = self.deferred_pages(&builder, request, &open_rgs) {
            let builder = builder
                .with_surviving_row_groups(open_rgs)
                .with_page_refinement(pages);
            let builder = if prune {
                builder.with_conjuncts(predicates.to_vec())
            } else {
                builder
            };
            builder.build_with_schema_map(Arc::clone(metadata), self.schema_map.clone())?
        } else {
            let indexed = self
                .page_indexed(
                    object,
                    request,
                    if prune { predicates } else { &[] },
                    &open_rgs,
                    io,
                )
                .await?;
            let builder = builder.with_surviving_row_groups(open_rgs);
            let builder = if fold_zones || !prune {
                builder
            } else {
                builder.with_conjuncts(predicates.to_vec())
            };
            let plan = builder
                .build_with_schema_map(Arc::clone(&indexed.metadata), indexed.schema_map.clone())?;
            if complete {
                zones = self.with_planned_zones(indexed);
            }
            plan
        };
        if has_open_dyn
            && request.static_conjuncts().is_empty()
            && surviving_rows > plan.row_count()
        {
            let page_pruned_rows = surviving_rows - plan.row_count();
            dynamic_zones_pruned = dynamic_zones_pruned
                .saturating_add((page_pruned_rows / ROWS_PER_PRUNED_ZONE).max(1));
        }
        let zones = if complete {
            self.file_zones(request, zones)
        } else {
            None
        };
        Ok((
            FilePlan {
                plan,
                static_zones_pruned,
                dynamic_zones_pruned,
            },
            zones,
        ))
    }

    /// Prefer newly read page indexes, falling back to the resident ones
    /// only for a plan of every row group in file order.
    fn file_zones(&self, request: &ScanRequest, planned: Option<Self>) -> Option<Self> {
        if request.needs.finest_zones.is_empty() {
            return None;
        }
        Some(planned.unwrap_or_else(|| self.clone()))
    }

    /// Zones in the row groups `row_groups` leaves out.
    fn zones_outside(&self, row_groups: &[usize]) -> u64 {
        if row_groups.len() == self.metadata.num_row_groups() {
            return 0;
        }
        let kept: FxHashSet<usize> = row_groups.iter().copied().collect();
        let dropped: Vec<usize> = (0..self.metadata.num_row_groups())
            .filter(|rg| !kept.contains(rg))
            .collect();
        self.zone_count(&dropped)
    }

    /// Zones in `row_groups`: each row group's page count, or 1 without a page index.
    fn zone_count(&self, row_groups: &[usize]) -> u64 {
        let page_index = self.metadata.page_index();
        let num_cols = self.metadata.file_metadata().schema_descr().num_columns();
        row_groups
            .iter()
            .filter(|&&rg| rg < self.metadata.num_row_groups())
            .map(|&rg| {
                page_index
                    .and_then(|pi| {
                        (0..num_cols)
                            .filter_map(|col| pi.offset_index(rg, col))
                            .map(|oi| u64::try_from(oi.page_locations().len()).unwrap_or(0))
                            .find(|&pages| pages > 1)
                    })
                    .unwrap_or(1)
            })
            .sum()
    }
}
