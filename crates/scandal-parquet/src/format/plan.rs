//! Planning one scan of an opened Parquet file: prune row groups by statistics and bloom
//! filters, read the page indexes the survivors need when they are not resident, then prune
//! pages and lower the plan.

use std::sync::Arc;

use parquet::file::metadata::ParquetMetaDataBuilder;
use rustc_hash::FxHashSet;
use scandal::format::FilePlan;
use scandal::format::{ScanNeeds, ScanRequest};
use scandal::io::ObjectId;
use scandal::plan::{ColMask, FieldMask, FieldPath, IoCx};
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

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
        let object = io.scheduler().register(self.object.clone());
        let builder = self.builder(object, request, io);
        let (mut file_plan, zones) = if !request.allows_open_pruning() {
            // Row addresses span the whole file, so nothing is pruned at open time.
            let all: Vec<usize> = (0..self.metadata.num_row_groups()).collect();
            let indexed = self.page_indexed(object, request, &[], &all, io).await?;
            let plan = builder
                .build_with_schema_map(Arc::clone(&indexed.metadata), indexed.schema_map.clone())?;
            (
                FilePlan::new(plan),
                self.file_zones(request, self.with_planned_zones(indexed)),
            )
        } else {
            self.plan_pruned(builder, object, request, io).await?
        };
        if let Some(counters) = &request.index_probes {
            file_plan.plan =
                Arc::new(self.bloom_index(object)).attach(file_plan.plan, Arc::clone(counters));
        }
        // Row groups are lowered in file order. Page pruning can still reduce
        // the extent, which with_file_zones checks after lowering.
        Ok(match zones {
            Some(file) => file_plan.with_file_zones(request, || Arc::new(file)),
            None => file_plan,
        })
    }

    fn builder(
        &self,
        object: ObjectId,
        request: &ScanRequest,
        io: &IoCx<'_>,
    ) -> ParquetPlanBuilder {
        let (needs, tuning) = (&request.needs, &request.tuning);
        let blueprint = request.blueprint();
        let one_zone =
            tuning.zone_aggregation || needs.ordered.is_some() || request.index_probes.is_some();
        let skip_runtime_zones = needs.dynamic_zone_cols.is_empty()
            && needs.zone_order.is_none()
            && !one_zone
            && !needs.row_address
            && !blueprint.is_aggregate();
        let mut builder = ParquetPlanBuilder::new(self.session.clone(), object)
            .with_object_identity_opt(io.scheduler().object_identity(object))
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

    /// Plans with pruning by row-group statistics, bloom filters, then page indexes.
    async fn plan_pruned(
        &self,
        builder: ParquetPlanBuilder,
        object: ObjectId,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<(FilePlan, Option<Self>)> {
        let has_open_dyn = request.has_open_dynamic_conjuncts();
        let metadata = &self.metadata;
        let static_rgs = if has_open_dyn {
            Some(ParquetStatsExtractor::prune_row_groups(
                metadata,
                &self.schema_map,
                request.static_conjuncts(),
                &self.session,
            )?)
        } else {
            None
        };
        let open_rgs = ParquetStatsExtractor::prune_row_groups(
            metadata,
            &self.schema_map,
            request.open_conjuncts(),
            &self.session,
        )?;
        if open_rgs.is_empty() {
            let plan = builder
                .with_surviving_row_groups(Vec::new())
                .build_with_schema_map(Arc::clone(metadata), self.schema_map.clone())?;
            let static_survivors = static_rgs.unwrap_or_default();
            return Ok((
                FilePlan {
                    plan,
                    static_zones_pruned: self.zones_outside(&static_survivors),
                    dynamic_zones_pruned: self.zone_count(&static_survivors),
                },
                None,
            ));
        }
        // The plan probes the same bloom filters again per page zone: share what this pass reads.
        let bloom_store = Arc::new(ParquetBloomStore::new(object, Arc::clone(metadata)));
        // Runtime membership probes belong to the worker's cost gate and
        // counter scope. Use current bounds for cheap footer statistics above,
        // but don't issue speculative Bloom reads for those keys here.
        let eager = if request.index_probes.is_some() {
            request.static_conjuncts()
        } else {
            request.open_conjuncts()
        };
        let surviving_rgs = bloom_store
            .prune_row_groups(&open_rgs, eager, &self.schema_map, io)
            .await?;
        let static_zones_pruned =
            self.zones_outside(static_rgs.as_deref().unwrap_or(&surviving_rgs));
        let mut dynamic_zones_pruned = static_rgs.map_or(0, |static_rgs| {
            let surviving: FxHashSet<usize> = surviving_rgs.iter().copied().collect();
            let dropped: Vec<usize> = static_rgs
                .into_iter()
                .filter(|rg| !surviving.contains(rg))
                .collect();
            self.zone_count(&dropped)
        });
        let surviving_rows: u64 = surviving_rgs
            .iter()
            .map(|&rg| u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0))
            .sum();
        let surviving = surviving_rgs.clone();
        let builder = builder
            .with_surviving_row_groups(surviving_rgs)
            .with_bloom_store(bloom_store);
        let (needs, tuning) = (&request.needs, &request.tuning);
        let fold_zones =
            tuning.zone_aggregation && needs.ordered.is_none() && request.index_probes.is_none();
        // A row group sequence can prune pages when materialized, even if its
        // current extent spans the file. Only certify such a sequence when it
        // has no deferred page predicates.
        let complete = (fold_zones || eager.is_empty() || surviving.len() == 1)
            && surviving.iter().copied().eq(0..metadata.num_row_groups());
        let mut zones = None;
        let plan = if fold_zones {
            if metadata.num_row_groups() > 1 {
                // Without page indexes, each row group is one zone the aggregate folds whole.
                let row_group_meta = Arc::new(
                    ParquetMetaDataBuilder::new(metadata.file_metadata().clone())
                        .set_row_groups(metadata.row_groups().to_vec())
                        .build(),
                );
                let mut schema_map = self.schema_map.clone();
                schema_map.refresh_metadata(&row_group_meta)?;
                builder.build_with_schema_map(row_group_meta, schema_map)?
            } else {
                let indexed = self
                    .page_indexed(object, request, request.open_conjuncts(), &surviving, io)
                    .await?;
                let plan = builder.build_with_schema_map(
                    Arc::clone(&indexed.metadata),
                    indexed.schema_map.clone(),
                )?;
                if complete {
                    zones = self.with_planned_zones(indexed);
                }
                plan
            }
        } else {
            let indexed = self
                .page_indexed(object, request, request.open_conjuncts(), &surviving, io)
                .await?;
            let builder = builder.with_conjuncts(eager.to_vec());
            let metadata = Arc::clone(&indexed.metadata);
            let schema_map = indexed.schema_map.clone();
            // The bloom pass above already checked every eager conjunct. Ordinary scans can
            // prune pages as workers claim groups. Keep eager pruning available for dynamic
            // accounting and requests that depend on the layout of the surviving zones.
            let plan = if surviving.len() > 1
                && !has_open_dyn
                && needs == &ScanNeeds::default()
                && request.index_probes.is_none()
                && !request.blueprint().is_aggregate()
            {
                builder.build_with_schema_map(metadata, schema_map)?
            } else {
                builder
                    .build_pruned_with_schema_map(metadata, schema_map, io)
                    .await?
            };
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
