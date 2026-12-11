//! Planning one scan of an opened Parquet file: prune row groups by statistics and bloom
//! filters, read the page indexes the survivors need when they are not resident, then prune
//! pages and lower the plan.

use std::sync::Arc;

use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataBuilder};
use rustc_hash::FxHashSet;
use scandal::compile::CompiledConjunct;
use scandal::format::{FilePlan, FileScanRequest};
use scandal::io::ObjectId;
use scandal::plan::{ColMask, FieldId, FieldMask, FieldPath, IoCx};
use vortex_array::dtype::DType;
use vortex_error::VortexResult;

use super::{PageIndexes, ParquetFileMetadata, dict_pushdown_cols};
use crate::{
    PageIndexLeaves, PageIndexScan, ParquetBloomStore, ParquetMetadataLoader, ParquetPlanBuilder,
    ParquetSchemaMap, ParquetStatsExtractor,
};

/// Rows per page-index zone assumed when a planning prunes pages rather than whole row groups.
const ROWS_PER_PRUNED_ZONE: u64 = 65_536;

impl ParquetFileMetadata {
    /// Plans this query's scan of the file, whose reads go to `object`.
    pub(super) async fn plan_file(
        &self,
        object: ObjectId,
        request: &FileScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<FilePlan> {
        let builder = self.builder(object, request, io);
        let mut file_plan = if request.hints.row_address {
            // Row addresses span the whole file, so nothing is pruned at open time.
            let all: Vec<usize> = (0..self.metadata.num_row_groups()).collect();
            let (metadata, schema_map) = self.page_indexed(object, request, &[], &all, io).await?;
            FilePlan::new(builder.build_with_schema_map(metadata, schema_map)?)
        } else {
            self.plan_pruned(builder, object, request, io).await?
        };
        if let Some(counters) = &request.index_probes {
            file_plan.plan =
                Arc::new(self.bloom_index(object)).attach(file_plan.plan, Arc::clone(counters));
        }
        Ok(file_plan)
    }

    /// The footer and column mapping to plan `row_groups` with: as resident, or with the page
    /// indexes the scan needs read for just those row groups, in one batched read that starts
    /// from the footer tail already fetched. The read indexes are not kept, so this file's zone
    /// answers stay what the footer alone says.
    async fn page_indexed(
        &self,
        object: ObjectId,
        request: &FileScanRequest,
        conjuncts: &[CompiledConjunct],
        row_groups: &[usize],
        io: &mut IoCx<'_>,
    ) -> VortexResult<(Arc<ParquetMetaData>, ParquetSchemaMap)> {
        let footer = || (Arc::clone(&self.metadata), self.schema_map.clone());
        let PageIndexes::Unread { tail } = &self.page_indexes else {
            return Ok(footer());
        };
        let cols = self.open_cols(request);
        let extra = Self::indexed_hint_cols(request);
        let scan = PageIndexScan {
            cols: &cols,
            conjuncts,
            extra_indexed_cols: &extra,
            load_offset_index: true,
            surviving_row_groups: row_groups.len(),
        };
        let Some(leaves) = PageIndexLeaves::for_scan(&self.metadata, &self.schema_map, scan) else {
            return Ok(footer());
        };
        let metadata = ParquetMetadataLoader::new(object, self.file_len)
            .load_page_indexes_with_tail(
                Arc::clone(&self.metadata),
                row_groups,
                &leaves.filter,
                &leaves.offset,
                tail.as_ref(),
                io,
            )
            .await?;
        let mut schema_map = self.schema_map.clone();
        schema_map.refresh_metadata(&metadata)?;
        Ok((metadata, schema_map))
    }

    /// Columns the hints keep per-page evidence on though no conjunct filters them: those
    /// dynamic filters tighten on, and the columns zones are ordered or reordered by.
    fn indexed_hint_cols(request: &FileScanRequest) -> Vec<FieldId> {
        let hints = &request.hints;
        let mut cols = hints.dynamic_zone_cols.clone();
        cols.extend(hints.ordered.map(|ordered| ordered.column));
        cols.extend(hints.zone_order.map(|order| order.column));
        cols.sort_unstable();
        cols.dedup();
        cols
    }

    fn builder(
        &self,
        object: ObjectId,
        request: &FileScanRequest,
        io: &IoCx<'_>,
    ) -> ParquetPlanBuilder {
        let hints = &request.hints;
        let blueprint = &request.blueprint;
        let one_zone =
            hints.zone_aggregation || hints.ordered.is_some() || request.index_probes.is_some();
        let skip_runtime_zones = hints.dynamic_zone_cols.is_empty()
            && hints.zone_order.is_none()
            && !one_zone
            && !hints.row_address
            && !blueprint.is_aggregate();
        let mut builder = ParquetPlanBuilder::new(self.session.clone(), object)
            .with_object_identity_opt(io.scheduler().object_identity(object))
            .with_projected_cols(self.open_cols(request))
            .with_expected_workers(hints.expected_workers)
            .with_dict_pushdown_cols(dict_pushdown_cols(&blueprint.conjuncts, &hints.dict_cols))
            .with_dynamic_zone_cols(hints.dynamic_zone_cols.clone())
            .with_skip_runtime_zone_index(skip_runtime_zones)
            .with_file_len(self.file_len);
        if let Some(ordered) = hints.ordered {
            builder = if ordered.fine_zones {
                builder.with_sorted_key_col(ordered.column)
            } else {
                builder.with_target_morsel_rows(None)
            };
        } else if hints.random_access
            || (hints.zone_order.is_some() && self.metadata.num_row_groups() <= 1)
        {
            // Page-sized morsels: the smallest units a zone order or a row lookup addresses.
            builder = builder.with_target_morsel_rows(Some(1));
        } else if one_zone {
            builder = builder.with_target_morsel_rows(None);
        } else if let Some(rows) = hints.target_morsel_rows {
            builder = builder.with_target_morsel_rows(Some(rows));
        } else if hints.coarse_morsels {
            builder = builder.with_target_morsel_rows(None);
        }
        builder
    }

    /// The projected columns plus every column the hints need zone evidence on.
    fn open_cols(&self, request: &FileScanRequest) -> ColMask {
        let total = &request.blueprint.masks.total_cols;
        let zone_cols = &request.hints.dynamic_zone_cols;
        if zone_cols.is_empty() {
            return total.clone();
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
        total.clone()
    }

    /// Plans with pruning by row-group statistics, bloom filters, then page indexes.
    async fn plan_pruned(
        &self,
        builder: ParquetPlanBuilder,
        object: ObjectId,
        request: &FileScanRequest,
        io: &mut IoCx<'_>,
    ) -> VortexResult<FilePlan> {
        let has_open_dyn = request.has_open_dynamic_conjuncts;
        let metadata = &self.metadata;
        let static_rgs = if has_open_dyn {
            Some(ParquetStatsExtractor::prune_row_groups(
                metadata,
                &self.schema_map,
                &request.static_conjuncts,
                &self.session,
            )?)
        } else {
            None
        };
        let open_rgs = ParquetStatsExtractor::prune_row_groups(
            metadata,
            &self.schema_map,
            &request.open_conjuncts,
            &self.session,
        )?;
        if open_rgs.is_empty() {
            let plan = builder
                .with_surviving_row_groups(Vec::new())
                .build_with_schema_map(Arc::clone(metadata), self.schema_map.clone())?;
            return Ok(FilePlan {
                plan,
                dynamic_zones_pruned: static_rgs.map_or(0, |rgs| self.zone_count(&rgs)),
            });
        }
        let surviving_rgs = ParquetBloomStore::new(object, Arc::clone(metadata))
            .prune_row_groups(&open_rgs, &request.open_conjuncts, &self.schema_map, io)
            .await?;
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
        let builder = builder.with_surviving_row_groups(surviving_rgs);
        let hints = &request.hints;
        let fold_zones =
            hints.zone_aggregation && hints.ordered.is_none() && request.index_probes.is_none();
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
                let (metadata, schema_map) = self
                    .page_indexed(object, request, &request.open_conjuncts, &surviving, io)
                    .await?;
                builder.build_with_schema_map(metadata, schema_map)?
            }
        } else {
            let (metadata, schema_map) = self
                .page_indexed(object, request, &request.open_conjuncts, &surviving, io)
                .await?;
            builder
                .with_conjuncts(request.open_conjuncts.to_vec())
                .build_pruned_with_schema_map(metadata, schema_map, io)
                .await?
        };
        if has_open_dyn && request.static_conjuncts.is_empty() && surviving_rows > plan.row_count()
        {
            let page_pruned_rows = surviving_rows - plan.row_count();
            dynamic_zones_pruned = dynamic_zones_pruned
                .saturating_add((page_pruned_rows / ROWS_PER_PRUNED_ZONE).max(1));
        }
        Ok(FilePlan {
            plan,
            dynamic_zones_pruned,
        })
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
