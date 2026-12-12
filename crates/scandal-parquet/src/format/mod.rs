//! Parquet as a [`FileFormat`]: opens footers and page indexes, and plans scans from them.

use std::sync::Arc;

use futures::FutureExt as _;
use futures::future::BoxFuture;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::{ParquetMetaData, ParquetMetaDataBuilder};
use rustc_hash::FxHashSet;
use scandal::compile::{CompiledConjunct, DictPushdownEligibility};
mod summary;
mod zones;

use scandal::format::{
    FileFormat, FileMetadata, FilePlan, FileScanRequest, ZoneAnswerCache, ZoneAnswers, ZoneGrain,
};
use scandal::io::ObjectId;
use scandal::plan::{AggRequest, ColMask, FieldId, FieldMask, FieldPath, IoCx};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use crate::{
    ParquetBloomIndex, ParquetBloomStore, ParquetMetadataLoader, ParquetPlanBuilder,
    ParquetSchemaMap, ParquetStatsExtractor,
};

/// Rows per page-index zone assumed when a planning prunes pages rather than whole row groups.
const ROWS_PER_PRUNED_ZONE: u64 = 65_536;

/// Apache Parquet files.
#[derive(Clone, Debug)]
pub struct ParquetFormat {
    session: VortexSession,
}

impl ParquetFormat {
    /// Parquet read with `session`'s Vortex types and functions.
    #[must_use]
    pub const fn new(session: VortexSession) -> Self {
        Self { session }
    }
}

impl FileFormat for ParquetFormat {
    fn name(&self) -> &'static str {
        "parquet"
    }

    fn extension(&self) -> &'static str {
        "parquet"
    }

    fn open<'a>(
        &'a self,
        object: ObjectId,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<dyn FileMetadata>>> {
        async move {
            let file = ParquetFileMetadata::open(object, self.session.clone(), io).await?;
            Ok(Arc::new(file) as Arc<dyn FileMetadata>)
        }
        .boxed()
    }
}

/// A Parquet file's footer, with page indexes for every row group, and its column mapping.
#[derive(Clone, Debug)]
pub struct ParquetFileMetadata {
    metadata: Arc<ParquetMetaData>,
    schema_map: ParquetSchemaMap,
    file_len: u64,
    row_count: u64,
    session: VortexSession,
    /// Zone answers already computed, shared by clones.
    zone_answers: Arc<ZoneAnswerCache>,
}

impl ParquetFileMetadata {
    /// Reads the footer and every row group's page indexes of the file registered as `object`.
    pub async fn open(
        object: ObjectId,
        session: VortexSession,
        io: &mut IoCx<'_>,
    ) -> VortexResult<Self> {
        let file_len = io.scheduler().object_len(object).unwrap_or(0);
        let loader = ParquetMetadataLoader::new(object, file_len);
        let mut metadata = loader.load_footer(io).await?;
        if metadata.num_row_groups() > 0 {
            let row_groups: Vec<usize> = (0..metadata.num_row_groups()).collect();
            let leaves: Vec<usize> =
                (0..metadata.file_metadata().schema_descr().num_columns()).collect();
            metadata = loader
                .load_page_indexes(metadata, &row_groups, &leaves, &leaves, io)
                .await?;
        }
        let mut schema_map =
            ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &session)?;
        // Without refreshed page-index offsets the map still resolves every column; planning then
        // reads page locations from the footer instead.
        let _ = schema_map.refresh_metadata(&metadata);
        let row_count = (0..metadata.num_row_groups())
            .map(|rg| u64::try_from(metadata.row_group(rg).num_rows()).unwrap_or(0))
            .sum();
        Ok(Self {
            metadata,
            schema_map,
            file_len,
            row_count,
            session,
            zone_answers: Arc::default(),
        })
    }

    /// The parsed footer, including page indexes.
    #[must_use]
    pub const fn metadata(&self) -> &Arc<ParquetMetaData> {
        &self.metadata
    }

    /// The root-to-leaf column mapping.
    #[must_use]
    pub const fn schema_map(&self) -> &ParquetSchemaMap {
        &self.schema_map
    }

    /// The file's length in bytes, or 0 when the scheduler did not know it.
    #[must_use]
    pub const fn file_len(&self) -> u64 {
        self.file_len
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
                builder.build_with_schema_map(Arc::clone(metadata), self.schema_map.clone())?
            }
        } else {
            builder
                .with_conjuncts(request.open_conjuncts.to_vec())
                .build_pruned_with_schema_map(Arc::clone(metadata), self.schema_map.clone(), io)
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

impl FileMetadata for ParquetFileMetadata {
    fn dtype(&self) -> &DType {
        self.schema_map.vortex_dtype()
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn summarize(&self, request: &AggRequest) -> Option<Scalar> {
        self.summarize_from_footer(request)
    }

    fn zone_aggregates(&self, requests: &[AggRequest], grain: ZoneGrain) -> Option<ZoneAnswers> {
        let col = AggRequest::shared_top_field(requests)?;
        self.zone_answers
            .get_or_answer(requests, grain, || self.answer_zones(col, requests, grain))
    }

    fn plan<'a>(
        &'a self,
        object: ObjectId,
        request: &'a FileScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<FilePlan>> {
        async move {
            let builder = self.builder(object, request, io);
            let mut file_plan = if request.hints.row_address {
                // Row addresses span the whole file, so nothing is pruned at open time.
                let plan = builder
                    .build_with_schema_map(Arc::clone(&self.metadata), self.schema_map.clone())?;
                FilePlan::new(plan)
            } else {
                self.plan_pruned(builder, object, request, io).await?
            };
            if let Some(counters) = &request.index_probes {
                file_plan.plan =
                    Arc::new(self.bloom_index(object)).attach(file_plan.plan, Arc::clone(counters));
            }
            Ok(file_plan)
        }
        .boxed()
    }

    fn has_membership_index(&self, column: FieldId) -> bool {
        let Some(leaves) = self.schema_map.leaf_range(column) else {
            return false;
        };
        leaves.len() == 1
            && self
                .metadata
                .row_groups()
                .iter()
                .any(|rg| rg.column(leaves.start).bloom_filter_offset().is_some())
    }
}

impl ParquetFileMetadata {
    /// The file's bloom filters, loaded on first probe.
    #[must_use]
    pub fn bloom_index(&self, object: ObjectId) -> ParquetBloomIndex {
        ParquetBloomIndex::loaded(
            object,
            self.session.clone(),
            Arc::clone(&self.metadata),
            self.schema_map.clone(),
        )
    }
}

/// Columns whose conjuncts can be evaluated on dictionary values, plus `extra`.
#[must_use]
pub fn dict_pushdown_cols(conjuncts: &[CompiledConjunct], extra: &[FieldId]) -> ColMask {
    let mut cols: Vec<FieldId> = conjuncts
        .iter()
        .filter_map(|c| match c.dict_pushdown() {
            DictPushdownEligibility::Eligible(col) => Some(col),
            DictPushdownEligibility::Ineligible(_) => None,
        })
        .collect();
    for &col in extra {
        if !cols.contains(&col) {
            cols.push(col);
        }
    }
    ColMask::from_indices(cols)
}
