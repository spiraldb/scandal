//! A group keeps its original file ordinal even when the preceding groups
//! have been pruned. Only its position in the output sequence changes.

use std::ops::Range;
use std::slice;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;

use futures::future::BoxFuture;
use parquet::file::metadata::ParquetMetaData;
use scandal::ScanQuery;
use scandal::format::ScanRequest;
use scandal::io::{IoIntent, IoRequest, Priority};
use scandal::plan::{
    DeleteSource, FieldId, IoCx, LazyLayout, LazyNode, MetadataRequest, PartitionIndex,
    PartitionSource, Plan, ReadPreview, RowSet,
};
use vortex_array::dtype::DType;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_err};

use super::ParquetPlanBuilder;
use crate::chunk::{ParquetRowGroupFieldTable, ParquetRowGroupShared, SharedRowGroupDictCache};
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
    pub(super) relevant_leaves: Option<Arc<[usize]>>,
    pub(super) projected_leaves: Option<Arc<[usize]>>,
    pub(super) next_share_id: Arc<AtomicU64>,
}

#[derive(Debug)]
pub(super) struct StaticLiveRowsDeleteSource {
    pub(super) live: RowSet,
}

impl DeleteSource for StaticLiveRowsDeleteSource {
    fn preloaded(&self) -> scandal::plan::PreloadedDeletes<'_> {
        scandal::plan::PreloadedDeletes::Included(&self.live)
    }

    fn fetch_deleted(
        &self,
        surviving: &RowSet,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        let deleted = surviving.difference(&self.live);
        Box::pin(async move { Ok(deleted) })
    }
}

#[derive(Debug)]
struct GroupSequence(Arc<RowGroups>);

impl PartitionSource for GroupSequence {
    fn may_open_files(&self) -> bool {
        false
    }
    fn region_count(&self) -> usize {
        self.0.positions.len()
    }
    fn positions(&self) -> Option<&dyn PartitionIndex> {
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
        )?;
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

    fn materialize(&self, idx: usize, _query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let &(group, _) = self
            .0
            .positions
            .get(idx)
            .ok_or_else(|| vortex_err!("unknown group ordinal {idx}"))?;
        self.0.plan_group(group)
    }
}

impl PartitionIndex for GroupSequence {
    fn row_count(&self) -> u64 {
        self.0.total_rows
    }
    fn child_row_range(&self, idx: usize) -> Range<u64> {
        self.0.positions[idx].1
            ..self
                .0
                .positions
                .get(idx + 1)
                .map_or(self.0.total_rows, |&(_, start)| start)
    }
}

impl RowGroups {
    pub(super) fn into_plan(self) -> VortexResult<Arc<Plan>> {
        let layout = Arc::new(self);
        if let [(id, _)] = layout.positions.as_slice() {
            return layout.plan_group(*id);
        }
        Ok(Plan::from_partition_source(Arc::new(GroupSequence(layout))))
    }

    fn plan_group(self: &Arc<Self>, id: usize) -> VortexResult<Arc<Plan>> {
        if let Some(pages) = &self.builder.pages
            && pages.has_entries(&self.metadata, id)
        {
            let group = PendingPages {
                layout: Arc::clone(self),
                id,
                row_count: u64::try_from(self.metadata.row_group(id).num_rows())?,
                pages: Arc::clone(pages),
            };
            let data = Arc::new(Plan::Lazy(Arc::new(group)));
            if !self.builder.has_membership(&self.metadata, id) {
                return Ok(data);
            }
            let evidence = self.zones(id, &self.metadata, &self.schema_map);
            return Ok(Arc::new(Plan::Indexed {
                data,
                evidence: Arc::new(evidence),
            }));
        }
        self.windows(id, &self.metadata, &self.schema_map, false)
    }

    fn zones(
        &self,
        id: usize,
        metadata: &Arc<ParquetMetaData>,
        schema: &ParquetSchemaMap,
    ) -> ParquetZoneSource {
        ParquetZoneSource::new(
            id,
            Arc::clone(metadata),
            schema.clone(),
            self.builder.session.clone(),
            Arc::clone(&self.bloom_store),
        )
        .with_relevant_leaves(self.relevant_leaves.clone())
    }

    fn windows(
        &self,
        rg_idx: usize,
        metadata: &Arc<ParquetMetaData>,
        schema: &Arc<ParquetSchemaMap>,
        refined: bool,
    ) -> VortexResult<Arc<Plan>> {
        let rg_rows = u64::try_from(metadata.row_group(rg_idx).num_rows())?;
        // Once a range has been published it cannot shrink. Worker evidence
        // narrows those rows without renumbering them.
        let filters = self.builder.page_filters.as_deref().unwrap_or_default();
        let (partial_live_opt, rg_zone_cache) = if refined || filters.is_empty() {
            (None, Default::default())
        } else {
            let zones = self.zones(rg_idx, metadata, schema);
            let live = zones.prune_pages_sync(filters)?;
            if live.is_empty() {
                return Ok(Arc::new(Plan::Empty {
                    dtype: schema.vortex_dtype().clone(),
                }));
            }
            ((live.len() < rg_rows).then_some(live), zones.shared_cache())
        };
        let compact = partial_live_opt
            .as_ref()
            .filter(|_| self.positions.len() == 1);
        let windows = self.builder.compute_row_group_windows(
            metadata,
            schema,
            rg_idx,
            rg_rows,
            compact,
            self.positions.len(),
            self.total_rows,
            self.projected_leaves.as_deref(),
        );
        if windows.is_empty() {
            return Ok(Arc::new(Plan::Empty {
                dtype: schema.vortex_dtype().clone(),
            }));
        }

        let effective_file_len = self.builder.file_len.unwrap_or(u64::MAX);
        let shared_rg = Arc::new(ParquetRowGroupShared {
            object_id: self.builder.object_id,
            object_identity: self.builder.object_identity.clone(),
            file_len: effective_file_len,
            row_group_idx: rg_idx,
            rg_rows,
            metadata: Arc::clone(metadata),
            arrow_meta: schema.arrow_metadata().clone(),
            schema_map: Arc::clone(schema),
            session: self.builder.session.clone(),
            next_share_id: Arc::clone(&self.next_share_id),
            shared_dicts: Arc::new(SharedRowGroupDictCache::new()),
        });

        let runtime_stats = !self.builder.skip_runtime_zone_index
            || refined
            || self.builder.has_membership(metadata, rg_idx);
        let need_zones = runtime_stats || !self.builder.dynamic_zone_cols.is_empty();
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

            let zones = need_zones.then(|| {
                let zones = ParquetZoneSource::new_for_windows_with_cache(
                    rg_idx,
                    slice::from_ref(&win),
                    Arc::clone(metadata),
                    (**schema).clone(),
                    self.builder.session.clone(),
                    Arc::clone(&self.bloom_store),
                    rg_zone_cache.clone(),
                )
                .with_relevant_leaves(self.relevant_leaves.clone());
                Arc::new(if refined && let Some(pages) = &self.builder.pages {
                    zones.after_group(Arc::clone(&pages.offered))
                } else {
                    zones
                })
            });

            let table = ParquetRowGroupFieldTable::from_shared(Arc::clone(&shared_rg), win)
                .with_sorted_key_col(self.builder.sorted_key_col)
                .with_dict_pushdown_cols(self.builder.dict_pushdown_cols.clone())
                .with_dynamic_zone_source(
                    zones
                        .as_ref()
                        .filter(|_| !self.builder.dynamic_zone_cols.is_empty())
                        .map(Arc::clone),
                    self.builder.dynamic_zone_cols.clone(),
                );

            let data_plan = Arc::new(Plan::Struct {
                row_count: win_len,
                fields: Arc::new(table),
            })
            .with_file_deletes(self.builder.file_deletes.as_ref(), first_row);

            if let Some(evidence) = zones.filter(|_| runtime_stats) {
                win_plans.push(Arc::new(Plan::Indexed {
                    data: data_plan,
                    evidence,
                }));
            } else {
                win_plans.push(data_plan);
            }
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
        if let Some(live) = partial_live_opt.filter(|_| self.positions.len() > 1) {
            return Ok(Arc::new(Plan::Deleted {
                data: rg_plan,
                deletes: Arc::new(StaticLiveRowsDeleteSource { live }),
            }));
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
}

impl LazyNode for PendingPages {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::InFile
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }
    fn has_exact_row_count(&self) -> bool {
        true
    }
    fn dtype(&self) -> &DType {
        self.layout.schema_map.vortex_dtype()
    }
    fn preview_reads(&self, field: FieldId, row_count: u64, _rows: &RowSet) -> Option<ReadPreview> {
        let leaves = self.layout.schema_map.leaf_range(field)?;
        if leaves.len() != 1 || row_count != self.row_count() {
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
                .map(|t| IoRequest::new(t, IoIntent::Fetch(Priority::Demand)))
                .collect(),
        ))
    }

    fn expand<'a>(
        &'a self,
        _request: &'a ScanRequest,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            let indexed = self
                .pages
                .read(
                    self.layout.builder.object_id,
                    &self.layout.metadata,
                    &self.layout.schema_map,
                    &[self.id],
                    io,
                )
                .await?;
            self.layout.windows(
                self.id,
                &indexed.metadata,
                &Arc::new(indexed.schema_map),
                true,
            )
        })
    }
}
