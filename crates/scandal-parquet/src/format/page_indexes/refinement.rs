//! Parquet-local deferred per-group page-index selection and iterative refinement.

use std::ops::Range;
use std::sync::Arc;

use super::ParquetRequestExt;
use crate::page_index::PageMorsels;
use bytes::Bytes;
use parquet::file::metadata::ParquetMetaData;
use parquet::file::metadata::page_index::PageIndexProvider;
use scandal::format::ExpansionRequest;
use scandal::io::ObjectId;
use scandal::plan::{EvidenceCost, IoContext};
use vortex_array::expr::BoundExpression;
use vortex_error::VortexResult;

use crate::page_index::{IndexRead, PageDemand};
use crate::{ChunkIndexes, PageIndexLeaves, ParquetSchemaMap};

/// File-level offer of unread page indexes and any retained pre-footer bytes.
#[derive(Debug)]
pub(crate) struct PageRefinement {
    pub(crate) offered: Arc<[BoundExpression]>,
    pub(crate) statistics: Arc<[usize]>,
    pub(crate) offsets: Arc<[usize]>,
    pub(crate) tail: Option<(Range<u64>, Bytes)>,
}

/// One iterative refinement batch selected for a single Parquet row group.
pub(crate) struct RefinementBatch {
    pub(crate) proofs: Vec<usize>,
    pub(crate) fields: Vec<usize>,
    pub(crate) later: Vec<usize>,
    pub(crate) more_proofs: bool,
    pub(crate) cold: bool,
    pub(crate) projected: Vec<usize>,
}

impl PageRefinement {
    pub(super) fn new(
        statistics: Arc<[usize]>,
        offsets: Arc<[usize]>,
        offered: Arc<[BoundExpression]>,
        tail: Option<(Range<u64>, Bytes)>,
    ) -> Self {
        Self {
            offered,
            statistics,
            offsets,
            tail,
        }
    }

    pub(crate) fn missing(&self, mut range: Range<u64>) -> Option<Range<u64>> {
        if let Some((tail, _)) = &self.tail {
            range.end = range.end.min(tail.start);
        }
        (!range.is_empty()).then_some(range)
    }

    fn cost(&self, ranges: impl IntoIterator<Item = Range<u64>>) -> EvidenceCost {
        let bytes = ranges
            .into_iter()
            .filter_map(|range| self.missing(range))
            .map(|range| range.end - range.start)
            .fold(0_u64, u64::saturating_add);
        if bytes == 0 {
            EvidenceCost::InMemory
        } else {
            EvidenceCost::RequiresIo {
                estimated_bytes: usize::try_from(bytes).unwrap_or(usize::MAX),
            }
        }
    }

    /// Select the next refinement batch for `group_id`:
    /// 1. All resident active proofs + cheapest cold active proof (preserving physical order on ties).
    /// 2. Downstream proofs (dynamic/ordered) once no active proof remains (or if resident).
    /// 3. Field offsets: deferred to `later` if any proof may still reject the group and at least
    ///    one non-proof field offset is cold; otherwise included immediately.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn select_batch(
        &self,
        metadata: &ParquetMetaData,
        provider: Option<&dyn PageIndexProvider>,
        schema: &ParquetSchemaMap,
        request: &ExpansionRequest,
        group_id: usize,
        group_count: usize,
        morsels: PageMorsels,
        completed: &[usize],
    ) -> RefinementBatch {
        let group = metadata.row_group(group_id);
        let demand = PageDemand::from_columns(
            Some(&request.physical_columns()),
            request.open_conjuncts(),
            &request.index_columns(),
            |cols| schema.expand_leaf_columns(cols, metadata.file_metadata().schema_descr()),
        );
        let projected = demand.offsets.clone();
        let costs = std::iter::once_with(|| PageIndexLeaves::cost(group, &demand.offsets));
        if !demand.needed(group_count, morsels, costs) {
            return RefinementBatch {
                proofs: Vec::new(),
                fields: Vec::new(),
                later: Vec::new(),
                more_proofs: false,
                cold: false,
                projected,
            };
        }

        let index = provider.or_else(|| metadata.page_index().map(Arc::as_ref));
        let mut active_proofs: Vec<(usize, EvidenceCost)> = Vec::new();
        let mut downstream_proofs: Vec<(usize, EvidenceCost)> = Vec::new();
        let mut field_offsets: Vec<(usize, EvidenceCost)> = Vec::new();

        for &leaf in &demand.filters {
            if completed.binary_search(&leaf).is_ok() {
                continue;
            }
            let active = demand.active.binary_search(&leaf).is_ok();
            let cost = if index.is_some_and(|p| {
                p.column_index(group_id, leaf).is_some() && p.offset_index(group_id, leaf).is_some()
            }) {
                Some(EvidenceCost::InMemory)
            } else if self.statistics.binary_search(&leaf).is_ok()
                && let Some(stats) = ChunkIndexes::statistics_range(metadata, group_id, leaf)
            {
                let coords = group.column(leaf).offset_index_range();
                Some(self.cost(std::iter::once(stats).chain(coords)))
            } else {
                None
            };
            if let Some(cost) = cost {
                if active {
                    active_proofs.push((leaf, cost));
                } else {
                    downstream_proofs.push((leaf, cost));
                }
            }
        }

        for &leaf in &demand.offsets {
            if self.offsets.binary_search(&leaf).is_ok()
                && !index.is_some_and(|p| p.offset_index(group_id, leaf).is_some())
                && let Some(range) = group.column(leaf).offset_index_range()
            {
                field_offsets.push((leaf, self.cost(std::iter::once(range))));
            }
        }

        let mut proofs = Vec::new();
        let mut fields = Vec::new();
        let mut later = Vec::new();
        let mut more_proofs = false;
        let mut cold = false;

        let next = active_proofs
            .iter()
            .min_by_key(|(_, cost)| *cost)
            .map(|(leaf, _)| *leaf);
        for (leaf, cost) in active_proofs {
            if matches!(cost, EvidenceCost::InMemory) || next == Some(leaf) {
                cold |= cost != EvidenceCost::InMemory;
                proofs.push(leaf);
            } else {
                more_proofs = true;
            }
        }
        for (leaf, cost) in downstream_proofs {
            if next.is_some() && cost != EvidenceCost::InMemory {
                more_proofs = true;
            } else {
                cold |= cost != EvidenceCost::InMemory;
                proofs.push(leaf);
            }
        }
        proofs.sort_unstable();

        let defer = next.is_some()
            && (more_proofs
                || field_offsets.iter().any(|(leaf, cost)| {
                    proofs.binary_search(leaf).is_err() && !matches!(cost, EvidenceCost::InMemory)
                }));
        for (leaf, cost) in field_offsets {
            if !defer || proofs.binary_search(&leaf).is_ok() {
                cold |= cost != EvidenceCost::InMemory;
                fields.push(leaf);
            } else {
                later.push(leaf);
            }
        }

        RefinementBatch {
            proofs,
            fields,
            later,
            more_proofs,
            cold,
            projected,
        }
    }

    /// Build the [`IndexRead`] for a single group's selected batch, stripping
    /// proof leaves whose column index is already present in `provider`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn group_read(
        &self,
        object: ObjectId,
        extent: Option<u64>,
        metadata: &Arc<ParquetMetaData>,
        provider: Option<&Arc<dyn PageIndexProvider>>,
        group_id: usize,
        mut proofs: Vec<usize>,
        fields: Vec<usize>,
        optional: &[usize],
    ) -> VortexResult<Option<IndexRead>> {
        let index = provider
            .map(Arc::as_ref)
            .or_else(|| metadata.page_index().map(Arc::as_ref));
        proofs.retain(|&leaf| !index.is_some_and(|p| p.column_index(group_id, leaf).is_some()));
        if proofs.is_empty() && fields.is_empty() {
            return Ok(None);
        }
        let indexes = ChunkIndexes {
            row_groups: vec![group_id],
            column_index_leaves: proofs.into(),
            offset_index_leaves: fields.into(),
        };
        let carried = (!optional.is_empty()).then(|| Arc::from(optional));
        indexes
            .describe(
                object,
                extent,
                Arc::clone(metadata),
                self.tail.clone(),
                provider.cloned(),
                carried,
            )
            .map(Some)
    }

    /// Announce deferred offsets for this group and unread sibling groups'
    /// page-index ranges so they can ride along with a cold key read.
    pub(crate) fn announce_neighbors(
        &self,
        object: ObjectId,
        metadata: &ParquetMetaData,
        groups: &[(usize, u64)],
        group_id: usize,
        later: &[usize],
        io: &mut IoContext<'_>,
    ) {
        let group = metadata.row_group(group_id);
        let offsets = later
            .iter()
            .filter_map(|&leaf| group.column(leaf).offset_index_range());
        let siblings = groups
            .iter()
            .filter(|(id, _)| *id != group_id)
            .flat_map(|&(id, _)| self.ranges(metadata, id));
        let ranges = offsets
            .chain(siblings)
            .filter_map(|range| self.missing(range));
        io.announce_metadata(object, ranges);
    }

    /// The opening suffix can already cover the entire refinement. In that
    /// case a single decode preserves pre-window pruning without issuing I/O.
    pub(crate) fn resident(&self, metadata: &ParquetMetaData, groups: &[usize]) -> bool {
        let Some((tail, _)) = &self.tail else {
            return false;
        };
        groups.iter().all(|&group| {
            self.ranges(metadata, group)
                .all(|r| tail.start <= r.start && r.end <= tail.end)
        })
    }

    pub(crate) fn ranges<'a>(
        &'a self,
        metadata: &'a ParquetMetaData,
        group: usize,
    ) -> impl Iterator<Item = Range<u64>> + 'a {
        let cols = metadata.row_group(group).columns();
        self.statistics
            .iter()
            .filter_map(move |&i| ChunkIndexes::statistics_range(metadata, group, i))
            .chain(
                self.offsets
                    .iter()
                    .filter_map(move |&i| cols.get(i)?.offset_index_range()),
            )
    }

    /// A group with no page locations should never need a refinement task.
    pub(crate) fn has_entries(&self, metadata: &ParquetMetaData, group: usize) -> bool {
        self.ranges(metadata, group).next().is_some()
    }

    /// Read all offered indexes for `row_groups` in one metadata batch (used
    /// when `PageIndexPlan::at_open` resolves indexes eagerly at file plan time).
    pub(crate) async fn read_open(
        &self,
        object: ObjectId,
        extent: Option<u64>,
        metadata: &Arc<ParquetMetaData>,
        row_groups: &[usize],
        io: &mut IoContext<'_>,
    ) -> VortexResult<Option<Arc<dyn PageIndexProvider>>> {
        if self.statistics.is_empty() && self.offsets.is_empty() {
            return Ok(metadata.page_index().cloned());
        }
        let indexes = ChunkIndexes {
            row_groups: row_groups.to_vec(),
            column_index_leaves: Arc::clone(&self.statistics),
            offset_index_leaves: Arc::clone(&self.offsets),
        };
        let metadata = Arc::clone(metadata);
        let tail = self.tail.clone();
        io.resolve_decode(move |_| indexes.describe(object, extent, metadata, tail, None, None))
            .await
    }

    /// Whether every deferred offset leaf in `later` is already satisfied in `provider`.
    pub(crate) fn satisfied_offsets(
        &self,
        metadata: &ParquetMetaData,
        provider: Option<&Arc<dyn PageIndexProvider>>,
        group_id: usize,
        later: &[usize],
    ) -> bool {
        if later.is_empty() {
            return true;
        }
        provider
            .or_else(|| metadata.page_index())
            .is_some_and(|index| {
                later.iter().all(|&leaf| {
                    metadata
                        .row_group(group_id)
                        .column(leaf)
                        .offset_index_range()
                        .is_none()
                        || index.offset_index(group_id, leaf).is_some()
                })
            })
    }
}
