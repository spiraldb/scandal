//! Attaches a file's bloom filters to a plan's zone evidence, so run-time membership predicates
//! (join keys, `IN`-lists) can refute whole row groups.

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use parquet::file::metadata::ParquetMetaData;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use scandal::compile::MembershipClause;
use scandal::compile::evidence::ZoneFacts;
use scandal::format::IndexProbeCounters;
use scandal::io::ObjectId;
use scandal::plan::{
    AggRequest, AggregateFnRef, EvidenceCost, EvidenceSource, IndexEvidence, IoCx, PartitionSource,
    Plan, RowSequence, RowSet, ScanQuery, ZoneBounds, ZoneMask,
};

use super::ParquetBloomStore;
use crate::metadata::ParquetSchemaMap;

/// Bytes assumed for a bloom filter whose length the footer does not record.
const ASSUMED_FILTER_BYTES: usize = 2_048;

/// One file's bloom filters, each read on its first probe.
#[derive(Debug)]
pub struct ParquetBloomIndex {
    group_ends: Option<Box<[u64]>>,
    store: ParquetBloomStore,
    schema_map: ParquetSchemaMap,
}

impl ParquetBloomIndex {
    /// The bloom filters of the file registered as `object_id`, whose footer is `metadata`.
    #[must_use]
    pub fn new(
        object_id: ObjectId,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
    ) -> Self {
        let mut rows = 0_u64;
        let group_ends = metadata
            .row_groups()
            .iter()
            .map(|group| {
                rows = rows.checked_add(u64::try_from(group.num_rows()).ok()?)?;
                Some(rows)
            })
            .collect();
        Self {
            group_ends,
            store: ParquetBloomStore::new(object_id, metadata),
            schema_map,
        }
    }

    /// Wraps each [`Plan::Indexed`] zone of `plan`, a plan over this whole file, so its
    /// evidence also probes the bloom filters of the row group it covers. Returns `plan`
    /// unchanged when the plan no longer covers every row of the file.
    #[must_use]
    pub fn attach(
        self: Arc<Self>,
        plan: Arc<Plan>,
        counters: Arc<IndexProbeCounters>,
    ) -> Arc<Plan> {
        if !plan.has_exact_row_count()
            || self
                .group_ends
                .as_ref()
                .and_then(|ends| ends.last())
                .copied()
                != Some(plan.row_count())
        {
            return plan;
        }
        let mut next_row = 0;
        self.wrap(plan, &counters, &mut next_row)
    }

    fn wrap(
        self: &Arc<Self>,
        plan: Arc<Plan>,
        counters: &Arc<IndexProbeCounters>,
        next_row: &mut u64,
    ) -> Arc<Plan> {
        match plan.as_ref() {
            Plan::RowSequence(RowSequence::Stored(children)) => Plan::from_partitions(
                children.dtype().clone(),
                children
                    .iter()
                    .map(|child| self.wrap(Arc::clone(child), counters, next_row))
                    .collect(),
            ),
            Plan::RowSequence(RowSequence::OnDemand(inner)) => {
                let first_row = *next_row;
                *next_row = next_row.saturating_add(inner.row_count());
                Plan::from_partition_source(Arc::new(BloomSequence {
                    inner: Arc::clone(inner),
                    index: Arc::clone(self),
                    first_row,
                    counters: Arc::clone(counters),
                }))
            }
            Plan::Deleted { data, deletes } => Arc::new(Plan::Deleted {
                data: self.wrap(Arc::clone(data), counters, next_row),
                deletes: Arc::clone(deletes),
            }),
            Plan::Indexed { data, evidence } => {
                let first_row = *next_row;
                *next_row = next_row.saturating_add(data.row_count());
                // A negative probe proves absence only inside its own row group.
                let Some(ends) = self.group_ends.as_deref() else {
                    return plan;
                };
                let group = ends.partition_point(|&end| end <= first_row);
                if data.row_count() == 0 || ends.get(group).is_none_or(|&end| *next_row > end) {
                    return plan;
                }
                Arc::new(Plan::Indexed {
                    data: Arc::clone(data),
                    evidence: Arc::new(BloomEvidence {
                        inner: Arc::clone(evidence),
                        index: Arc::clone(self),
                        group,
                        counters: Arc::clone(counters),
                    }),
                })
            }
            _ => {
                *next_row = next_row.saturating_add(plan.row_count());
                plan
            }
        }
    }
}

/// A sequence whose children are wrapped as they materialize.
#[derive(Debug)]
struct BloomSequence {
    inner: Arc<dyn PartitionSource>,
    index: Arc<ParquetBloomIndex>,
    first_row: u64,
    counters: Arc<IndexProbeCounters>,
}

impl PartitionSource for BloomSequence {
    fn may_open_files(&self) -> bool {
        self.inner.may_open_files()
    }

    fn region_count(&self) -> usize {
        self.inner.region_count()
    }

    fn row_count(&self) -> u64 {
        self.inner.row_count()
    }

    fn dtype(&self) -> &DType {
        self.inner.dtype()
    }

    fn child_row_range(&self, idx: usize) -> Range<u64> {
        self.inner.child_row_range(idx)
    }

    fn materialize(&self, idx: usize, query: Option<&ScanQuery>) -> VortexResult<Arc<Plan>> {
        let child = self.inner.materialize(idx, query)?;
        let range = self.inner.child_row_range(idx);
        if !child.has_exact_row_count()
            || range.end.checked_sub(range.start) != Some(child.row_count())
            || range.end > self.inner.row_count()
        {
            return Ok(child);
        }
        let mut next_row = self.first_row + range.start;
        Ok(self.index.wrap(child, &self.counters, &mut next_row))
    }
}

/// A zone's evidence, plus the bloom filters of the row group the zone falls in.
#[derive(Debug)]
struct BloomEvidence {
    inner: Arc<dyn EvidenceSource>,
    index: Arc<ParquetBloomIndex>,
    group: usize,
    counters: Arc<IndexProbeCounters>,
}

impl EvidenceSource for BloomEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        self.inner.zone_bounds()
    }

    fn resident_zone_facts(
        &self,
        input: Option<&BoundExpression>,
    ) -> VortexResult<Option<Arc<ZoneFacts>>> {
        self.inner.resident_zone_facts(input)
    }

    fn bind_zone_stat<'a>(
        &'a self,
        input: &'a BoundExpression,
        agg: &'a AggregateFnRef,
        stat_dtype: &'a DType,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Option<ArrayRef>>> {
        self.inner.bind_zone_stat(input, agg, stat_dtype, io)
    }

    fn try_cached_proof(&self, proof: &BoundExpression, bounds: &ZoneBounds) -> Option<Mask> {
        self.inner.try_cached_proof(proof, bounds)
    }

    fn eval_proof_cached<'a>(
        &'a self,
        proof: &'a BoundExpression,
        bounds: &'a ZoneBounds,
        io: &'a mut IoCx<'_>,
        ctx: &'a mut vortex_array::ExecutionCtx,
    ) -> Option<BoxFuture<'a, VortexResult<Option<Mask>>>> {
        self.inner.eval_proof_cached(proof, bounds, io, ctx)
    }

    fn eval_aggregate<'a>(
        &'a self,
        req: &'a AggRequest,
        live_zones: &'a ZoneMask,
        io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<Scalar>>>> {
        self.inner.eval_aggregate(req, live_zones, io)
    }

    fn zone_stat_cost(&self) -> EvidenceCost {
        self.inner.zone_stat_cost()
    }

    fn index_cost(&self, predicate: &BoundExpression) -> Option<EvidenceCost> {
        let clauses = MembershipClause::extract_all(predicate);
        if clauses.is_empty() {
            return None;
        }
        let index = &self.index;
        let metadata = index.store.metadata();
        let rg = self.group;
        let mut estimated_bytes = 0_usize;
        let mut any = false;
        for clause in &clauses {
            let Some(leaf) = index.store.probe_leaf(&index.schema_map, clause) else {
                continue;
            };
            if let Ok(chunk) = metadata.column_chunk(rg, leaf)
                && chunk.bloom_filter_offset().is_some()
            {
                any = true;
                let len = chunk
                    .bloom_filter_length()
                    .and_then(|l| usize::try_from(l).ok())
                    .unwrap_or(ASSUMED_FILTER_BYTES);
                estimated_bytes = estimated_bytes.saturating_add(len);
            }
        }
        any.then_some(EvidenceCost::IoIndex { estimated_bytes })
    }

    fn eval_index(
        &self,
        conjunct: &BoundExpression,
        _row_range: Range<u64>,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
        if MembershipClause::extract_all(conjunct).is_empty() {
            return Box::pin(async { Ok(IndexEvidence::Unknown) });
        }
        let scheduler = Arc::clone(io.scheduler());
        let conjunct = conjunct.clone();
        Box::pin(async move {
            let index = &self.index;
            let rg = self.group;
            self.counters.record_probe();
            let scope = scheduler.scope();
            let mut session = scope.session();
            let mut io = IoCx::new(&scope, &mut session);
            if index
                .store
                .falsifies_row_group(rg, &conjunct, &index.schema_map, &mut io)
                .await?
            {
                let zones = u64::try_from(self.inner.zone_bounds().len().max(1)).unwrap_or(1);
                self.counters.record_pruned(zones);
                return Ok(IndexEvidence::Candidates(RowSet::empty()));
            }
            Ok(IndexEvidence::Unknown)
        })
    }
}

#[cfg(test)]
mod tests;
