//! Attaches a file's bloom filters to a plan's zone evidence, so run-time membership predicates
//! (join keys, `IN`-lists) can refute whole row groups.

use std::ops::Range;
use std::sync::Arc;

use futures::future::BoxFuture;
use parking_lot::RwLock;
use parquet::arrow::arrow_reader::ArrowReaderOptions;
use parquet::file::metadata::ParquetMetaData;
use vortex_array::ArrayRef;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;
use vortex_mask::Mask;
use vortex_session::VortexSession;

use scandal::compile::MembershipClause;
use scandal::format::IndexProbeCounters;
use scandal::io::{IoScheduler, ObjectId};
use scandal::plan::{
    AggRequest, AggregateFnRef, EvidenceCost, EvidenceSource, IndexEvidence, IoCx, Plan,
    PlanSequence, RowSet, ScanQuery, ZoneBounds, ZoneMask,
};

use super::ParquetBloomStore;
use crate::metadata::{ParquetMetadataLoader, ParquetSchemaMap};

/// Bytes assumed for a bloom filter whose length the footer does not record, or before the
/// footer is loaded.
const ASSUMED_FILTER_BYTES: usize = 2_048;

/// One file's bloom filters, loaded on first probe.
#[derive(Debug)]
pub struct ParquetBloomIndex {
    object_id: ObjectId,
    session: VortexSession,
    loaded: RwLock<Option<Loaded>>,
}

#[derive(Clone, Debug)]
struct Loaded {
    store: Arc<ParquetBloomStore>,
    schema_map: ParquetSchemaMap,
}

impl ParquetBloomIndex {
    /// An index over a file whose footer is already loaded.
    #[must_use]
    pub fn loaded(
        object_id: ObjectId,
        session: VortexSession,
        metadata: Arc<ParquetMetaData>,
        schema_map: ParquetSchemaMap,
    ) -> Self {
        let store = Arc::new(ParquetBloomStore::new(object_id, metadata));
        Self {
            object_id,
            session,
            loaded: RwLock::new(Some(Loaded { store, schema_map })),
        }
    }

    /// An index that reads the footer itself on first probe.
    #[must_use]
    pub fn lazy(object_id: ObjectId, session: VortexSession) -> Self {
        Self {
            object_id,
            session,
            loaded: RwLock::new(None),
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
        let plan_rows = plan.row_count();
        if let Some(loaded) = self.loaded.read().as_ref()
            && file_rows(loaded.store.metadata()) != plan_rows
        {
            return plan;
        }
        let mut next_row = 0;
        self.wrap(plan, &counters, plan_rows, &mut next_row)
    }

    fn wrap(
        self: &Arc<Self>,
        plan: Arc<Plan>,
        counters: &Arc<IndexProbeCounters>,
        plan_rows: u64,
        next_row: &mut u64,
    ) -> Arc<Plan> {
        match plan.as_ref() {
            Plan::Concat {
                row_count,
                dtype,
                children,
            } => Arc::new(Plan::Concat {
                row_count: *row_count,
                dtype: dtype.clone(),
                children: children
                    .iter()
                    .map(|child| self.wrap(Arc::clone(child), counters, plan_rows, next_row))
                    .collect(),
            }),
            Plan::Sequence(inner) => {
                let first_row = *next_row;
                *next_row = next_row.saturating_add(inner.row_count());
                Arc::new(Plan::Sequence(Arc::new(BloomSequence {
                    inner: Arc::clone(inner),
                    index: Arc::clone(self),
                    first_row,
                    plan_rows,
                    counters: Arc::clone(counters),
                })))
            }
            Plan::Deleted { data, deletes } => Arc::new(Plan::Deleted {
                data: self.wrap(Arc::clone(data), counters, plan_rows, next_row),
                deletes: Arc::clone(deletes),
            }),
            Plan::Indexed { data, evidence } => {
                let first_row = *next_row;
                *next_row = next_row.saturating_add(data.row_count());
                Arc::new(Plan::Indexed {
                    data: Arc::clone(data),
                    evidence: Arc::new(BloomEvidence {
                        inner: Arc::clone(evidence),
                        index: Arc::clone(self),
                        first_row,
                        rows: data.row_count(),
                        plan_rows,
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

    async fn load(&self, scheduler: &Arc<IoScheduler>) -> VortexResult<Loaded> {
        if let Some(loaded) = self.loaded.read().clone() {
            return Ok(loaded);
        }
        let file_len = scheduler
            .registration(self.object_id)
            .and_then(|r| r.len)
            .unwrap_or(0);
        let scope = scheduler.scope();
        let mut session = scheduler.session(&scope);
        let mut io = IoCx::new(scheduler, &mut session, Some(&scope));
        let metadata = ParquetMetadataLoader::new(self.object_id, file_len)
            .load_footer(&mut io)
            .await?;
        let schema_map =
            ParquetSchemaMap::try_new(&metadata, ArrowReaderOptions::new(), &self.session)?;
        let loaded = Loaded {
            store: Arc::new(ParquetBloomStore::new(self.object_id, metadata)),
            schema_map,
        };
        Ok(self.loaded.write().get_or_insert(loaded).clone())
    }
}

/// Total rows across the file's row groups.
fn file_rows(metadata: &ParquetMetaData) -> u64 {
    metadata
        .row_groups()
        .iter()
        .map(|rg| u64::try_from(rg.num_rows()).unwrap_or(0))
        .sum()
}

/// The row group holding file row `row`, when the plan still covers the whole file.
fn row_group_at(metadata: &ParquetMetaData, plan_rows: u64, row: u64) -> Option<usize> {
    if file_rows(metadata) != plan_rows {
        return None;
    }
    let mut start = 0_u64;
    for (idx, rg) in metadata.row_groups().iter().enumerate() {
        let end = start.saturating_add(u64::try_from(rg.num_rows()).unwrap_or(0));
        if (start..end).contains(&row) {
            return Some(idx);
        }
        start = end;
    }
    (metadata.num_row_groups() == 1).then_some(0)
}

/// A sequence whose children are wrapped as they materialize.
#[derive(Debug)]
struct BloomSequence {
    inner: Arc<dyn PlanSequence>,
    index: Arc<ParquetBloomIndex>,
    first_row: u64,
    plan_rows: u64,
    counters: Arc<IndexProbeCounters>,
}

impl PlanSequence for BloomSequence {
    fn len(&self) -> usize {
        self.inner.len()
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
        let mut next_row = self
            .first_row
            .saturating_add(self.inner.child_row_range(idx).start);
        Ok(self
            .index
            .wrap(child, &self.counters, self.plan_rows, &mut next_row))
    }
}

/// A zone's evidence, plus the bloom filters of the row group the zone falls in.
#[derive(Debug)]
struct BloomEvidence {
    inner: Arc<dyn EvidenceSource>,
    index: Arc<ParquetBloomIndex>,
    first_row: u64,
    rows: u64,
    plan_rows: u64,
    counters: Arc<IndexProbeCounters>,
}

impl EvidenceSource for BloomEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        self.inner.zone_bounds()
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
        let Some(loaded) = self.index.loaded.read().clone() else {
            return Some(EvidenceCost::IoIndex {
                estimated_bytes: ASSUMED_FILTER_BYTES,
            });
        };
        let metadata = loaded.store.metadata();
        let rg = row_group_at(metadata, self.plan_rows, self.first_row)?;
        let mut estimated_bytes = 0_usize;
        let mut any = false;
        for clause in &clauses {
            let Some(leaves) = loaded.schema_map.leaf_range(clause.column) else {
                continue;
            };
            if leaves.len() != 1 {
                continue;
            }
            if let Ok(chunk) = metadata.column_chunk(rg, leaves.start)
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
        if self.rows == 0 || MembershipClause::extract_all(conjunct).is_empty() {
            return Box::pin(async { Ok(IndexEvidence::Unknown) });
        }
        let scheduler = Arc::clone(io.scheduler());
        let conjunct = conjunct.clone();
        Box::pin(async move {
            let loaded = self.index.load(&scheduler).await?;
            let Some(rg) = row_group_at(loaded.store.metadata(), self.plan_rows, self.first_row)
            else {
                return Ok(IndexEvidence::Unknown);
            };
            self.counters.record_probe();
            let scope = scheduler.scope();
            let mut session = scheduler.session(&scope);
            let mut io = IoCx::new(&scheduler, &mut session, Some(&scope));
            if loaded
                .store
                .falsifies_row_group(rg, &conjunct, &loaded.schema_map, &mut io)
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
