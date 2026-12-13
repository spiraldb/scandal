//! Plans a stripe file's scan: one [`Plan::Indexed`] child per `RowIndex` stride that survives the
//! request's conjuncts, each carrying its stride's statistics as evidence for run-time pruning.

use std::sync::Arc;

use futures::future::BoxFuture;
use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
use scandal::format::{FilePlan, FileZone, FileZones, ScanRequest, ZoneAnswers, ZoneGrain};
use scandal::io::ObjectId;
use scandal::plan::{
    AggRequest, EvidenceSource, FieldMaskOps, IoCx, LazyLayout, LazyNode, MetadataRequest, Plan,
    ZoneBounds, ZoneSelection,
};
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::VortexResult;

use super::OrcFile;
use super::stream::StrideTable;
use crate::OrcBlockCache;

impl OrcFile {
    /// Plans `request` over the file registered as `object`.
    pub(super) fn plan_request(
        &self,
        object: ObjectId,
        request: &ScanRequest,
        io: &mut IoCx<'_>,
    ) -> FilePlan {
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let block_cache = Arc::new(OrcBlockCache::new());
        let mut children = Vec::new();
        let mut retained = Vec::new();
        let mut static_zones_pruned = 0_u64;
        let mut dynamic_zones_pruned = 0_u64;
        for (stride, window) in self.stride_windows().enumerate() {
            let evidence = self.stride_evidence(stride, window.end - window.start);
            // Row addresses must cover the whole file, so nothing is pruned for them.
            if request.allows_open_pruning()
                && evidence.refutes(request.open_conjuncts(), io, &mut ctx)
            {
                if request.has_open_dynamic_conjuncts()
                    && !evidence.refutes(request.static_conjuncts(), io, &mut ctx)
                {
                    dynamic_zones_pruned += 1;
                } else {
                    static_zones_pruned += 1;
                }
                continue;
            }
            let evidence = Arc::new(evidence);
            if !request.needs().finest_zones.is_empty() {
                retained.push(Arc::clone(&evidence));
            }
            let table = StrideTable {
                object,
                file_rows: self.row_count,
                window: window.clone(),
                dtype: self.dtype.clone(),
                columns: Arc::clone(&self.columns),
                block_cache: Arc::clone(&block_cache),
            };
            children.push(Arc::new(Plan::Indexed {
                data: Arc::new(Plan::Struct {
                    row_count: window.end - window.start,
                    fields: Arc::new(table),
                }),
                evidence,
            }));
        }
        let plan = match children.len() {
            0 => Arc::new(Plan::Empty {
                dtype: self.dtype.clone(),
            }),
            1 => children.swap_remove(0),
            _ => Plan::from_partitions(self.dtype.clone(), children),
        };
        let plan = if retained.is_empty() {
            plan
        } else {
            Arc::new(Plan::Lazy(Arc::new(PlannedStrides { plan, retained })))
        };
        FilePlan {
            static_zones_pruned,
            dynamic_zones_pruned,
            plan,
        }
    }

    /// Stride `stride`'s statistics, one entry per column.
    fn stride_evidence(&self, stride: usize, rows: u64) -> StrideEvidence {
        StrideEvidence {
            rows,
            dtype: self.dtype.clone(),
            columns: self
                .zones
                .iter()
                .map(|z| z.stats(stride).cloned())
                .collect(),
        }
    }
}

/// The very same stride evidence as the surviving children, in scan order.
/// Strides are both the finest and the reorderable units in ORC.
#[derive(Debug)]
struct PlannedStrides {
    plan: Arc<Plan>,
    retained: Vec<Arc<StrideEvidence>>,
}

impl LazyNode for PlannedStrides {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::InFile
    }

    fn has_exact_row_count(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.plan.row_count()
    }

    fn dtype(&self) -> &DType {
        self.plan.dtype()
    }

    fn zone_aggregates(
        &self,
        requests: &[MetadataRequest],
        _grain: ZoneGrain,
    ) -> Option<ZoneAnswers> {
        let col = MetadataRequest::shared_physical_field(requests, self.dtype())?;
        let dtype = requests.first()?.input()?.dtype().clone();
        let zones = self
            .retained
            .iter()
            .map(|stride| {
                Some(FileZone {
                    rows: stride.rows,
                    stats: stride.columns.get(col.0)?.clone()?,
                    sorted_descending: None,
                })
            })
            .collect::<Option<_>>()?;
        FileZones { zones, fine: false }
            .answer(requests, &dtype)
            .ok()
    }

    fn expand<'a>(
        &'a self,
        _request: &'a ScanRequest,
        _io: &'a mut IoCx<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move { Ok(Arc::clone(&self.plan)) })
    }
}

/// One stride's per-column statistics, as a single-zone [`EvidenceSource`].
#[derive(Debug)]
struct StrideEvidence {
    rows: u64,
    dtype: DType,
    columns: Vec<Option<ZoneStats>>,
}

impl StrideEvidence {
    /// Whether the statistics prove some conjunct false for every row of the stride.
    fn refutes(
        &self,
        conjuncts: &[CompiledConjunct],
        io: &mut IoCx<'_>,
        ctx: &mut ExecutionCtx,
    ) -> bool {
        let bounds = self.zone_bounds();
        conjuncts.iter().any(|conjunct| {
            conjunct.falsify_proof.as_ref().is_some_and(|proof| {
                matches!(
                    EvidenceEvaluator::eval_compiled_proof_now(proof, self, &bounds, io, ctx),
                    Some(Ok(mask)) if !mask.is_empty() && mask.value(0)
                )
            })
        })
    }

    /// The statistics of the top-level column `input` reads, if it reads one.
    fn column_stats(&self, input: &BoundExpression) -> Option<&ZoneStats> {
        let col = FieldMaskOps::physical_field(input, &self.dtype)?;
        self.columns.get(col.0)?.as_ref()
    }
}

impl EvidenceSource for StrideEvidence {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            zone_len: self.rows.max(1),
            row_count: self.rows,
        }
    }

    fn bind_zone_stat(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let res = match self.column_stats(input) {
            Some(stats) => ZoneStats::bind_stat_array(
                &[Some(stats.clone())],
                &self.zone_bounds(),
                input.dtype(),
                agg,
                stat_dtype,
            ),
            None => Ok(None),
        };
        Box::pin(async move { res })
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneSelection,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        if live_zones.zone_count() != self.zone_bounds().len() {
            let n = live_zones.selected_count();
            return Box::pin(async move { Ok(vec![None; n]) });
        }
        if live_zones.selected_count() == 0 {
            return Box::pin(async { Ok(Vec::new()) });
        }
        let answer = if req.is_row_count() {
            req.try_satisfy_from_zone_stats(None, self.rows, None)
        } else {
            let dtype = req.input.as_ref().map(BoundExpression::dtype);
            req.physical_field(&self.dtype)
                .and_then(|col| self.columns.get(col.0)?.as_ref())
                .and_then(|stats| req.try_satisfy_from_zone_stats(Some(stats), self.rows, dtype))
        };
        Box::pin(async move { Ok(vec![answer]) })
    }
}
