//! Plans a stripe file's scan: one [`Plan::Indexed`] child per `RowIndex` stride that survives the
//! request's conjuncts, each carrying its stride's statistics as evidence for run-time pruning.

use std::sync::Arc;

use futures::future::BoxFuture;
use scandal::compile::{CompiledConjunct, EvidenceEvaluator, ZoneStats};
use scandal::format::FileScanRequest;
use scandal::io::{IoRequest, ObjectId};
use scandal::plan::{
    AggRequest, EvalCx, EvidenceSource, FieldMaskOps, IoCx, LeafNode, Plan, ReadBuffers, RowSet,
    ZoneBounds, ZoneMask,
};
use scandal::source::FilePlan;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::dtype::{DType, Field};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail};

use super::OrcFileMetadata;
use super::stream::StrideTable;
use crate::OrcBlockCache;

impl OrcFileMetadata {
    /// Plans `request` over the file registered as `object`.
    pub(super) fn plan_request(
        &self,
        object: ObjectId,
        request: &FileScanRequest,
        io: &mut IoCx<'_>,
    ) -> FilePlan {
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let block_cache = Arc::new(OrcBlockCache::new());
        let mut children = Vec::new();
        let mut rows = 0_u64;
        let mut static_zones_pruned = 0_u64;
        let mut dynamic_zones_pruned = 0_u64;
        for (stride, window) in self.stride_windows().enumerate() {
            let evidence = self.stride_evidence(stride, window.end - window.start);
            // Row addresses must cover the whole file, so nothing is pruned for them.
            if !request.hints.row_address && evidence.refutes(&request.open_conjuncts, io, &mut ctx)
            {
                if request.has_open_dynamic_conjuncts
                    && !evidence.refutes(&request.static_conjuncts, io, &mut ctx)
                {
                    dynamic_zones_pruned += 1;
                } else {
                    static_zones_pruned += 1;
                }
                continue;
            }
            rows += window.end - window.start;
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
                evidence: Arc::new(evidence),
            }));
        }
        let plan = match children.len() {
            0 => Arc::new(Plan::Leaf(Arc::new(EmptyLeaf {
                dtype: self.dtype.clone(),
            }))),
            1 => children.swap_remove(0),
            _ => Arc::new(Plan::Concat {
                row_count: rows,
                dtype: self.dtype.clone(),
                children,
            }),
        };
        FilePlan {
            static_zones_pruned,
            dynamic_zones_pruned,
            ..FilePlan::new(plan)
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
        let path = FieldMaskOps::pure_field_path(input)?;
        let [Field::Name(name)] = path.parts() else {
            return None;
        };
        let idx = self.dtype.as_struct_fields_opt()?.find(name)?;
        self.columns.get(idx)?.as_ref()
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
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let answer = if live_zones.live.first().copied() != Some(true) {
            None
        } else if req.is_row_count() {
            req.try_satisfy_from_zone_stats(None, self.rows, None)
        } else {
            let dtype = req.input.as_ref().map(BoundExpression::dtype);
            req.top_field_id()
                .and_then(|col| self.columns.get(col.0)?.as_ref())
                .and_then(|stats| req.try_satisfy_from_zone_stats(Some(stats), self.rows, dtype))
        };
        Box::pin(async move { Ok(vec![answer]) })
    }
}

/// The plan of a file, or of every stride pruned away: no rows.
#[derive(Debug)]
struct EmptyLeaf {
    dtype: DType,
}

impl LeafNode for EmptyLeaf {
    fn row_count(&self) -> u64 {
        0
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        _rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        vortex_bail!("ORC EmptyLeaf has no rows to decode")
    }
}
