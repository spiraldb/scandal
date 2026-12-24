use std::fmt;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use futures::FutureExt;
use futures::future::{BoxFuture, ready};
use parking_lot::Mutex;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, NumericalAggregateOpts};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::runend::RunEndArraySlotsExt;
use vortex_array::arrays::scalar_fn::{ExactScalarFn, ScalarFnArrayView};
use vortex_array::arrays::slice::SliceArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::varbin::{VarBinArrayExt, VarBinArraySlotsExt};
use vortex_array::arrays::{
    BoolArray, Dict, FixedSizeListArray, ListViewArray, PrimitiveArray, RunEnd, Slice, StructArray,
    VarBin, VarBinArray, VarBinViewArray,
};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::kernel::ExecuteParentKernel;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::scalar::{Scalar, ScalarValue};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ArrayView, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::{Buffer, ByteBuffer};
use vortex_error::VortexResult;
use vortex_functions::byte_length::ByteLength;
use vortex_functions::expr::byte_length;

use crate::compile::{EvidenceEvaluator, ScanProgram, ZoneStats};
use crate::format::ExpansionRequest;
use crate::format::SubtreeDemand;
use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectId, ObjectIdentity,
    ObjectSpec, PhysicalRead, PhysicalReadResult, ReadBatchBuilder, ReadTarget,
};
use crate::kernel::CoalesceConfig;
use crate::operator::scan::ScanRequest;
use crate::plan::ListMapping;
use crate::plan::{
    AggRequest, ColumnSelection, CompareOperator, DecodeContext, DeleteSource, DynamicExpression,
    DynamicExpressionOptions, DynamicExpressionSource, Emit, EvidenceCost, Field, FieldMask,
    FieldMaskExt, FieldOrdinal, FieldPath, FieldSource, IndexEvidence, IoContext, LazyNode,
    LeafNode, PartitionRowIndex, PartitionSource, Plan, ReadBuffers, RowSet, ScalarFnExprExt,
    ScalarFnVTable, SecondaryIndex, SeekGranularity, ShareId, UnnestNullHandling, UnnestSpec,
    ZoneBounds, ZoneSelection, ZoneSource, and, cast, col, dynamic, eq, get_item, gt, gt_eq,
    is_null, lit, lt, lt_eq, not_eq, or, pack, root,
};
use crate::scan::{EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanWorkerProgress};

use fixtures::*;

mod acquisition;
mod adaptive;
mod aggregate_order;
mod boundaries;
mod cancellation;
mod coalescing;
pub(crate) mod deferred;
mod dictionary_cache;
mod dictionary_projection;
mod dynamic_bailout;
mod dynamic_lookahead;
mod dynamic_pruning;
mod expansion_permits;
mod feedback;
mod field_cache;
mod fixtures;
mod footer_overlap;
mod limit;
mod list_access;
mod list_masks;
mod metadata_wait;
mod nested_aggregates;
mod nested_dictionary;
mod nested_zones;
mod offload;
mod output_slicing;
mod partitions;
mod postings;
mod preclaim;
mod proof_compute;
mod pruned_pages;
mod pulls;
mod ranked;
mod read_batches;
mod resident_fields;
mod retirement;
mod root_validity;
mod row_identity;
mod shared_dictionary;
mod stealing;
mod unlock_io;
mod unnest_fallback;
mod unnest_filter;
mod unnest_nulls;
mod unnest_pagination;
mod unnest_pruning;
mod unnest_wrappers;

#[derive(Debug)]
struct CountingLeaf {
    arr: ArrayRef,
    object: Option<ObjectId>,
    byte_len: u32,
    decodes: Arc<AtomicUsize>,
}

impl LeafNode for CountingLeaf {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.arr.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.arr.dtype()
    }

    fn seekable_granularity(&self) -> SeekGranularity {
        SeekGranularity::Row
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &crate::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        if !rows.is_empty()
            && let Some(obj) = self.object
        {
            out.push(IoRequest::new(
                ReadTarget::new(obj, ByteRead::range(0, self.byte_len)),
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decodes.fetch_add(1, Ordering::Relaxed);
        let idx: Vec<u64> = rows.to_runs_vec().into_iter().flatten().collect();
        self.arr.take(PrimitiveArray::from_iter(idx).into_array())
    }
}

#[derive(Debug)]
struct VecFieldSource {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
}

impl FieldSource for VecFieldSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = masks.resolve_struct_indices(&self.dtype);
        Ok(indices
            .into_iter()
            .filter_map(|i| self.cols.get(i).cloned().map(|p| (i, p)))
            .collect())
    }
}

#[derive(Debug, Clone)]
struct CountingColIoIndex {
    cost: EvidenceCost,
    eval_calls: Arc<AtomicUsize>,
}

impl SecondaryIndex for CountingColIoIndex {
    fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn crate::plan::BoundIndex>> {
        Some(Box::new(self.clone()))
    }
}

impl crate::plan::BoundIndex for CountingColIoIndex {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(self.cost)
    }

    fn eval(
        &self,
        _row_span: Range<u64>,
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
        self.eval_calls.fetch_add(1, Ordering::Relaxed);
        Box::pin(async { Ok(IndexEvidence::Unknown) })
    }
}

fn drain_scan_i64(scan: &Scan, sched: &IoScheduler) -> VortexResult<Vec<i64>> {
    let mut worker = scan.worker();
    let mut out = Vec::new();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                out.extend_from_slice(
                    st.unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?
                        .as_slice::<i64>(),
                );
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                let mut prs: Vec<PhysicalRead> = Vec::new();
                sched.take_reads(64, &mut prs);
                for pr in prs {
                    let len = match pr.read {
                        ByteRead::Range { len_bytes: len, .. }
                        | ByteRead::Suffix { len_bytes: len } => len as usize,
                    };
                    let buf = BufferHandle::new_host(ByteBuffer::zeroed(len));
                    sched.complete(pr.id, Ok(PhysicalReadResult::new(buf, None)));
                }
            }
            ScanWorkerProgress::Done => break,
        }
    }
    Ok(out)
}

#[derive(Debug)]
struct IoBlockingLazy {
    split: bool,
    object: ObjectId,
    dtype: DType,
}

impl LazyNode for IoBlockingLazy {
    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Estimated(0)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        _request: &'a crate::format::ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        self.expand_values(io, [10, 20])
    }
}

impl IoBlockingLazy {
    fn expand_values<'a>(
        &'a self,
        io: &'a mut IoContext<'_>,
        [first, second]: [i64; 2],
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let target = ReadTarget::new(self.object, ByteRead::range(0, 16));
        let dtype = self.dtype.clone();
        let mut b = ReadBatchBuilder::with_capacity(1);
        let _slot = b.add_fetch(target);
        let batch = io.submit_batch(b, FetchPriority::Normal);
        Box::pin(async move {
            let _bufs = batch.wait().await?;
            let group = |values: Vec<i64>| {
                let row_count = values.len() as u64;
                let leaf = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    arr: PrimitiveArray::from_iter(values).into_array(),
                    object: None,
                    byte_len: 0,
                    decodes: Arc::new(AtomicUsize::new(0)),
                })));
                Arc::new(Plan::Struct {
                    row_count,
                    fields: Arc::new(VecFieldSource {
                        dtype: dtype.clone(),
                        cols: vec![leaf],
                    }),
                })
            };
            if self.split {
                Ok(Plan::from_partitions(
                    dtype.clone(),
                    vec![group(vec![first]), group(vec![second])],
                ))
            } else {
                Ok(group(vec![first, second]))
            }
        })
    }
}

#[derive(Debug)]
struct CountingVarBinByteLengthKernel {
    calls: Arc<AtomicUsize>,
}

impl ExecuteParentKernel<VarBin> for CountingVarBinByteLengthKernel {
    type Parent = ExactScalarFn<ByteLength>;

    fn execute_parent(
        &self,
        array: ArrayView<'_, VarBin>,
        _parent: ScalarFnArrayView<'_, ByteLength>,
        child_idx: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        if child_idx != 0 {
            return Ok(None);
        }
        self.calls.fetch_add(1, Ordering::Relaxed);
        let offs = array.offsets().clone().execute::<PrimitiveArray>(ctx)?;
        let lens: Buffer<u64> = vortex_array::match_each_integer_ptype!(offs.ptype(), |O| {
            offs.as_slice::<O>()
                .windows(2)
                .map(|w| u64::try_from(w[1] - w[0]).unwrap_or(0))
                .collect()
        });
        let validity = array
            .varbin_validity()
            .union_nullability(array.dtype().nullability());
        Ok(Some(PrimitiveArray::new(lens, validity).into_array()))
    }
}

#[derive(Clone, Debug)]
struct TestRowIdxFn;

impl ScalarFnVTable for TestRowIdxFn {
    type Options = crate::plan::ScalarEmptyOptions;

    fn id(&self) -> crate::plan::ScalarFnId {
        static ID: vortex_session::registry::CachedId =
            vortex_session::registry::CachedId::new("vortex.row_idx");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &vortex_session::VortexSession,
    ) -> VortexResult<Self::Options> {
        Ok(crate::plan::ScalarEmptyOptions)
    }

    fn arity(&self, _options: &Self::Options) -> crate::plan::Arity {
        crate::plan::Arity::Exact(0)
    }

    fn child_name(&self, _options: &Self::Options, _child_idx: usize) -> crate::plan::ChildName {
        crate::plan::ChildName::from("unused")
    }

    fn return_dtype(&self, _options: &Self::Options, _arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(DType::Primitive(PType::U64, Nullability::NonNullable))
    }

    fn supports(
        &self,
        _supports: vortex_array::kernel::SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        args.is_empty()
    }

    fn execute(
        &self,
        _options: &Self::Options,
        args: &dyn crate::plan::ExecutionArgs,
        _ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        Ok(PrimitiveArray::from_iter(0..(args.row_count() as u64)).into_array())
    }
}

fn test_row_idx_expr() -> vortex_expr::Expression {
    TestRowIdxFn.new_expr(crate::plan::ScalarEmptyOptions, [])
}

impl super::ScanWorker {
    fn run_unlock(&mut self) -> VortexResult<()> {
        let ScanWorkerProgress::Compute(work) = self.step()? else {
            panic!("expected dependency computation before terminal decode");
        };
        assert!(work.unlocks_io());
        self.complete(work.execute())
    }

    fn plan_until_blocked(&mut self) -> VortexResult<()> {
        loop {
            match self.step()? {
                ScanWorkerProgress::Compute(work) if work.unlocks_io() => {
                    self.complete(work.execute())?;
                }
                ScanWorkerProgress::Blocked(_) => return Ok(()),
                other => panic!("expected dependency work or I/O wait, got {other:?}"),
            }
        }
    }

    fn expect_batch(&mut self) -> VortexResult<ArrayRef> {
        match self.step()? {
            ScanWorkerProgress::Batch(batch) => Ok(batch),
            other => panic!("expected completed batch, got {other:?}"),
        }
    }
}
