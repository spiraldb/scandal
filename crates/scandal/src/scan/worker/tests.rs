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
    AggRequest, AggregateFnRef, ColumnSelection, CompareOperator, DecodeContext, DeleteSource,
    DynamicExpression, DynamicExpressionOptions, DynamicExpressionSource, Emit, EvidenceCost,
    Field, FieldMask, FieldMaskExt, FieldOrdinal, FieldPath, FieldSource, IndexEvidence, IoContext,
    LazyNode, LeafNode, PartitionRowIndex, PartitionSource, Plan, ReadBuffers, RowSet,
    ScalarFnExprExt, ScalarFnVTable, SecondaryIndex, SeekGranularity, ShareId, UnnestNullHandling,
    UnnestSpec, ZoneBounds, ZoneSelection, ZoneSource, and, cast, col, dynamic, eq, get_item, gt,
    gt_eq, is_null, lit, lt, lt_eq, not_eq, or, pack, root,
};
use crate::scan::{
    EvidencePolicy, Scan, ScanOptions, ScanOrder, ScanWorkerProgress, TraversalPolicy,
};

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

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if !rows.is_empty()
            && let Some(obj) = self.object
        {
            out.push(IoRequest::new(
                ReadTarget::new(obj, ByteRead::range(0, self.byte_len)),
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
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

#[derive(Debug)]
struct CountingColIoIndex {
    cost: EvidenceCost,
    eval_calls: Arc<AtomicUsize>,
}

impl SecondaryIndex for CountingColIoIndex {
    fn index_cost(&self, _: &BoundExpression) -> Option<EvidenceCost> {
        Some(self.cost)
    }

    fn eval_index(
        &self,
        _predicate: &BoundExpression,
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

#[test]
fn shared_dict_values_cached_across_morsels_and_invalidated_on_dynamic_update() -> VortexResult<()>
{
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["shipmode", "payload"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let val_decodes = Arc::new(AtomicUsize::new(0));
    let shared_values = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: VarBinViewArray::from_iter_str(["RAIL", "AIR", "TRUCK", "SHIP"]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&val_decodes),
    })));

    let codes_decodes = Arc::new(AtomicUsize::new(0));
    let mut morsels = Vec::with_capacity(8);
    for m in 0..8_i64 {
        let codes = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([0_u16, 1, 2, 3]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::clone(&codes_decodes),
        })));
        let dict = Arc::new(Plan::dict(codes, Arc::clone(&shared_values), ShareId(42)));
        let pay = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([m * 10, m * 10 + 1, m * 10 + 2, m * 10 + 3])
                .into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        morsels.push(Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![dict, pay],
            }),
        }));
    }
    let concat = Plan::from_partitions(st_dt.clone(), morsels);

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let pred = eq(col("shipmode"), lit("AIR")).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(
        Arc::clone(&concat),
        request,
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    let got = drain_scan_i64(&scan, &sched)?;
    assert_eq!(got, vec![1, 11, 21, 31, 41, 51, 61, 71]);
    assert_eq!(
        val_decodes.load(Ordering::Relaxed),
        1,
        "Shared ShareId dict values MUST be decoded & evaluated ONCE across all 8 morsels!"
    );
    assert_eq!(codes_decodes.load(Ordering::Relaxed), 8);

    // All-false dictionary match (`shipmode == 'FERRY'`): decodes values ONCE and decodes ZERO codes!
    val_decodes.store(0, Ordering::Relaxed);
    codes_decodes.store(0, Ordering::Relaxed);
    let pred_none = eq(col("shipmode"), lit("FERRY")).bind(&st_dt)?;
    let program_none = Arc::new(ScanProgram::compile(
        &st_dt,
        Some(pred_none),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?);
    let scan_none = Scan::open_with_scheduler(
        Arc::clone(&concat),
        ScanRequest::from_program(program_none),
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    assert!(drain_scan_i64(&scan_none, &sched)?.is_empty());
    assert!(val_decodes.load(Ordering::Relaxed) >= 1);
    assert_eq!(
        codes_decodes.load(Ordering::Relaxed),
        0,
        "AllFalse dict cache hit must skip codes decode on all 8 morsels!"
    );

    // Dynamic comparison mid-scan generation change must invalidate cached dict mask!
    let dyn_rhs: Arc<Mutex<Option<ScalarValue>>> = Arc::new(Mutex::new(None));
    let dyn_rhs_reader = Arc::clone(&dyn_rhs);
    let dyn_expr = dynamic(
        CompareOperator::Eq,
        move || dyn_rhs_reader.lock().clone(),
        DType::Utf8(Nullability::NonNullable),
        true,
        col("shipmode"),
    )
    .bind(&st_dt)?;
    let program_dyn = Arc::new(ScanProgram::compile(
        &st_dt,
        Some(dyn_expr),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?);
    val_decodes.store(0, Ordering::Relaxed);
    codes_decodes.store(0, Ordering::Relaxed);
    let scan_dyn = Scan::open_with_scheduler(
        concat,
        ScanRequest::from_program(program_dyn),
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    let mut worker = scan_dyn.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut first_two = Vec::new();
    while first_two.len() < 2 {
        if let ScanWorkerProgress::Batch(b) = worker.step_inline()? {
            first_two.push(b);
        }
    }
    assert_eq!(first_two.len(), 2);
    // Tighten dynamic rhs to an unmatched string `'ZZZZ'` mid-scan:
    *dyn_rhs.lock() = Scalar::utf8("ZZZZ", Nullability::NonNullable).into_value();
    let mut rem_rows = 0_usize;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => {
                let st = b.execute::<StructArray>(&mut ctx)?;
                rem_rows += st.len();
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(
        rem_rows, 0,
        "Dynamic generation bump must invalidate dict_filter_cache and prune remaining morsels!"
    );
    assert!(val_decodes.load(Ordering::Relaxed) >= 1);
    assert_eq!(
        codes_decodes.load(Ordering::Relaxed),
        0,
        "AllTrueNonNullCodes (morsels 0..1) + AllFalse (morsels 2..7) must skip codes decode on all 8 morsels!"
    );
    Ok(())
}

#[test]
fn column_indexed_dict_on_s3_respects_roi_gate_floor() -> VortexResult<()> {
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["shipmode", "payload"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let s3_obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("s3://tpch/lineitem.vortex"),
        4096,
        Some(CoalesceConfig::object_store()),
        Some(16 * 1_048_576),
    ));

    // Cached 65,536-row `u16` dict column (`object: None` -> 0 leaf reads on `col_data`):
    // `leaf_row_elem_bytes` uses `codes` width (`2 B` -> `128 KiB < 1 MiB`), NOT `Utf8` (`16 B`),
    // while `payload` sits on `s3_obj`!
    let n = 65_536_usize;
    let codes_vec: Vec<u16> = (0..n)
        .map(|i| if i == 7 || i == 42 { 1 } else { 0 })
        .collect();
    let pay_vec: Vec<i64> = (0..n as i64).map(|i| i * 10).collect();
    let dict_col = Arc::new(Plan::dict(
        Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter(codes_vec).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        }))),
        Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: VarBinViewArray::from_iter_str(["RAIL", "AIR"]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        }))),
        ShareId(9),
    ));
    let eval_calls = Arc::new(AtomicUsize::new(0));
    let indexed_dict = Arc::new(Plan::indexed(
        dict_col,
        Arc::new(CountingColIoIndex {
            cost: EvidenceCost::RequiresIo {
                estimated_bytes: 400,
            },
            eval_calls: Arc::clone(&eval_calls),
        }),
    ));
    let pay_col = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter(pay_vec).into_array(),
        object: Some(s3_obj),
        byte_len: 4096,
        decodes: Arc::new(AtomicUsize::new(0)),
    })));
    let root = Arc::new(Plan::Struct {
        row_count: n as u64,
        fields: Arc::new(VecFieldSource {
            dtype: st_dt.clone(),
            cols: vec![indexed_dict, pay_col],
        }),
    });

    let pred = eq(col("shipmode"), lit("AIR")).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let got = drain_scan_i64(&scan, &sched)?;
    assert_eq!(got, vec![70, 420]);
    assert_eq!(
        eval_calls.load(Ordering::Relaxed),
        0,
        "Per-column RequiresIo on 65,536-row cached u16 S3 dict (128 KiB < 1 MiB) MUST be skipped by ROI gate!"
    );
    Ok(())
}

#[derive(Debug)]
struct EphemeralDictLazyNode {
    dtype: DType,
    morsel_idx: i64,
}

impl LazyNode for EphemeralDictLazyNode {
    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(2)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        _request: &'a crate::format::ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        // Even morsels: code 0 == "AIR", code 1 == "RAIL".
        // Odd morsels:  code 0 == "RAIL", code 1 == "AIR".
        // Every morsel reuses `ShareId(1)` and drops its ephemeral `values` `Arc<Plan>` right after execution!
        let vals = if self.morsel_idx % 2 == 0 {
            ["AIR", "RAIL"]
        } else {
            ["RAIL", "AIR"]
        };
        let dict = Arc::new(Plan::dict(
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([0_u16, 1]).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: VarBinViewArray::from_iter_str(vals).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            ShareId(1),
        ));
        let pay = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([self.morsel_idx * 10, self.morsel_idx * 10 + 1])
                .into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        let plan = Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: self.dtype.clone(),
                cols: vec![dict, pay],
            }),
        });
        Box::pin(async move { Ok(plan) })
    }
}

#[test]
fn ephemeral_lazy_dicts_with_colliding_share_id_never_aba_and_bound_cache_size() -> VortexResult<()>
{
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["shipmode", "payload"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let children: Vec<Arc<Plan>> = (0..80_i64)
        .map(|i| {
            Arc::new(Plan::Lazy(Arc::new(EphemeralDictLazyNode {
                dtype: st_dt.clone(),
                morsel_idx: i,
            })))
        })
        .collect();
    let root = Plan::from_partitions(st_dt.clone(), children);
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let pred = eq(col("shipmode"), lit("AIR")).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, sched, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut got = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                got.extend_from_slice(
                    st.unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?
                        .as_slice::<i64>(),
                );
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    let expected: Vec<i64> = (0..80_i64)
        .map(|i| if i % 2 == 0 { i * 10 } else { i * 10 + 1 })
        .collect();
    assert_eq!(got, expected);
    assert!(
        worker.registration.bindings.dictionaries.len()
            <= super::super::compute::MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES,
        "dict_filter_cache len ({}) exceeded MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES ({})",
        worker.registration.bindings.dictionaries.len(),
        super::super::compute::MAX_DICT_FILTER_CACHE_TOTAL_ENTRIES,
    );
    Ok(())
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

#[test]
fn idle_worker_waits_for_metadata_open_or_cancellation() -> VortexResult<()> {
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let object = sched.register(ObjectSpec::new(
        ObjectIdentity::named("mem://lazy.vortex"),
        4,
        None,
        Some(16),
    ));
    let root = Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
        split: false,
        object,
        dtype: st_dt.clone(),
    })));
    let program = Arc::new(ScanProgram::compile(
        &st_dt,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?);
    let scan = Scan::open_with_scheduler(
        Arc::clone(&root),
        ScanRequest::from_program(Arc::clone(&program)),
        Arc::clone(&sched),
        ScanOrder::Unordered,
    )?;

    let mut w0 = scan.worker();
    let mut w1 = scan.worker();

    // Worker 0 claims the pending subtree and blocks on I/O.
    assert!(matches!(w0.step_inline()?, ScanWorkerProgress::Blocked(_)));

    // The frontier is empty while worker 0 owns the subtree. Worker 1
    // must block on the frontier waiter until more work becomes available.
    let frontier_waiter = match w1.step()? {
        ScanWorkerProgress::Blocked(w) => w,
        other => panic!("expected idle worker to block on frontier waiter, got {other:?}"),
    };
    assert!(!frontier_waiter.has_advanced());

    // Completing the footer read and stepping Worker 0 expands the lazy node into the
    // frontier, advancing Worker 1's frontier waiter immediately.
    let mut prs = Vec::new();
    sched.take_reads(4, &mut prs);
    assert_eq!(prs.len(), 1);
    sched.complete(
        prs[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
    assert!(matches!(
        w0.step_inline()?,
        ScanWorkerProgress::Yield | ScanWorkerProgress::Batch(_)
    ));
    assert!(
        frontier_waiter.has_advanced(),
        "expanding a lazy node must wake parked frontier waiters"
    );

    // A retiring worker transfers the in-flight footer and wakes its peer.
    let scan2 = Scan::open_with_scheduler(
        root,
        ScanRequest::from_program(program),
        Arc::clone(&sched),
        ScanOrder::Unordered,
    )?;
    let mut a = scan2.worker();
    let mut b = scan2.worker();
    assert!(matches!(a.step()?, ScanWorkerProgress::Blocked(_)));
    let w = match b.step()? {
        ScanWorkerProgress::Blocked(w) => w,
        other => panic!("expected ScanWorkerProgress::Blocked, got {other:?}"),
    };
    assert!(!w.has_advanced());
    drop(a);
    assert!(
        w.has_advanced(),
        "dropping a worker during a metadata open must wake peers"
    );
    let ScanWorkerProgress::Blocked(wait) = b.step()? else {
        panic!("the pending footer must survive worker retirement");
    };
    scan2.cancel();
    assert!(wait.has_advanced());
    assert!(matches!(b.step()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn budget_driven_lookahead_coalesces_column_major_chunks_and_leaks_zero_bytes() -> VortexResult<()>
{
    #[derive(Debug)]
    struct RangedLeaf {
        arr: ArrayRef,
        object: ObjectId,
        offset: u64,
        byte_len: u32,
    }

    impl LeafNode for RangedLeaf {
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

        fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
            if !rows.is_empty() {
                out.push(IoRequest::new(
                    ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len)),
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }

        fn decode(
            &self,
            _rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            assert!(
                bufs.get(&target).is_some(),
                "missing prefetched/fetched buffer"
            );
            Ok(self.arr.clone())
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["v"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    // 8 contiguous 4 KiB chunks (`32 KiB` total) under a `1 MiB` SegmentBudget + NVMe coalescing:
    // Lookahead prefetch MUST merge all 8 chunks into 1 single 32 KiB `PhysicalRead`, so chunks
    // 1..7 hit `DemandEntryState::Held` with ZERO additional physical reads!
    let budget = crate::budget::SegmentBudget::new(1024 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let object = sched.register(ObjectSpec::nvme(
        "mem://coalesce_lookahead.vortex",
        Some(32 * 1024),
    ));
    let children: Vec<Arc<Plan>> = (0..8_u64)
        .map(|c| {
            let leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
                arr: PrimitiveArray::from_iter([c as i64, c as i64 + 100]).into_array(),
                object,
                offset: c * 4096,
                byte_len: 4096,
            })));
            Arc::new(Plan::Struct {
                row_count: 2,
                fields: Arc::new(VecFieldSource {
                    dtype: st_dt.clone(),
                    cols: vec![leaf],
                }),
            })
        })
        .collect();
    let root = Plan::from_partitions(st_dt.clone(), children);
    let request = ScanRequest::project_columns(
        &st_dt,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut physical_reads = 0usize;
    let mut batches = 0usize;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(_) => batches += 1,
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let mut prs = Vec::new();
                sched.take_reads(64, &mut prs);
                physical_reads += prs.len();
                for pr in prs {
                    let len = pr.read.len();
                    let buf = BufferHandle::new_host(ByteBuffer::zeroed(len));
                    sched.complete(pr.id, Ok(PhysicalReadResult::new(buf, None)));
                }
            }
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(batches, 8);
    assert_eq!(
        physical_reads, 1,
        "budget-driven lookahead must coalesce all 8 contiguous chunks into 1 PhysicalRead (got {physical_reads})"
    );
    drop(worker);
    drop(scan);
    assert_eq!(
        budget.total_bytes(),
        0,
        "SegmentBudget must release 100% of prefetched Held bytes after scan drop"
    );
    Ok(())
}

#[test]
fn prefilter_evidence_wave_coalesces_multi_column_zone_stats_into_one_rtt() -> VortexResult<()> {
    #[derive(Debug)]
    struct IoBackedColIndex {
        object: ObjectId,
        offset: u64,
        byte_len: u32,
        result: RowSet,
    }

    impl SecondaryIndex for IoBackedColIndex {
        fn index_cost(&self, _: &BoundExpression) -> Option<EvidenceCost> {
            Some(EvidenceCost::RequiresIo {
                estimated_bytes: self.byte_len as usize,
            })
        }

        fn eval_index<'a>(
            &'a self,
            _predicate: &'a BoundExpression,
            _row_span: Range<u64>,
            io: &'a mut IoContext<'_>,
        ) -> BoxFuture<'a, VortexResult<IndexEvidence>> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            let mut b = ReadBatchBuilder::with_capacity(1);
            let _ = b.add_fetch(target);
            let batch = io.submit_batch(b, FetchPriority::Normal);
            let res_rows = self.result.clone();
            Box::pin(async move {
                let _ = batch.wait().await?;
                Ok(IndexEvidence::Exact(res_rows))
            })
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b", "payload"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let obj = sched.register(ObjectSpec::nvme(
        "mem://multi_ev_wave.vortex",
        Some(256 * 1024),
    ));
    let leaf_decodes = Arc::new(AtomicUsize::new(0));
    let col_a = Arc::new(Plan::indexed(
        Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([1_i64, 2, 3, 4]).into_array(),
            object: Some(obj),
            byte_len: 32 * 1024,
            decodes: Arc::clone(&leaf_decodes),
        }))),
        Arc::new(IoBackedColIndex {
            object: obj,
            offset: 0,
            byte_len: 1024,
            result: RowSet::from_range(0..4),
        }),
    ));
    let col_b = Arc::new(Plan::indexed(
        Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array(),
            object: Some(obj),
            byte_len: 32 * 1024,
            decodes: Arc::clone(&leaf_decodes),
        }))),
        Arc::new(IoBackedColIndex {
            object: obj,
            offset: 1024,
            byte_len: 1024,
            result: RowSet::empty(),
        }),
    ));
    let col_p = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([100_i64, 200, 300, 400]).into_array(),
        object: Some(obj),
        byte_len: 32 * 1024,
        decodes: Arc::clone(&leaf_decodes),
    })));
    let root = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: st_dt.clone(),
            cols: vec![col_a, col_b, col_p],
        }),
    });

    let pred = and(eq(col("a"), lit(1_i64)), eq(col("b"), lit(999_i64))).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    let mut physical_reads = 0usize;
    let mut rtt_waves = 0usize;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => panic!("expected empty scan, got {} rows", arr.len()),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                let mut prs = Vec::new();
                sched.take_reads(64, &mut prs);
                assert!(!prs.is_empty());
                rtt_waves += 1;
                physical_reads += prs.len();
                for pr in prs {
                    let buf = BufferHandle::new_host(ByteBuffer::zeroed(pr.read.len()));
                    sched.complete(pr.id, Ok(PhysicalReadResult::new(buf, None)));
                }
            }
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(
        rtt_waves, 1,
        "multi-column RequiresIo evidence must execute in 1 parallel RTT wave (got {rtt_waves})"
    );
    assert_eq!(
        physical_reads, 1,
        "adjacent column RequiresIo segments must coalesce into 1 PhysicalRead (got {physical_reads})"
    );
    assert_eq!(
        leaf_decodes.load(Ordering::Relaxed),
        0,
        "pruned morsel must decode zero leaf columns"
    );
    Ok(())
}

#[test]
fn decoupled_poll_overlaps_next_lazy_file_footer_before_current_file_cpu_decode() -> VortexResult<()>
{
    #[derive(Debug)]
    struct RangedLeaf {
        arr: ArrayRef,
        object: ObjectId,
        offset: u64,
        byte_len: u32,
    }

    impl LeafNode for RangedLeaf {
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

        fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
            if !rows.is_empty() {
                out.push(IoRequest::new(
                    ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len)),
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }

        fn decode(
            &self,
            _rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            assert!(bufs.get(&target).is_some(), "missing chunk buffer");
            Ok(self.arr.clone())
        }
    }

    #[derive(Debug)]
    struct LazyFile {
        object: ObjectId,
        footer_offset: u64,
        dtype: DType,
        chunks: Vec<(u64, Vec<i64>)>,
    }

    impl LazyNode for LazyFile {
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
            let target = ReadTarget::new(self.object, ByteRead::range(self.footer_offset, 16));
            let mut b = ReadBatchBuilder::with_capacity(1);
            let _ = b.add_fetch(target);
            let batch = io.submit_batch(b, FetchPriority::Normal);
            let obj = self.object;
            let dtype = self.dtype.clone();
            let chunks = self.chunks.clone();
            Box::pin(async move {
                let _ = batch.wait().await?;

                let mut children = Vec::with_capacity(chunks.len());
                for (off, vals) in chunks {
                    let n = vals.len() as u64;
                    let leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
                        arr: PrimitiveArray::from_iter(vals).into_array(),
                        object: obj,
                        offset: off,
                        byte_len: 4096,
                    })));
                    children.push(Arc::new(Plan::Struct {
                        row_count: n,
                        fields: Arc::new(VecFieldSource {
                            dtype: dtype.clone(),
                            cols: vec![leaf],
                        }),
                    }));
                }
                Ok(Plan::from_partitions(dtype, children))
            })
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["v"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let budget = crate::budget::SegmentBudget::new(1024 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let obj0 = sched.register(ObjectSpec::nvme(
        "mem://lazy_file_0.vortex",
        Some(64 * 1024),
    ));
    let obj1 = sched.register(ObjectSpec::nvme(
        "mem://lazy_file_1.vortex",
        Some(64 * 1024),
    ));

    let file0 = Arc::new(Plan::Lazy(Arc::new(LazyFile {
        object: obj0,
        footer_offset: 0,
        dtype: st_dt.clone(),
        chunks: vec![(4096, vec![1, 2]), (8192, vec![3, 4])],
    })));
    let file1 = Arc::new(Plan::Lazy(Arc::new(LazyFile {
        object: obj1,
        footer_offset: 0,
        dtype: st_dt.clone(),
        chunks: vec![(4096, vec![5, 6])],
    })));
    let root = Plan::from_partitions(st_dt.clone(), vec![file0, file1]);
    let request = ScanRequest::project_columns(
        &st_dt,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();

    // 1. First poll blocks on File 0's footer read.
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    let mut prs = Vec::new();
    sched.take_reads(64, &mut prs);
    assert_eq!(prs.len(), 1);
    assert_eq!(prs[0].object, obj0);
    sched.complete(
        prs[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(prs[0].read.len())),
            None,
        )),
    );

    // File 0's dependency jobs stage both chunks. File 1's footer must
    // overlap with them before the first terminal decode.
    worker.plan_until_blocked()?;
    prs.clear();
    sched.take_reads(64, &mut prs);
    let saw_obj0_chunks = prs.iter().any(|pr| pr.object == obj0);
    let saw_obj1_footer = prs.iter().any(|pr| pr.object == obj1);
    assert!(saw_obj0_chunks, "expected File 0 chunk read to be staged");
    assert!(
        saw_obj1_footer,
        "expected File 1 lazy footer read to overlap with File 0 chunks before CPU decode!"
    );
    for pr in prs.drain(..) {
        sched.complete(
            pr.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(pr.read.len())),
                None,
            )),
        );
    }

    // 3. Drain all batches through step/execute/complete and verify exact values + 0 budget leak.
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut out = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut ctx)?;
                out.extend_from_slice(
                    st.unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?
                        .as_slice::<i64>(),
                );
            }
            ScanWorkerProgress::Compute(work) => {
                let res = work.execute_with(&mut ctx);
                worker.complete(res)?;
            }
            ScanWorkerProgress::Blocked(_) => {
                prs.clear();
                sched.take_reads(64, &mut prs);
                assert!(!prs.is_empty());
                for pr in prs.drain(..) {
                    sched.complete(
                        pr.id,
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(ByteBuffer::zeroed(pr.read.len())),
                            None,
                        )),
                    );
                }
            }
            ScanWorkerProgress::Done => break,
        }
    }
    out.sort_unstable();
    assert_eq!(out, vec![1, 2, 3, 4, 5, 6]);
    drop(worker);
    drop(scan);
    assert_eq!(budget.total_bytes(), 0);
    Ok(())
}

#[test]
fn unlock_io_compute_work_prioritized_before_terminal_emit_batch() -> VortexResult<()> {
    #[derive(Debug)]
    struct RangedLeaf {
        arr: ArrayRef,
        object: ObjectId,
        offset: u64,
        byte_len: u32,
    }

    impl LeafNode for RangedLeaf {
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

        fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
            if !rows.is_empty() {
                out.push(IoRequest::new(
                    ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len)),
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }

        fn decode(
            &self,
            rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            assert!(bufs.get(&target).is_some(), "missing buffer");
            let idx: Vec<u64> = rows.to_runs_vec().into_iter().flatten().collect();
            self.arr.take(PrimitiveArray::from_iter(idx).into_array())
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k", "payload"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let obj = sched.register(ObjectSpec::nvme(
        "mem://prio_compute.vortex",
        Some(3_004_096),
    ));

    // Two chunks far apart so each chunk's filter and payload reads are distinct PhysicalReads:
    // Chunk 0: k at 0..4096, payload at 1_000_000..1_004_096 (filter passes row 0).
    // Chunk 1: k at 2_000_000..2_004_096, payload at 3_000_000..3_004_096 (filter passes row 0).
    let make_chunk = |k_off: u64, p_off: u64, p_val: i64| -> Arc<Plan> {
        let k_col = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
            arr: PrimitiveArray::from_iter([1_i64, 0]).into_array(),
            object: obj,
            offset: k_off,
            byte_len: 4096,
        })));
        let p_col = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
            arr: PrimitiveArray::from_iter([p_val, p_val + 1]).into_array(),
            object: obj,
            offset: p_off,
            byte_len: 4096,
        })));
        Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![k_col, p_col],
            }),
        })
    };
    let root = Plan::from_partitions(
        st_dt.clone(),
        vec![
            make_chunk(0, 1_000_000, 100),
            make_chunk(2_000_000, 3_000_000, 200),
        ],
    );
    let pred = eq(col("k"), lit(1_i64)).bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();

    // Plan both filter reads before allowing either to complete.
    worker.plan_until_blocked()?;
    let mut prs = Vec::new();
    sched.take_reads(64, &mut prs);
    assert_eq!(prs.len(), 2);
    // Complete ONLY Chunk 0's filter read first (offset 0).
    let (pr0, pr1) = if matches!(prs[0].read, ByteRead::Range { byte_offset: 0, .. }) {
        (prs[0].clone(), prs[1].clone())
    } else {
        (prs[1].clone(), prs[0].clone())
    };
    sched.complete(
        pr0.id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(pr0.read.len())),
            None,
        )),
    );

    // 2. Run Chunk 0's filter and discover its payload dependencies.
    let w_f0 = match worker.step()? {
        ScanWorkerProgress::Compute(w) => w,
        other => panic!("expected Chunk 0 Filter ComputeWork, got {other:?}"),
    };
    assert!(w_f0.unlocks_io());
    worker.complete(w_f0.execute())?;
    worker.run_unlock()?;

    // 3. Complete BOTH Chunk 0's payload read (making Chunk 0 terminal `EmitBatch` ready!)
    //    AND Chunk 1's filter read (making Chunk 1 `UnlockIo` filter ready!) simultaneously!
    prs.clear();
    sched.take_reads(64, &mut prs);
    assert_eq!(prs.len(), 1);
    sched.complete(
        prs[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(prs[0].read.len())),
            None,
        )),
    );
    sched.complete(
        pr1.id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(pr1.read.len())),
            None,
        )),
    );

    // 4. `worker.step()` MUST prioritize Chunk 1's `UnlockIo` filter BEFORE Chunk 0's terminal
    //    `EmitBatch` decode so Chunk 1's payload read launches before Chunk 0 decodes!
    let first = match worker.step()? {
        ScanWorkerProgress::Compute(w) => w,
        other => panic!("expected UnlockIo ComputeWork first, got {other:?}"),
    };
    assert!(
        first.unlocks_io(),
        "UnlockIo filter work must be prioritized ahead of terminal EmitBatch work"
    );
    worker.complete(first.execute())?;
    worker.run_unlock()?;

    // Now Chunk 1's payload read is ALREADY queued in `IoScheduler` before Chunk 0 decodes!
    prs.clear();
    sched.take_reads(64, &mut prs);
    assert_eq!(
        prs.len(),
        1,
        "Chunk 1 payload read must be submitted before Chunk 0 terminal EmitBatch runs"
    );
    assert!(matches!(
        prs[0].read,
        ByteRead::Range {
            byte_offset: 3_000_000,
            ..
        }
    ));

    // Next poll hands out Chunk 0's terminal `EmitBatch`!
    let second = match worker.step()? {
        ScanWorkerProgress::Compute(w) => w,
        other => panic!("expected Chunk 0 EmitBatch ComputeWork, got {other:?}"),
    };
    assert!(!second.unlocks_io());
    let b0 = {
        worker.complete(second.execute())?;
        worker.expect_batch()?
    };
    assert_eq!(b0.len(), 1);

    // Finish Chunk 1.
    sched.complete(
        prs[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(prs[0].read.len())),
            None,
        )),
    );
    let third = match worker.step()? {
        ScanWorkerProgress::Compute(w) => w,
        other => panic!("expected Chunk 1 EmitBatch ComputeWork, got {other:?}"),
    };
    assert!(!third.unlocks_io());
    let b1 = {
        worker.complete(third.execute())?;
        worker.expect_batch()?
    };
    assert_eq!(b1.len(), 1);
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn read_batch_waiter_is_nondestructive_when_already_ready() {
    let io = Arc::new(IoScheduler::default());
    let scope = io.scope();
    let mut session = scope.session();
    let mut builder = ReadBatchBuilder::with_capacity(2);
    let object = io.register(ObjectSpec::new(
        ObjectIdentity::named("waiter"),
        2,
        None,
        Some(8),
    ));
    for offset in [0, 4] {
        builder.add_fetch(ReadTarget::new(object, ByteRead::range(offset, 4)));
    }
    let batch = scope.submit_batch(&mut session, builder, FetchPriority::Normal);
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(2, &mut reads), 2);
    for read in reads.into_iter().rev() {
        assert!(batch.waiter().is_some());
        let value = if read.read == ByteRead::range(0, 4) {
            b'a'
        } else {
            b'b'
        };
        io.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(value, 4)),
                None,
            )),
        );
    }
    // Non-destructive waiter check must observe readiness without draining buffers.
    assert!(batch.waiter().is_none());
    assert!(batch.waiter().is_none());

    match batch.poll() {
        crate::io::ReadBatchStep::Ready(Ok(bufs)) => {
            assert_eq!(bufs.len(), 2);
            assert_eq!(bufs[0].as_host().as_slice(), b"aaaa");
            assert_eq!(bufs[1].as_host().as_slice(), b"bbbb");
        }
        other => panic!("expected Ready with 2 intact buffers, got {other:?}"),
    }
}

#[test]
fn idle_peer_steals_lookahead_under_batched_and_immediate_io_submission() -> VortexResult<()> {
    for immediate in [false, true] {
        steal_lookahead(immediate)?;
    }
    Ok(())
}

fn steal_lookahead(immediate: bool) -> VortexResult<()> {
    #[derive(Debug)]
    struct RangedLeaf {
        arr: ArrayRef,
        object: ObjectId,
        offset: u64,
        byte_len: u32,
    }

    impl LeafNode for RangedLeaf {
        fn has_fixed_inputs(&self) -> bool {
            true
        }

        fn row_count(&self) -> u64 {
            self.arr.len() as u64
        }

        fn dtype(&self) -> &DType {
            self.arr.dtype()
        }

        fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
            if !rows.is_empty() {
                out.push(IoRequest::new(
                    ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len)),
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }

        fn decode(
            &self,
            _rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            assert!(bufs.get(&target).is_some(), "missing coalesced buffer");
            Ok(self.arr.clone())
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["v"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let budget = crate::budget::SegmentBudget::new(1024 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget.clone())));
    let object = sched.register(ObjectSpec::nvme(
        "mem://stealable_lookahead.vortex",
        Some(32 * 1024),
    ));
    let children: Vec<Arc<Plan>> = (0..8_u64)
        .map(|c| {
            let leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
                arr: PrimitiveArray::from_iter([c as i64]).into_array(),
                object,
                offset: c * 4096,
                byte_len: 4096,
            })));
            Arc::new(Plan::Struct {
                row_count: 1,
                fields: Arc::new(VecFieldSource {
                    dtype: st_dt.clone(),
                    cols: vec![leaf],
                }),
            })
        })
        .collect();
    let root = Plan::from_partitions(st_dt.clone(), children);
    let request = ScanRequest::project_columns(
        &st_dt,
        None,
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::Unordered)?;

    // Drain after every completion or wait for a complete lookahead
    // window. Only reads queued together can share a physical transfer.
    let mut w0 = scan.worker();
    let mut prs = Vec::new();
    loop {
        match w0.step()? {
            ScanWorkerProgress::Compute(work) if work.unlocks_io() => {
                w0.complete(work.execute())?;
                if immediate {
                    sched.take_reads(64, &mut prs);
                }
            }
            ScanWorkerProgress::Blocked(_) => break,
            other => panic!("expected dependency work or storage wait, got {other:?}"),
        }
    }
    sched.take_reads(64, &mut prs);
    if !immediate {
        assert_eq!(prs.len(), 1, "the queued window must coalesce");
    }
    assert_eq!(prs.iter().map(|r| r.read.len()).sum::<usize>(), 32 * 1024);
    assert_eq!(
        scan.unclaimed_work(),
        8,
        "every unclaimed input must remain visible to host thread-join checks"
    );

    // The peer must wait for stealable work while the reads are in flight.
    let mut w1 = scan.worker();
    let w1_waiter = match w1.step()? {
        ScanWorkerProgress::Blocked(w) => w,
        other => {
            panic!("expected Worker 1 to block on StealPool while I/O in flight, got {other:?}")
        }
    };
    assert!(!w1_waiter.has_advanced());

    for read in prs {
        sched.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(read.read.len())),
                None,
            )),
        );
    }
    assert!(
        w1_waiter.has_advanced(),
        "completing a stealable PendingMorselReads must wake parked peer workers"
    );

    // Worker 0 starts decoding Chunk 0 (holding it busy while Worker 1 steals Chunks 1..7!).
    let w0_work = match w0.step()? {
        ScanWorkerProgress::Compute(work) => work,
        other => panic!("expected Worker 0 ComputeWork for Chunk 0, got {other:?}"),
    };

    let mut w1_batches = 0usize;
    loop {
        match w1.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Compute(work) => {
                w1.complete(work.execute())?;
            }
            ScanWorkerProgress::Batch(_) => w1_batches += 1,
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Blocked(_) => {
                panic!("Worker 1 must not block once all buffers are in RAM")
            }
        }
    }
    assert_eq!(
        w1_batches, 7,
        "Worker 1 must steal and decode all 7 lookahead chunks while Worker 0 is busy on Chunk 0"
    );
    assert_eq!(w1.stats().steals, 7);

    // Worker 0 finishes Chunk 0 and exits cleanly with 0 leaked budget bytes.
    w0.complete(w0_work.execute())?;
    w0.expect_batch()?;
    assert!(matches!(w0.step()?, ScanWorkerProgress::Done));
    drop(w0);
    drop(w1);
    drop(scan);
    assert_eq!(budget.total_bytes(), 0);
    Ok(())
}

#[test]
fn read_buffers_binary_search_wide_and_placements() {
    use crate::io::{ByteRead, DeviceId, MemoryPlacement, ObjectId, ReadTarget};
    use crate::plan::ReadBuffers;
    use vortex_buffer::Alignment;

    let mut entries = Vec::new();
    for i in (0_u64..48).rev() {
        let target = ReadTarget::new(ObjectId(1), ByteRead::range(i * 64, 64));
        let buf = BufferHandle::new_host(ByteBuffer::from(vec![u8::try_from(i).unwrap(); 8]));
        entries.push(((target, MemoryPlacement::Host), buf));
    }
    // Insert a Device placement BEFORE Host for target (2, 0..64) to verify `get()` still prefers Host!
    let mixed_target = ReadTarget::new(ObjectId(2), ByteRead::range(0, 64));
    entries.push((
        (mixed_target, MemoryPlacement::Device(DeviceId(7))),
        BufferHandle::new_host(ByteBuffer::from(vec![0xDD_u8; 8])),
    ));
    entries.push((
        (mixed_target, MemoryPlacement::Host),
        BufferHandle::new_host(ByteBuffer::from(vec![0xAA_u8; 8])),
    ));
    let suffix_target = ReadTarget::new(ObjectId(3), ByteRead::suffix(128));
    entries.push((
        (suffix_target, MemoryPlacement::Host),
        BufferHandle::new_host(ByteBuffer::from(vec![0x55_u8; 8])),
    ));

    let bufs = ReadBuffers::from_placed_entries(entries);
    assert_eq!(bufs.len(), 51);

    for i in 0_u64..48 {
        // Lookup with a different alignment must still match (matching `ReadTarget`'s `PartialEq`).
        let probe = ReadTarget::new(
            ObjectId(1),
            ByteRead::range_aligned(i * 64, 64, Alignment::new(64)),
        );
        let found = bufs.get(&probe).expect("host buffer must be found");
        assert_eq!(found.as_host().as_slice()[0], u8::try_from(i).unwrap());
    }
    assert_eq!(
        bufs.get(&mixed_target)
            .expect("host preferred over device")
            .as_host()
            .as_slice()[0],
        0xAA
    );
    assert_eq!(
        bufs.get_placed(&mixed_target, MemoryPlacement::Device(DeviceId(7)))
            .expect("device buffer found")
            .as_host()
            .as_slice()[0],
        0xDD
    );
    assert_eq!(
        bufs.get(&suffix_target)
            .expect("suffix buffer found")
            .as_host()
            .as_slice()[0],
        0x55
    );
    assert!(
        bufs.get(&ReadTarget::new(ObjectId(999), ByteRead::range(0, 8)))
            .is_none()
    );
}

#[test]
fn deep_list_field_mask_prunes_unreferenced_nested_elements_zero_io() -> VortexResult<()> {
    use vortex_array::arrays::ListViewArray;
    use vortex_array::arrays::listview::ListViewArraySlotsExt;
    use vortex_array::scalar_fn::ScalarFnVTableExt;
    use vortex_expr::{Lambda, get_item, var};
    use vortex_functions::list_transform::{ListTransform, ListTransformOptions};

    // Schema: Struct {
    //   items: List<Struct {
    //     inner: List<Struct { keep: i32, drop_inner: i32 }>,
    //     drop_outer: i32,
    //   }>,
    //   drop_top: i32,
    // }
    let inner_elem_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["keep", "drop_inner"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let inner_list_dt = DType::List(Arc::new(inner_elem_dt.clone()), Nullability::NonNullable);
    let outer_elem_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["inner", "drop_outer"]),
            vec![
                inner_list_dt.clone(),
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let outer_list_dt = DType::List(Arc::new(outer_elem_dt.clone()), Nullability::NonNullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["items", "drop_top"]),
            vec![
                outer_list_dt,
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    // 2 outer rows:
    //   row 0 -> outer[0..2]:
    //     outer[0] -> inner[0..2] = [10, 20]
    //     outer[1] -> inner[2..3] = [30]
    //   row 1 -> outer[2..3]:
    //     outer[2] -> inner[3..5] = [40, 50]
    let keep_decodes = Arc::new(AtomicUsize::new(0));
    let drop_inner_decodes = Arc::new(AtomicUsize::new(0));
    let drop_outer_decodes = Arc::new(AtomicUsize::new(0));
    let drop_top_decodes = Arc::new(AtomicUsize::new(0));

    let keep_leaf = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([10_i32, 20, 30, 40, 50]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&keep_decodes),
    })));
    let drop_inner_leaf = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([99_i32, 99, 99, 99, 99]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&drop_inner_decodes),
    })));
    let inner_elements = Arc::new(Plan::Struct {
        row_count: 5,
        fields: Arc::new(VecFieldSource {
            dtype: inner_elem_dt,
            cols: vec![keep_leaf, drop_inner_leaf],
        }),
    });
    let inner_offsets = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([0_u32, 2, 3, 5]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::new(AtomicUsize::new(0)),
    })));
    let inner_list = Arc::new(Plan::List {
        row_count: 3,
        dtype: inner_list_dt,
        mapping: ListMapping::Offsets(inner_offsets),
        elements: inner_elements,
        validity: None,
    });
    let drop_outer_leaf = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([77_i32, 77, 77]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&drop_outer_decodes),
    })));
    let outer_elements = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(VecFieldSource {
            dtype: outer_elem_dt,
            cols: vec![inner_list, drop_outer_leaf],
        }),
    });
    let outer_offsets = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([0_u32, 2, 3]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::new(AtomicUsize::new(0)),
    })));
    let outer_list = Arc::new(Plan::List {
        row_count: 2,
        dtype: DType::List(
            Arc::new(
                root_dt
                    .as_struct_fields_opt()
                    .unwrap()
                    .field_by_index(0)
                    .unwrap()
                    .as_list_element_opt()
                    .unwrap()
                    .as_ref()
                    .clone(),
            ),
            Nullability::NonNullable,
        ),
        mapping: ListMapping::Offsets(outer_offsets),
        elements: outer_elements,
        validity: None,
    });
    let drop_top_leaf = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: PrimitiveArray::from_iter([88_i32, 88]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&drop_top_decodes),
    })));
    let root = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![outer_list, drop_top_leaf],
        }),
    });

    // Projection: list_transform(col("items"), (outer) -> list_transform(outer.inner, (e) -> e.keep))
    let inner_lambda = Lambda::new(["e"], get_item("keep", var("e")))?;
    let inner_transform = vortex_expr::Expression::try_new(
        ListTransform.bind(ListTransformOptions::Lambda(inner_lambda)),
        [get_item("inner", var("outer"))],
    )?;
    let outer_lambda = Lambda::new(["outer"], inner_transform)?;
    let proj_expr = vortex_expr::Expression::try_new(
        ListTransform.bind(ListTransformOptions::Lambda(outer_lambda)),
        [col("items")],
    )?
    .bind(&root_dt)?;

    let request = ScanRequest::new(None, crate::plan::Emit::Project(proj_expr));
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::open_with_scheduler(root, request, sched, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut batches = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => batches.push(b),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(batches.len(), 1);
    assert_eq!(keep_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(
        drop_inner_decodes.load(Ordering::Relaxed),
        0,
        "unreferenced deepest list element field must never be decoded!"
    );
    assert_eq!(
        drop_outer_decodes.load(Ordering::Relaxed),
        0,
        "unreferenced outer list element field must never be decoded!"
    );
    assert_eq!(
        drop_top_decodes.load(Ordering::Relaxed),
        0,
        "unreferenced top-level struct field must never be decoded!"
    );

    let outer_arr = batches[0].clone().execute::<ListViewArray>(&mut ctx)?;
    assert_eq!(outer_arr.len(), 2);
    let inner_arr = outer_arr
        .elements()
        .clone()
        .execute::<ListViewArray>(&mut ctx)?;
    assert_eq!(inner_arr.len(), 3);
    let keep_arr = inner_arr
        .elements()
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(keep_arr.as_slice::<i32>(), &[10, 20, 30, 40, 50]);
    Ok(())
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

#[test]
fn dict_projection_pushdown_skips_values_canonicalization_and_caches_eval_across_morsels()
-> VortexResult<()> {
    let session = super::WORKER_SESSION.clone();
    let byte_len_calls = Arc::new(AtomicUsize::new(0));
    session.kernels().register_execute_parent_kernel(
        ByteLength.id(),
        VarBin,
        CountingVarBinByteLengthKernel {
            calls: Arc::clone(&byte_len_calls),
        },
    );

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["cid", "url"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Utf8(Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    // 64-entry uncanonical `VarBinArray` dictionary (`!is_canonical()`): entry 0 is `""`.
    let dict_strings: Vec<String> = (0..64)
        .map(|i| {
            if i == 0 {
                String::new()
            } else {
                format!("https://clickbench.example.org/p/{i}/{}", "x".repeat(i))
            }
        })
        .collect();
    let dict_str_refs: Vec<&str> = dict_strings.iter().map(String::as_str).collect();
    let raw_values = VarBinArray::from_strs(dict_str_refs).into_array();
    assert!(
        !raw_values.is_canonical(),
        "test values must be non-canonical so CanonicalSlots canonicalization is observable"
    );

    let val_decodes = Arc::new(AtomicUsize::new(0));
    let shared_values = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: raw_values,
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&val_decodes),
    })));

    let mut morsels = Vec::with_capacity(8);
    let mut expected_lens = Vec::new();
    for m in 0..8_i32 {
        let codes_vec: Vec<u16> = (0..16_u16).map(|r| (m as u16 * 7 + r) % 64).collect();
        for &c in &codes_vec {
            if c != 0 {
                expected_lens.push(i64::try_from(dict_strings[c as usize].len()).unwrap());
            }
        }
        let dict_plan = Arc::new(Plan::dict(
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter(codes_vec).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            Arc::clone(&shared_values),
            ShareId(77),
        ));
        let cid_plan = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter(vec![m; 16]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        morsels.push(Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![cid_plan, dict_plan],
            }),
        }));
    }
    let root_plan = Plan::from_partitions(st_dt.clone(), morsels);

    // ClickBench Q27 shape: `WHERE url != ''` + `SELECT cid, cast(byte_length(url) as i64?)`.
    let filter_expr = not_eq(col("url"), lit("")).bind(&st_dt)?;
    let proj_expr = pack(
        [
            ("cid", col("cid")),
            (
                "len",
                cast(
                    byte_length(col("url")),
                    DType::Primitive(PType::I64, Nullability::Nullable),
                ),
            ),
        ],
        Nullability::NonNullable,
    )
    .bind(&st_dt)?;
    let program = Arc::new(ScanProgram::compile_emit_with_session(
        Some(filter_expr),
        Emit::Project(proj_expr),
        &session,
    ));
    assert!(!program.should_canonicalize_dict_path(&FieldPath::from_name("url")));
    assert!(program.should_canonicalize_dict_path(&FieldPath::from_name("cid")));

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::builder_with_scheduler(
        root_plan,
        ScanRequest::from_program(program),
        sched,
        ScanOrder::RowOrdered,
    )?
    .with_session(session.clone())
    .start();

    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut got_lens = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => {
                if got_lens.is_empty() {
                    assert_eq!(worker.registration.bindings.dictionaries.values.len(), 0);
                    assert_eq!(
                        worker.registration.bindings.dictionaries.values.eval_len(),
                        1
                    );
                }
                let st = b.as_::<vortex_array::arrays::Struct>();
                let len_col = st.unmasked_field(1);
                assert!(
                    len_col.is::<Dict>(),
                    "projected byte_length over Plan::Dict should stay DictArray, got {}",
                    len_col.encoding_id()
                );
                let prim = len_col.clone().execute::<PrimitiveArray>(&mut ctx)?;
                got_lens.extend_from_slice(prim.as_slice::<i64>());
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }

    assert!(worker.registration.bindings.dictionaries.values.is_empty());
    assert_eq!(got_lens, expected_lens);
    assert_eq!(
        byte_len_calls.load(Ordering::Relaxed),
        1,
        "ByteLengthKernel must execute ONCE on uncanonical values (O(|dict|)), not per morsel!"
    );

    // Soundness check with NULLABLE codes: `is_null(byte_length(url))` must return `true` on NULL code!
    let nullable_st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["url"]),
            vec![DType::Utf8(Nullability::Nullable)],
        ),
        Nullability::NonNullable,
    );
    let nullable_codes =
        PrimitiveArray::from_option_iter([Some(1_u16), None, Some(2)]).into_array();
    let nullable_plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(VecFieldSource {
            dtype: nullable_st_dt.clone(),
            cols: vec![Arc::new(Plan::dict(
                Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    arr: nullable_codes,
                    object: None,
                    byte_len: 0,
                    decodes: Arc::new(AtomicUsize::new(0)),
                }))),
                Arc::clone(&shared_values),
                ShareId(78),
            ))],
        }),
    });
    let null_proj = pack(
        [
            (
                "len",
                cast(
                    byte_length(col("url")),
                    DType::Primitive(PType::I64, Nullability::Nullable),
                ),
            ),
            ("len_is_null", is_null(byte_length(col("url")))),
        ],
        Nullability::NonNullable,
    )
    .bind(&nullable_st_dt)?;
    let null_program = Arc::new(ScanProgram::compile_emit_with_session(
        None,
        Emit::Project(null_proj),
        &session,
    ));
    let null_scan = Scan::builder(
        nullable_plan,
        ScanRequest::from_program(null_program),
        ScanOrder::RowOrdered,
    )?
    .with_session(session)
    .start();
    let mut null_worker = null_scan.worker();
    let mut null_batches = Vec::new();
    loop {
        match null_worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                null_worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => null_batches.push(b),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(null_batches.len(), 1);
    let out_st = null_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    let len_mask = out_st
        .unmasked_field(0)
        .validity()?
        .execute_mask(3, &mut ctx)?;
    assert_eq!(
        len_mask,
        vortex_mask::Mask::from_iter([true, false, true]),
        "NULL code must preserve NULL output on cast(byte_length(url) as i64?)"
    );
    let is_null_bools = out_st
        .unmasked_field(1)
        .clone()
        .execute::<BoolArray>(&mut ctx)?;
    assert_eq!(
        is_null_bools.to_bit_buffer().iter().collect::<Vec<_>>(),
        vec![false, true, false],
        "non-strict outer is_null(byte_length(url)) must evaluate true on NULL code!"
    );
    Ok(())
}

#[derive(Debug)]
struct EvolvingDynamicSource {
    generation: AtomicU64,
    mode: Mutex<u8>,
}

impl fmt::Display for EvolvingDynamicSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "evolving_dyn")
    }
}

impl DynamicExpressionSource for EvolvingDynamicSource {
    fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
        let mode = *self.mode.lock();
        let expr = match mode {
            0 => lit(true),
            3 => crate::plan::list_contains(get_item("0", root()), lit(3_i64)),
            1 => and(
                gt_eq(get_item("0", root()), lit(200_i64)),
                lt_eq(get_item("0", root()), lit(299_i64)),
            ),
            _ => lit(false),
        };
        expr.bind(scope)
    }
}

#[derive(Debug)]
struct FixedI64ZoneSource {
    zones: Vec<Option<ZoneStats>>,
}

impl ZoneSource for FixedI64ZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: 4,
            row_count: (self.zones.len() as u64) * 4,
        }
    }

    fn bind_zone_stat(
        &self,
        _input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let bounds = self.zone_bounds();
        let col_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        ready(ZoneStats::bind_stat_array(
            &self.zones,
            &bounds,
            &col_dt,
            agg,
            stat_dtype,
        ))
        .boxed()
    }

    fn eval_aggregate(
        &self,
        _req: &AggRequest,
        selected: &ZoneSelection,
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        ready(Ok(vec![None; selected.selected_count()])).boxed()
    }
}

#[derive(Debug)]
struct QueryRecordingLazyFile {
    dtype: DType,
    inner: Arc<Plan>,
    recorded_filters: Arc<Mutex<Vec<Vec<BoundExpression>>>>,
}

impl LazyNode for QueryRecordingLazyFile {
    fn row_domain(&self) -> crate::RowDomain {
        self.inner.row_domain()
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        request: &'a crate::format::ExpansionRequest,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let demand = &*request.demand_for(self.dtype());
        self.recorded_filters.lock().push(
            demand
                .row_predicates()
                .iter()
                .map(|p| p.expression.clone())
                .collect(),
        );
        ready(Ok(Arc::clone(&self.inner))).boxed()
    }
}

#[test]
fn dynamic_expression_arbitrary_shape_refreshes_zone_proofs_and_subtree_request() -> VortexResult<()>
{
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["ts"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );

    let source = Arc::new(EvolvingDynamicSource {
        generation: AtomicU64::new(0),
        mode: Mutex::new(0),
    });
    let dyn_pred = DynamicExpression.try_new_bound_expr(
        DynamicExpressionOptions::new(Arc::clone(&source) as Arc<dyn DynamicExpressionSource>),
        [col("ts").bind(&st_dt)?],
    )?;

    let request = ScanRequest::project_columns(
        &st_dt,
        Some(dyn_pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;

    let recorded_filters: Arc<Mutex<Vec<Vec<BoundExpression>>>> = Arc::new(Mutex::new(Vec::new()));
    let leaf_decodes = Arc::new(AtomicUsize::new(0));

    let make_lazy_file = |base: i64| {
        // 4 zones of 4 rows each: [base..base+3], [base+100..base+103], [base+200..base+203], [base+300..base+303]
        let mut vals = Vec::with_capacity(16);
        let mut zones = Vec::with_capacity(4);
        for z in 0..4_i64 {
            let lo = base + z * 100;
            for r in 0..4_i64 {
                vals.push(lo + r);
            }
            zones.push(Some(ZoneStats {
                min: Some(Scalar::from(lo)),
                max: Some(Scalar::from(lo + 3)),
                null_count: Some(0),
                nan_count: Some(0),
                is_exact: true,
            }));
        }
        let col_plan = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter(vals).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::clone(&leaf_decodes),
        })));
        let st_plan = Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![col_plan],
            }),
        });
        let zoned = Arc::new(Plan::zoned(st_plan, Arc::new(FixedI64ZoneSource { zones })));
        Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
            dtype: st_dt.clone(),
            inner: zoned,
            recorded_filters: Arc::clone(&recorded_filters),
        })))
    };

    let root_plan = Plan::from_partitions(
        st_dt.clone(),
        vec![
            make_lazy_file(0),
            make_lazy_file(10),
            make_lazy_file(20),
            make_lazy_file(30),
        ],
    );

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scan = Scan::open_with_scheduler(root_plan, request, sched, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();

    // 1. File 0 expands at gen=0 (`lit(true)`): all 16 rows survive, 0 zones pruned!
    //    (1-file pre-batch lookahead also opens File 1 at gen=0 while emitting File 0's batch.)
    let first_batch = loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => break b,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => panic!("expected File 0 batch"),
        }
    };
    let st0 = first_batch.execute::<StructArray>(&mut ctx)?;
    assert_eq!(st0.len(), 16);
    assert_eq!(worker.stats().dynamic_zones_pruned, 0);

    // 2. Evolve DynamicExpression to `ts >= 200 AND ts <= 299` (gen=1):
    //    File 1 filters via live snapshot (`[210..213]`), and 1-file pre-batch lookahead opens
    //    File 2 at gen=1 and queues its proof for the host.
    *source.mode.lock() = 1;
    source.generation.store(1, Ordering::Release);

    let second_batch = loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => break b,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => panic!("expected File 1 batch"),
        }
    };
    let st1 = second_batch.execute::<StructArray>(&mut ctx)?;
    let vals1 = st1
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(vals1.as_slice::<i64>(), &[210, 211, 212, 213]);
    assert_eq!(
        worker.stats().dynamic_zones_pruned,
        3,
        "only File 1's proof has completed when File 2 is staged"
    );
    let ScanWorkerProgress::Compute(proof) = worker.step()? else {
        panic!("expected the queued File 2 proof");
    };
    let result = proof.execute();

    // Publish a new snapshot before returning the earlier proof. File 2
    // must also reject its remaining zone, without decoding the payload.
    let decodes_before_gen2 = leaf_decodes.load(Ordering::Relaxed);
    *source.mode.lock() = 2;
    source.generation.store(2, Ordering::Release);
    worker.complete(result)?;

    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => {
                panic!(
                    "Files 2 & 3 must be 100% pruned by lit(false), got {}",
                    b.len()
                )
            }
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(
        leaf_decodes.load(Ordering::Relaxed),
        decodes_before_gen2,
        "Files 2 & 3 must prune at 0 leaf decodes when DynamicExpression becomes lit(false)!"
    );
    assert_eq!(
        worker.stats().dynamic_zones_pruned,
        3 + 4 + 4,
        "File 1 rejected three zones, Files 2 and 3 rejected every zone"
    );

    // Verify `LazyNode::expand` received live concrete snapshots (NOT opaque DynamicExpression)!
    let recorded = recorded_filters.lock();
    assert_eq!(recorded.len(), 4);
    assert_eq!(recorded[0], vec![lit(true).bind(&st_dt)?]);
    assert_eq!(recorded[1], vec![lit(true).bind(&st_dt)?]);
    assert_eq!(
        recorded[2],
        vec![
            and(
                gt_eq(col("ts"), lit(200_i64)),
                lt_eq(col("ts"), lit(299_i64))
            )
            .bind(&st_dt)?
        ]
    );
    assert_eq!(recorded[3], vec![lit(false).bind(&st_dt)?]);
    Ok(())
}

#[test]
fn dynamic_filter_keeps_pre_batch_lookahead_active() -> VortexResult<()> {
    #[derive(Debug)]
    struct RangedLeaf {
        arr: ArrayRef,
        object: ObjectId,
        offset: u64,
        byte_len: u32,
    }

    impl LeafNode for RangedLeaf {
        fn has_fixed_inputs(&self) -> bool {
            true
        }

        fn row_count(&self) -> u64 {
            self.arr.len() as u64
        }

        fn dtype(&self) -> &DType {
            self.arr.dtype()
        }

        fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
            if !rows.is_empty() {
                out.push(IoRequest::new(
                    ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len)),
                    IoIntent::Fetch(FetchPriority::Normal),
                ));
            }
        }

        fn decode(
            &self,
            rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.byte_len));
            assert!(bufs.get(&target).is_some(), "missing buffer");
            let idx: Vec<u64> = rows.to_runs_vec().into_iter().flatten().collect();
            self.arr.take(PrimitiveArray::from_iter(idx).into_array())
        }
    }

    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k", "v"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let budget = crate::budget::SegmentBudget::new(64 * 1024);
    let sched = Arc::new(IoScheduler::new(IoLimits::nvme(), Some(budget)));
    // The cold filter starts with two 8 KiB reads. The 16 KiB merge
    // ceiling affects only the extent sent to the host.
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("mem://dyn_lookahead.vortex"),
        4096,
        Some(CoalesceConfig::new(64 * 1024, 16 * 1024)),
        Some(512 * 1024),
    ));

    let mut chunks = Vec::with_capacity(6);
    for c in 0..6_i64 {
        let cu = c as u64;
        let k_leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
            arr: PrimitiveArray::from_iter([c * 10, c * 10 + 1, c * 10 + 2, c * 10 + 3])
                .into_array(),
            object: obj,
            offset: cu * 8192,
            byte_len: 8192,
        })));
        let v_leaf = Arc::new(Plan::Leaf(Arc::new(RangedLeaf {
            arr: PrimitiveArray::from_iter([c, c + 1, c + 2, c + 3]).into_array(),
            object: obj,
            offset: 256 * 1024 + cu * 8192,
            byte_len: 8192,
        })));
        chunks.push(Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: st_dt.clone(),
                cols: vec![k_leaf, v_leaf],
            }),
        }));
    }
    let root_plan = Plan::from_partitions(st_dt.clone(), chunks);

    let dyn_rhs: Arc<Mutex<Option<ScalarValue>>> =
        Arc::new(Mutex::new(Some(ScalarValue::from(100_i64))));
    let dyn_reader = Arc::clone(&dyn_rhs);
    let dyn_pred = dynamic(
        CompareOperator::Lt,
        move || dyn_reader.lock().clone(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("k"),
    )
    .bind(&st_dt)?;
    let request = ScanRequest::project_columns(
        &st_dt,
        Some(dyn_pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;

    let scan =
        Scan::open_with_scheduler(root_plan, request, Arc::clone(&sched), ScanOrder::Unordered)?;
    let mut worker = scan.worker();
    // Let both cold filter plans register before the host drains.
    worker.plan_until_blocked()?;
    let mut first_wave = true;
    loop {
        match worker.step_inline()? {
            ScanWorkerProgress::Compute(_) => unreachable!("inline step"),
            ScanWorkerProgress::Batch(_) => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                let mut prs = Vec::new();
                sched.take_reads(64, &mut prs);
                if first_wave && !prs.is_empty() {
                    assert_eq!(prs.len(), 1);
                    assert_eq!(prs[0].read, ByteRead::range(0, 16 * 1024));
                    first_wave = false;
                }
                for pr in prs {
                    let len = pr.read.len();
                    sched.complete(
                        pr.id,
                        Ok(PhysicalReadResult::new(
                            BufferHandle::new_host(ByteBuffer::zeroed(len)),
                            None,
                        )),
                    );
                }
            }
            ScanWorkerProgress::Done => panic!("expected first batch"),
        }
    }

    // The third chunk must have begun planning by the batch boundary.
    // Complete only dependency jobs. Returning a terminal job in the
    // same turn that publishes a read is fine, executing it is not needed.
    assert!(!first_wave);
    assert!(worker.has_ready_unlock() || sched.has_formable_io());
    let mut staged = Vec::new();
    for _ in 0..8 {
        if sched.take_reads(64, &mut staged) > 0 {
            break;
        }
        let next = worker.step()?;
        if sched.take_reads(64, &mut staged) > 0 {
            scan.cancel();
            drop(next);
            break;
        }
        let ScanWorkerProgress::Compute(work) = next else {
            panic!("lookahead stalled before third filter")
        };
        assert!(work.unlocks_io(), "unrelated decode before filter demand");
        worker.complete(work.execute())?;
    }
    assert!(
        staged.iter().any(|r| matches!(
            r.read,
            ByteRead::Range {
                byte_offset: 16384,
                ..
            }
        )),
        "missing third filter: {staged:?}"
    );
    Ok(())
}

#[test]
fn advisory_dynamic_bailout_periodic_reprobe_and_dyn_gen_recovery() -> VortexResult<()> {
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["dyn_k", "payload"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let build_morsels = |k_per_morsel: &[i64], k_decodes: &Arc<AtomicUsize>| {
        let children: Vec<Arc<Plan>> = k_per_morsel
            .iter()
            .enumerate()
            .map(|(m, &kv)| {
                let k_col = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    arr: PrimitiveArray::from_iter([kv; 4]).into_array(),
                    object: None,
                    byte_len: 0,
                    decodes: Arc::clone(k_decodes),
                })));
                let pay_col = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    arr: PrimitiveArray::from_iter([m as i64; 4]).into_array(),
                    object: None,
                    byte_len: 0,
                    decodes: Arc::new(AtomicUsize::new(0)),
                })));
                Arc::new(Plan::Struct {
                    row_count: 4,
                    fields: Arc::new(VecFieldSource {
                        dtype: st_dt.clone(),
                        cols: vec![k_col, pay_col],
                    }),
                })
            })
            .collect();
        Plan::from_partitions(st_dt.clone(), children)
    };

    // A required dynamic predicate must evaluate all 20 morsels.
    let k_decodes_exact = Arc::new(AtomicUsize::new(0));
    let plan_exact = build_morsels(&[5_i64; 20], &k_decodes_exact);
    let rhs_a: Arc<Mutex<Option<ScalarValue>>> =
        Arc::new(Mutex::new(Scalar::from(1000_i64).into_value()));
    let rhs_a_r = Arc::clone(&rhs_a);
    let pred_a = dynamic(
        CompareOperator::Lt,
        move || rhs_a_r.lock().clone(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("dyn_k"),
    )
    .bind(&st_dt)?;
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let program_exact = Arc::new(ScanProgram::compile(
        &st_dt,
        Some(pred_a.clone()),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?);
    assert!(!program_exact.conjuncts()[0].is_advisory());
    let scan_exact = Scan::open_with_scheduler(
        plan_exact,
        ScanRequest::from_program(program_exact),
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    assert_eq!(drain_scan_i64(&scan_exact, &sched)?.len(), 80);
    assert_eq!(k_decodes_exact.load(Ordering::Relaxed), 20);

    // A static term may be omitted only when a host rechecks it. Make
    // the first omitted morsel fail it, followed by a matching morsel.
    // A pushed limit must never fill up with the failing rows.
    for limited in [false, true] {
        let decodes = Arc::new(AtomicUsize::new(0));
        let plan = build_morsels(&[1, 1, 1, 1, 20, 1], &decodes);
        let request = ScanRequest::new_with_advisory_filter(
            None,
            Some(lt(col("dyn_k"), lit(10_i64)).bind(&st_dt)?),
            Emit::project_columns(
                &st_dt,
                &ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            )?,
            EvidenceEvaluator::default_session(),
        );
        let builder =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
        let scan = if limited {
            builder.with_row_limit(19)
        } else {
            builder
        }
        .start();
        let rows = drain_scan_i64(&scan, &sched)?;
        if limited {
            assert_eq!(rows.len(), 19);
            assert_eq!(&rows[16..], &[5, 5, 5]);
        } else {
            assert_eq!(&rows[16..20], &[4, 4, 4, 4]);
            assert_eq!(decodes.load(Ordering::Relaxed), 5);
        }
    }

    // Case A: Host rechecks the predicate over 20 unselective morsels (`k = 5 < 1000`).
    // Evaluates warmup morsels 0,1,2,3 (4) + periodic re-probes at 5, 8, 13 (3) = 7 decodes (< 20!).
    let k_decodes_a = Arc::new(AtomicUsize::new(0));
    let plan_a = build_morsels(&[5_i64; 20], &k_decodes_a);
    let request_a = ScanRequest::new_with_advisory_filter(
        None,
        Some(pred_a),
        Emit::project_columns(
            &st_dt,
            &ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?,
        EvidenceEvaluator::default_session(),
    );
    let scan_a =
        Scan::open_with_scheduler(plan_a, request_a, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    assert_eq!(drain_scan_i64(&scan_a, &sched)?.len(), 80);
    assert_eq!(
        k_decodes_a.load(Ordering::Relaxed),
        7,
        "4 warmup + 3 exponential periodic re-probes (morsels 5, 8, 13) out of 20 morsels!"
    );

    // Case B: Periodic re-probe recovery when data distribution shifts WITHOUT `dyn_gen` changing!
    // Morsels 0..8 have `k = 5 < 1000` (unselective: evals 0..3, skips 4, evals 5, skips 6..7);
    // Morsels 8..16 have `k = 5000 >= 1000` (0% pass!). Periodic re-probe at Morsel 8 catches 0%
    // pass, resets backoff to 0, and prunes ALL morsels 8..15!
    let mut dist_shift = vec![5_i64; 8];
    dist_shift.extend(vec![5000_i64; 8]);
    let k_decodes_b = Arc::new(AtomicUsize::new(0));
    let plan_b = build_morsels(&dist_shift, &k_decodes_b);
    let pred_b = dynamic(
        CompareOperator::Lt,
        || Scalar::from(1000_i64).into_value(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("dyn_k"),
    )
    .bind(&st_dt)?;
    let request_b = ScanRequest::new_with_advisory_filter(
        None,
        Some(pred_b),
        Emit::project_columns(
            &st_dt,
            &ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?,
        EvidenceEvaluator::default_session(),
    );
    let scan_b =
        Scan::open_with_scheduler(plan_b, request_b, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let rows_b = drain_scan_i64(&scan_b, &sched)?;
    assert_eq!(
        rows_b.len(),
        32,
        "Periodic re-probe at Morsel 8 must reset backoff and prune all shifted morsels 8..15!"
    );
    assert_eq!(k_decodes_b.load(Ordering::Relaxed), 13);

    // Case C: Immediate re-probe on `dyn_gen` bump even while mid-backoff (`remaining_skips > 0`)!
    let k_decodes_c = Arc::new(AtomicUsize::new(0));
    let plan_c = build_morsels(&[50_i64; 12], &k_decodes_c);
    let rhs_c: Arc<Mutex<Option<ScalarValue>>> =
        Arc::new(Mutex::new(Scalar::from(1000_i64).into_value()));
    let rhs_c_r = Arc::clone(&rhs_c);
    let pred_c = dynamic(
        CompareOperator::Lt,
        move || rhs_c_r.lock().clone(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("dyn_k"),
    )
    .bind(&st_dt)?;
    let request_c = ScanRequest::new_with_advisory_filter(
        None,
        Some(pred_c),
        Emit::project_columns(
            &st_dt,
            &ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?,
        EvidenceEvaluator::default_session(),
    );
    let scan_c =
        Scan::open_with_scheduler(plan_c, request_c, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let mut w_c = scan_c.worker();
    let mut batches_before = 0usize;
    // Drain 6 batches: Morsels 0..3 warmup, Morsel 4 skipped, Morsel 5 re-probed -> now `remaining_skips == 2`!
    while batches_before < 6 {
        if let ScanWorkerProgress::Batch(_) = w_c.step_inline()? {
            batches_before += 1;
        }
    }
    assert_eq!(k_decodes_c.load(Ordering::Relaxed), 5);

    // Tighten dynamic bound to `< 10` (`dyn_gen` bumps while `remaining_skips == 2`!):
    // Morsels 6..11 MUST immediately re-probe (0 skipped!) and prune all remaining rows!
    *rhs_c.lock() = Scalar::from(10_i64).into_value();
    loop {
        match w_c.step()? {
            ScanWorkerProgress::Compute(work) => {
                w_c.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => panic!(
                "dyn_gen bump must immediately reset backoff and prune Morsel 6, got {} rows",
                b.len()
            ),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(k_decodes_c.load(Ordering::Relaxed), 11);

    // Case D: Multi-worker lazy spawn AFTER `dyn_gen` tightened MUST share scan-wide `dyn_gen`
    // (never colliding with stale `dyn_gen == 0` in shared `dict_filter_cache`)!
    let dict_st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["shipmode", "payload"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let shared_vals = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: VarBinViewArray::from_iter_str(["RAIL", "AIR"]).into_array(),
        object: None,
        byte_len: 0,
        decodes: Arc::new(AtomicUsize::new(0)),
    })));
    let mut dict_morsels = Vec::with_capacity(4);
    for m in 0..4_i64 {
        let dict_col = Arc::new(Plan::dict(
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([0_u16, 1]).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            }))),
            Arc::clone(&shared_vals),
            ShareId(99),
        ));
        let pay_col = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([m * 10, m * 10 + 1]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        dict_morsels.push(Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: dict_st_dt.clone(),
                cols: vec![dict_col, pay_col],
            }),
        }));
    }
    let dict_concat = Plan::from_partitions(dict_st_dt.clone(), dict_morsels);
    let lazy_rhs: Arc<Mutex<Option<ScalarValue>>> = Arc::new(Mutex::new(None));
    let lazy_rhs_r = Arc::clone(&lazy_rhs);
    let lazy_pred = dynamic(
        CompareOperator::Eq,
        move || lazy_rhs_r.lock().clone(),
        DType::Utf8(Nullability::NonNullable),
        true,
        col("shipmode"),
    )
    .bind(&dict_st_dt)?;
    let lazy_program = Arc::new(ScanProgram::compile(
        &dict_st_dt,
        Some(lazy_pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?);
    let lazy_scan = Scan::open_with_scheduler(
        dict_concat,
        ScanRequest::from_program(lazy_program),
        Arc::clone(&sched),
        ScanOrder::Unordered,
    )?;
    let mut w0 = lazy_scan.worker();
    // w0 evaluates Morsel 0 at dyn_gen == 0 (`None -> AllTrue` cached in `dict_filter_cache` under gen=0):
    loop {
        if let ScanWorkerProgress::Batch(_) = w0.step_inline()? {
            break;
        }
    }
    // Tighten to unmatched `"ZZZZ"`, let w0 observe gen=1 on Morsel 1, THEN lazily spawn w1!
    *lazy_rhs.lock() = Scalar::utf8("ZZZZ", Nullability::NonNullable).into_value();
    let mut w1 = lazy_scan.worker();
    loop {
        match w1.step()? {
            ScanWorkerProgress::Compute(work) => {
                w1.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => panic!(
                "Lazily spawned worker w1 must share scan-wide dyn_gen=1 (not stale gen=0!), got {} rows",
                b.len()
            ),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Phase 2: `Emit::Unnest` Unit Tests
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct TrackingLeaf {
    arr: ArrayRef,
    reads: Arc<AtomicUsize>,
    decodes: Arc<AtomicUsize>,
    rows_decoded: Arc<AtomicUsize>,
}

impl TrackingLeaf {
    fn new(
        arr: ArrayRef,
    ) -> (
        Arc<Plan>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
    ) {
        let reads = Arc::new(AtomicUsize::new(0));
        let decodes = Arc::new(AtomicUsize::new(0));
        let rows_decoded = Arc::new(AtomicUsize::new(0));
        let plan = Arc::new(Plan::Leaf(Arc::new(Self {
            arr,
            reads: Arc::clone(&reads),
            decodes: Arc::clone(&decodes),
            rows_decoded: Arc::clone(&rows_decoded),
        })));
        (plan, reads, decodes, rows_decoded)
    }
}

impl LeafNode for TrackingLeaf {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.arr.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.arr.dtype()
    }

    fn reads(&self, rows: &RowSet, _out: &mut Vec<IoRequest>) {
        if !rows.is_empty() {
            self.reads.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decodes.fetch_add(1, Ordering::Relaxed);
        let idx: Vec<u64> = rows.to_runs_vec().into_iter().flatten().collect();
        self.rows_decoded.fetch_add(idx.len(), Ordering::Relaxed);
        let mut exec_ctx = EvidenceEvaluator::pruning_execution_ctx();
        Ok(self
            .arr
            .take(PrimitiveArray::from_iter(idx).into_array())?
            .execute::<Canonical>(&mut exec_ctx)?
            .into_array())
    }
}

#[derive(Debug)]
struct NullableVecFieldSource {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
    validity: Option<Arc<Plan>>,
}

impl FieldSource for NullableVecFieldSource {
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

    fn validity(&self) -> VortexResult<Option<Arc<Plan>>> {
        Ok(self.validity.clone())
    }
}

#[derive(Debug)]
struct FixedElemZoneSource {
    rows_per_zone: u64,
    total_rows: u64,
    col_dtype: DType,
    zones: Vec<Option<ZoneStats>>,
}

impl ZoneSource for FixedElemZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        ZoneBounds::Fixed {
            rows_per_zone: self.rows_per_zone,
            row_count: self.total_rows,
        }
    }

    fn bind_zone_stat(
        &self,
        _input: &BoundExpression,
        agg: &AggregateFnRef,
        stat_dtype: &DType,
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
        let bounds = self.zone_bounds();
        ready(ZoneStats::bind_stat_array(
            &self.zones,
            &bounds,
            &self.col_dtype,
            agg,
            stat_dtype,
        ))
        .boxed()
    }

    fn eval_aggregate(
        &self,
        req: &AggRequest,
        live_zones: &ZoneSelection,
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
        let bounds = self.zone_bounds();
        let mut out = Vec::with_capacity(live_zones.selected_count());
        for z in live_zones.ordinals() {
            let opt = &self.zones[z];
            let z_rows = bounds
                .zone_row_range(z)
                .map_or(0, |r| r.end.saturating_sub(r.start));
            out.push(req.try_satisfy_from_zone_stats(opt.as_ref(), z_rows, Some(&self.col_dtype)));
        }
        ready(Ok(out)).boxed()
    }
}

fn collect_all_batches(scan: &Scan) -> VortexResult<(Vec<ArrayRef>, super::WorkerStats)> {
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => batches.push(arr),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
            ScanWorkerProgress::Done => break,
        }
    }
    Ok((batches, worker.stats()))
}

#[test]
fn unnest_plan_list_prunes_element_zones_late_materializes_subfields_and_emits_run_end_parents()
-> VortexResult<()> {
    let elem_struct_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["l_discount", "l_extendedprice", "l_unused"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let list_dt = DType::List(Arc::new(elem_struct_dt.clone()), Nullability::NonNullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["o_orderkey", "o_custkey", "lineitem_data"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let (o_orderkey, ok_reads, ok_decodes, ok_rows) =
        TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 200, 300, 400]).into_array());
    let (o_custkey, ck_reads, ck_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array());

    // 8 elements across 4 zones (`rows_per_zone = 2`), 2 elements per parent order (`[0, 2, 4, 6, 8]`):
    // - Zone 0 (`[0..2)`): `[1, 2]` -> max 2 < 5 (pruned!)
    // - Zone 1 (`[2..4)`): `[4, 6]` -> overlaps `>= 5` (row 2 fails, row 3 passes!)
    // - Zone 2 (`[4..6)`): `[7, 8]` -> overlaps `>= 5` (rows 4 and 5 pass!)
    // - Zone 3 (`[6..8)`): `[0, 1]` -> max 1 < 5 (pruned!)
    let (disc_leaf, _, disc_decodes, disc_rows) =
        TrackingLeaf::new(PrimitiveArray::from_iter([1_i32, 2, 4, 6, 7, 8, 0, 1]).into_array());
    let zones = vec![
        Some(ZoneStats {
            min: Some(Scalar::from(1_i32)),
            max: Some(Scalar::from(2_i32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(4_i32)),
            max: Some(Scalar::from(6_i32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(7_i32)),
            max: Some(Scalar::from(8_i32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(0_i32)),
            max: Some(Scalar::from(1_i32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
    ];
    let disc_zoned = Arc::new(Plan::zoned(
        disc_leaf,
        Arc::new(FixedElemZoneSource {
            rows_per_zone: 2,
            total_rows: 8,
            col_dtype: DType::Primitive(PType::I32, Nullability::NonNullable),
            zones,
        }),
    ));
    let (price_leaf, _, price_decodes, price_rows) = TrackingLeaf::new(
        PrimitiveArray::from_iter([10_i64, 20, 25, 30, 40, 50, 60, 70]).into_array(),
    );
    let (unused_leaf, unused_reads, unused_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([9_i64; 8]).into_array());

    let elem_plan = Arc::new(Plan::Struct {
        row_count: 8,
        fields: Arc::new(VecFieldSource {
            dtype: elem_struct_dt.clone(),
            cols: vec![disc_zoned, price_leaf, unused_leaf],
        }),
    });
    let (offsets_plan, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 4, 6, 8]).into_array());
    let list_plan = Arc::new(Plan::List {
        row_count: 4,
        dtype: list_dt,
        mapping: ListMapping::Offsets(offsets_plan),
        elements: elem_plan,
        validity: None,
    });
    let root_plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![o_orderkey, o_custkey, list_plan],
        }),
    });

    let elem_filter = gt_eq(col("l_discount"), lit(5_i32)).bind(&elem_struct_dt)?;
    let list_path = FieldPath::from_name("lineitem_data");
    let vrow_dt = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::Drop)?;
    let proj = pack(
        [
            ("o_orderkey", col("o_orderkey")),
            ("disc", get_item("l_discount", col("lineitem_data"))),
            ("price", get_item("l_extendedprice", col("lineitem_data"))),
        ],
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    let spec = UnnestSpec::new(list_path, proj).with_element_filter(elem_filter);
    let request = ScanRequest::new(None, Emit::unnest(spec));

    let scan = Scan::open(root_plan, request, ScanOrder::RowOrdered)?;
    let (batches, stats) = collect_all_batches(&scan)?;

    // 1. Dead element zones 0 and 3 pruned before element data I/O.
    assert_eq!(stats.static_zones_pruned, 2);
    // 2. Unused parent & element subfields have ZERO reads and ZERO decodes.
    assert_eq!(ck_reads.load(Ordering::Relaxed), 0);
    assert_eq!(ck_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(unused_reads.load(Ordering::Relaxed), 0);
    assert_eq!(unused_decodes.load(Ordering::Relaxed), 0);
    // 3. `l_discount` decoded ONCE over the 4 unpruned rows `[2..6)` (reused in projection!).
    assert_eq!(disc_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(disc_rows.load(Ordering::Relaxed), 4);
    // 4. `l_extendedprice` late-materialized ONLY for the 3 surviving element rows `[3, 4, 5]`.
    assert_eq!(price_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(price_rows.load(Ordering::Relaxed), 3);
    // 5. `o_orderkey` decoded ONLY for the 2 surviving parent orders `[1, 2]`.
    assert_eq!(ok_reads.load(Ordering::Relaxed), 1);
    assert_eq!(ok_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(ok_rows.load(Ordering::Relaxed), 2);

    assert_eq!(batches.len(), 1);
    let st = batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .expect("StructArray batch");
    let ok_col = st.unmasked_field(0);
    assert!(
        ok_col.is::<RunEnd>(),
        "expected parent column to stay RunEndArray, got {}",
        ok_col.encoding_id()
    );
    let re = ok_col.as_::<RunEnd>();
    assert_eq!(re.values().len(), 2);
    assert_eq!(re.len(), 3);

    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let ok_vals = ok_col.clone().execute::<PrimitiveArray>(&mut ctx)?;
    let disc_vals = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    let price_vals = st
        .unmasked_field(2)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(ok_vals.as_slice::<i64>(), &[200, 300, 300]);
    assert_eq!(disc_vals.as_slice::<i32>(), &[6, 7, 8]);
    assert_eq!(price_vals.as_slice::<i64>(), &[30, 40, 50]);
    Ok(())
}

#[test]
fn unnest_null_handling_modes_with_nonnullable_struct_subfields() -> VortexResult<()> {
    // Element Struct has NonNullable subfields `a: i32` and `b: i64`.
    let elem_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::Nullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["id", "items"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let build_plan = || -> (Arc<Plan>, Arc<AtomicUsize>) {
        let (id_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array());
        let (a_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([1_i32, 2, 3]).into_array());
        let (b_col, _, b_decodes, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 200, 300]).into_array());
        let elem_plan = Arc::new(Plan::Struct {
            row_count: 3,
            fields: Arc::new(VecFieldSource {
                dtype: elem_dt.clone(),
                cols: vec![a_col, b_col],
            }),
        });
        // Row 0: `[0..2)`, Row 1: `[]` (`[2..2)`, valid), Row 2: `NULL` (`[2..2)`, invalid), Row 3: `[2..3)`
        let (offsets_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 2, 2, 3]).into_array());
        let (val_col, _, _, _) =
            TrackingLeaf::new(BoolArray::from_iter([true, true, false, true]).into_array());
        let list_plan = Arc::new(Plan::List {
            row_count: 4,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(offsets_col),
            elements: elem_plan,
            validity: Some(val_col),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![id_col, list_plan],
            }),
        });
        (root_plan, b_decodes)
    };

    let run_mode = |mode: UnnestNullHandling,
                    elem_filter: Option<BoundExpression>|
     -> VortexResult<(Vec<(i64, Option<i32>, Option<i64>)>, usize)> {
        let (plan, b_decodes) = build_plan();
        let list_path = FieldPath::from_name("items");
        let vrow_dt = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, mode)?;
        let proj = pack(
            [
                ("id", col("id")),
                ("a", get_item("a", col("items"))),
                ("b", get_item("b", col("items"))),
            ],
            Nullability::NonNullable,
        )
        .bind(&vrow_dt)?;
        let mut spec = UnnestSpec::new(list_path, proj).with_null_handling(mode);
        if let Some(ef) = elem_filter {
            spec = spec.with_element_filter(ef);
        }
        let request = ScanRequest::new(None, Emit::unnest(spec));
        let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
        let (batches, _) = collect_all_batches(&scan)?;
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut rows = Vec::new();
        for batch in batches {
            let st = batch.execute::<StructArray>(&mut ctx)?;
            let id_col = st.unmasked_field(0).clone();
            let a_col = st.unmasked_field(1).clone();
            let b_col = st.unmasked_field(2).clone();
            for r in 0..st.len() {
                let id_v = id_col
                    .execute_scalar(r, &mut ctx)?
                    .as_primitive()
                    .typed_value::<i64>()
                    .unwrap();
                let a_v = a_col
                    .execute_scalar(r, &mut ctx)?
                    .as_primitive()
                    .typed_value::<i32>();
                let b_v = b_col
                    .execute_scalar(r, &mut ctx)?
                    .as_primitive()
                    .typed_value::<i64>();
                rows.push((id_v, a_v, b_v));
            }
        }
        Ok((rows, b_decodes.load(Ordering::Relaxed)))
    };

    // 1. `Drop`: drops both valid `[]` (id=20) and `NULL` (id=30).
    let (drop_rows, _) = run_mode(UnnestNullHandling::Drop, None)?;
    assert_eq!(
        drop_rows,
        vec![
            (10, Some(1), Some(100)),
            (10, Some(2), Some(200)),
            (40, Some(3), Some(300)),
        ]
    );

    // 2. `PreserveNulls` (SQL `LEFT JOIN UNNEST` / DuckDB): drops valid `[]` (id=20), preserves `NULL` (id=30)!
    let (pres_null_rows, _) = run_mode(UnnestNullHandling::PreserveNulls, None)?;
    assert_eq!(
        pres_null_rows,
        vec![
            (10, Some(1), Some(100)),
            (10, Some(2), Some(200)),
            (30, None, None),
            (40, Some(3), Some(300)),
        ]
    );

    // 3. `PreserveNullsAndEmpty` (DataFusion `preserve_nulls = true`): preserves BOTH `[]` and `NULL`!
    let (pres_all_rows, _) = run_mode(UnnestNullHandling::PreserveNullsAndEmpty, None)?;
    assert_eq!(
        pres_all_rows,
        vec![
            (10, Some(1), Some(100)),
            (10, Some(2), Some(200)),
            (20, None, None),
            (30, None, None),
            (40, Some(3), Some(300)),
        ]
    );

    // 4a. `PreserveNulls` + null-rejecting `element_filter` (`a > 99`):
    // `a > 99` evaluates to `NULL -> false` on synthesized `NULL` rows, so ALL rows (including
    // parent 30's `NULL` list) are rejected with 0 decodes on `b`!
    let ef_reject = gt(col("a"), lit(99_i32)).bind(&elem_dt)?;
    let (filtered_pres_null, b_decodes) =
        run_mode(UnnestNullHandling::PreserveNulls, Some(ef_reject))?;
    assert_eq!(b_decodes, 0, "0 surviving elements means 0 decodes on b!");
    assert!(filtered_pres_null.is_empty());

    // 4b. `PreserveNulls` + null-accepting `element_filter` (`a IS NULL`):
    // Real elements `[1, 2, 3]` are non-null (rejected), empty `[]` parent 20 is dropped by
    // `PreserveNulls`, and `NULL` parent 30's synthesized `NULL` row satisfies `a IS NULL`!
    let ef_accept_null = is_null(col("a")).bind(&elem_dt.as_nullable())?;
    let (filtered_is_null, b_decodes_null) =
        run_mode(UnnestNullHandling::PreserveNulls, Some(ef_accept_null))?;
    assert_eq!(b_decodes_null, 0);
    assert_eq!(filtered_is_null, vec![(30, None, None)]);
    Ok(())
}

#[test]
fn unnest_zero_column_count_star_reads_only_offsets_and_validity() -> VortexResult<()> {
    let elem_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::Nullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["parent_x", "vals"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let (px_col, px_reads, px_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 2, 3, 4]).into_array());
    let (elem_col, elem_reads, elem_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20, 30]).into_array());
    let (offsets_col, off_reads, off_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 2, 2, 3]).into_array());
    let (val_col, val_reads, val_decodes, _) =
        TrackingLeaf::new(BoolArray::from_iter([true, true, false, true]).into_array());

    let list_plan = Arc::new(Plan::List {
        row_count: 4,
        dtype: list_dt,
        mapping: ListMapping::Offsets(offsets_col),
        elements: elem_col,
        validity: Some(val_col),
    });
    let root_plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![px_col, list_plan],
        }),
    });

    let list_path = FieldPath::from_name("vals");
    let vrow_dt =
        UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::PreserveNulls)?;
    let empty_proj = pack(
        Vec::<(&str, crate::plan::Expression)>::new(),
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    let spec = UnnestSpec::new(list_path, empty_proj)
        .with_null_handling(UnnestNullHandling::PreserveNulls);
    let request = ScanRequest::new(None, Emit::unnest(spec));

    let scan = Scan::open(root_plan, request, ScanOrder::Unordered)?;
    let (batches, _) = collect_all_batches(&scan)?;
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, 4);
    assert_eq!(off_reads.load(Ordering::Relaxed), 1);
    assert_eq!(off_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(val_reads.load(Ordering::Relaxed), 1);
    assert!(val_decodes.load(Ordering::Relaxed) >= 1);
    assert_eq!(px_reads.load(Ordering::Relaxed), 0);
    assert_eq!(px_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(elem_reads.load(Ordering::Relaxed), 0);
    assert_eq!(elem_decodes.load(Ordering::Relaxed), 0);
    Ok(())
}

#[test]
fn unnest_nested_list_path_and_nullable_ancestor_struct() -> VortexResult<()> {
    let list_dt = DType::List(
        Arc::new(DType::Primitive(PType::I32, Nullability::NonNullable)),
        Nullability::NonNullable,
    );
    let outer_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["meta", "items"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::Nullable,
    );
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k", "outer"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                outer_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let make_plan = || {
        let (k_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_i64, 1, 2]).into_array());
        let (meta_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([11_i32, 22, 33]).into_array());
        let (elems, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([100_i32, 200, 300, 400]).into_array());
        // Underlying offsets has `[300]` at row 1, BUT `outer` struct validity is `false` at row 1!
        let (offsets, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 3, 4]).into_array());
        let list_plan = Arc::new(Plan::List {
            row_count: 3,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(offsets),
            elements: elems,
            validity: None,
        });
        let (outer_val, _, _, _) =
            TrackingLeaf::new(BoolArray::from_iter([true, false, true]).into_array());
        let outer_plan = Arc::new(Plan::Struct {
            row_count: 3,
            fields: Arc::new(NullableVecFieldSource {
                dtype: outer_dt.clone(),
                cols: vec![meta_col, list_plan],
                validity: Some(outer_val),
            }),
        });
        Arc::new(Plan::Struct {
            row_count: 3,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![k_col, outer_plan],
            }),
        })
    };

    let list_path = FieldPath::from(vec![
        Field::Name("outer".into()),
        Field::Name("items".into()),
    ]);
    assert!(UnnestSpec::path_is_nullable(&root_dt, &list_path)?);

    // 1. `Drop`: row 1 (`outer == NULL`) is dropped despite underlying `[300]` slice!
    let vrow_drop = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::Drop)?;
    let proj_drop = pack(
        [
            ("k", col("k")),
            ("meta", get_item("meta", col("outer"))),
            ("item", get_item("items", col("outer"))),
        ],
        Nullability::NonNullable,
    )
    .bind(&vrow_drop)?;
    let program_drop = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::unnest(UnnestSpec::new(list_path.clone(), proj_drop)),
    ));
    let (drop_batches, _) = collect_all_batches(&Scan::open(
        make_plan(),
        ScanRequest::from_program(program_drop),
        ScanOrder::RowOrdered,
    )?)?;
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let drop_st = drop_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        drop_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[0, 0, 2]
    );
    assert_eq!(
        drop_st
            .unmasked_field(2)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[100, 200, 400]
    );

    // 2. `PreserveNulls`: row 1 emits `(k=1, meta=NULL, item=NULL)`!
    let vrow_pres =
        UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::PreserveNulls)?;
    let proj_pres = pack(
        [
            ("k", col("k")),
            ("meta", get_item("meta", col("outer"))),
            ("item", get_item("items", col("outer"))),
        ],
        Nullability::NonNullable,
    )
    .bind(&vrow_pres)?;
    let program_pres = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::unnest(
            UnnestSpec::new(list_path, proj_pres)
                .with_null_handling(UnnestNullHandling::PreserveNulls),
        ),
    ));
    let (pres_batches, _) = collect_all_batches(&Scan::open(
        make_plan(),
        ScanRequest::from_program(program_pres),
        ScanOrder::RowOrdered,
    )?)?;
    let pres_st = pres_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(pres_st.len(), 4);
    let mut rows = Vec::new();
    for r in 0..4 {
        let kv = pres_st
            .unmasked_field(0)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i64>()
            .unwrap();
        let mv = pres_st
            .unmasked_field(1)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i32>();
        let iv = pres_st
            .unmasked_field(2)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i32>();
        rows.push((kv, mv, iv));
    }
    assert_eq!(
        rows,
        vec![
            (0, Some(11), Some(100)),
            (0, Some(11), Some(200)),
            (1, None, None),
            (2, Some(33), Some(400)),
        ]
    );
    Ok(())
}

#[test]
fn unnest_leaf_fallback_supports_overlapping_out_of_order_listview_and_fixed_size_list()
-> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();

    // Case A: `ListViewArray` with out-of-order + overlapping `(offset, size)` slices & `NULL` parent:
    // elements = `[10, 20, 30, 40]`
    // row 0 (id=100): `(offset=2, size=2)` -> `[30, 40]`
    // row 1 (id=200): `NULL`
    // row 2 (id=300): `(offset=0, size=3)` -> `[10, 20, 30]` (overlaps index 2 and precedes row 0!)
    let lv = ListViewArray::try_new(
        PrimitiveArray::from_iter([10_i32, 20, 30, 40]).into_array(),
        PrimitiveArray::from_iter([2_u32, 0, 0]).into_array(),
        PrimitiveArray::from_iter([2_u32, 0, 3]).into_array(),
        Validity::from_iter([true, false, true]),
        &mut ctx,
    )?
    .into_array();
    let lv_batch = StructArray::try_new(
        FieldNames::from(["id", "lv"]),
        vec![
            PrimitiveArray::from_iter([100_i64, 200, 300]).into_array(),
            lv,
        ],
        3,
        Validity::NonNullable,
    )?
    .into_array();
    let lv_dt = lv_batch.dtype().clone();
    let (lv_plan, _, _, _) = TrackingLeaf::new(lv_batch);

    let elem_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let elem_filter =
        or(is_null(root()), gt_eq(root(), lit(20_i32))).bind(&elem_dt.as_nullable())?;
    let lv_path = FieldPath::from_name("lv");
    let vrow_dt =
        UnnestSpec::virtual_row_dtype(&lv_dt, &lv_path, UnnestNullHandling::PreserveNulls)?;
    let proj = pack(
        [("id", col("id")), ("v", col("lv"))],
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    // Projecting only row IDs must retain physical parent coordinates after
    // filtering out the middle list and expanding a repeated view.
    let by_id = UnnestSpec::new(lv_path.clone(), test_row_idx_expr().bind(&vrow_dt)?);
    let query = ScanRequest::new(
        Some(not_eq(col("id"), lit(200_i64)).bind(&lv_dt)?),
        Emit::unnest(by_id),
    );
    let scan = Scan::builder(lv_plan.clone(), query, ScanOrder::RowOrdered)?
        .with_row_idx_offset(100)
        .start();
    let (ids, _) = collect_all_batches(&scan)?;
    assert_eq!(
        ids[0]
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u64>(),
        &[100, 100, 102, 102, 102]
    );

    let spec = UnnestSpec::new(lv_path, proj)
        .with_null_handling(UnnestNullHandling::PreserveNulls)
        .with_element_filter(elem_filter);
    let request = ScanRequest::new(None, Emit::unnest(spec));

    let (batches, _) = collect_all_batches(&Scan::open(lv_plan, request, ScanOrder::RowOrdered)?)?;
    assert_eq!(batches.len(), 1);
    let out_st = batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .expect("StructArray");
    assert!(out_st.unmasked_field(0).is::<RunEnd>());
    let exec_st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    let mut got = Vec::new();
    for r in 0..exec_st.len() {
        let id_v = exec_st
            .unmasked_field(0)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i64>()
            .unwrap();
        let v = exec_st
            .unmasked_field(1)
            .execute_scalar(r, &mut ctx)?
            .as_primitive()
            .typed_value::<i32>();
        got.push((id_v, v));
    }
    assert_eq!(
        got,
        vec![
            (100, Some(30)),
            (100, Some(40)),
            (200, None),
            (300, Some(20)),
            (300, Some(30)),
        ]
    );

    // Case B: `FixedSizeListArray` (`list_size = 2`).
    let fsl = FixedSizeListArray::try_new(
        PrimitiveArray::from_iter([5_i32, 15, 25, 35]).into_array(),
        2,
        Validity::NonNullable,
        2,
    )?
    .into_array();
    let fsl_batch = StructArray::try_new(
        FieldNames::from(["id", "fsl"]),
        vec![PrimitiveArray::from_iter([1_i64, 2]).into_array(), fsl],
        2,
        Validity::NonNullable,
    )?
    .into_array();
    let fsl_dt = fsl_batch.dtype().clone();
    let (fsl_plan, _, _, _) = TrackingLeaf::new(fsl_batch);
    let fsl_path = FieldPath::from_name("fsl");
    let fsl_vrow = UnnestSpec::virtual_row_dtype(&fsl_dt, &fsl_path, UnnestNullHandling::Drop)?;
    let fsl_proj = pack(
        [("id", col("id")), ("v", col("fsl"))],
        Nullability::NonNullable,
    )
    .bind(&fsl_vrow)?;
    let fsl_spec = UnnestSpec::new(fsl_path, fsl_proj)
        .with_element_filter(gt_eq(root(), lit(15_i32)).bind(&elem_dt)?);
    let fsl_program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(fsl_spec)));
    let (fsl_batches, _) = collect_all_batches(&Scan::open(
        fsl_plan,
        ScanRequest::from_program(fsl_program),
        ScanOrder::RowOrdered,
    )?)?;
    let fsl_st = fsl_batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .unwrap();
    assert!(fsl_st.unmasked_field(0).is::<RunEnd>());
    let fsl_exec = fsl_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        fsl_exec
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[1, 2, 2]
    );
    assert_eq!(
        fsl_exec
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[15, 25, 35]
    );
    Ok(())
}

#[test]
fn unnest_post_filter_preserves_run_end_and_respects_row_limit_and_chunking() -> VortexResult<()> {
    let list_dt = DType::List(
        Arc::new(DType::Primitive(PType::I64, Nullability::NonNullable)),
        Nullability::NonNullable,
    );
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["threshold", "vals"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    // 6 parent rows across 3 morsels of 2 rows each:
    // Morsel 0 (rows 0..2): `[]`, `[]` (empty!)
    // Morsel 1 (rows 2..4): `[]`, `[]` (empty!)
    // Morsel 2 (rows 4..6): threshold=15 `vals=[10, 20, 30, 40, 50]`, threshold=5 `vals=[1, 6, 7, 8, 9, 10]`
    let make_morsel = |thresholds: &[i64], offsets: &[u32], elems: &[i64]| {
        let (t_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter(thresholds.iter().copied()).into_array());
        let (o_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter(offsets.iter().copied()).into_array());
        let (e_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter(elems.iter().copied()).into_array());
        let lp = Arc::new(Plan::List {
            row_count: thresholds.len() as u64,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(o_col),
            elements: e_col,
            validity: None,
        });
        Arc::new(Plan::Struct {
            row_count: thresholds.len() as u64,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![t_col, lp],
            }),
        })
    };

    let build_concat = || {
        Plan::from_partitions(
            root_dt.clone(),
            vec![
                make_morsel(&[100, 100], &[0, 0, 0], &[]),
                make_morsel(&[100, 100], &[0, 0, 0], &[]),
                make_morsel(
                    &[15, 5],
                    &[0, 5, 11],
                    &[10, 20, 30, 40, 50, 1, 6, 7, 8, 9, 10],
                ),
            ],
        )
    };

    let list_path = FieldPath::from_name("vals");
    let vrow_dt = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::Drop)?;
    // Mixed parent + element `post_filter`: `threshold < vals`
    // Row 4 (threshold=15): keeps `[20, 30, 40, 50]` (4 rows)
    // Row 5 (threshold=5): keeps `[6, 7, 8, 9, 10]` (5 rows) -> total 9 rows!
    let post_filter = lt(col("threshold"), col("vals")).bind(&vrow_dt)?;
    let proj = pack(
        [("threshold", col("threshold")), ("v", col("vals"))],
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    let spec = UnnestSpec::new(list_path, proj).with_post_filter(post_filter);
    let program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(spec)));

    // 1. Full scan: `post_filter` preserves `RunEndArray` on parent column `threshold`!
    let (full_batches, _) = collect_all_batches(&Scan::open(
        build_concat(),
        ScanRequest::from_program(Arc::clone(&program)),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(full_batches.len(), 1);
    let st = full_batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .unwrap();
    assert!(
        st.unmasked_field(0).is::<RunEnd>(),
        "parent column must remain RunEndArray after post_filter, got {}",
        st.unmasked_field(0).encoding_id()
    );

    // 2. `with_row_limit(3)`: early parent rows `0..4` have empty lists (`0` output rows), so
    //    parent-row speculative cutoff MUST NOT prune Morsel 2 (`delivery_row_start == 4 >= 3`)!
    for mode in [ScanOrder::RowOrdered, ScanOrder::Unordered] {
        let limited_scan = Scan::builder(
            build_concat(),
            ScanRequest::from_program(Arc::clone(&program)),
            mode,
        )?
        .with_row_limit(3)
        .start();
        let (lim_batches, _) = collect_all_batches(&limited_scan)?;
        assert_eq!(lim_batches.len(), 1);
        assert!(lim_batches[0].is::<Slice>());
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut lim_vals = Vec::new();
        for b in lim_batches {
            let bst = b.execute::<StructArray>(&mut ctx)?;
            lim_vals.extend_from_slice(
                bst.unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?
                    .as_slice::<i64>(),
            );
        }
        assert_eq!(lim_vals, vec![20, 30, 40]);
    }

    // 3. `with_unnest_max_rows(4)`: splits 9-row fan-out morsel into `[4, 4, 1]`
    //    sharing the same encoded page across all three views.
    let chunked_scan = Scan::builder(
        build_concat(),
        ScanRequest::from_program(Arc::clone(&program)),
        ScanOrder::RowOrdered,
    )?
    .with_unnest_max_rows(4)
    .start();
    let (chunked_batches, _) = collect_all_batches(&chunked_scan)?;
    let lens: Vec<usize> = chunked_batches.iter().map(ArrayRef::len).collect();
    assert_eq!(lens, vec![4, 4, 1]);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut all_v = Vec::new();
    let page = chunked_batches[0].as_::<Slice>().child().clone();
    let bst = page.as_::<vortex_array::arrays::Struct>();
    assert!(bst.unmasked_field(0).is::<RunEnd>());
    for b in chunked_batches {
        assert!(ArrayRef::ptr_eq(b.as_::<Slice>().child(), &page));
        let exec_b = b.execute::<StructArray>(&mut ctx)?;
        all_v.extend_from_slice(
            exec_b
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
        );
    }
    assert_eq!(all_v, vec![20, 30, 40, 50, 6, 7, 8, 9, 10]);

    // A retiring worker leaves the rest of the prepared page for its
    // successor. Even after input closure the final LIMIT view needs no
    // new compute turn, just as for an ordinary projection.
    for mode in [
        ScanOrder::RowOrdered,
        ScanOrder::ReverseRowOrdered,
        ScanOrder::Unordered,
    ] {
        let scan = Scan::builder(
            build_concat(),
            ScanRequest::from_program(Arc::clone(&program)),
            mode,
        )?
        .with_row_limit(6)
        .with_unnest_max_rows(4)
        .start();
        let mut first_worker = scan.worker();
        let first = loop {
            match first_worker.step()? {
                ScanWorkerProgress::Compute(work) => first_worker.complete(work.execute())?,
                ScanWorkerProgress::Batch(batch) => break batch,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
                ScanWorkerProgress::Done => panic!("missing first chunk"),
            }
        };
        assert_eq!(first.len(), 4);
        assert!(first.is::<Slice>());
        drop(first_worker);
        let mut successor = scan.worker();
        let ScanWorkerProgress::Batch(last) = successor.step_inline()? else {
            panic!("missing prepared LIMIT chunk for {mode:?}");
        };
        assert_eq!(last.len(), 2);
        assert!(ArrayRef::ptr_eq(
            first.as_::<Slice>().child(),
            last.as_::<Slice>().child(),
        ));
        assert!(matches!(successor.step()?, ScanWorkerProgress::Done));
        assert_eq!(scan.resource_snapshot().buffered_output_bytes, 0);
        let mut values = Vec::new();
        for batch in [first, last] {
            let fields = batch.execute::<StructArray>(&mut ctx)?;
            values.extend_from_slice(
                fields
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?
                    .as_slice::<i64>(),
            );
        }
        if mode == ScanOrder::ReverseRowOrdered {
            assert_eq!(values, [10, 9, 8, 7, 6, 50]);
        } else {
            assert_eq!(values, [20, 30, 40, 50, 6, 7]);
        }
    }
    Ok(())
}

#[derive(Debug)]
struct RawArrayLeaf {
    arr: ArrayRef,
}

impl LeafNode for RawArrayLeaf {
    fn has_fixed_inputs(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.arr.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.arr.dtype()
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        if rows.len() == self.arr.len() as u64 {
            return Ok(self.arr.clone());
        }
        let idx: Vec<u64> = rows.to_runs_vec().into_iter().flatten().collect();
        self.arr.take(PrimitiveArray::from_iter(idx).into_array())
    }
}

#[derive(Debug)]
struct StaticDeleteSource(RowSet);

impl DeleteSource for StaticDeleteSource {
    fn preloaded(&self) -> crate::PreloadedDeletes<'_> {
        crate::PreloadedDeletes::Excluded(&self.0)
    }

    fn fetch_deleted(
        &self,
        _surviving: &RowSet,
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<RowSet>> {
        ready(Ok(self.0.clone())).boxed()
    }
}

#[test]
fn unnest_regression_tests_for_nested_merge_run_end_elements_and_deleted_wrappers()
-> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();

    // 1. Recursive `merge_elem_structs`: `elem` has `nested: Struct { x: i32, y: i64 }` + `z: i64`.
    //    `element_filter` reads `nested.x >= 20` (`cached` decodes ONLY `nested.x`), while
    //    `projection` reads BOTH `nested.x` AND `nested.y` (`rem` decodes ONLY `nested.y`)!
    let nested_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "y"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let elem_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["nested", "z"]),
            vec![
                nested_dt.clone(),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["pid", "items"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let (pid_col, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 2]).into_array());
    let (x_col, _, x_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i32, 20, 30]).into_array());
    let (y_col, _, y_decodes, y_rows) =
        TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 200, 300]).into_array());
    let (z_col, z_reads, z_decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([9_i64, 9, 9]).into_array());

    let nested_plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(VecFieldSource {
            dtype: nested_dt,
            cols: vec![x_col, y_col],
        }),
    });
    let elem_plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(VecFieldSource {
            dtype: elem_dt.clone(),
            cols: vec![nested_plan, z_col],
        }),
    });
    let (off_col, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 3]).into_array());
    let list_plan = Arc::new(Plan::List {
        row_count: 2,
        dtype: list_dt.clone(),
        mapping: ListMapping::Offsets(off_col),
        elements: elem_plan,
        validity: None,
    });
    let root_plan = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![pid_col, Arc::clone(&list_plan)],
        }),
    });

    // Also verify `try_resolve_unnest_list_target` refuses to strip an inner `Plan::Deleted`!
    let inner_deleted_list = Arc::new(Plan::Deleted {
        data: list_plan,
        deletes: Arc::new(StaticDeleteSource(RowSet::from_range(0..1))),
    });
    let root_with_inner_del = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: root_dt.clone(),
            cols: vec![
                TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 2]).into_array()).0,
                inner_deleted_list,
            ],
        }),
    });
    assert!(
        crate::scan::unnest::try_resolve_unnest_list_target(
            &root_with_inner_del,
            &FieldPath::from_name("items")
        )?
        .is_none(),
        "inner Plan::Deleted must not be stripped by peel_wrappers!"
    );

    let list_path = FieldPath::from_name("items");
    let elem_filter = gt_eq(get_item("x", col("nested")), lit(20_i32)).bind(&elem_dt)?;
    let vrow_dt = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::Drop)?;
    let proj = pack(
        [
            ("pid", col("pid")),
            ("x", get_item("x", get_item("nested", col("items")))),
            ("y", get_item("y", get_item("nested", col("items")))),
        ],
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    let request = ScanRequest::new(
        None,
        Emit::unnest(UnnestSpec::new(list_path, proj).with_element_filter(elem_filter)),
    );
    let (batches, _) =
        collect_all_batches(&Scan::open(root_plan, request, ScanOrder::RowOrdered)?)?;
    assert_eq!(x_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(y_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(y_rows.load(Ordering::Relaxed), 2);
    assert_eq!(z_reads.load(Ordering::Relaxed), 0);
    assert_eq!(z_decodes.load(Ordering::Relaxed), 0);
    let out_st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        out_st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[20, 30]
    );
    assert_eq!(
        out_st
            .unmasked_field(2)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[200, 300]
    );

    // 2. `RunEnd`-encoded ELEMENT column whose run count (`2`) equals `surviving_parents` (`2`)
    //    with DIFFERENT run boundaries (`elem ends = [3, 4], values = [100, 200]` vs parent
    //    `ends = [2, 4], values = [10, 20]`) under `post_filter`:
    let elem_re = RunEnd::try_new(
        PrimitiveArray::from_iter([3_u32, 4]).into_array(),
        PrimitiveArray::from_iter([100_i64, 200]).into_array(),
        &mut ctx,
    )?
    .into_array();
    let re_elem_plan = Arc::new(Plan::Leaf(Arc::new(RawArrayLeaf { arr: elem_re })));
    let re_list_dt = DType::List(
        Arc::new(DType::Primitive(PType::I64, Nullability::NonNullable)),
        Nullability::NonNullable,
    );
    let re_root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["p", "vals"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                re_list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );
    let re_list_plan = Arc::new(Plan::List {
        row_count: 2,
        dtype: re_list_dt,
        mapping: ListMapping::Offsets(
            TrackingLeaf::new(PrimitiveArray::from_iter([0_u32, 2, 4]).into_array()).0,
        ),
        elements: re_elem_plan,
        validity: None,
    });
    let re_root_plan = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: re_root_dt.clone(),
            cols: vec![
                TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20]).into_array()).0,
                re_list_plan,
            ],
        }),
    });
    // Unnested before `post_filter`:
    // row 0: `(p=10, vals=100)`
    // row 1: `(p=10, vals=100)`
    // row 2: `(p=20, vals=100)`  <-- `vals` is STILL `100` (from elem run `[0..3)`), NOT `200`!
    // row 3: `(p=20, vals=200)`
    // `post_filter`: `p == 20` keeps rows 2 & 3 -> `[(20, 100), (20, 200)]`!
    let re_path = FieldPath::from_name("vals");
    let re_vrow = UnnestSpec::virtual_row_dtype(&re_root_dt, &re_path, UnnestNullHandling::Drop)?;
    let re_post = eq(col("p"), lit(20_i64)).bind(&re_vrow)?;
    let re_proj = pack(
        [("p", col("p")), ("v", col("vals"))],
        Nullability::NonNullable,
    )
    .bind(&re_vrow)?;
    let re_program = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::unnest(UnnestSpec::new(re_path, re_proj).with_post_filter(re_post)),
    ));
    let (re_batches, _) = collect_all_batches(&Scan::open(
        re_root_plan,
        ScanRequest::from_program(re_program),
        ScanOrder::RowOrdered,
    )?)?;
    let re_raw_st = re_batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .unwrap();
    assert!(re_raw_st.unmasked_field(0).is::<RunEnd>());
    let re_out_st = re_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        re_out_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[20, 20]
    );
    assert_eq!(
        re_out_st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[100, 200]
    );
    Ok(())
}

// ---------------------------------------------------------------------------
// Phase 3: Uniform `FieldPath` Generalization & Nullable Ancestor Soundness
// ---------------------------------------------------------------------------

#[test]
fn nested_struct_dict_filter_and_negative_cost_projection_pushdown_with_nullable_ancestors()
-> VortexResult<()> {
    let session = vortex_session::VortexSession::empty()
        .with::<vortex_array::dtype::session::DTypeSession>()
        .with::<vortex_array::session::ArraySession>()
        .with::<vortex_array::optimizer::kernels::KernelSession>()
        .with::<vortex_array::scalar_fn::session::ScalarFnSession>()
        .with::<vortex_array::aggregate_fn::session::AggregateFnSession>()
        .with::<vortex_array::memory::MemorySession>()
        .with::<vortex_expr::stats::StatsSession>();
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    EvidenceEvaluator::register_rules(&session);

    let byte_len_calls = Arc::new(AtomicUsize::new(0));
    session.kernels().register_execute_parent_kernel(
        ByteLength.id(),
        VarBin,
        CountingVarBinByteLengthKernel {
            calls: Arc::clone(&byte_len_calls),
        },
    );

    // 3-hop nested schema: `{ cid: i32, a: { b: { url: Utf8, unused: i64 } } }`
    let b_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["url", "unused"]),
            vec![
                DType::Utf8(Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let a_dt = DType::Struct(
        StructFields::new(FieldNames::from(["b"]), vec![b_dt.clone()]),
        Nullability::NonNullable,
    );
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["cid", "a"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                a_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    let dict_strings: Vec<String> = (0..64)
        .map(|i| {
            if i == 0 {
                String::new()
            } else {
                format!("https://nested.example.org/p/{i}/{}", "x".repeat(i))
            }
        })
        .collect();
    let dict_refs: Vec<&str> = dict_strings.iter().map(String::as_str).collect();
    let raw_values = VarBinArray::from_strs(dict_refs).into_array();
    assert!(!raw_values.is_canonical());

    let val_decodes = Arc::new(AtomicUsize::new(0));
    let shared_values = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        arr: raw_values,
        object: None,
        byte_len: 0,
        decodes: Arc::clone(&val_decodes),
    })));
    let total_codes_decodes = Arc::new(AtomicUsize::new(0));
    let unused_decodes = Arc::new(AtomicUsize::new(0));

    let mut morsels = Vec::with_capacity(6);
    let mut expected_lens = Vec::new();
    for m in 0..6_i32 {
        let codes_vec: Vec<u16> = (0..16_u16).map(|r| (m as u16 * 5 + r) % 64).collect();
        for &c in &codes_vec {
            if c != 0 {
                expected_lens.push(i64::try_from(dict_strings[c as usize].len()).unwrap());
            }
        }
        let dict_plan = Arc::new(Plan::dict(
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter(codes_vec).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::clone(&total_codes_decodes),
            }))),
            Arc::clone(&shared_values),
            ShareId(301),
        ));
        let unused_plan = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([999_i64; 16]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::clone(&unused_decodes),
        })));
        let b_plan = Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: b_dt.clone(),
                cols: vec![dict_plan, unused_plan],
            }),
        });
        let a_plan = Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: a_dt.clone(),
                cols: vec![b_plan],
            }),
        });
        let cid_plan = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter(vec![m; 16]).into_array(),
            object: None,
            byte_len: 0,
            decodes: Arc::new(AtomicUsize::new(0)),
        })));
        morsels.push(Arc::new(Plan::Struct {
            row_count: 16,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![cid_plan, a_plan],
            }),
        }));
    }
    let concat_plan = Plan::from_partitions(root_dt.clone(), morsels);

    let url_expr = || get_item("url", get_item("b", col("a")));
    let filter_expr = not_eq(url_expr(), lit("")).bind(&root_dt)?;
    let proj_expr = pack(
        [
            ("cid", col("cid")),
            (
                "len",
                cast(
                    byte_length(url_expr()),
                    DType::Primitive(PType::I64, Nullability::Nullable),
                ),
            ),
        ],
        Nullability::NonNullable,
    )
    .bind(&root_dt)?;
    let program = Arc::new(ScanProgram::compile_emit_with_session(
        Some(filter_expr),
        Emit::Project(proj_expr),
        &session,
    ));
    let url_fp = FieldPath::from_name("a").push("b").push("url");
    assert!(!program.should_canonicalize_dict_path(&url_fp));

    let scan = Scan::builder(
        concat_plan,
        ScanRequest::from_program(program),
        ScanOrder::RowOrdered,
    )?
    .with_session(session.clone())
    .start();
    let mut worker = scan.worker();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut got_lens = Vec::new();
    loop {
        let b = match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute_with(&mut ctx))?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => batch,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => continue,
            ScanWorkerProgress::Done => break,
        };
        if got_lens.is_empty() {
            assert_eq!(worker.registration.bindings.dictionaries.values.len(), 0);
            assert_eq!(
                worker.registration.bindings.dictionaries.values.eval_len(),
                1
            );
        }
        let st = b.as_::<vortex_array::arrays::Struct>();
        let len_col = st.unmasked_field(1);
        assert!(
            len_col.is::<Dict>(),
            "3-hop nested byte_length(a.b.url) must stay DictArray, got {}",
            len_col.encoding_id()
        );
        let prim = len_col.clone().execute::<PrimitiveArray>(&mut ctx)?;
        got_lens.extend_from_slice(prim.as_slice::<i64>());
    }
    assert_eq!(got_lens, expected_lens);
    assert_eq!(
        val_decodes.load(Ordering::Relaxed),
        1,
        "DictValues on nested a.b.url must decode dictionary values ONCE across all 6 morsels!"
    );
    assert_eq!(
        total_codes_decodes.load(Ordering::Relaxed),
        6,
        "slot_for_path col_cache must reuse filtered DictArray in Project without re-decoding codes!"
    );
    assert_eq!(unused_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(byte_len_calls.load(Ordering::Relaxed), 1);

    // Part B: Nullable enclosing struct `a` (`validity = [true, false, true, false]`) where
    // unmasked `url.codes = [1, 1, 0, 1]` (`values = ["AIR", "RAIL"]`).
    // Rows 1 and 3 have `a == NULL` even though their unmasked `codes` point to `"RAIL"`!
    let null_a_dt = DType::Struct(
        StructFields::new(FieldNames::from(["b"]), vec![b_dt.clone()]),
        Nullability::Nullable,
    );
    let null_root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["cid", "a"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                null_a_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );
    let build_nullable_ancestor_plan = || {
        let vals = Arc::new(Plan::Leaf(Arc::new(RawArrayLeaf {
            arr: VarBinArray::from_strs(vec!["AIR", "RAIL"]).into_array(),
        })));
        let codes = TrackingLeaf::new(PrimitiveArray::from_iter([1_u16, 1, 0, 1]).into_array()).0;
        let dict_plan = Arc::new(Plan::dict(codes, vals, ShareId(302)));
        let b_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: b_dt.clone(),
                cols: vec![
                    dict_plan,
                    TrackingLeaf::new(PrimitiveArray::from_iter([0_i64; 4]).into_array()).0,
                ],
            }),
        });
        let a_val =
            TrackingLeaf::new(BoolArray::from_iter([true, false, true, false]).into_array()).0;
        let a_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: null_a_dt.clone(),
                cols: vec![b_plan],
                validity: Some(a_val),
            }),
        });
        Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: null_root_dt.clone(),
                cols: vec![
                    TrackingLeaf::new(PrimitiveArray::from_iter([10_i32, 20, 30, 40]).into_array())
                        .0,
                    a_plan,
                ],
            }),
        })
    };

    // B1: `WHERE a.b.url == 'RAIL'` -> must intersect `a.validity` so ONLY row 0 (`cid = 10`) passes!
    let eq_rail = eq(url_expr(), lit("RAIL")).bind(&null_root_dt)?;
    let cid_proj = pack([("cid", col("cid"))], Nullability::NonNullable).bind(&null_root_dt)?;
    let program_eq = Arc::new(ScanProgram::compile_emit_with_session(
        Some(eq_rail),
        Emit::Project(cid_proj.clone()),
        &session,
    ));
    let (eq_batches, _) = collect_all_batches(&Scan::open(
        build_nullable_ancestor_plan(),
        ScanRequest::from_program(program_eq),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(eq_batches.len(), 1);
    let eq_st = eq_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        eq_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[10],
        "NULL outer struct rows 1 and 3 must NOT match a.b.url == 'RAIL'!"
    );

    // B2: `WHERE a.b.url IS NULL` -> `codes` is NonNullable, yet `a` is Nullable so rows 1 & 3 MUST match!
    let is_null_pred = is_null(url_expr()).bind(&null_root_dt)?;
    let program_null = Arc::new(ScanProgram::compile_emit_with_session(
        Some(is_null_pred),
        Emit::Project(cid_proj),
        &session,
    ));
    let (null_batches, _) = collect_all_batches(&Scan::open(
        build_nullable_ancestor_plan(),
        ScanRequest::from_program(program_null),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(null_batches.len(), 1);
    let null_st = null_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        null_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i32>(),
        &[20, 40],
        "NULL outer struct rows 1 and 3 MUST match a.b.url IS NULL!"
    );

    // B3: Unfiltered `SELECT cast(byte_length(a.b.url) as i64?)` when `a` has NULL rows:
    // `try_resolve_dict_target` must bail out on `a`'s non-trivial validity so rows 1 & 3 are NULL!
    let len_only_proj = pack(
        [(
            "len",
            cast(
                byte_length(url_expr()),
                DType::Primitive(PType::I64, Nullability::Nullable),
            ),
        )],
        Nullability::NonNullable,
    )
    .bind(&null_root_dt)?;
    let program_len_null = Arc::new(ScanProgram::compile_emit_with_session(
        None,
        Emit::Project(len_only_proj),
        &session,
    ));
    let scan_len_null = Scan::builder(
        build_nullable_ancestor_plan(),
        ScanRequest::from_program(program_len_null),
        ScanOrder::RowOrdered,
    )?
    .with_session(session)
    .start();
    let (len_null_batches, _) = collect_all_batches(&scan_len_null)?;
    let len_null_st = len_null_batches[0]
        .clone()
        .execute::<StructArray>(&mut ctx)?;
    let len_col_out = len_null_st.unmasked_field(0).clone();
    let got_opt_lens: Vec<Option<i64>> = (0..len_col_out.len())
        .map(|i| {
            len_col_out
                .execute_scalar(i, &mut ctx)
                .unwrap()
                .as_primitive()
                .typed_value::<i64>()
        })
        .collect();
    assert_eq!(got_opt_lens, vec![Some(4), None, Some(3), None]);
    Ok(())
}

#[test]
fn nested_struct_zone_pruning_and_nullable_ancestor_soundness() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let zones = vec![
        Some(ZoneStats {
            min: Some(Scalar::from(10_i64)),
            max: Some(Scalar::from(20_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(50_i64)),
            max: Some(Scalar::from(150_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(200_i64)),
            max: Some(Scalar::from(300_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(5_i64)),
            max: Some(Scalar::from(15_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
    ];

    let build_zoned_plan = |a_validity: Option<Vec<bool>>| {
        let a_nullability = if a_validity.is_some() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let a_dt = DType::Struct(
            StructFields::new(FieldNames::from(["b"]), vec![i64_dt.clone()]),
            a_nullability,
        );
        let root_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["id", "a"]),
                vec![i64_dt.clone(), a_dt.clone()],
            ),
            Nullability::NonNullable,
        );
        let (id_col, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter(0..8_i64).into_array());
        let (b_leaf, b_reads, b_decodes, b_rows) = TrackingLeaf::new(
            PrimitiveArray::from_iter([10_i64, 20, 50, 150, 200, 300, 5, 15]).into_array(),
        );
        let b_zoned = Arc::new(Plan::zoned(
            b_leaf,
            Arc::new(FixedElemZoneSource {
                rows_per_zone: 2,
                total_rows: 8,
                col_dtype: i64_dt.clone(),
                zones: zones.clone(),
            }),
        ));
        let val_plan =
            a_validity.map(|bits| TrackingLeaf::new(BoolArray::from_iter(bits).into_array()).0);
        let a_plan = Arc::new(Plan::Struct {
            row_count: 8,
            fields: Arc::new(NullableVecFieldSource {
                dtype: a_dt,
                cols: vec![b_zoned],
                validity: val_plan,
            }),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 8,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![id_col, a_plan],
            }),
        });
        (root_dt, root_plan, b_reads, b_decodes, b_rows)
    };

    // Case A: Non-nullable `a`, `WHERE a.b > 100` -> prunes Zones 0 & 3 AND satisfies Zone 2,
    // so `b` leaf is decoded ONLY for Zone 1 (`2` rows out of `8`!)!
    let (dt_a, plan_a, _, b_decodes_a, b_rows_a) = build_zoned_plan(None);
    let pred_gt = gt(get_item("b", col("a")), lit(100_i64)).bind(&dt_a)?;
    let proj_id = pack([("id", col("id"))], Nullability::NonNullable).bind(&dt_a)?;
    let program_a = Arc::new(ScanProgram::compile_emit(
        Some(pred_gt),
        Emit::Project(proj_id),
    ));
    let (batches_a, stats_a) = collect_all_batches(&Scan::open(
        plan_a,
        ScanRequest::from_program(program_a),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(stats_a.static_zones_pruned, 2);
    assert_eq!(b_decodes_a.load(Ordering::Relaxed), 1);
    assert_eq!(
        b_rows_a.load(Ordering::Relaxed),
        2,
        "Zone 2 must be satisfied via single_path_satisfy so only Zone 1 (2 rows) is decoded!"
    );
    let out_a = batches_a[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        out_a
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[3, 4, 5]
    );

    // Case B: Nullable `a` where row 5 (inside Zone 2 `[200, 300]`) has `a == NULL`, `WHERE a.b > 100`:
    // - `falsify` STILL prunes dead Zones 0 & 3 (`static_zones_pruned == 2`),
    // - `satisfy` is SUPPRESSED so row 5 (`a == NULL`) is excluded (`id = [3, 4]`)!
    let (dt_b, plan_b, _, _, _) =
        build_zoned_plan(Some(vec![true, true, true, true, true, false, true, true]));
    let pred_gt_b = gt(get_item("b", col("a")), lit(100_i64)).bind(&dt_b)?;
    let proj_id_b = pack([("id", col("id"))], Nullability::NonNullable).bind(&dt_b)?;
    let program_b = Arc::new(ScanProgram::compile_emit(
        Some(pred_gt_b),
        Emit::Project(proj_id_b),
    ));
    let (batches_b, stats_b) = collect_all_batches(&Scan::open(
        plan_b,
        ScanRequest::from_program(program_b),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(stats_b.static_zones_pruned, 2);
    let out_b = batches_b[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        out_b
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[3, 4],
        "Satisfy proof must be suppressed when outer struct `a` is nullable (row 5 is NULL)!"
    );

    // Case C: Nullable `a` (`rows 1 and 7` are `NULL`), `WHERE a.b IS NULL`:
    // Unmasked `b` has `null_count == 0` in all 4 zones, yet `single_path_null_can_satisfy == true`
    // MUST suppress `falsify` so rows 1 and 7 survive!
    let (dt_c, plan_c, _, _, _) =
        build_zoned_plan(Some(vec![true, false, true, true, true, true, true, false]));
    let pred_null_c = is_null(get_item("b", col("a"))).bind(&dt_c)?;
    let proj_id_c = pack([("id", col("id"))], Nullability::NonNullable).bind(&dt_c)?;
    let program_c = Arc::new(ScanProgram::compile_emit(
        Some(pred_null_c),
        Emit::Project(proj_id_c),
    ));
    assert!(program_c.conjuncts[0].single_path_null_can_satisfy);
    let (batches_c, stats_c) = collect_all_batches(&Scan::open(
        plan_c,
        ScanRequest::from_program(program_c),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(stats_c.static_zones_pruned, 0);
    let out_c = batches_c[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        out_c
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[1, 7],
        "Falsify proof must be suppressed on `a.b IS NULL` when `a` is nullable!"
    );

    // Case D: Secondary index returning `IndexEvidence::Exact(exact_rows)` on `a.b == 42` when
    // outer struct `a` is nullable (`a[1] == NULL`, even though unmasked `b[1] == 42`!).
    // Both sync (`EvidenceCost::InMemory`) and async (`EvidenceCost::RequiresIo`) paths MUST
    // downgrade `IndexEvidence::Exact` -> `IndexEvidence::Candidates` so residual evaluation
    // enforces `a`'s struct validity (narrowing `b` decode to 2 candidate rows `[1, 3]` and
    // emitting ONLY `id = [3]`)!
    #[derive(Debug)]
    struct MockExactIndexSource {
        cost: EvidenceCost,
        exact_rows: RowSet,
    }

    impl SecondaryIndex for MockExactIndexSource {
        fn index_cost(&self, _: &BoundExpression) -> Option<EvidenceCost> {
            Some(self.cost)
        }

        fn eval_index(
            &self,
            _predicate: &BoundExpression,
            _row_span: Range<u64>,
            _io: &mut IoContext<'_>,
        ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
            ready(Ok(IndexEvidence::Exact(self.exact_rows.clone()))).boxed()
        }
    }

    for cost in [
        EvidenceCost::InMemory,
        EvidenceCost::RequiresIo { estimated_bytes: 1 },
    ] {
        let a_dt = DType::Struct(
            StructFields::new(FieldNames::from(["b"]), vec![i64_dt.clone()]),
            Nullability::Nullable,
        );
        let root_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["id", "a"]),
                vec![i64_dt.clone(), a_dt.clone()],
            ),
            Nullability::NonNullable,
        );
        let (id_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 101, 102, 103]).into_array());
        let (b_leaf, _, _, b_rows_d) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_i64, 42, 0, 42]).into_array());
        let b_idx = Arc::new(Plan::indexed(
            b_leaf,
            Arc::new(MockExactIndexSource {
                cost,
                exact_rows: RowSet::from_indices(vec![1, 3]).unwrap(),
            }),
        ));
        let a_val =
            TrackingLeaf::new(BoolArray::from_iter([true, false, true, true]).into_array()).0;
        let a_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: a_dt,
                cols: vec![b_idx],
                validity: Some(a_val),
            }),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![id_col, a_plan],
            }),
        });
        let pred_eq = eq(get_item("b", col("a")), lit(42_i64)).bind(&root_dt)?;
        let proj_d = pack([("id", col("id"))], Nullability::NonNullable).bind(&root_dt)?;
        let program_d = Arc::new(ScanProgram::compile_emit(
            Some(pred_eq),
            Emit::Project(proj_d),
        ));
        // TrackingLeaf is resident. Force the optional remote probe so this
        // exercises both proof paths even when reading directly would be cheaper.
        let scan = Scan::builder(
            root_plan,
            ScanRequest::from_program(program_d),
            ScanOrder::RowOrdered,
        )?
        .with_options(ScanOptions::new().with_evidence_policy(EvidencePolicy::WaitForEvidence))
        .start();
        let (batches_d, _) = collect_all_batches(&scan)?;
        assert_eq!(
            b_rows_d.load(Ordering::Relaxed),
            2,
            "Downgraded IndexEvidence::Exact -> Candidates must still narrow leaf decode to 2 rows!"
        );
        let out_d = batches_d[0].clone().execute::<StructArray>(&mut ctx)?;
        assert_eq!(
            out_d
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
            &[103],
            "Row 1 (a == NULL) must NOT pass via IndexEvidence::Exact under cost {cost:?}!"
        );
    }
    Ok(())
}

#[test]
fn nested_struct_group_by_constant_zone_aggregation_and_distinct_dict_values() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);

    // 1. Constant-zone `GROUP BY a.b` + `COUNT(*)`, `SUM(a.v)` over nested `Plan::Struct`:
    // Zone 0 (`[0..2)`): `b = [10, 10]`, `v = [5, 5]` (exact constant!)
    // Zone 1 (`[2..4)`): `b = [20, 20]`, `v = [7, 7]` (exact constant!)
    let key_zones = vec![
        Some(ZoneStats {
            min: Some(Scalar::from(10_i64)),
            max: Some(Scalar::from(10_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(20_i64)),
            max: Some(Scalar::from(20_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
    ];
    let val_zones = vec![
        Some(ZoneStats {
            min: Some(Scalar::from(5_i64)),
            max: Some(Scalar::from(5_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        Some(ZoneStats {
            min: Some(Scalar::from(7_i64)),
            max: Some(Scalar::from(7_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
    ];

    let build_gb_plan = |a_validity: Option<Vec<bool>>| {
        let a_null = if a_validity.is_some() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let a_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["b", "v"]),
                vec![i64_dt.clone(), i64_dt.clone()],
            ),
            a_null,
        );
        let root_dt = DType::Struct(
            StructFields::new(FieldNames::from(["a"]), vec![a_dt.clone()]),
            Nullability::NonNullable,
        );
        let (b_leaf, _, b_decodes, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 10, 20, 20]).into_array());
        let (v_leaf, _, v_decodes, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([5_i64, 5, 7, 7]).into_array());
        let b_idx = Arc::new(Plan::zoned(
            b_leaf,
            Arc::new(FixedElemZoneSource {
                rows_per_zone: 2,
                total_rows: 4,
                col_dtype: i64_dt.clone(),
                zones: key_zones.clone(),
            }),
        ));
        let v_idx = Arc::new(Plan::zoned(
            v_leaf,
            Arc::new(FixedElemZoneSource {
                rows_per_zone: 2,
                total_rows: 4,
                col_dtype: i64_dt.clone(),
                zones: val_zones.clone(),
            }),
        ));
        let val_plan =
            a_validity.map(|bits| TrackingLeaf::new(BoolArray::from_iter(bits).into_array()).0);
        let a_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: a_dt,
                cols: vec![b_idx, v_idx],
                validity: val_plan,
            }),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![a_plan],
            }),
        });
        (root_dt, root_plan, b_decodes, v_decodes)
    };

    // 1a. Non-nullable `a`: constant zones provide partials without decoding leaves on both `a.b` and `a.v`!
    let (gb_dt, gb_plan, b_dec, v_dec) = build_gb_plan(None);
    let key_expr = get_item("b", col("a")).bind(&gb_dt)?;
    let sum_req = AggRequest::expr(
        get_item("v", col("a")).bind(&gb_dt)?,
        Sum.bind(NumericalAggregateOpts::default()),
    );
    let program_gb = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::Aggregate {
            keys: vec![key_expr],
            measures: vec![AggRequest::row_count(), sum_req],
        },
    ));
    let (gb_batches, _) = collect_all_batches(&Scan::open(
        gb_plan,
        // The fixture has four small signed values. Every subtotal fits in i64.
        ScanRequest::from_program(program_gb)
            .with_reorderable_aggregates(|req| req.func().is::<Sum>()),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(
        b_dec.load(Ordering::Relaxed),
        0,
        "Non-nullable nested GROUP BY constant zones must produce partials with zero key leaf decodes!"
    );
    assert_eq!(
        v_dec.load(Ordering::Relaxed),
        0,
        "Non-nullable nested GROUP BY constant zones must produce partials with zero agg leaf decodes!"
    );
    let gb_st = gb_batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(
        gb_st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[10, 20]
    );
    assert_eq!(
        gb_st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u64>(),
        &[2, 2]
    );
    assert_eq!(
        gb_st
            .unmasked_field(2)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[10, 14]
    );

    // 1b. Nullable `a` (`validity = [true, false, true, true]`): constant-zone aggregation MUST be
    // suppressed so the NULL outer-struct row produces its own `NULL` group!
    let (gb_null_dt, gb_null_plan, b_null_dec, _) =
        build_gb_plan(Some(vec![true, false, true, true]));
    let key_null_expr = get_item("b", col("a")).bind(&gb_null_dt)?;
    let program_gb_null = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::Aggregate {
            keys: vec![key_null_expr],
            measures: vec![AggRequest::row_count()],
        },
    ));
    let (gb_null_batches, _) = collect_all_batches(&Scan::open(
        gb_null_plan,
        ScanRequest::from_program(program_gb_null),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(b_null_dec.load(Ordering::Relaxed), 1);
    let mut groups: Vec<(Option<i64>, u64)> = Vec::new();
    for batch in gb_null_batches {
        let st = batch.execute::<StructArray>(&mut ctx)?;
        let kc = st.unmasked_field(0).clone();
        let cc = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        for r in 0..st.len() {
            let kv = kc
                .execute_scalar(r, &mut ctx)?
                .as_primitive()
                .typed_value::<i64>();
            groups.push((kv, cc.as_slice::<u64>()[r]));
        }
    }
    groups.sort_by_key(|(k, _)| *k);
    assert_eq!(groups, vec![(None, 1), (Some(10), 1), (Some(20), 2)]);

    // 2. `SELECT DISTINCT a.b` over `a dictionary with verified coverage`:
    // - Non-nullable `a`: 0 codes reads & 0 codes decodes!
    // - Nullable `a`: suppresses zero-codes shortcut so `NULL` group is included!
    let build_distinct_dict = |a_validity: Option<Vec<bool>>| {
        let a_null = if a_validity.is_some() {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        };
        let utf8_dt = DType::Utf8(Nullability::NonNullable);
        let a_dt = DType::Struct(
            StructFields::new(FieldNames::from(["b"]), vec![utf8_dt]),
            a_null,
        );
        let root_dt = DType::Struct(
            StructFields::new(FieldNames::from(["a"]), vec![a_dt.clone()]),
            Nullability::NonNullable,
        );
        let (codes, codes_reads, codes_decodes, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([0_u16, 1, 0, 1]).into_array());
        let (vals, _, vals_decodes, _) =
            TrackingLeaf::new(VarBinViewArray::from_iter_str(["alpha", "beta"]).into_array());
        let dict_plan = Arc::new(
            // SAFETY: this fixture models a complete code stream referencing every value.
            unsafe { Plan::dict_with_full_coverage(codes, vals, ShareId(303)) },
        );
        let val_plan =
            a_validity.map(|bits| TrackingLeaf::new(BoolArray::from_iter(bits).into_array()).0);
        let a_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: a_dt,
                cols: vec![dict_plan],
                validity: val_plan,
            }),
        });
        let root_plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![a_plan],
            }),
        });
        (root_dt, root_plan, codes_reads, codes_decodes, vals_decodes)
    };

    let (dist_dt, dist_plan, c_reads, c_decodes, v_decodes) = build_distinct_dict(None);
    let program_dist = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::Aggregate {
            keys: vec![get_item("b", col("a")).bind(&dist_dt)?],
            measures: Vec::new(),
        },
    ));
    let (dist_batches, _) = collect_all_batches(&Scan::open(
        dist_plan,
        ScanRequest::from_program(program_dist),
        ScanOrder::Unordered,
    )?)?;
    assert_eq!(c_reads.load(Ordering::Relaxed), 0);
    assert_eq!(c_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(v_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(dist_batches[0].len(), 2);

    let (dist_null_dt, dist_null_plan, c_null_reads, c_null_decodes, _) =
        build_distinct_dict(Some(vec![true, false, true, true]));
    let program_dist_null = Arc::new(ScanProgram::compile_emit(
        None,
        Emit::Aggregate {
            keys: vec![get_item("b", col("a")).bind(&dist_null_dt)?],
            measures: Vec::new(),
        },
    ));
    let (dist_null_batches, _) = collect_all_batches(&Scan::open(
        dist_null_plan,
        ScanRequest::from_program(program_dist_null),
        ScanOrder::Unordered,
    )?)?;
    assert_eq!(c_null_reads.load(Ordering::Relaxed), 1);
    assert_eq!(c_null_decodes.load(Ordering::Relaxed), 1);
    let mut distinct_strs: Vec<Option<String>> = Vec::new();
    for b in dist_null_batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let kc = st.unmasked_field(0).clone();
        for r in 0..st.len() {
            let sc = kc.execute_scalar(r, &mut ctx)?;
            distinct_strs.push(
                sc.as_utf8_opt()
                    .and_then(|u| u.value())
                    .map(|v| v.to_string()),
            );
        }
    }
    distinct_strs.sort();
    distinct_strs.dedup();
    assert_eq!(
        distinct_strs,
        vec![None, Some("alpha".to_string()), Some("beta".to_string())]
    );
    Ok(())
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

#[test]
fn row_idx_accepts_the_last_identity_but_never_repeats_it() -> VortexResult<()> {
    let read = |data: Vec<i64>| {
        let (root, ..) = TrackingLeaf::new(PrimitiveArray::from_iter(data).into_array());
        let request =
            ScanRequest::new(None, Emit::Project(test_row_idx_expr().bind(root.dtype())?));
        let scan = Scan::builder(root, request, ScanOrder::Unordered)?
            .with_row_idx_offset(u64::MAX)
            .start();
        collect_all_batches(&scan)
    };
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let one = read(vec![1])?
        .0
        .pop()
        .unwrap()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(one.as_slice::<u64>(), &[u64::MAX]);
    let Err(err) = read(vec![1, 2]) else {
        panic!("accepted a duplicate row identity")
    };
    assert!(err.to_string().contains("row index overflow"), "{err}");
    Ok(())
}

#[test]
fn reverse_row_idx_preserves_physical_positions_across_uneven_files() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let chunk = |values: Vec<i64>| {
        let row_count = values.len() as u64;
        let (leaf, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter(values).into_array());
        Arc::new(Plan::Struct {
            row_count,
            fields: Arc::new(VecFieldSource {
                dtype: dtype.clone(),
                cols: vec![leaf],
            }),
        })
    };
    let file = |children: Vec<Arc<Plan>>| Plan::from_partitions(dtype.clone(), children);
    // Zone-local delivery spans must not shift the plan-relative survivors.
    let zoned = Arc::new(Plan::zoned(
        chunk(vec![1, 0, 0, 0, 0, 1, 0, 0]),
        Arc::new(FixedI64ZoneSource {
            zones: vec![None, None],
        }),
    ));
    let files = file(vec![
        zoned,
        file(vec![chunk(vec![1, 0, 1]), chunk(vec![1])]),
    ]);
    let request = ScanRequest::new(
        Some(eq(col("x"), lit(1_i64)).bind(&dtype)?),
        Emit::Project(test_row_idx_expr().bind(&dtype)?),
    );
    assert!(
        request
            .for_expansion(EvidenceEvaluator::default_session())
            .requires_positions()
    );
    let scan = Scan::builder(files, request, ScanOrder::ReverseRowOrdered)?
        .with_row_idx_offset(1000)
        .start();
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let mut ids = Vec::new();
    for batch in collect_all_batches(&scan)?.0 {
        let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
        ids.extend_from_slice(array.as_slice::<u64>());
    }
    assert_eq!(ids, [1011, 1010, 1008, 1005, 1000]);
    Ok(())
}

#[test]
fn row_limit_applies_to_ordered_projections_but_not_reductions() -> VortexResult<()> {
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k", "v"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let (k_leaf, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 2, 3, 4]).into_array());
    let (v_leaf, _, _, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array());
    let plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![k_leaf, v_leaf],
        }),
    });

    let grouped = ScanRequest::new(
        None,
        Emit::Aggregate {
            keys: vec![col("k").bind(&dt)?],
            measures: Vec::new(),
        },
    );
    let scan_gb = Scan::builder(Arc::clone(&plan), grouped, ScanOrder::RowOrdered)?
        .with_row_limit(2)
        .start();
    let (gb_batches, _) = collect_all_batches(&scan_gb)?;
    let gb_rows: usize = gb_batches.iter().map(ArrayRef::len).sum();
    assert_eq!(gb_rows, 4, "GroupBy must see all distinct groups");

    let request = ScanRequest::new(None, Emit::Project(col("k").bind(&dt)?));
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    for (order, expected) in [
        (ScanOrder::RowOrdered, [1, 2]),
        (ScanOrder::ReverseRowOrdered, [4, 3]),
    ] {
        let scan = Scan::builder(Arc::clone(&plan), request.clone(), order)?
            .with_row_limit(2)
            .start();
        let mut keys = Vec::new();
        for batch in collect_all_batches(&scan)?.0 {
            let array = batch.execute::<PrimitiveArray>(&mut ctx)?;
            keys.extend_from_slice(array.as_slice::<i64>());
        }
        assert_eq!(keys, expected);
    }
    Ok(())
}

#[test]
fn wave1_filter_step_honors_root_field_source_validity_for_eq_and_is_null() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "y"]),
            vec![
                DType::Primitive(PType::I64, Nullability::Nullable),
                DType::Primitive(PType::I64, Nullability::Nullable),
            ],
        ),
        Nullability::Nullable,
    );
    // Underlying leaf `x` has `[5, 5, 5, 9]`, while root struct validity is `[true, false, true, false]`.
    // Row 1 and Row 3 are NULL structs (`x` is effectively NULL!).
    let make_plan = || {
        let (x_leaf, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([5_i64, 5, 5, 9]).into_array());
        let (y_leaf, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter([100_i64, 200, 300, 400]).into_array());
        let (val_leaf, _, _, _) =
            TrackingLeaf::new(BoolArray::from_iter([true, false, true, false]).into_array());
        Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: dt.clone(),
                cols: vec![x_leaf, y_leaf],
                validity: Some(val_leaf),
            }),
        })
    };

    // 1. Single-column equality `x == 5` (`single_col_expr` fast path): MUST reject row 1 (NULL struct),
    //    emitting only rows 0 (`y=100`) and 2 (`y=300`)!
    let program_eq = Arc::new(ScanProgram::compile_emit(
        Some(eq(col("x"), lit(5_i64)).bind(&dt)?),
        Emit::Project(pack([("y", col("y"))], Nullability::NonNullable).bind(&dt)?),
    ));
    let (eq_batches, _) = collect_all_batches(&Scan::open(
        make_plan(),
        ScanRequest::from_program(program_eq),
        ScanOrder::RowOrdered,
    )?)?;
    let mut eq_ys = Vec::new();
    for b in eq_batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let yc = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        eq_ys.extend_from_slice(yc.as_slice::<i64>());
    }
    assert_eq!(eq_ys, vec![100, 300]);

    // 2. `x IS NULL`: MUST match rows 1 and 3 where root struct validity is `false`!
    let program_null = Arc::new(ScanProgram::compile_emit(
        Some(is_null(col("x")).bind(&dt)?),
        Emit::Project(test_row_idx_expr().bind(&dt)?),
    ));
    let (null_batches, _) = collect_all_batches(&Scan::open(
        make_plan(),
        ScanRequest::from_program(program_null),
        ScanOrder::RowOrdered,
    )?)?;
    let mut null_rids = Vec::new();
    for b in null_batches {
        let p = b.execute::<PrimitiveArray>(&mut ctx)?;
        null_rids.extend_from_slice(p.as_slice::<u64>());
    }
    assert_eq!(null_rids, vec![1, 3]);
    Ok(())
}

#[test]
fn cached_filter_conjuncts_preserve_root_validity() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    for (nullability, expected) in [
        (Nullability::NonNullable, vec![0_u64]),
        (Nullability::Nullable, vec![0_u64, 2]),
    ] {
        let dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["x", "y"]),
                vec![DType::Primitive(PType::I64, Nullability::Nullable); 2],
            ),
            nullability,
        );
        // Row 0 has two null children. Row 2 has neither, but its parent can be null.
        let cols = [
            [None, None, Some(5_i64), Some(9)],
            [None, Some(2), Some(3), None],
        ]
        .map(|values| TrackingLeaf::new(PrimitiveArray::from_option_iter(values).into_array()).0);
        let validity = (nullability == Nullability::Nullable).then(|| {
            TrackingLeaf::new(BoolArray::from_iter([true, true, false, true]).into_array()).0
        });
        let plan = Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(NullableVecFieldSource {
                dtype: dt.clone(),
                cols: cols.into(),
                validity,
            }),
        });
        // Project both fields so whichever predicate runs first populates the column cache
        // and makes the second predicate eligible for synchronous evaluation.
        let program = ScanProgram::compile_project(
            Some(and(is_null(col("x")), is_null(col("y"))).bind(&dt)?),
            pack(
                [
                    ("rid", test_row_idx_expr()),
                    ("x", col("x")),
                    ("y", col("y")),
                ],
                Nullability::NonNullable,
            )
            .bind(&dt)?,
        );
        assert_eq!(program.conjuncts.len(), 2);
        let scan = Scan::open(
            plan,
            ScanRequest::from_program(Arc::new(program)),
            ScanOrder::RowOrdered,
        )?;
        let mut rows = Vec::new();
        for batch in collect_all_batches(&scan)?.0 {
            let st = batch.execute::<StructArray>(&mut ctx)?;
            let ids = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            rows.extend_from_slice(ids.as_slice::<u64>());
        }
        assert_eq!(rows, expected);
    }
    Ok(())
}

#[derive(Debug)]
struct SynthesizingListAndAsyncLeafTable {
    dtype: DType,
    offsets_arr: ArrayRef,
    elems_arr: ArrayRef,
    async_leaf_arr: ArrayRef,
}

#[test]
fn empty_root_selection_in_filter_still_evaluates_on_a_struct() -> VortexResult<()> {
    let packed = StructArray::try_new(
        FieldNames::from(["id"]),
        vec![PrimitiveArray::from_iter([11_i64, 22]).into_array()],
        2,
        Validity::NonNullable,
    )?
    .into_array();
    let (plan, _, _, _) = TrackingLeaf::new(packed);
    let empty = crate::plan::select(FieldNames::empty(), root());
    let filter = crate::plan::is_not_null(empty.clone()).bind(plan.dtype())?;
    let request = ScanRequest::new(
        Some(filter),
        crate::plan::Emit::Project(empty.bind(plan.dtype())?),
    );
    let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let (mut batches, _) = collect_all_batches(&scan)?;
    assert_eq!(batches.len(), 1);
    let st = batches.remove(0).execute::<StructArray>(&mut ctx)?;
    assert_eq!(st.len(), 2);
    assert_eq!(st.iter_unmasked_fields().count(), 0);
    Ok(())
}

#[test]
fn empty_projection_keeps_root_validity_across_physical_layouts() -> VortexResult<()> {
    let packed = StructArray::try_new(
        FieldNames::from(["id"]),
        vec![PrimitiveArray::from_iter([10_i64, 20]).into_array()],
        2,
        Validity::from_iter([false, true]),
    )?
    .into_array();
    for plan in [
        Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(packed.clone())))),
        TrackingLeaf::new(packed.clone()).0,
    ] {
        for filter in [Some(eq(lit(1_i32), lit(1_i32)).bind(plan.dtype())?), None] {
            let request = ScanRequest::project_masks(plan.dtype(), filter, &[])?;
            let scan = Scan::open(plan.clone(), request, ScanOrder::RowOrdered)?;
            let mut ctx = ExecutionCtx::new(scan.session().clone());
            let (mut batches, _) = collect_all_batches(&scan)?;
            assert_eq!(batches.len(), 1);
            let st = batches.remove(0).execute::<StructArray>(&mut ctx)?;
            assert_eq!(st.len(), 2);
            assert_eq!(st.iter_unmasked_fields().count(), 0);
            let valid = st.struct_validity().execute_mask(st.len(), &mut ctx)?;
            assert!(!valid.value(0));
            assert!(valid.value(1));
        }
    }
    Ok(())
}

#[test]
fn empty_mask_on_a_scalar_is_a_root_projection() -> VortexResult<()> {
    let (plan, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([17_i64, 23]).into_array());
    let request = ScanRequest::project_masks(plan.dtype(), None, &[])?;
    let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let (mut batches, _) = collect_all_batches(&scan)?;
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches
            .remove(0)
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<i64>(),
        &[17, 23]
    );
    Ok(())
}

#[derive(Debug)]
struct FreshAsyncLeaf(ArrayRef);

impl crate::plan::AsyncLeafNode for FreshAsyncLeaf {
    fn row_count(&self) -> u64 {
        self.0.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn execute(
        &self,
        rows: &RowSet,
        _masks: &[FieldMask],
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        let mut idxs = Vec::with_capacity(rows.len() as usize);
        for r in rows.to_runs_vec() {
            for i in r {
                idxs.push(i);
            }
        }
        let res = self.0.take(PrimitiveArray::from_iter(idxs).into_array());
        Box::pin(ready(res))
    }
}

impl FieldSource for SynthesizingListAndAsyncLeafTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        // Synthesizes brand-new `Arc<Plan::List>` and `Arc<Plan::AsyncLeaf>` allocations on EVERY call!
        let mut out = Vec::new();
        for idx in masks.resolve_struct_indices(&self.dtype) {
            match idx {
                0 => {
                    let list_dt = DType::List(
                        Arc::new(self.elems_arr.dtype().clone()),
                        Nullability::NonNullable,
                    );
                    let fresh_offsets = TrackingLeaf::new(self.offsets_arr.clone()).0;
                    let fresh_elems = TrackingLeaf::new(self.elems_arr.clone()).0;
                    out.push((
                        0,
                        Arc::new(Plan::List {
                            row_count: (self.offsets_arr.len() - 1) as u64,
                            dtype: list_dt,
                            mapping: ListMapping::Offsets(fresh_offsets),
                            elements: fresh_elems,
                            validity: None,
                        }),
                    ));
                }
                1 => {
                    out.push((
                        1,
                        Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(
                            self.async_leaf_arr.clone(),
                        )))),
                    ));
                }
                _ => {}
            }
        }
        Ok(out)
    }
}

#[test]
fn wave1_synthesizing_field_source_hits_structural_list_and_async_leaf_caches() -> VortexResult<()>
{
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let list_dt = DType::List(
        Arc::new(DType::Primitive(PType::I64, Nullability::NonNullable)),
        Nullability::NonNullable,
    );
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["items", "async_leaf_val"]),
            vec![
                list_dt,
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(SynthesizingListAndAsyncLeafTable {
            dtype: dt.clone(),
            offsets_arr: PrimitiveArray::from_iter([0_u32, 2, 3, 5]).into_array(),
            elems_arr: PrimitiveArray::from_iter([10_i64, 20, 30, 40, 50]).into_array(),
            async_leaf_arr: PrimitiveArray::from_iter([100_i64, 200, 300]).into_array(),
        }),
    });

    let request = ScanRequest::new(None, Emit::Project(root().bind(&dt)?));
    let (batches, _) = collect_all_batches(&Scan::open(plan, request, ScanOrder::RowOrdered)?)?;
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, 3);
    let st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    let nv = st
        .unmasked_field(1)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(nv.as_slice::<i64>(), &[100, 200, 300]);
    Ok(())
}

#[test]
fn wave1_unnest_paginates_high_fanout_and_preserves_parent_row_idx() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
    let elem_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["tag", "vals"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );
    let list_path = FieldPath::from_name("vals");
    let virtual_dt = UnnestSpec::virtual_row_dtype(&dt, &list_path, UnnestNullHandling::Drop)?;

    let make_chunk = |tags: Vec<i64>, offsets: Vec<u32>, elems: Vec<i64>| {
        let n = tags.len() as u64;
        let tag_plan = TrackingLeaf::new(PrimitiveArray::from_iter(tags).into_array()).0;
        let off_plan = TrackingLeaf::new(PrimitiveArray::from_iter(offsets).into_array()).0;
        let elem_plan = TrackingLeaf::new(PrimitiveArray::from_iter(elems).into_array()).0;
        let list_plan = Arc::new(Plan::List {
            row_count: n,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(off_plan),
            elements: elem_plan,
            validity: None,
        });
        Arc::new(Plan::Struct {
            row_count: n,
            fields: Arc::new(VecFieldSource {
                dtype: dt.clone(),
                cols: vec![tag_plan, list_plan],
            }),
        })
    };

    // An overflowing parent rejected by the post-filter has no projected identity.
    let selected = UnnestSpec::new(list_path.clone(), test_row_idx_expr().bind(&virtual_dt)?)
        .with_post_filter(eq(col("vals"), lit(1i64)).bind(&virtual_dt)?);
    let scan = Scan::builder(
        make_chunk(vec![0, 1], vec![0, 1, 2], vec![1, 2]),
        ScanRequest::new(None, Emit::unnest(selected)),
        ScanOrder::Unordered,
    )?
    .with_row_idx_offset(u64::MAX)
    .start();
    let (batches, _) = collect_all_batches(&scan)?;
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0]
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?
            .as_slice::<u64>(),
        &[u64::MAX]
    );

    // 2 morsels (`0..2` and `2..4`), parent 1 has 15 elements (`> 4 * max_rows = 12` so a single
    // parent spans multiple Wave-U2/U3 pages even with `post_filter`!), and `row_idx_offset = 1000` (`P0-7` + `P1-1`).
    let chunk0 = make_chunk(
        vec![10, 11],
        vec![0, 2, 17],
        vec![
            1, 2, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23, 24,
        ],
    );
    let chunk1 = make_chunk(vec![12, 13], vec![0, 0, 3], vec![30, 31, 32]);
    let plan = Plan::from_partitions(dt.clone(), vec![chunk0, chunk1]);

    // `post_filter`: drop `vals == 13`, and project `(rid = row_idx(), v = vals)`!
    let post_filter = and(
        gt_eq(test_row_idx_expr(), lit(1000_u64)),
        not_eq(col("vals"), lit(13_i64)),
    )
    .bind(&virtual_dt)?;
    let proj = pack(
        [("rid", test_row_idx_expr()), ("v", col("vals"))],
        Nullability::NonNullable,
    )
    .bind(&virtual_dt)?;
    let spec = UnnestSpec::new(list_path, proj).with_post_filter(post_filter);
    let program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(spec)));

    for (mode, limited) in [
        (ScanOrder::Unordered, false),
        (ScanOrder::RowOrdered, false),
        (ScanOrder::RowOrdered, true),
        (ScanOrder::ReverseRowOrdered, false),
        (ScanOrder::ReverseRowOrdered, true),
    ] {
        let builder = Scan::builder(
            Arc::clone(&plan),
            ScanRequest::from_program(Arc::clone(&program)),
            mode,
        )?
        .with_row_idx_offset(1000)
        .with_unnest_max_rows(3);
        let scan = if limited {
            builder.with_row_limit(4)
        } else {
            builder
        }
        .start();
        let (batches, _) = collect_all_batches(&scan)?;
        let mut pairs = Vec::new();
        for b in &batches {
            assert!(
                b.len() <= 3,
                "every paginated Unnest batch must obey max_rows=3, got {}",
                b.len()
            );
            let st = b.clone().execute::<StructArray>(&mut ctx)?;
            let rids = st
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            let vs = st
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            for i in 0..st.len() {
                pairs.push((rids.as_slice::<u64>()[i], vs.as_slice::<i64>()[i]));
            }
        }
        if mode == ScanOrder::Unordered {
            pairs.sort_unstable();
        }
        let mut expected = vec![(1000, 1), (1000, 2)];
        expected.extend((10..=24).filter(|&v| v != 13).map(|v| (1001, v)));
        expected.extend([(1003, 30), (1003, 31), (1003, 32)]);
        if mode == ScanOrder::ReverseRowOrdered {
            expected.reverse();
        }
        if limited {
            expected.truncate(4);
        }
        assert_eq!(pairs, expected, "{mode:?}, limited={limited}");
    }
    Ok(())
}

#[test]
fn dynamic_parent_tightening_does_not_replay_streamed_unnest_pages() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let elem_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let list_dt = DType::List(Arc::new(elem_dt.clone()), Nullability::NonNullable);
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["tag", "vals"]),
            vec![elem_dt, list_dt.clone()],
        ),
        Nullability::NonNullable,
    );
    let path = FieldPath::from_name("vals");
    let virtual_dt = UnnestSpec::virtual_row_dtype(&dt, &path, UnnestNullHandling::Drop)?;
    let proj = pack([("v", col("vals"))], Nullability::NonNullable).bind(&virtual_dt)?;
    let spec = UnnestSpec::new(path, proj);

    // Tighten at a parent boundary, inside a surviving list, and inside
    // a rejected list whose successor must start at its own first element.
    for (mode, split, tags, async_leaf, expected) in [
        (
            ScanOrder::Unordered,
            2,
            [250_i64, 400],
            false,
            vec![0_i64, 1],
        ),
        (ScanOrder::RowOrdered, 2, [250, 400], false, vec![0, 1]),
        (
            ScanOrder::ReverseRowOrdered,
            2,
            [400, 250],
            false,
            vec![3, 2],
        ),
        (
            ScanOrder::RowOrdered,
            5,
            [250, 400],
            false,
            vec![0, 1, 2, 3, 4],
        ),
        (ScanOrder::Unordered, 5, [400, 250], false, vec![0, 1, 5, 6]),
        (
            ScanOrder::ReverseRowOrdered,
            5,
            [400, 250],
            false,
            vec![9, 8, 7, 6, 5],
        ),
        (
            ScanOrder::ReverseRowOrdered,
            5,
            [250, 400],
            false,
            vec![9, 8, 4, 3, 2, 1, 0],
        ),
        // A residual on an unrelated async leaf must preserve the list cursor.
        (ScanOrder::RowOrdered, 5, [250, 400], true, (0..5).collect()),
        (
            ScanOrder::ReverseRowOrdered,
            5,
            [400, 250],
            true,
            (5..10).rev().collect(),
        ),
        (ScanOrder::RowOrdered, 5, [400, 250], true, vec![0, 1, 5, 6]),
    ] {
        let end = if split == 2 {
            4
        } else if mode == ScanOrder::ReverseRowOrdered {
            10
        } else {
            7
        };
        let tags_arr = PrimitiveArray::from_iter(tags).into_array();
        let tag = if async_leaf {
            Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(tags_arr))))
        } else {
            TrackingLeaf::new(tags_arr).0
        };
        let offsets = PrimitiveArray::from_iter([0_u32, split, end]).into_array();
        let elements = PrimitiveArray::from_iter(0_i64..i64::from(end)).into_array();
        let list = Arc::new(Plan::List {
            row_count: 2,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(TrackingLeaf::new(offsets).0),
            elements: TrackingLeaf::new(elements).0,
            validity: None,
        });
        let plan = Arc::new(Plan::Struct {
            row_count: 2,
            fields: Arc::new(VecFieldSource {
                dtype: dt.clone(),
                cols: vec![tag, list],
            }),
        });
        let source = Arc::new(EvolvingDynamicSource {
            generation: AtomicU64::new(0),
            mode: Mutex::new(0),
        });
        let pred = DynamicExpression.try_new_bound_expr(
            DynamicExpressionOptions::new(Arc::clone(&source) as Arc<dyn DynamicExpressionSource>),
            [col("tag").bind(&dt)?],
        )?;
        let request = ScanRequest::new(Some(pred), Emit::unnest(spec.clone()));
        let scan = Scan::builder(plan, request, mode)?
            .with_unnest_max_rows(2)
            .start();
        let mut worker = scan.worker();
        let mut values = Vec::new();
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(batch) => {
                    let st = batch.execute::<StructArray>(&mut ctx)?;
                    let page = st
                        .unmasked_field(0)
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)?;
                    if values.is_empty() {
                        assert_eq!(page.as_slice::<i64>(), &expected[..2]);
                        // Narrow to 200..=299 after the first page is committed.
                        *source.mode.lock() = 1;
                        source.generation.store(1, Ordering::Release);
                    }
                    values.extend_from_slice(page.as_slice::<i64>());
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => panic!("in-memory UNNEST unexpectedly blocked"),
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(
            values, expected,
            "{mode:?}, tags={tags:?}, async_leaf={async_leaf}"
        );
    }
    Ok(())
}

#[test]
fn wave1_outer_zoned_plan_prunes_remaining_chunks_on_mid_scan_dynamic_advance() -> VortexResult<()>
{
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );

    // 4 chunks of 4 rows wrapped by a SINGLE outer `Plan::Zoned` (like Parquet/DuckDB/Vortex)!
    let zone_ranges = [
        (0_i64, 3_i64, [0_i64, 1, 2, 3]),
        (100, 103, [100, 101, 102, 103]),
        (200, 203, [200, 201, 202, 203]),
        (300, 303, [300, 301, 302, 303]),
    ];
    let mut children = Vec::new();
    let mut leaf_decodes = Vec::new();
    let mut zones = Vec::new();
    for (lo, hi, vals) in zone_ranges {
        let (leaf, _, dec, _) = TrackingLeaf::new(PrimitiveArray::from_iter(vals).into_array());
        leaf_decodes.push(dec);
        zones.push(Some(ZoneStats {
            min: Some(Scalar::from(lo)),
            max: Some(Scalar::from(hi)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }));
        children.push(Arc::new(Plan::Struct {
            row_count: 4,
            fields: Arc::new(VecFieldSource {
                dtype: dt.clone(),
                cols: vec![leaf],
            }),
        }));
    }
    let concat = Plan::from_partitions(dt.clone(), children);
    let outer_zoned = Arc::new(Plan::zoned(concat, Arc::new(FixedI64ZoneSource { zones })));

    // Dynamic filter starts unrestricted (`mode = 0 -> lit(true)` at `dyn_gen == 0`), so outer
    // The worker expands `Plan::Zoned -> Plan::Concat` with 0 zones pruned initially!
    let source = Arc::new(EvolvingDynamicSource {
        generation: AtomicU64::new(0),
        mode: Mutex::new(0),
    });
    let dyn_pred = DynamicExpression.try_new_bound_expr(
        DynamicExpressionOptions::new(Arc::clone(&source) as Arc<dyn DynamicExpressionSource>),
        [col("k").bind(&dt)?],
    )?;
    let request = ScanRequest::project_columns(
        &dt,
        Some(dyn_pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan = Scan::open(outer_zoned, request, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();

    // Emit chunk 0 (`[0, 1, 2, 3]`):
    let first_batch = loop {
        match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(b) => break b,
            ScanWorkerProgress::Compute(work) => {
                let res = work.execute();
                worker.complete(res)?;
            }
            ScanWorkerProgress::Blocked(_) => unreachable!("in-memory scan must not block"),
            ScanWorkerProgress::Done => panic!("expected first chunk batch"),
        }
    };
    assert_eq!(first_batch.len(), 4);

    // Mid-scan dynamic filter tightens to `mode = 1` (`200 <= k <= 299`, `generation = 1`):
    // chunk 1 (`[100..103]`) and chunk 3 (`[300..303]`) MUST be pruned via retained outer
    // `ZoneSource` with ZERO leaf decodes on chunk 1 and chunk 3!
    *source.mode.lock() = 1;
    source.generation.store(1, Ordering::Release);

    let mut tail_rows = 0usize;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(b) => tail_rows += b.len(),
            ScanWorkerProgress::Compute(work) => {
                let res = work.execute();
                worker.complete(res)?;
            }
            ScanWorkerProgress::Blocked(_) => unreachable!("in-memory scan must not block"),
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(tail_rows, 4, "only chunk 2 ([200..203]) should survive");
    assert_eq!(
        worker.stats().dynamic_zones_pruned,
        2,
        "chunks 1 and 3 must be dynamically pruned via retained outer ZoneSource"
    );
    assert_eq!(
        leaf_decodes[1].load(Ordering::Relaxed),
        0,
        "chunk 1 must be pruned via outer zone stats with 0 leaf decodes"
    );
    assert_eq!(
        leaf_decodes[3].load(Ordering::Relaxed),
        0,
        "chunk 3 must be pruned via outer zone stats with 0 leaf decodes"
    );
    Ok(())
}

#[test]
fn wave1_scan_cancel_purges_slots_dict_cache_order_buffer_and_io_scope() -> VortexResult<()> {
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["s"]),
            vec![DType::Utf8(Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let (codes, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([0_u16, 1]).into_array());
    let (vals, _, _, _) =
        TrackingLeaf::new(VarBinViewArray::from_iter_str(["keep", "drop"]).into_array());
    let dict = Arc::new(Plan::dict(codes, vals, ShareId(999)));
    let chunk0 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![Arc::clone(&dict)],
        }),
    });
    let chunk1 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![dict],
        }),
    });
    let plan = Plan::from_partitions(dt.clone(), vec![chunk0, chunk1]);
    let request = ScanRequest::new(None, Emit::Project(root().bind(&dt)?));
    let scan = Scan::builder(plan, request, ScanOrder::RowOrdered)?.start();
    let mut w = scan.worker();

    let bindings = Arc::clone(&w.registration.bindings);
    let shared_slots = &bindings.dictionaries.values;
    // Populate dictionary values on chunk 0:
    let _first = loop {
        match w.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(b) => break b,
            ScanWorkerProgress::Compute(work) => {
                let res = work.execute();
                w.complete(res)?;
            }
            ScanWorkerProgress::Blocked(_) => unreachable!(),
            ScanWorkerProgress::Done => panic!("expected first batch"),
        }
    };
    assert!(!shared_slots.is_empty());

    let ScanWorkerProgress::Compute(held) = w.step()? else {
        panic!("expected outstanding projection")
    };
    // `Scan::cancel()` MUST immediately purge `OrderBuffer`, `canonical_slots`, `dict_filter_cache`, and `io_scope`!
    scan.cancel();
    assert!(scan.is_cancelled());
    assert!(shared_slots.is_empty());
    w.complete(held.execute())?;
    assert!(
        shared_slots.is_empty(),
        "late decode repopulated closed cache"
    );
    assert!(matches!(w.step()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn wave1_resolved_followup_reads_flush_promptly_despite_ready_unlock_io() -> VortexResult<()> {
    #[derive(Debug)]
    struct AsyncRangeLeaf {
        arr: ArrayRef,
        target: ReadTarget,
    }
    impl LeafNode for AsyncRangeLeaf {
        fn has_fixed_inputs(&self) -> bool {
            true
        }

        fn row_count(&self) -> u64 {
            self.arr.len() as u64
        }
        fn dtype(&self) -> &DType {
            self.arr.dtype()
        }
        fn reads(&self, _rows: &RowSet, out: &mut Vec<IoRequest>) {
            out.push(IoRequest::new(
                self.target,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }
        fn decode(
            &self,
            _rows: &RowSet,
            _bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            Ok(self.arr.clone())
        }
    }

    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::unique("prompt-publish.vortex"),
        8,
        None,
        Some(1024 * 1024),
    ));
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let (a0, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([1_i32, 2]).into_array());
    let b0 = Arc::new(Plan::Leaf(Arc::new(AsyncRangeLeaf {
        arr: PrimitiveArray::from_iter([10_i32, 20]).into_array(),
        target: ReadTarget::new(obj, ByteRead::range(1000, 64)),
    })));
    let (a1, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([1_i32, 2]).into_array());
    let b1 = Arc::new(Plan::Leaf(Arc::new(AsyncRangeLeaf {
        arr: PrimitiveArray::from_iter([30_i32, 40]).into_array(),
        target: ReadTarget::new(obj, ByteRead::range(2000, 64)),
    })));

    let chunk0 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![a0, b0],
        }),
    });
    let chunk1 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![a1, b1],
        }),
    });
    let plan = Plan::from_partitions(dt.clone(), vec![chunk0, chunk1]);
    let pred = eq(get_item("a", root()), lit(1_i32)).bind(&dt)?;
    let proj = get_item("b", root()).bind(&dt)?;
    let request = ScanRequest::new(Some(pred), Emit::Project(proj));

    let scan = Scan::open_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let mut w = scan.worker();

    // Finish dependency planning up to the first morsel filter.
    let work0 = loop {
        let ScanWorkerProgress::Compute(work) = w.step()? else {
            panic!("expected planning work or a filter")
        };
        assert!(work.unlocks_io());
        if let Some(row) = work.delivery_row_start() {
            assert_eq!(row, 0);
            break work;
        }
        w.complete(work.execute())?;
    };
    let res0 = work0.execute();
    w.complete(res0)?;
    w.run_unlock()?;

    // Follow-up demand must be visible even if the host does not poll again.
    let mut dispatched = Vec::new();
    let _ = sched.take_reads(10, &mut dispatched);
    assert!(
        dispatched
            .iter()
            .any(|d| d.read == ByteRead::range(1000, 64)),
        "expected b0 follow-up read to be flushed promptly despite ready UnlockIo, got {dispatched:?}"
    );
    Ok(())
}

#[test]
fn sole_poller_can_use_last_expansion_permit_while_other_footers_stall() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let objects: Vec<_> = (0..4)
        .map(|i| scheduler.register(ObjectSpec::nvme(format!("mem://stall/{i}"), Some(16))))
        .collect();
    let children = objects
        .iter()
        .map(|object| {
            Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
                split: true,
                object: *object,
                dtype: dtype.clone(),
            })))
        })
        .collect();
    let root = Plan::from_partitions(dtype.clone(), children);
    let request = ScanRequest::new(
        Some(gt_eq(col("x"), lit(20_i64)).bind(&dtype)?),
        crate::plan::Emit::project_all(&dtype),
    );
    let scan =
        Scan::builder_with_scheduler(root, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_row_limit(1)
            // Only one partition is polled. It must be able to fill the
            // shared window even if three more were expected by the host.
            .with_expected_workers(4)
            .map_options(|options| {
                options
                    .with_target_pending_expansions_per_worker(4)
                    .with_max_expansion_permits_per_scan(4)
            })
            .start();
    let mut worker = scan.worker();
    assert!(matches!(
        worker.step_inline()?,
        ScanWorkerProgress::Blocked(_)
    ));
    let mut reads = Vec::new();
    scheduler.take_reads(8, &mut reads);
    assert_eq!(reads.len(), 4);
    let ready = reads.iter().find(|r| r.object == objects[3]).unwrap();
    scheduler.complete(
        ready.id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
    let mut turns = 0;
    let batch = loop {
        turns += 1;
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => break batch,
            ScanWorkerProgress::Yield if turns < 16 => continue,
            other => {
                return Err(vortex_error::vortex_err!(
                    "first footer held back ready output: {other:?}"
                ));
            }
        }
    };
    assert_eq!(batch.len(), 1);
    for stalled in reads.iter().filter(|r| r.object != objects[3]) {
        scheduler.complete(
            stalled.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(16)),
                None,
            )),
        );
    }
    assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn expansion_permits_are_shared_and_refill_across_workers() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    // Rebinding a file to a wider table schema cannot waive its expansion permit.
    let table = DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "added"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::Nullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let mut directory = crate::format::Directory::resolving(table.clone());
    for i in 0..12 {
        let object = scheduler.register(ObjectSpec::nvme(format!("mem://grant/{i}"), Some(16)));
        directory = directory.opened(Arc::new(IoBlockingLazy {
            split: false,
            object,
            dtype: dtype.clone(),
        }));
    }
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&table));
    let root = directory.into_plan()?;
    let scan =
        Scan::builder_with_scheduler(root, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_options(
                crate::scan::ScanOptions::new()
                    .with_target_pending_expansions_per_worker(2)
                    .with_max_expansion_permits_per_scan(4),
            )
            .start();
    let mut workers: Vec<_> = (0..8).map(|_| scan.worker()).collect();
    for worker in &mut workers {
        assert!(matches!(
            worker.step_inline()?,
            ScanWorkerProgress::Blocked(_)
        ));
    }
    let mut pending = Vec::new();
    scheduler.take_reads(12, &mut pending);
    assert_eq!(pending.len(), 4, "workers must share the four footer slots");
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 4);

    let finish = |id| {
        scheduler.complete(
            id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(16)),
                None,
            )),
        );
    };
    // Leave three original reads stalled and repeatedly recycle the fourth slot.
    for _ in 0..2 {
        let ready = pending.pop().unwrap();
        finish(ready.id);
        let mut rows = 0;
        for _ in 0..16 {
            for worker in &mut workers {
                match worker.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        worker.complete(work.execute())?;
                        continue;
                    }
                    ScanWorkerProgress::Batch(batch) => rows += batch.len(),
                    ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
                    ScanWorkerProgress::Done => panic!("worker finished with stalled files"),
                }
            }
            scheduler.take_reads(12, &mut pending);
            assert!(pending.len() <= 4, "one completion freed too many slots");
            if rows == 2 && pending.len() == 4 {
                break;
            }
        }
        assert_eq!(rows, 2, "stalled footers blocked the ready file");
        assert_eq!(pending.len(), 4, "released slot was never reused");
        assert!(pending.iter().all(|read| read.object != ready.object));
    }

    scan.cancel();
    for read in pending.drain(..) {
        finish(read.id);
    }
    for worker in &mut workers {
        assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Done));
    }
    assert_eq!(scheduler.take_reads(12, &mut pending), 0);
    let drained = scan.resource_snapshot();
    assert_eq!(drained.active_expansion_permits, 0);
    assert_eq!(drained.peak_expansion_permits, 4);
    assert_eq!(drained.scheduler.in_flight_bytes, 0);
    Ok(())
}

#[test]
fn saturated_discovery_cannot_hide_a_ready_child_behind_another_file() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let lazy = |key| {
        let object = scheduler.register(ObjectSpec::nvme(format!("mem://mixed/{key}"), Some(16)));
        Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
            split: false,
            object,
            dtype: dtype.clone(),
        })))
    };
    let eager = Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([42_i64]).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            })))],
        }),
    });
    let plan = Plan::from_partitions(dtype.clone(), vec![lazy(0), lazy(1), eager]);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan =
        Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_options(crate::scan::ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .with_expected_workers(2)
            .with_row_limit(1)
            .start();
    let mut first = scan.worker();
    let mut peer = scan.worker();
    let ScanWorkerProgress::Blocked(stalled) = first.step_inline()? else {
        return Err(vortex_error::vortex_err!("footer should be pending"));
    };
    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(3, &mut reads), 1);
    let mut count = 0;
    for _ in 0..8 {
        match peer.step()? {
            ScanWorkerProgress::Compute(work) => {
                peer.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => {
                count += batch.len();
                break;
            }
            ScanWorkerProgress::Yield => continue,
            other => return Err(vortex_error::vortex_err!("ready child starved: {other:?}")),
        }
    }
    assert_eq!(count, 1);
    assert!(
        stalled.has_advanced(),
        "LIMIT must wake the worker behind the held footer"
    );
    assert!(matches!(first.step_inline()?, ScanWorkerProgress::Done));
    scheduler.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
    assert!(matches!(first.step_inline()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn expansion_permit_survives_until_last_descendant_compute_is_published() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let objects = [0, 1]
        .map(|i| scheduler.register(ObjectSpec::nvme(format!("mem://compute/{i}"), Some(16))));
    let children = objects
        .iter()
        .map(|&object| {
            Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
                split: true,
                object,
                dtype: dtype.clone(),
            })))
        })
        .collect();
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let root = Plan::from_partitions(dtype, children);
    let scan =
        Scan::builder_with_scheduler(root, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_options(crate::scan::ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .start();
    let mut worker = scan.worker();
    let finish = |id| {
        scheduler.complete(
            id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(16)),
                None,
            )),
        );
    };
    let mut reads = Vec::new();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    assert_eq!(scheduler.take_reads(2, &mut reads), 1);
    let first = reads.pop().unwrap();
    assert_eq!(first.object, objects[0]);
    assert_eq!(worker.dependencies().metadata_count, 1);
    // Retire the driver mid-footer. The next worker inherits the pending
    // operation and its permit without issuing a second read.
    drop(worker);
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    assert_eq!(scheduler.take_reads(2, &mut reads), 0);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
    finish(first.id);

    // The host finishes both groups but publishes them out of order.
    let ScanWorkerProgress::Compute(work) = worker.step()? else {
        return Err(vortex_error::vortex_err!("expected first group"));
    };
    let held = work.execute();
    let ScanWorkerProgress::Compute(sibling) = worker.step()? else {
        return Err(vortex_error::vortex_err!("expected second group"));
    };
    assert_eq!(
        {
            worker.complete(sibling.execute())?;
            worker.expect_batch()?
        }
        .len(),
        1
    );
    let ScanWorkerProgress::Blocked(waiter) = worker.step()? else {
        return Err(vortex_error::vortex_err!(
            "expected file capacity to block discovery"
        ));
    };
    assert_eq!(scheduler.take_reads(2, &mut reads), 0);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
    assert!(!waiter.has_advanced());

    assert_eq!(
        {
            worker.complete(held)?;
            worker.expect_batch()?
        }
        .len(),
        1
    );
    assert!(
        waiter.has_advanced(),
        "exhausted run retained the expansion permit"
    );
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    assert_eq!(scheduler.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].object, objects[1]);
    scan.cancel();
    finish(reads[0].id);
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    let drained = scan.resource_snapshot();
    assert_eq!(drained.active_expansion_permits, 0);
    assert_eq!(drained.peak_expansion_permits, 1);
    assert_eq!(drained.scheduler.in_flight_bytes, 0);
    Ok(())
}

mod acquisition;
mod adaptive;
mod aggregate_order;
mod boundaries;
mod deferred;
mod feedback;
mod limit;
mod offload;
mod output_slicing;
mod partitions;
mod postings;
mod preclaim;
mod proof_compute;
mod pulls;
mod ranked;
mod resident_fields;
mod retirement;
mod shared_dictionary;

mod list_access;
mod pruned_pages;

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

#[test]
fn tightening_at_filter_completion_keeps_static_survivors() -> VortexResult<()> {
    let int = DType::Primitive(PType::I64, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["keep", "key", "value"]), vec![int; 3]),
        Nullability::NonNullable,
    );
    let (keep, _, decodes, _) =
        TrackingLeaf::new(PrimitiveArray::from_iter([1_i64, 0, 1, 1]).into_array());
    let key = TrackingLeaf::new(PrimitiveArray::from_iter([5_i64, 5, 25, 10]).into_array()).0;
    // Keep payload work separate so the first result returns a filter continuation.
    let payload = Arc::new(Plan::AsyncLeaf(Arc::new(FreshAsyncLeaf(
        PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array(),
    ))));
    let plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![keep, key, payload],
        }),
    });
    let bound = Arc::new(Mutex::new(None::<ScalarValue>));
    let reader = Arc::clone(&bound);
    let predicate = and(
        eq(col("keep"), lit(1_i64)),
        dynamic(
            CompareOperator::Lt,
            move || reader.lock().clone(),
            DType::Primitive(PType::I64, Nullability::NonNullable),
            true,
            col("key"),
        ),
    )
    .bind(&dtype)?;
    let request = ScanRequest::new(Some(predicate), Emit::Project(col("value").bind(&dtype)?));
    let scan = Scan::open(plan, request, ScanOrder::RowOrdered)?;
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut rows = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = work.execute();
                if decodes.load(Ordering::Relaxed) != 0 && bound.lock().is_none() {
                    *bound.lock() = Some(ScalarValue::from(20_i64));
                }
                worker.complete(result)?;
            }
            ScanWorkerProgress::Batch(batch) => {
                rows.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>())
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => panic!("in-memory filter stalled"),
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(rows, [10, 40]);
    assert_eq!(decodes.load(Ordering::Relaxed), 1);
    Ok(())
}
