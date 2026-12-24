//! Slice 4A E2E Proofs #2 & #3:
//! - Proof #2: Custom external `ScalarFnVTable` (`WeightedMarginFn`) executed in BOTH `filter`
//!   (`WeightedMarginFn(revenue, cost) > 500`) AND `Emit::Project(BoundExpression)` alongside
//!   compound arithmetic (`price * (1.0 - discount)`), plus live `DynamicFilter::bind_column_expr`
//!   bridging into `BoundExpression` via `DynamicExpressionSource`!
//! - Proof #3: Open secondary-index `SecondaryIndex::eval_index` (`Candidates(RowSet)` +
//!   `Exact(RowSet)`) on `Plan::Indexed`, plus two-factor `EvidenceCost::RequiresIo` ROI gate
//!   acceptance (`<= 0.20` and `>= 1 MiB` on S3) and rejection (`> 0.20` or `< 1 MiB` on S3,
//!   while NVMe `< 1 MiB` at `<= 0.20` is accepted!).

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::new_ret_no_self,
    clippy::nonminimal_bool,
    clippy::panic,
    clippy::redundant_clone,
    clippy::ref_patterns,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unwrap_used,
    clippy::use_debug
)]

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use scandal::compile::EvidenceEvaluator;
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectId, ObjectIdentity,
    ObjectSpec, PhysicalRead, PhysicalReadResult, ReadTarget,
};
use scandal::kernel::CoalesceConfig;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::Emit;
use scandal::plan::{
    Arity, BoundExpression, ChildName, ColumnSelection, DecodeContext, EvidenceCost, ExecutionArgs,
    FieldMask, FieldMaskExt, FieldOrdinal, FieldSource, IndexEvidence, IoContext, LeafNode,
    NumericOperator, Plan, ReadBuffers, RowSet, ScalarFnExecutionResult, ScalarFnExprExt,
    ScalarFnId, ScalarFnVTable, SecondaryIndex, ZoneBounds, and, col, gt, lit, not_eq, numeric,
    pack,
};
use vortex_array::AnyColumnar;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::kernel::SupportsFn;
use vortex_array::require_input;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::ArrayExprExt;
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

// ============================================================================
// Custom External `ScalarFnVTable`: `WeightedMarginFn` (`(revenue - cost) * bps / 10_000`)
// ============================================================================

#[derive(Clone, Debug)]
struct WeightedMarginOpts {
    bps: i64,
    calls: Arc<AtomicUsize>,
    rows: Arc<AtomicUsize>,
}

impl PartialEq for WeightedMarginOpts {
    fn eq(&self, other: &Self) -> bool {
        self.bps == other.bps && Arc::ptr_eq(&self.calls, &other.calls)
    }
}
impl Eq for WeightedMarginOpts {}
impl std::hash::Hash for WeightedMarginOpts {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.bps.hash(state);
        Arc::as_ptr(&self.calls).hash(state);
    }
}
impl std::fmt::Display for WeightedMarginOpts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "bps={}", self.bps)
    }
}

#[derive(Clone, Debug)]
struct WeightedMarginFn;

impl WeightedMarginFn {
    fn new_opts(bps: i64) -> (WeightedMarginOpts, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let rows = Arc::new(AtomicUsize::new(0));
        (
            WeightedMarginOpts {
                bps,
                calls: Arc::clone(&calls),
                rows: Arc::clone(&rows),
            },
            calls,
            rows,
        )
    }
}

impl ScalarFnVTable for WeightedMarginFn {
    type Options = WeightedMarginOpts;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("external.scandal.weighted_margin");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        vortex_bail!("in-memory host function")
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(2)
    }

    fn child_name(&self, _options: &Self::Options, child_idx: usize) -> ChildName {
        if child_idx == 0 {
            ChildName::from("revenue")
        } else {
            ChildName::from("cost")
        }
    }

    fn return_dtype(&self, _options: &Self::Options, arg_dtypes: &[DType]) -> VortexResult<DType> {
        let nullable = arg_dtypes.iter().any(DType::is_nullable);
        Ok(DType::Primitive(PType::I64, Nullability::from(nullable)))
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(
            args,
            [
                DType::Primitive(PType::I64, _),
                DType::Primitive(PType::I64, _)
            ]
        )
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let len = args.row_count();
        options.calls.fetch_add(1, Ordering::Relaxed);
        options.rows.fetch_add(len, Ordering::Relaxed);

        let rev = args.get(0)?.execute::<PrimitiveArray>(ctx)?;
        let cost = args.get(1)?.execute::<PrimitiveArray>(ctx)?;
        let out: Vec<i64> = rev
            .as_slice::<i64>()
            .iter()
            .zip(cost.as_slice::<i64>())
            .map(|(&r, &c)| (r - c) * options.bps / 10_000)
            .collect();
        Ok(PrimitiveArray::from_iter(out).into_array())
    }

    fn execute_step(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        require_input!(args, 0 => AnyColumnar);
        require_input!(args, 1 => AnyColumnar);
        self.execute(options, args, ctx)
            .map(ScalarFnExecutionResult::done)
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        true
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        true
    }
}

// ============================================================================
// Test Helpers: IoBackedLeaf + VecTable + Sans-IO Driver
// ============================================================================

#[derive(Debug)]
struct IoBackedLeaf {
    object: ObjectId,
    byte_range: Range<u64>,
    array: ArrayRef,
    reads: Arc<AtomicUsize>,
    decodes: Arc<AtomicUsize>,
}

impl IoBackedLeaf {
    fn new(
        object: ObjectId,
        byte_range: Range<u64>,
        array: ArrayRef,
    ) -> (Arc<Plan>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let reads = Arc::new(AtomicUsize::new(0));
        let decodes = Arc::new(AtomicUsize::new(0));
        let leaf = Self {
            object,
            byte_range,
            array,
            reads: Arc::clone(&reads),
            decodes: Arc::clone(&decodes),
        };
        (Arc::new(Plan::Leaf(Arc::new(leaf))), reads, decodes)
    }
}

impl LeafNode for IoBackedLeaf {
    fn dtype(&self) -> &DType {
        self.array.dtype()
    }

    fn row_count(&self) -> u64 {
        u64::try_from(self.array.len()).unwrap_or(0)
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &scandal::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        if rows.is_empty() {
            return Ok(scandal::plan::ReadDiscovery::Complete);
        }
        self.reads.fetch_add(1, Ordering::Relaxed);
        let len_u32 =
            u32::try_from(self.byte_range.end - self.byte_range.start).unwrap_or(u32::MAX);
        out.push(IoRequest::new(
            ReadTarget::new(self.object, ByteRead::range(self.byte_range.start, len_u32)),
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        _buffers: &ReadBuffers,
        _eval: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decodes.fetch_add(1, Ordering::Relaxed);
        let n = u64::try_from(self.array.len()).unwrap_or(0);
        if rows.len() == n {
            return Ok(self.array.clone());
        }
        let Some(mask) = rows.slice_to_mask(0..n) else {
            return self.array.slice(0..0);
        };
        self.array.filter(mask)
    }
}

#[derive(Debug)]
struct VecTable {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
}

impl FieldSource for VecTable {
    fn resident_field_plan(&self, field: FieldOrdinal) -> Option<Arc<Plan>> {
        self.cols.get(field.0).cloned()
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in masks.resolve_struct_indices(&self.dtype) {
            if let Some(p) = self.cols.get(idx) {
                out.push((idx, Arc::clone(p)));
            }
        }
        Ok(out)
    }
}

fn pump_dummy_reads(scheduler: &IoScheduler, out_ranges: &mut Vec<Range<u64>>) {
    let mut prs: Vec<PhysicalRead> = Vec::new();
    scheduler.take_reads(64, &mut prs);
    for pr in prs {
        let len = match pr.read {
            ByteRead::Range {
                byte_offset: offset,
                len_bytes: len,
                ..
            } => {
                out_ranges.push(offset..(offset + u64::from(len)));
                usize::try_from(len).unwrap_or(64)
            }
            ByteRead::Suffix { len_bytes: len, .. } => usize::try_from(len).unwrap_or(64),
        };
        let buf = BufferHandle::new_host(ByteBuffer::from(Bytes::from(vec![0_u8; len])));
        scheduler.complete(pr.id, Ok(PhysicalReadResult::new(buf, None)));
    }
}

fn drive_scan(
    scan: &Scan,
    scheduler: &IoScheduler,
) -> VortexResult<(Vec<ArrayRef>, Vec<Range<u64>>)> {
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    let mut phys_ranges = Vec::new();
    for _ in 0..4_096 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => batches.push(b),
            ScanWorkerProgress::Done => return Ok((batches, phys_ranges)),
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                pump_dummy_reads(scheduler, &mut phys_ranges)
            }
        }
    }
    vortex_bail!("Scan did not terminate within 4096 steps")
}

// ============================================================================
// Proof #2: External `ScalarFnVTable` in BOTH `filter` AND `Emit::Project`
//           + compound `price * (1.0 - discount)` + `DynamicFilter::bind_column_expr`
// ============================================================================

#[test]
fn external_scalar_fn_in_filter_and_project_with_compound_expr_and_dynamic_source()
-> VortexResult<()> {
    let schema_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["id", "revenue", "cost", "price", "discount"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::F64, Nullability::NonNullable),
                DType::Primitive(PType::F64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    // 6 rows:
    // row 0: rev=2000, cost=500 -> margin(5000bps)=750 > 500 (MATCH), price=100, disc=0.10 -> net=90.0
    // row 1: rev=1200, cost=400 -> margin(5000bps)=400 <= 500 (FILTERED)
    // row 2: rev=3000, cost=600 -> margin(5000bps)=1200 > 500 (MATCH), price=200, disc=0.25 -> net=150.0
    // row 3: rev=900,  cost=800 -> margin(5000bps)=50 <= 500 (FILTERED)
    // row 4: rev=2600, cost=600 -> margin(5000bps)=1000 > 500 (MATCH), price=50, disc=0.20 -> net=40.0
    // row 5: rev=5000, cost=1000-> margin(5000bps)=2000 > 500 (MATCH), price=400, disc=0.50 -> net=200.0
    let ids = PrimitiveArray::from_iter([10_i64, 20, 30, 40, 50, 60]).into_array();
    let revs = PrimitiveArray::from_iter([2_000_i64, 1_200, 3_000, 900, 2_600, 5_000]).into_array();
    let costs = PrimitiveArray::from_iter([500_i64, 400, 600, 800, 600, 1_000]).into_array();
    let prices =
        PrimitiveArray::from_iter([100.0_f64, 80.0, 200.0, 90.0, 50.0, 400.0]).into_array();
    let discs = PrimitiveArray::from_iter([0.10_f64, 0.05, 0.25, 0.10, 0.20, 0.50]).into_array();

    let (flt_opts, flt_calls, flt_rows) = WeightedMarginFn::new_opts(5_000);
    let (prj_opts, prj_calls, prj_rows) = WeightedMarginFn::new_opts(8_000);

    let filter_expr = and(
        gt(
            WeightedMarginFn.new_expr(flt_opts, [col("revenue"), col("cost")]),
            lit(500_i64),
        ),
        gt(
            numeric(
                NumericOperator::Mul,
                col("price"),
                numeric(NumericOperator::Sub, lit(1.0_f64), col("discount")),
            ),
            lit(60.0_f64),
        ),
    )
    .bind(&schema_dt)?;

    let proj_expr = pack(
        [
            ("id", col("id")),
            (
                "bonus_margin",
                WeightedMarginFn.new_expr(prj_opts, [col("revenue"), col("cost")]),
            ),
            (
                "net_price",
                numeric(
                    NumericOperator::Mul,
                    col("price"),
                    numeric(NumericOperator::Sub, lit(1.0_f64), col("discount")),
                ),
            ),
        ],
        Nullability::NonNullable,
    )
    .bind(&schema_dt)?;

    let request = ScanRequest::new(Some(filter_expr), Emit::Project(proj_expr));
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("mem://slice4_expr"),
        4_096,
        None,
        Some(4_096),
    ));
    let (p_id, _, _) = IoBackedLeaf::new(obj, 0..64, ids.clone());
    let (p_rev, _, _) = IoBackedLeaf::new(obj, 64..128, revs.clone());
    let (p_cost, _, _) = IoBackedLeaf::new(obj, 128..192, costs.clone());
    let (p_price, _, _) = IoBackedLeaf::new(obj, 192..256, prices.clone());
    let (p_disc, _, _) = IoBackedLeaf::new(obj, 256..320, discs.clone());

    let root = Arc::new(Plan::Struct {
        row_count: 6,
        fields: Arc::new(VecTable {
            dtype: schema_dt.clone(),
            cols: vec![p_id, p_rev, p_cost, p_price, p_disc],
        }),
    });

    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let (batches, _) = drive_scan(&scan, &sched)?;

    assert!(flt_calls.load(Ordering::Relaxed) >= 1);
    assert_eq!(flt_rows.load(Ordering::Relaxed), 6);
    assert!(
        prj_calls.load(Ordering::Relaxed) >= 1,
        "Emit::Project(BoundExpression) must execute WeightedMarginFn eagerly!"
    );
    // Rows 0, 2, 5 survive BOTH `margin > 500` AND `price * (1 - discount) > 60.0` (row 4 has net_price = 40.0 <= 60.0)!
    assert_eq!(prj_rows.load(Ordering::Relaxed), 3);

    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut got_ids = Vec::new();
    let mut got_margins = Vec::new();
    let mut got_nets = Vec::new();
    for b in batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        got_ids.extend_from_slice(
            st.unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
        );
        got_margins.extend_from_slice(
            st.unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
        );
        got_nets.extend_from_slice(
            st.unmasked_field(2)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<f64>(),
        );
    }
    assert_eq!(got_ids, vec![10, 30, 60]);
    // 8000 bps (80%) of (2000-500, 3000-600, 5000-1000) = (1200, 1920, 3200):
    assert_eq!(got_margins, vec![1_200, 1_920, 3_200]);
    assert_eq!(got_nets, vec![90.0, 150.0, 200.0]);

    // Also verify native Vortex `DynamicExpression` live mid-flight tightening!
    let dyn_hi = Arc::new(parking_lot::Mutex::new(
        None::<vortex_array::scalar::ScalarValue>,
    ));
    let dyn_hi_reader = Arc::clone(&dyn_hi);
    let dyn_bound = scandal::plan::dynamic(
        vortex_array::scalar_fn::builtin::operators::CompareOperator::Lte,
        move || dyn_hi_reader.lock().clone(),
        DType::Primitive(PType::I64, Nullability::NonNullable),
        true,
        col("id"),
    )
    .bind(&schema_dt)?;
    let full_arr = StructArray::try_new(
        FieldNames::from(["id", "revenue", "cost", "price", "discount"]),
        vec![ids, revs, costs, prices, discs],
        6,
        Validity::NonNullable,
    )?
    .into_array();

    // Before tightening: `rhs` is `None` -> `lit(true)` -> all 6 rows true!
    let m_initial = full_arr
        .clone()
        .apply_bound(&dyn_bound)?
        .execute::<BoolArray>(&mut ctx)?
        .to_mask_fill_null_false(&mut ctx)?;
    assert_eq!(m_initial.true_count(), 6);

    // Tighten to `id <= 30`: live dynamic comparison updates the ALREADY-BOUND `dyn_bound`!
    *dyn_hi.lock() = vortex_array::scalar::Scalar::from(30_i64).into_value();
    let m_tightened = full_arr
        .apply_bound(&dyn_bound)?
        .execute::<BoolArray>(&mut ctx)?
        .to_mask_fill_null_false(&mut ctx)?;
    assert_eq!(m_tightened.true_count(), 3);

    Ok(())
}

// ============================================================================
// Proof #3: Secondary Index `SecondaryIndex::eval_index` (`Candidates` + `Exact`)
//           and Two-Factor `EvidenceCost::RequiresIo` ROI Gate!
// ============================================================================

#[derive(Debug, Clone)]
struct MockSecondaryIndex {
    cost: EvidenceCost,
    response: IndexEvidence,
    probe_calls: Arc<AtomicUsize>,
}

impl SecondaryIndex for MockSecondaryIndex {
    fn bind_index(&self, _: &BoundExpression) -> Option<Box<dyn scandal::plan::BoundIndex>> {
        Some(Box::new(self.clone()))
    }
}

impl scandal::plan::BoundIndex for MockSecondaryIndex {
    fn cost(&self) -> Option<EvidenceCost> {
        Some(self.cost)
    }

    fn eval(
        &self,
        _row_span: Range<u64>,
        _io: &mut IoContext<'_>,
    ) -> BoxFuture<'_, VortexResult<IndexEvidence>> {
        self.probe_calls.fetch_add(1, Ordering::Relaxed);
        let resp = self.response.clone();
        Box::pin(async move { Ok(resp) })
    }
}

fn run_indexed_scan_case(
    limits: IoLimits,
    cost: EvidenceCost,
    response: IndexEvidence,
    coalesce: Option<CoalesceConfig>,
    est_k_leaf_bytes: u64,
) -> VortexResult<(Vec<i64>, usize, usize, usize, usize)> {
    // 4 zones of 256 rows = 1,024 rows (`k = 0..1024`, `payload = k * 10`).
    // True predicate: `k == 777` (ONLY row 777 in zone 3!).
    let n = 1_024_usize;
    let ks: Vec<i64> = (0..n as i64).collect();
    let pays: Vec<i64> = ks.iter().map(|&k| k * 10).collect();

    let schema_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["k", "payload"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let pred = scandal::plan::eq(col("k"), lit(777_i64)).bind(&schema_dt)?;
    let request = ScanRequest::project_columns(
        &schema_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;

    let sched = Arc::new(IoScheduler::new(limits, None));
    let k_len = est_k_leaf_bytes.max(64);
    let p_start = k_len.saturating_add(2 * 1_048_576);
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("mem://secondary_idx_obj"),
        4_096,
        coalesce,
        Some(p_start.saturating_add(k_len).max(8_192)),
    ));

    let k_byte_range = 0..k_len;
    let (k_leaf, _, k_decodes) = IoBackedLeaf::new(
        obj,
        k_byte_range.clone(),
        PrimitiveArray::from_iter(ks).into_array(),
    );
    let (p_leaf, _, p_decodes) = IoBackedLeaf::new(
        obj,
        p_start..(p_start + k_len),
        PrimitiveArray::from_iter(pays).into_array(),
    );

    let struct_plan = Arc::new(Plan::Struct {
        row_count: n as u64,
        fields: Arc::new(VecTable {
            dtype: schema_dt,
            cols: vec![k_leaf, p_leaf],
        }),
    });

    let probe_calls = Arc::new(AtomicUsize::new(0));
    let idx = Arc::new(MockSecondaryIndex {
        cost,
        response,
        probe_calls: Arc::clone(&probe_calls),
    });
    let root = Arc::new(Plan::indexed(struct_plan, idx));

    let scan = Scan::open_with_scheduler(root, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let (batches, phys_ranges) = drive_scan(&scan, &sched)?;
    let k_phys_gets = phys_ranges
        .iter()
        .filter(|r| r.start < k_byte_range.end && k_byte_range.start < r.end)
        .count();

    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut out = Vec::new();
    for b in batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        out.extend_from_slice(
            st.unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
        );
    }
    Ok((
        out,
        probe_calls.load(Ordering::Relaxed),
        k_phys_gets,
        k_decodes.load(Ordering::Relaxed),
        p_decodes.load(Ordering::Relaxed),
    ))
}

#[test]
fn secondary_index_candidates_exact_and_two_factor_roi_gate() -> VortexResult<()> {
    // 1. `IndexEvidence::Candidates(RowSet)`: returns superset `{100, 777}` (1 false positive in
    //    zone 0 + 1 true hit in zone 3) -> residual leaf filter decodes `k` ONLY on the 2 candidate
    //    zones, eliminates false positive `100` before `payload` decode (`p_decodes == 1`)!
    let cand_rs = RowSet::from_ranges(vec![100..101, 777..778]);
    let (out_cand, calls_cand, k_gets_cand, k_decodes_cand, p_decodes_cand) =
        run_indexed_scan_case(
            IoLimits::default(),
            EvidenceCost::InMemory,
            IndexEvidence::Candidates(cand_rs),
            Some(CoalesceConfig::nvme()),
            1_048_576,
        )?;
    assert_eq!(out_cand, vec![7_770]);
    assert_eq!(calls_cand, 1);
    assert!(k_gets_cand >= 1);
    assert_eq!(
        k_decodes_cand, 1,
        "Candidates must run residual filter on candidate rows"
    );
    assert_eq!(
        p_decodes_cand, 1,
        "False positive row 100 must be eliminated before payload!"
    );

    // 2. `IndexEvidence::Exact(RowSet)`: exact match `{777}` -> marks `ConjunctSatisfaction::All`,
    //    issuing **ZERO physical GETs and ZERO decodes on unprojected filter column `k`**!
    let exact_rs = RowSet::from_range(777..778);
    let (out_exact, calls_exact, k_gets_exact, k_decodes_exact, p_decodes_exact) =
        run_indexed_scan_case(
            IoLimits::default(),
            EvidenceCost::InMemory,
            IndexEvidence::Exact(exact_rs.clone()),
            Some(CoalesceConfig::nvme()),
            1_048_576,
        )?;
    assert_eq!(out_exact, vec![7_770]);
    assert_eq!(calls_exact, 1);
    assert_eq!(
        k_gets_exact, 0,
        "IndexEvidence::Exact on unprojected filter column must issue ZERO filter physical GETs!"
    );
    assert_eq!(k_decodes_exact, 0);
    assert_eq!(p_decodes_exact, 1);

    // 3. Two-factor `EvidenceCost::RequiresIo` ROI gate:
    //    a) ACCEPTED on S3 (`CoalesceConfig::object_store()`): `estimated_bytes = 50 KiB`,
    //       `est_k_leaf_bytes = 2 MiB` (`ratio = 0.024 <= 0.20` AND `2 MiB >= 1 MiB`)!
    let (out_s3_ok, calls_s3_ok, k_gets_s3_ok, k_decodes_s3_ok, _) = run_indexed_scan_case(
        IoLimits::default(),
        EvidenceCost::RequiresIo {
            estimated_bytes: 50 * 1_024,
        },
        IndexEvidence::Exact(exact_rs.clone()),
        Some(CoalesceConfig::object_store()),
        2 * 1_048_576,
    )?;
    assert_eq!(out_s3_ok, vec![7_770]);
    assert_eq!(
        calls_s3_ok, 1,
        "S3 ROI gate must ACCEPT 50 KiB / 2 MiB (2.4% <= 20% and >= 1 MiB)"
    );
    assert_eq!(k_gets_s3_ok, 0);
    assert_eq!(k_decodes_s3_ok, 0);

    //    b) REJECTED by byte ratio (`> 0.20`): `estimated_bytes = 600 KiB`, `est_k_leaf_bytes = 2 MiB`
    //       (`ratio = 0.29 > 0.20`) -> `eval_index` is NOT called (`calls == 0`), scan falls back to leaf filter!
    let (out_ratio_no, calls_ratio_no, k_gets_ratio_no, k_decodes_ratio_no, _) =
        run_indexed_scan_case(
            IoLimits::default(),
            EvidenceCost::RequiresIo {
                estimated_bytes: 600 * 1_024,
            },
            IndexEvidence::Exact(exact_rs.clone()),
            Some(CoalesceConfig::object_store()),
            2 * 1_048_576,
        )?;
    assert_eq!(out_ratio_no, vec![7_770]);
    assert_eq!(
        calls_ratio_no, 0,
        "ROI gate must SKIP RequiresIo when estimated_bytes / est_leaf_bytes > 0.20!"
    );
    assert!(k_gets_ratio_no >= 1);
    assert!(k_decodes_ratio_no >= 1);

    //    c) REJECTED on serial S3 by minimum leaf floor (`est_k_leaf_bytes = 512 KiB < 1 MiB` when object-store
    //       coalescing `max_gap_bytes >= 256 KiB` is active — both `CoalesceConfig::object_store()` `1 MiB`
    //       and BDP-calibrated `256 KiB / 64 KiB`), even though `32 KiB / 512 KiB = 6.25% <= 20%` —
    //       AND ACCEPTED on NVMe (`CoalesceConfig::nvme()`, `max_gap_bytes < 256 KiB`)!
    let (out_s3_small, calls_s3_small, k_gets_s3_small, k_decodes_s3_small, _) =
        run_indexed_scan_case(
            IoLimits::new(0, 1),
            EvidenceCost::RequiresIo {
                estimated_bytes: 32 * 1_024,
            },
            IndexEvidence::Exact(exact_rs.clone()),
            Some(CoalesceConfig::object_store()),
            512 * 1_024,
        )?;
    assert_eq!(out_s3_small, vec![7_770]);
    assert_eq!(
        calls_s3_small, 0,
        "S3 high-latency RTT floor must SKIP RequiresIo when est_leaf_bytes < 1 MiB!"
    );
    assert!(k_gets_s3_small >= 1);
    assert!(k_decodes_s3_small >= 1);

    let (out_s3_256k, calls_s3_256k, k_gets_s3_256k, k_decodes_s3_256k, _) = run_indexed_scan_case(
        IoLimits::new(0, 1),
        EvidenceCost::RequiresIo {
            estimated_bytes: 32 * 1_024,
        },
        IndexEvidence::Exact(exact_rs.clone()),
        Some(
            CoalesceConfig::new(256 * 1_024, 16 * 1_048_576)
                .with_unconditional_gap_bytes(64 * 1_024),
        ),
        512 * 1_024,
    )?;
    assert_eq!(out_s3_256k, vec![7_770]);
    assert_eq!(
        calls_s3_256k, 0,
        "S3 256 KiB / 64 KiB coalescing must also enforce est_leaf_bytes >= 1 MiB RTT floor!"
    );
    assert!(k_gets_s3_256k >= 1);
    assert!(k_decodes_s3_256k >= 1);

    // Give the same remote query a spare dispatch slot. The exact response
    // arrives inline, so the offered filter read must never reach the host.
    let (concurrent, calls, gets, decodes, _) = run_indexed_scan_case(
        IoLimits::new(0, 2),
        EvidenceCost::RequiresIo {
            estimated_bytes: 32 * 1_024,
        },
        IndexEvidence::Exact(exact_rs.clone()),
        Some(CoalesceConfig::object_store()),
        512 * 1_024,
    )?;
    assert_eq!(concurrent, out_s3_small);
    assert_eq!((calls, gets, decodes), (1, 0, 0));

    let (out_nvme_small, calls_nvme_small, k_gets_nvme_small, k_decodes_nvme_small, _) =
        run_indexed_scan_case(
            IoLimits::default(),
            EvidenceCost::RequiresIo {
                estimated_bytes: 32 * 1_024,
            },
            IndexEvidence::Exact(exact_rs),
            Some(CoalesceConfig::nvme()),
            512 * 1_024,
        )?;
    assert_eq!(out_nvme_small, vec![7_770]);
    assert_eq!(
        calls_nvme_small, 1,
        "NVMe must ACCEPT 32 KiB / 512 KiB (6.25% <= 20%, no high-latency S3 floor)!"
    );
    assert_eq!(k_gets_nvme_small, 0);
    assert_eq!(k_decodes_nvme_small, 0);

    Ok(())
}

// ============================================================================
// `#541` & `#542` Correctness Regressions:
// 1. Multi-child `Plan::Concat`, bare `Plan::Leaf`, and `Plan::AsyncLeaf` NEVER skip filter conjuncts!
// 2. Async `DeleteSource::fetch_deleted` (`Poll::Pending` -> `ScanWorkerProgress::Blocked`) excludes deleted
//    rows, and failing / 0-I/O `DeleteSource` fails closed with `Err` and emits 0 rows!
// 3. `ZoneStats::bind_stat_array` for `IsConstant` preserves 3VL `None` (`NULL`) when unknown!
// ============================================================================

#[derive(Debug)]
struct AsyncIoDeleteSource {
    object: ObjectId,
    deleted: RowSet,
}

impl scandal::plan::DeleteSource for AsyncIoDeleteSource {
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        let out = surviving.intersect(&self.deleted);
        let target = ReadTarget::new(self.object, ByteRead::range(0, 64));
        let mut builder = scandal::io::ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        let batch = io.submit_batch(builder, FetchPriority::Normal);

        Box::pin(async move {
            let _read = batch.wait().await?;
            Ok(out)
        })
    }
}

#[derive(Debug)]
struct FailingDeleteSource;

impl scandal::plan::DeleteSource for FailingDeleteSource {
    fn fetch_deleted<'a>(
        &'a self,
        _surviving: &'a RowSet,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async { vortex_bail!("Simulated Puffin DV corrupt footer error") })
    }
}

#[derive(Debug)]
struct ZeroIoPendingDeleteSource;

impl scandal::plan::DeleteSource for ZeroIoPendingDeleteSource {
    fn fetch_deleted<'a>(
        &'a self,
        _surviving: &'a RowSet,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(futures::future::pending())
    }
}

#[derive(Debug)]
struct AsyncStructLeaf {
    object: ObjectId,
    array: ArrayRef,
}

impl scandal::plan::AsyncLeafNode for AsyncStructLeaf {
    fn row_count(&self) -> u64 {
        u64::try_from(self.array.len()).unwrap_or(0)
    }

    fn dtype(&self) -> &DType {
        self.array.dtype()
    }

    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        _masks: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        let rows = rows.clone();
        let arr = self.array.clone();
        let target = ReadTarget::new(self.object, ByteRead::range(0, 64));
        let mut builder = scandal::io::ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        let batch = io.submit_batch(builder, FetchPriority::Normal);

        Box::pin(async move {
            let _read = batch.wait().await?;
            let n = u64::try_from(arr.len()).unwrap_or(0);
            if rows.len() == n {
                return Ok(arr);
            }
            let Some(mask) = rows.slice_to_mask(0..n) else {
                return arr.slice(0..0);
            };
            arr.filter(mask)
        })
    }
}

#[test]
fn multi_child_concat_bare_leaf_and_async_leaf_never_skip_filter_conjuncts() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();

    // A stored delete mask wraps the two children. Each surviving child must
    // still apply the residual predicate WHERE x > 15.
    let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj = sched.register(ObjectSpec::new(
        ObjectIdentity::named("mem://concat_morsel"),
        4_096,
        None,
        Some(4_096),
    ));
    let struct_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "pay"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let (c0_x, _, _) = IoBackedLeaf::new(
        obj,
        0..64,
        PrimitiveArray::from_iter([10_i64, 20]).into_array(),
    );
    let (c0_p, _, _) = IoBackedLeaf::new(
        obj,
        64..128,
        PrimitiveArray::from_iter([100_i64, 200]).into_array(),
    );
    let (c1_x, _, _) = IoBackedLeaf::new(
        obj,
        128..192,
        PrimitiveArray::from_iter([5_i64, 30]).into_array(),
    );
    let (c1_p, _, _) = IoBackedLeaf::new(
        obj,
        192..256,
        PrimitiveArray::from_iter([50_i64, 300]).into_array(),
    );

    let ch0 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecTable {
            dtype: struct_dt.clone(),
            cols: vec![c0_x, c0_p],
        }),
    });
    let ch1 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecTable {
            dtype: struct_dt.clone(),
            cols: vec![c1_x, c1_p],
        }),
    });
    let concat_plan = Plan::from_partitions(struct_dt.clone(), vec![ch0, ch1]);
    // Traversal must propagate visibility across the partition boundary.
    let wrapped_concat = Arc::new(Plan::deleted(
        concat_plan,
        Arc::new(scandal::split::ResolvedDeleteSource::new(RowSet::empty())),
    ));

    let pred_concat = gt(col("x"), lit(15_i64)).bind(&struct_dt)?;
    let request_concat = ScanRequest::project_columns(
        &struct_dt,
        Some(pred_concat),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan_concat = Scan::open_with_scheduler(
        wrapped_concat,
        request_concat,
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    let (batches_concat, _) = drive_scan(&scan_concat, &sched)?;
    let mut got_concat = Vec::new();
    for b in batches_concat {
        let st = b.execute::<StructArray>(&mut ctx)?;
        got_concat.extend_from_slice(
            st.unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
        );
    }
    assert_eq!(
        got_concat,
        vec![200, 300],
        "A partitioned plan must preserve residual predicates"
    );

    // 2. Bare `Plan::Leaf` (both primitive root AND `DType::Struct` root with 2-column predicate `x > y`):
    let prim_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let (bare_prim, _, _) = IoBackedLeaf::new(
        obj,
        256..320,
        PrimitiveArray::from_iter([5_i64, 15, 25, 35]).into_array(),
    );
    let pred_prim = gt(scandal::plan::root(), lit(20_i64)).bind(&prim_dt)?;
    let request_prim = ScanRequest::new(Some(pred_prim), Emit::project_all(&prim_dt));
    let scan_prim = Scan::open_with_scheduler(
        bare_prim,
        request_prim,
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    let (batches_prim, _) = drive_scan(&scan_prim, &sched)?;
    let mut got_prim = Vec::new();
    for b in batches_prim {
        got_prim.extend_from_slice(b.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>());
    }
    assert_eq!(got_prim, vec![25, 35]);

    let bare_struct_arr = StructArray::try_new(
        FieldNames::from(["x", "pay"]),
        vec![
            PrimitiveArray::from_iter([10_i64, 40, 20, 50]).into_array(),
            PrimitiveArray::from_iter([30_i64, 25, 20, 10]).into_array(),
        ],
        4,
        Validity::NonNullable,
    )?
    .into_array();
    let (bare_struct_leaf, _, _) = IoBackedLeaf::new(obj, 320..384, bare_struct_arr);
    let pred_bare_st = gt(col("x"), col("pay")).bind(&struct_dt)?;
    let request_bare_st = ScanRequest::project_columns(
        &struct_dt,
        Some(pred_bare_st),
        ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
    )?;
    let scan_bare_st = Scan::open_with_scheduler(
        bare_struct_leaf,
        request_bare_st,
        Arc::clone(&sched),
        ScanOrder::RowOrdered,
    )?;
    let (batches_bare_st, _) = drive_scan(&scan_bare_st, &sched)?;
    let mut got_bare_st = Vec::new();
    for b in batches_bare_st {
        let st = b.execute::<StructArray>(&mut ctx)?;
        got_bare_st.extend_from_slice(
            st.unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
        );
    }
    assert_eq!(
        got_bare_st,
        vec![40, 50],
        "Bare Plan::Leaf with DType::Struct MUST enforce filter conjuncts!"
    );

    // 3. `Plan::AsyncLeaf` (async `AsyncLeafNode::execute` yielding `Poll::Pending` on poll #1!) with `WHERE x > 15`:
    let async_leaf_arr = StructArray::try_new(
        FieldNames::from(["x", "pay"]),
        vec![
            PrimitiveArray::from_iter([8_i64, 18, 12, 28]).into_array(),
            PrimitiveArray::from_iter([80_i64, 180, 120, 280]).into_array(),
        ],
        4,
        Validity::NonNullable,
    )?
    .into_array();
    let sched_async_leaf = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_async_leaf = sched_async_leaf.register(ObjectSpec::new(
        ObjectIdentity::named("mem://async_leaf"),
        4_096,
        None,
        Some(4_096),
    ));
    let async_leaf_plan = Arc::new(Plan::AsyncLeaf(Arc::new(AsyncStructLeaf {
        object: obj_async_leaf,
        array: async_leaf_arr,
    })));
    let pred_async_leaf = gt(col("x"), lit(15_i64)).bind(&struct_dt)?;
    let request_async_leaf = ScanRequest::project_columns(
        &struct_dt,
        Some(pred_async_leaf),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan_async_leaf = Scan::open_with_scheduler(
        async_leaf_plan,
        request_async_leaf,
        Arc::clone(&sched_async_leaf),
        ScanOrder::RowOrdered,
    )?;
    let (batches_async_leaf, _) = drive_scan(&scan_async_leaf, &sched_async_leaf)?;
    let mut got_async_leaf = Vec::new();
    for b in batches_async_leaf {
        let st = b.execute::<StructArray>(&mut ctx)?;
        got_async_leaf.extend_from_slice(
            st.unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
        );
    }
    assert_eq!(
        got_async_leaf,
        vec![180, 280],
        "Async Plan::AsyncLeaf MUST resume from Poll::Pending AND strictly enforce filter conjuncts!"
    );

    Ok(())
}

#[test]
fn async_and_failing_delete_source_never_drop_deletes_or_errors() -> VortexResult<()> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let prim_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
    let request = ScanRequest::new(None, Emit::project_all(&prim_dt));

    // 1. Async `DeleteSource` (`Poll::Pending` on poll #1 until `IoScheduler` completes DV fetch,
    //    then returns deleted rows `{1, 3}`) — exercise both single and nested delete wrappers.
    let sched1 = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_data = sched1.register(ObjectSpec::new(
        ObjectIdentity::named("mem://del_data"),
        4_096,
        None,
        Some(4_096),
    ));
    let obj_dv1 = sched1.register(ObjectSpec::new(
        ObjectIdentity::named("mem://puffin_dv_subtree"),
        4_096,
        None,
        Some(4_096),
    ));
    let obj_dv2 = sched1.register(ObjectSpec::new(
        ObjectIdentity::named("mem://puffin_dv_morsel"),
        4_096,
        None,
        Some(4_096),
    ));
    let (leaf1, _, _) = IoBackedLeaf::new(
        obj_data,
        0..64,
        PrimitiveArray::from_iter([100_i64, 200, 300, 400, 500]).into_array(),
    );
    let inner_del = Arc::new(Plan::deleted(
        leaf1,
        Arc::new(AsyncIoDeleteSource {
            object: obj_dv2,
            deleted: RowSet::from_range(3..4),
        }),
    ));
    let outer_del = Arc::new(Plan::deleted(
        inner_del,
        Arc::new(AsyncIoDeleteSource {
            object: obj_dv1,
            deleted: RowSet::from_range(1..2),
        }),
    ));
    let scan_ok = Scan::open_with_scheduler(
        outer_del,
        request.clone(),
        Arc::clone(&sched1),
        ScanOrder::RowOrdered,
    )?;
    let (batches_ok, _) = drive_scan(&scan_ok, &sched1)?;
    let mut got_ok = Vec::new();
    for b in batches_ok {
        got_ok.extend_from_slice(b.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>());
    }
    assert_eq!(
        got_ok,
        vec![100, 300, 500],
        "Async DeleteSource under both wrapper arrangements MUST exclude deleted rows 1 and 3!"
    );

    // 2. Failing `DeleteSource` (`Poll::Ready(Err)`) -> MUST return `Err` and emit 0 rows!
    let (leaf_fail, _, _) = IoBackedLeaf::new(
        obj_data,
        64..128,
        PrimitiveArray::from_iter([1_i64, 2, 3]).into_array(),
    );
    let fail_plan = Arc::new(Plan::deleted(leaf_fail, Arc::new(FailingDeleteSource)));
    let scan_fail = Scan::open_with_scheduler(
        fail_plan,
        request.clone(),
        Arc::clone(&sched1),
        ScanOrder::RowOrdered,
    )?;
    let mut w_fail = scan_fail.worker();
    let mut emitted_before_err = 0usize;
    let mut saw_err = false;
    for _ in 1..64_u64 {
        match w_fail.step() {
            Ok(ScanWorkerProgress::Compute(work)) => w_fail.complete(work.execute())?,
            Ok(ScanWorkerProgress::Batch(b)) => emitted_before_err += b.len(),
            Ok(ScanWorkerProgress::Done) => break,
            Ok(ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_)) => {}
            Err(e) => {
                assert!(e.to_string().contains("Puffin DV corrupt footer"));
                saw_err = true;
                break;
            }
        }
    }
    assert!(saw_err, "Failing DeleteSource MUST return Err!");
    assert_eq!(
        emitted_before_err, 0,
        "Failing DeleteSource MUST emit 0 rows!"
    );

    // 3. Sans-IO violation (`Poll::Pending` with 0 I/O submitted/in-flight) -> MUST fail closed with `Err`!
    let sched_zero = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_zero = sched_zero.register(ObjectSpec::new(
        ObjectIdentity::named("mem://zero_io_del"),
        4_096,
        None,
        Some(4_096),
    ));
    let (leaf_zero, _, _) = IoBackedLeaf::new(
        obj_zero,
        0..64,
        PrimitiveArray::from_iter([1_i64, 2]).into_array(),
    );
    let zero_plan = Arc::new(Plan::deleted(
        leaf_zero,
        Arc::new(ZeroIoPendingDeleteSource),
    ));
    let scan_zero =
        Scan::open_with_scheduler(zero_plan, request, sched_zero, ScanOrder::RowOrdered)?;
    let mut w_zero = scan_zero.worker();
    let err_zero = w_zero
        .step()
        .expect_err("Zero-I/O Pending DeleteSource must fail closed!");
    assert!(err_zero.to_string().contains("zero I/O submitted"));

    Ok(())
}

#[test]
fn is_constant_stat_array_preserves_three_valued_null_when_unknown() -> VortexResult<()> {
    use scandal::compile::ZoneStats;
    use scandal::plan::{AggregateEmptyOptions, AggregateFnVTableExt};
    use vortex_array::aggregate_fn::fns::is_constant::IsConstant;
    use vortex_array::scalar::Scalar;

    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let zones = vec![
        // Zone 0: exact constant (`min == max == 42, null_count == 0, nan_count == 0, is_exact == true`) -> `Some(true)`
        Some(ZoneStats {
            min: Some(Scalar::from(42_i64)),
            max: Some(Scalar::from(42_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        // Zone 1: exact distinct (`min == 10 != max == 20, is_exact == true`) -> `Some(false)`
        Some(ZoneStats {
            min: Some(Scalar::from(10_i64)),
            max: Some(Scalar::from(20_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        }),
        // Zone 2: inexact truncated bounds -> MUST be `None` (3VL `NULL`), NEVER `Some(false)`!
        Some(ZoneStats {
            min: Some(Scalar::from(10_i64)),
            max: Some(Scalar::from(20_i64)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: false,
        }),
        // Zone 3: `min == max == 42` with unknown `null_count: None` -> MUST be `None` (3VL `NULL`)!
        Some(ZoneStats {
            min: Some(Scalar::from(42_i64)),
            max: Some(Scalar::from(42_i64)),
            null_count: None,
            nan_count: Some(0),
            is_exact: true,
        }),
    ];
    let bounds = ZoneBounds::Ragged(Arc::from([0..10, 10..20, 20..30, 30..40]));
    let agg = IsConstant.bind(AggregateEmptyOptions);
    let col_dt = DType::Primitive(PType::I64, Nullability::Nullable);
    let bool_dt = DType::Bool(Nullability::Nullable);

    let arr = ZoneStats::bind_stat_array(&zones, &bounds, &col_dt, &agg, &bool_dt)?
        .expect("IsConstant stat array");
    assert_eq!(
        arr.execute_scalar(0, &mut ctx)?,
        Scalar::bool(true, Nullability::Nullable)
    );
    assert_eq!(
        arr.execute_scalar(1, &mut ctx)?,
        Scalar::bool(false, Nullability::Nullable)
    );
    assert!(
        arr.execute_scalar(2, &mut ctx)?.is_null(),
        "Inexact zone IsConstant must be NULL!"
    );
    assert!(
        arr.execute_scalar(3, &mut ctx)?.is_null(),
        "Unknown null_count with min==max IsConstant must be NULL!"
    );
    Ok(())
}

#[test]
fn packed_root_survives_the_last_filter_for_a_different_projected_field() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let object = scheduler.register(ObjectSpec::new(
        ObjectIdentity::unique("packed"),
        64,
        None,
        Some(64),
    ));
    let array = StructArray::try_new(
        FieldNames::from(["x", "pay"]),
        vec![
            PrimitiveArray::from_iter([1_i64, 2, 3]).into_array(),
            PrimitiveArray::from_iter([30_i64, 25, 20]).into_array(),
        ],
        3,
        Validity::NonNullable,
    )?
    .into_array();
    let filter =
        and(not_eq(col("x"), lit(4_i64)), not_eq(col("x"), lit(5_i64))).bind(array.dtype())?;
    let request = ScanRequest::project_columns(
        array.dtype(),
        Some(filter),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let (plan, _, decodes) = IoBackedLeaf::new(object, 0..64, array);
    let scan =
        Scan::open_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::RowOrdered)?;
    let (batches, ranges) = drive_scan(&scan, &scheduler)?;
    assert_eq!(ranges, vec![0..64]);
    assert_eq!(decodes.load(Ordering::Relaxed), 1);
    assert_eq!(batches.len(), 1);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let output = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    let pay = output
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(pay.as_slice::<i64>(), &[30, 25, 20]);
    Ok(())
}
