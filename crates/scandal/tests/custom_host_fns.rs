//! End-to-end validation of the Property-Driven Host `ScalarFn` / `AggregateFn` seam:
//! 1. `DuckDbCheckedDiv`: fallible (`is_infallible() == false`) -> rejected from `Plan::Dict`
//!    pushdown (`R5`), avoiding spurious divide-by-zero on unreferenced dictionary entries while
//!    still surfacing runtime errors on live zero-divisor rows.
//! 2. `ClickHouseAsciiLowerEq`: null-strict + infallible -> pushed onto `Plan::Dict::values`
//!    with **0 `codes` I/O** on `all_false` dictionaries, single-$D$ evaluation on selective
//!    dictionaries (preserving `NULL` codes -> `false`), plus monotonic ASCII case-envelope
//!    `stat_falsify` and exact-constant `stat_satisfy`.
//! 3. `DuckDbTotalOrderMax`: `AggFloatOrder::TotalOrderNaNHigh` -> 0-I/O zone folding when
//!    `nan_count == Some(0)` and automatic per-zone leaf-decode fallback when `nan_count == None`.

use std::any::Any;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use futures::future::BoxFuture;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

use scandal::compile::{
    AggFloatOrder, AggKind, AggregateFnProperties, Blueprint, CompareMode, CompareOp,
    CustomAggAccumulator, DictPushdownCompiler, DictPushdownEligibility, IneligibleReason,
    PredicateExpr, ScalarFnProperties, ZoneStats,
};
use scandal::io::{
    ByteRead, IoIntent, IoLimits, IoRequest, IoRequestId, IoScheduler, ObjectId, ObjectIdentity,
    ObjectSpec, PhysicalRead, Priority, ReadResult, ReadTarget,
};
use scandal::plan::{
    AggOp, AggSpec, ColMask, EvalCx, FieldId, FieldTable, IoCx, LeafNode, Plan, ReadBuffers,
    RowSet, RowSpace, ShareId, StatExpr, Summary, ZoneBounds, ZoneMask, ZoneSource,
};
use scandal::scan::{OrderMode, Progress, Scan};

fn make_exec_ctx() -> ExecutionCtx {
    ExecutionCtx::new(vortex_session::VortexSession::empty())
}

// ============================================================================
// 1. Host Fn #1: `DuckDbCheckedDiv` (`dividend / col > threshold`)
//    - `is_null_strict() == true`
//    - `is_infallible()  == false` (checked division errors on `denom == 0`!)
// ============================================================================

#[derive(Debug)]
struct DuckDbCheckedDiv {
    dividend: i64,
    gt_threshold: i64,
}

impl ScalarFnProperties for DuckDbCheckedDiv {
    fn name(&self) -> &str {
        "duckdb.checked_div_gt"
    }

    fn is_null_strict(&self) -> bool {
        true
    }

    fn is_infallible(&self) -> bool {
        false
    }

    fn eval(&self, cols: &[ArrayRef], len: usize) -> VortexResult<ArrayRef> {
        let [col] = cols else {
            vortex_bail!("duckdb.checked_div_gt expects 1 column, got {}", cols.len());
        };
        vortex_ensure!(col.len() == len, "length mismatch in duckdb.checked_div_gt");
        let mut ctx = make_exec_ctx();
        let valid_mask = col.validity()?.execute_mask(len, &mut ctx)?;
        let prim = col.clone().execute::<PrimitiveArray>(&mut ctx)?;
        let denom_slice = prim.as_slice::<i64>();

        let mut out_bits = BitBufferMut::with_capacity(len);
        let mut valid_bits = BitBufferMut::with_capacity(len);
        let mut any_null = false;

        for (idx, &denom) in denom_slice.iter().enumerate() {
            if !valid_mask.value(idx) {
                any_null = true;
                out_bits.append(false);
                valid_bits.append(false);
                continue;
            }
            let quot = self.dividend.checked_div(denom).ok_or_else(|| {
                vortex_err!("DuckDB Division by zero (dividend={})", self.dividend)
            })?;
            out_bits.append(quot > self.gt_threshold);
            valid_bits.append(true);
        }

        let validity = if any_null {
            Validity::from(valid_bits.freeze())
        } else {
            Validity::NonNullable
        };
        Ok(BoolArray::new(out_bits.freeze(), validity).into_array())
    }
}

/// Non-null-strict companion (`COALESCE(col, 0) == target`) verifying `NotNullStrict` rejection.
#[derive(Debug)]
struct CoalesceZeroEq(i64);

impl ScalarFnProperties for CoalesceZeroEq {
    fn name(&self) -> &str {
        "host.coalesce_zero_eq"
    }

    fn is_null_strict(&self) -> bool {
        false
    }

    fn is_infallible(&self) -> bool {
        true
    }

    fn eval(&self, cols: &[ArrayRef], len: usize) -> VortexResult<ArrayRef> {
        let [col] = cols else {
            vortex_bail!("expected 1 col");
        };
        let mut ctx = make_exec_ctx();
        let valid_mask = col.validity()?.execute_mask(len, &mut ctx)?;
        let prim = col.clone().execute::<PrimitiveArray>(&mut ctx)?;
        let vals = prim.as_slice::<i64>();
        let mut bits = BitBufferMut::with_capacity(len);
        for (i, &v) in vals.iter().enumerate() {
            let effective = if valid_mask.value(i) { v } else { 0 };
            bits.append(effective == self.0);
        }
        Ok(BoolArray::new(bits.freeze(), Validity::NonNullable).into_array())
    }
}

// ============================================================================
// 2. Host Fn #2: `ClickHouseAsciiLowerEq` (`lowerUTF8(col) == needle_lower`)
//    - `is_null_strict() == true`
//    - `is_infallible()  == true`
//    - `stat_falsify`: ASCII case envelope `[needle.to_ascii_uppercase(), needle.to_ascii_lowercase()]`
//    - `stat_satisfy`: `ExactConstant` case-insensitive equality
// ============================================================================

#[derive(Debug)]
struct ClickHouseAsciiLowerEq {
    needle_lower: String,
    needle_upper: String,
    eval_calls: AtomicUsize,
    eval_rows: AtomicUsize,
}

impl ClickHouseAsciiLowerEq {
    fn new(needle: &str) -> Arc<Self> {
        let needle_lower = needle.to_ascii_lowercase();
        let needle_upper = needle_lower.to_ascii_uppercase();
        Arc::new(Self {
            needle_lower,
            needle_upper,
            eval_calls: AtomicUsize::new(0),
            eval_rows: AtomicUsize::new(0),
        })
    }
}

impl ScalarFnProperties for ClickHouseAsciiLowerEq {
    fn name(&self) -> &str {
        "clickhouse.ascii_lower_eq"
    }

    fn is_null_strict(&self) -> bool {
        true
    }

    fn is_infallible(&self) -> bool {
        true
    }

    fn stat_falsify(&self, stats: &ZoneStats) -> Option<bool> {
        if stats.is_exact_constant()
            && let Some(val) = &stats.min
            && let Some(utf8) = val.as_utf8_opt()
            && let Some(s) = utf8.value()
        {
            return Some(!s.as_str().eq_ignore_ascii_case(&self.needle_lower));
        }
        let (Some(min_sc), Some(max_sc)) = (&stats.min, &stats.max) else {
            return None;
        };
        let min_str = min_sc.as_utf8_opt()?.value()?;
        let max_str = max_sc.as_utf8_opt()?.value()?;
        // Every ASCII-case variant `s` of `needle_lower` satisfies `needle_upper <= s <= needle_lower`
        // in unsigned UTF-8 byte order (`0x41..=0x5A` < `0x61..=0x7A`).
        if min_str.as_str() > self.needle_lower.as_str()
            || max_str.as_str() < self.needle_upper.as_str()
        {
            Some(true)
        } else {
            Some(false)
        }
    }

    fn stat_satisfy(&self, stats: &ZoneStats) -> Option<bool> {
        if !stats.is_exact_constant() {
            return Some(false);
        }
        let val = stats.min.as_ref()?;
        let s = val.as_utf8_opt()?.value()?;
        Some(s.as_str().eq_ignore_ascii_case(&self.needle_lower))
    }

    fn eval(&self, cols: &[ArrayRef], len: usize) -> VortexResult<ArrayRef> {
        let [col] = cols else {
            vortex_bail!(
                "clickhouse.ascii_lower_eq expects 1 column, got {}",
                cols.len()
            );
        };
        self.eval_calls.fetch_add(1, Ordering::Relaxed);
        self.eval_rows.fetch_add(len, Ordering::Relaxed);

        let mut ctx = make_exec_ctx();
        let valid_mask = col.validity()?.execute_mask(len, &mut ctx)?;
        let vbv = col.clone().execute::<VarBinViewArray>(&mut ctx)?;
        let mut bits = BitBufferMut::with_capacity(len);
        for idx in 0..len {
            if valid_mask.value(idx) {
                let raw = vbv.bytes_at(idx);
                let matched = raw
                    .as_slice()
                    .eq_ignore_ascii_case(self.needle_lower.as_bytes());
                bits.append(matched);
            } else {
                bits.append(false);
            }
        }
        Ok(BoolArray::new(bits.freeze(), col.validity()?).into_array())
    }
}

// ============================================================================
// 3. Host Fn #3: `DuckDbTotalOrderMax` (`TotalOrderNaNHigh`: `NaN > +Inf > +0.0 > -0.0 > -Inf`)
//    - 0-I/O when `stats.is_exact && stats.nan_count == Some(0)`
//    - Automatic fallback (`Summary::Fallback`) when `stats.nan_count == None` (or `> 0`)
// ============================================================================

#[derive(Clone, Debug, Default)]
struct DuckDbTotalOrderMaxAcc {
    best: Option<f64>,
}

impl DuckDbTotalOrderMaxAcc {
    fn observe(&mut self, val: f64) {
        self.best = Some(match self.best {
            None => val,
            Some(cur) => {
                if val.total_cmp(&cur).is_gt() {
                    val
                } else {
                    cur
                }
            }
        });
    }
}

impl CustomAggAccumulator for DuckDbTotalOrderMaxAcc {
    fn clone_box(&self) -> Box<dyn CustomAggAccumulator> {
        Box::new(self.clone())
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn can_fold_summary(&self, summary: &Summary) -> bool {
        match summary {
            Summary::ExactCount(0) => true,
            Summary::Scalar(s) => s
                .as_primitive_opt()
                .and_then(|p| match p.pvalue() {
                    Some(PValue::F64(_)) => Some(()),
                    Some(PValue::F32(_)) => Some(()),
                    _ => None,
                })
                .is_some(),
            _ => false,
        }
    }

    fn fold_summary(&mut self, summary: &Summary) -> bool {
        match summary {
            Summary::ExactCount(0) => true,
            Summary::Scalar(s) => {
                let Some(prim) = s.as_primitive_opt() else {
                    return false;
                };
                match prim.pvalue() {
                    Some(PValue::F64(v)) => {
                        self.observe(v);
                        true
                    }
                    Some(PValue::F32(v)) => {
                        self.observe(f64::from(v));
                        true
                    }
                    _ => false,
                }
            }
            _ => false,
        }
    }

    fn update_batch(&mut self, col: &ArrayRef) -> VortexResult<()> {
        let mut ctx = make_exec_ctx();
        let len = col.len();
        let valid_mask = col.validity()?.execute_mask(len, &mut ctx)?;
        let prim = col.clone().execute::<PrimitiveArray>(&mut ctx)?;
        let vals = prim.as_slice::<f64>();
        for (idx, &v) in vals.iter().enumerate() {
            if valid_mask.value(idx) {
                self.observe(v);
            }
        }
        Ok(())
    }

    fn merge(&mut self, other: &dyn CustomAggAccumulator) {
        if let Some(rhs) = other.as_any().downcast_ref::<Self>()
            && let Some(v) = rhs.best
        {
            self.observe(v);
        }
    }

    fn evaluate(&self) -> Scalar {
        match self.best {
            Some(v) => Scalar::primitive(v, Nullability::Nullable),
            None => Scalar::null(DType::Primitive(PType::F64, Nullability::Nullable)),
        }
    }
}

#[derive(Debug)]
struct DuckDbTotalOrderMax;

impl AggregateFnProperties for DuckDbTotalOrderMax {
    fn name(&self) -> &str {
        "duckdb.total_order_max"
    }

    fn float_order(&self) -> AggFloatOrder {
        AggFloatOrder::TotalOrderNaNHigh
    }

    fn can_answer_from_stats(&self, stats: &ZoneStats, row_count: u64) -> Summary {
        if row_count == 0 || stats.null_count == Some(row_count) {
            return Summary::ExactCount(0);
        }
        // Under `TotalOrderNaNHigh`, `NaN > +Inf > finite`: `stats.max` is ONLY sound when
        // `stats.is_exact` AND `stats.nan_count == Some(0)`! When `nan_count == None`,
        // an unseen `NaN` in leaf data would beat `stats.max`, so we MUST fall back!
        if stats.is_exact
            && stats.nan_count == Some(0)
            && let Some(max_sc) = &stats.max
        {
            return Summary::Scalar(max_sc.clone());
        }
        Summary::Fallback
    }

    fn create_accumulator(&self) -> Box<dyn CustomAggAccumulator> {
        Box::new(DuckDbTotalOrderMaxAcc::default())
    }
}

// ============================================================================
// Sans-IO Tracked Test Fixtures (`IoBackedArrayLeaf`, `SimpleFieldTable`, `TestFloatZoneSource`)
// ============================================================================

#[derive(Debug)]
struct IoBackedArrayLeaf {
    object: ObjectId,
    offset: u64,
    len_bytes: u32,
    array: ArrayRef,
    reads_requested: Arc<AtomicUsize>,
    decodes_run: Arc<AtomicUsize>,
}

impl IoBackedArrayLeaf {
    fn new(
        object: ObjectId,
        offset: u64,
        array: ArrayRef,
    ) -> (Arc<Plan>, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let reads_requested = Arc::new(AtomicUsize::new(0));
        let decodes_run = Arc::new(AtomicUsize::new(0));
        let leaf = Self {
            object,
            offset,
            len_bytes: 64,
            array,
            reads_requested: Arc::clone(&reads_requested),
            decodes_run: Arc::clone(&decodes_run),
        };
        (
            Arc::new(Plan::Leaf(Arc::new(leaf))),
            reads_requested,
            decodes_run,
        )
    }
}

impl LeafNode for IoBackedArrayLeaf {
    fn row_count(&self) -> u64 {
        u64::try_from(self.array.len()).unwrap_or(0)
    }

    fn dtype(&self) -> &DType {
        self.array.dtype()
    }

    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        if rows.is_empty() {
            return;
        }
        self.reads_requested.fetch_add(1, Ordering::Relaxed);
        out.push(IoRequest {
            request_id: IoRequestId(0),
            target: ReadTarget::new(self.object, ByteRead::range(self.offset, self.len_bytes)),
            intent: IoIntent::Fetch(Priority::Demand),
        });
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        let target = ReadTarget::new(self.object, ByteRead::range(self.offset, self.len_bytes));
        vortex_ensure!(
            bufs.get(&target).is_some(),
            "IoBackedArrayLeaf missing ReadBuffer for {target:?}"
        );
        self.decodes_run.fetch_add(1, Ordering::Relaxed);
        let full_len = u64::try_from(self.array.len()).unwrap_or(0);
        if rows.len() == full_len {
            return Ok(self.array.clone());
        }
        let Some(mask) = rows.slice_to_mask(0..full_len) else {
            return self.array.slice(0..0);
        };
        self.array.filter(mask)
    }
}

#[derive(Debug)]
struct TwoColTable {
    dtype: DType,
    c0: Arc<Plan>,
    c1: Arc<Plan>,
}

impl FieldTable for TwoColTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, cols: &ColMask) -> VortexResult<Vec<(FieldId, Arc<Plan>)>> {
        let mut out = Vec::new();
        if cols.contains(FieldId(0)) {
            out.push((FieldId(0), Arc::clone(&self.c0)));
        }
        if cols.contains(FieldId(1)) {
            out.push((FieldId(1), Arc::clone(&self.c1)));
        }
        Ok(out)
    }
}

#[derive(Debug)]
struct TestFloatZoneSource {
    bounds: ZoneBounds,
    zones: Vec<(Range<u64>, ZoneStats)>,
}

impl ZoneSource for TestFloatZoneSource {
    fn zone_bounds(&self) -> ZoneBounds {
        self.bounds.clone()
    }

    fn eval_stat_expr(
        &self,
        _expr: &StatExpr,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ZoneMask>> {
        let n = self.zones.len();
        Box::pin(async move {
            Ok(ZoneMask {
                live: vec![true; n],
            })
        })
    }

    fn eval_aggregate(
        &self,
        agg: &AggSpec,
        live_zones: &ZoneMask,
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Vec<Summary>>> {
        let op = agg.op;
        let live = live_zones.live.clone();
        let zones = self.zones.clone();
        Box::pin(async move {
            let mut out = Vec::with_capacity(zones.len());
            for (idx, (range, st)) in zones.iter().enumerate() {
                if !live.get(idx).copied().unwrap_or(false) {
                    out.push(Summary::ExactCount(0));
                    continue;
                }
                let z_rows = range.end.saturating_sub(range.start);
                let s = match op {
                    AggOp::Count => match st.null_count {
                        Some(nc) if nc <= z_rows => Summary::ExactCount(z_rows - nc),
                        _ => Summary::Fallback,
                    },
                    // Matches `ParquetZoneSource` & `VortexFileZoneSource`: `Min`/`Max` summaries
                    // are emitted iff `st.is_exact && st.nan_count == Some(0)`.
                    AggOp::Min => {
                        if st.is_exact
                            && st.nan_count == Some(0)
                            && let Some(ref min) = st.min
                        {
                            Summary::Scalar(min.clone())
                        } else {
                            Summary::Fallback
                        }
                    }
                    AggOp::Max => {
                        if st.is_exact
                            && st.nan_count == Some(0)
                            && let Some(ref max) = st.max
                        {
                            Summary::Scalar(max.clone())
                        } else {
                            Summary::Fallback
                        }
                    }
                    AggOp::Sum => Summary::Fallback,
                };
                out.push(s);
            }
            Ok(out)
        })
    }
}

fn register_obj(scheduler: &IoScheduler, name: &'static str) -> ObjectId {
    scheduler.register(ObjectSpec::new(
        ObjectIdentity::named(name),
        4_096,
        None,
        None,
    ))
}

fn drive_scan_sans_io(
    scan: &Scan,
) -> VortexResult<(Vec<ArrayRef>, Vec<PhysicalRead>, Vec<Scalar>)> {
    let mut worker = scan.worker();
    let mut now_ns = 1_000_u64;
    let mut batches = Vec::new();
    let mut all_phys_reads = Vec::new();
    let mut scratch_reads = Vec::new();

    for _ in 0..64 {
        now_ns += 1_000;
        match worker.step(now_ns)? {
            Progress::Batch(arr) => batches.push(arr),
            Progress::Done => break,
            Progress::Yield | Progress::Blocked(_) => {}
        }
        scratch_reads.clear();
        scan.scheduler().take_reads(32, &mut scratch_reads);
        for pr in &scratch_reads {
            all_phys_reads.push(pr.clone());
            let byte_len = match pr.read {
                ByteRead::Range { len, .. } | ByteRead::Suffix { len } => {
                    usize::try_from(len).unwrap_or(0)
                }
            };
            scan.scheduler().complete(
                pr.id,
                Ok(ReadResult {
                    bytes: BufferHandle::new_host(ByteBuffer::from(Bytes::from(vec![
                        0_u8;
                        byte_len
                    ]))),
                    object_len: None,
                }),
            );
        }
    }

    let aggs = worker.agg_state().clone().finish();
    Ok((batches, all_phys_reads, aggs))
}

// ============================================================================
// Tests
// ============================================================================

#[test]
fn duckdb_checked_div_rejected_from_dict_pushdown_and_safe_on_unreferenced_zero() -> VortexResult<()>
{
    let checked_div: Arc<dyn ScalarFnProperties> = Arc::new(DuckDbCheckedDiv {
        dividend: 100,
        gt_threshold: 7,
    });

    // 1. Property-driven `DictPushdownCompiler` checks `is_null_strict() && is_infallible()`
    //    with ZERO hardcoded function IDs!
    let pred_div = PredicateExpr::CustomScalar {
        func: Arc::clone(&checked_div),
        cols: vec![FieldId(0)],
    };
    assert_eq!(
        DictPushdownCompiler::check(&pred_div),
        DictPushdownEligibility::Ineligible(IneligibleReason::Fallible)
    );

    let pred_not_null_strict = PredicateExpr::CustomScalar {
        func: Arc::new(CoalesceZeroEq(0)),
        cols: vec![FieldId(0)],
    };
    assert_eq!(
        DictPushdownCompiler::check(&pred_not_null_strict),
        DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict)
    );

    let pred_multi_col = PredicateExpr::CustomScalar {
        func: ClickHouseAsciiLowerEq::new("abc"),
        cols: vec![FieldId(0), FieldId(1)],
    };
    assert_eq!(
        DictPushdownCompiler::check(&pred_multi_col),
        DictPushdownEligibility::Ineligible(IneligibleReason::MultiColumn)
    );

    // 2. End-to-end `Plan::Dict` safety (`R5`): `dict.values` contains an unreferenced `0` at
    //    dictionary index `2` (`[10, 20, 0]`), while `codes` (`[0, 1, 0, 1]`) never references `2`.
    //    Because `DuckDbCheckedDiv` is rejected from `Dict` pushdown, `Scan` MUST NOT evaluate it
    //    on unreferenced `values[2] == 0` and succeeds cleanly returning rows `[0, 2]` (`100/10=10 > 7`)!
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_vals = register_obj(&scheduler, "mem://div_vals");
    let obj_codes = register_obj(&scheduler, "mem://div_codes");
    let obj_payload = register_obj(&scheduler, "mem://div_payload");

    let vals_arr = PrimitiveArray::from_iter([10_i64, 20, 0]).into_array();
    let safe_codes_arr = PrimitiveArray::from_iter([0_u32, 1, 0, 1]).into_array();
    let payload_arr = PrimitiveArray::from_iter([100_i64, 200, 300, 400]).into_array();

    let (vals_plan, _, _) = IoBackedArrayLeaf::new(obj_vals, 0, vals_arr.clone());
    let (codes_plan, _, _) = IoBackedArrayLeaf::new(obj_codes, 0, safe_codes_arr);
    let (payload_plan, _, _) = IoBackedArrayLeaf::new(obj_payload, 0, payload_arr);

    let dict_plan = Arc::new(Plan::Dict {
        codes: codes_plan,
        values: Arc::clone(&vals_plan),
        all_values_referenced: false,
        share_id: ShareId(1),
    });
    let struct_dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["denom", "payload"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let root_plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(TwoColTable {
            dtype: struct_dtype.clone(),
            c0: dict_plan,
            c1: payload_plan,
        }),
    });

    let bp = Arc::new(Blueprint::compile(
        Some(&pred_div),
        ColMask::from_indices(vec![FieldId(1)]),
        Vec::new(),
        RowSpace::Dense,
    ));
    let scan =
        Scan::open_with_scheduler(root_plan, Arc::clone(&bp), scheduler, OrderMode::RowOrdered);
    let (batches, _, _) = drive_scan_sans_io(&scan)?;
    assert_eq!(batches.len(), 1);
    let mut ctx = make_exec_ctx();
    let st = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    let out_payload = st
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(out_payload.as_slice::<i64>(), &[100_i64, 300]);

    // 3. Conversely, if a LIVE row in `codes` DOES reference `values[2] == 0`, `DuckDbCheckedDiv`
    //    must surface its division-by-zero error!
    let bad_sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let bad_vals_obj = register_obj(&bad_sched, "mem://bad_vals");
    let bad_codes_obj = register_obj(&bad_sched, "mem://bad_codes");
    let bad_pay_obj = register_obj(&bad_sched, "mem://bad_payload");
    let zero_codes_arr = PrimitiveArray::from_iter([0_u32, 2, 1, 0]).into_array();
    let (vals_plan2, _, _) = IoBackedArrayLeaf::new(bad_vals_obj, 0, vals_arr);
    let (zero_codes_plan, _, _) = IoBackedArrayLeaf::new(bad_codes_obj, 0, zero_codes_arr);
    let (payload_plan2, _, _) = IoBackedArrayLeaf::new(
        bad_pay_obj,
        0,
        PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array(),
    );
    let bad_root = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(TwoColTable {
            dtype: struct_dtype,
            c0: Arc::new(Plan::Dict {
                codes: zero_codes_plan,
                values: vals_plan2,
                all_values_referenced: false,
                share_id: ShareId(2),
            }),
            c1: payload_plan2,
        }),
    });
    let bad_scan = Scan::open_with_scheduler(bad_root, bp, bad_sched, OrderMode::RowOrdered);
    let err = drive_scan_sans_io(&bad_scan).expect_err("live denom == 0 must fail");
    assert!(
        err.to_string().contains("Division by zero"),
        "unexpected error: {err}"
    );
    Ok(())
}

#[test]
fn clickhouse_ascii_lower_eq_pushes_to_dict_values_with_zero_codes_io_on_all_false()
-> VortexResult<()> {
    // 1. `DictPushdownCompiler` marks `ClickHouseAsciiLowerEq` eligible (both standalone and composed).
    let ch_miss = ClickHouseAsciiLowerEq::new("delta");
    let pred_miss = PredicateExpr::CustomScalar {
        func: Arc::clone(&ch_miss) as Arc<dyn ScalarFnProperties>,
        cols: vec![FieldId(0)],
    };
    assert_eq!(
        DictPushdownCompiler::check(&pred_miss),
        DictPushdownEligibility::Eligible(FieldId(0))
    );
    let composed = PredicateExpr::And(vec![
        pred_miss.clone(),
        PredicateExpr::Not(Box::new(PredicateExpr::Compare {
            op: CompareOp::Eq,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from("NONE"),
        })),
    ]);
    assert_eq!(
        DictPushdownCompiler::check(&composed),
        DictPushdownEligibility::Eligible(FieldId(0))
    );

    // 2. Symbolic `stat_falsify` & `stat_satisfy` via `Blueprint::compile`.
    let bp_miss = Arc::new(Blueprint::compile(
        Some(&pred_miss),
        ColMask::from_indices(vec![FieldId(1)]),
        Vec::new(),
        RowSpace::Dense,
    ));
    let z_high = ZoneStats {
        min: Some(Scalar::from("echo")),
        max: Some(Scalar::from("zulu")),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    };
    let z_overlap = ZoneStats {
        min: Some(Scalar::from("ALPHA")),
        max: Some(Scalar::from("echo")),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    };
    let z_exact_const = ZoneStats {
        min: Some(Scalar::from("DeLtA")),
        max: Some(Scalar::from("DeLtA")),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    };
    assert!(bp_miss.conjuncts[0].falsify.eval(&|_| Some(&z_high)));
    assert!(!bp_miss.conjuncts[0].falsify.eval(&|_| Some(&z_overlap)));
    assert!(bp_miss.conjuncts[0].satisfy.eval(&|_| Some(&z_exact_const)));

    // 3. `Plan::Dict` `all_false` -> `ClickHouseAsciiLowerEq` runs ONCE over `D = 4` dictionary
    //    values and short-circuits with **ZERO `codes` I/O and ZERO `payload` I/O**!
    let dict_values = VarBinViewArray::from_iter(
        vec![Some("Alpha"), Some("BeTa"), Some("GAMMA"), None],
        DType::Utf8(Nullability::Nullable),
    )
    .into_array();
    let num_rows = 1_024_usize;
    let codes_vec: Vec<Option<u32>> = (0..num_rows)
        .map(|i| {
            if i % 11 == 0 {
                None
            } else {
                Some(u32::try_from(i % 4).unwrap_or(0))
            }
        })
        .collect();
    let dict_codes = PrimitiveArray::from_option_iter(codes_vec.clone()).into_array();
    let payload = PrimitiveArray::from_iter((0..num_rows).map(|i| i64::try_from(i).unwrap_or(0)))
        .into_array();

    let sched_miss = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_miss_vals = register_obj(&sched_miss, "mem://ch_miss_vals");
    let obj_miss_codes = register_obj(&sched_miss, "mem://ch_miss_codes");
    let obj_miss_pay = register_obj(&sched_miss, "mem://ch_miss_payload");

    let (vals_plan, vals_reads, vals_decodes) =
        IoBackedArrayLeaf::new(obj_miss_vals, 0, dict_values.clone());
    let (codes_plan, codes_reads, codes_decodes) =
        IoBackedArrayLeaf::new(obj_miss_codes, 0, dict_codes.clone());
    let (payload_plan, payload_reads, payload_decodes) =
        IoBackedArrayLeaf::new(obj_miss_pay, 0, payload.clone());

    let struct_dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["tag", "id"]),
            vec![
                DType::Utf8(Nullability::Nullable),
                DType::Primitive(PType::I64, Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let root_miss = Arc::new(Plan::Struct {
        row_count: u64::try_from(num_rows).unwrap_or(0),
        fields: Arc::new(TwoColTable {
            dtype: struct_dtype.clone(),
            c0: Arc::new(Plan::Dict {
                codes: codes_plan,
                values: vals_plan,
                all_values_referenced: false,
                share_id: ShareId(10),
            }),
            c1: payload_plan,
        }),
    });

    let scan_miss =
        Scan::open_with_scheduler(root_miss, bp_miss, sched_miss, OrderMode::RowOrdered);
    let (miss_batches, miss_phys_reads, _) = drive_scan_sans_io(&scan_miss)?;
    assert!(
        miss_batches.is_empty(),
        "all_false dict must emit 0 batches"
    );
    assert_eq!(vals_reads.load(Ordering::Relaxed), 1);
    assert_eq!(vals_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(
        codes_reads.load(Ordering::Relaxed),
        0,
        "all_false on Dict::values must issue 0 codes leaf reads!"
    );
    assert_eq!(codes_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(payload_reads.load(Ordering::Relaxed), 0);
    assert_eq!(payload_decodes.load(Ordering::Relaxed), 0);
    assert!(
        miss_phys_reads.iter().all(|pr| pr.object == obj_miss_vals),
        "only Dict::values may be fetched on all_false: got {miss_phys_reads:?}"
    );
    assert_eq!(ch_miss.eval_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        ch_miss.eval_rows.load(Ordering::Relaxed),
        4,
        "ClickHouseAsciiLowerEq must evaluate over D=4 dictionary values, NOT N=1024 rows!"
    );

    // 4. Selective match (`"beta"` matches `values[1] == "BeTa"`): STILL evaluates ONCE over `D = 4`
    //    dictionary values, maps `codes` (turning `NULL` codes & `NULL` dict value `3` -> `false`),
    //    and late-materializes `id` strictly for surviving rows!
    let ch_hit = ClickHouseAsciiLowerEq::new("beta");
    let pred_hit = PredicateExpr::CustomScalar {
        func: Arc::clone(&ch_hit) as Arc<dyn ScalarFnProperties>,
        cols: vec![FieldId(0)],
    };
    let bp_hit = Arc::new(Blueprint::compile(
        Some(&pred_hit),
        ColMask::from_indices(vec![FieldId(0), FieldId(1)]),
        Vec::new(),
        RowSpace::Dense,
    ));
    let sched_hit = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_hit_vals = register_obj(&sched_hit, "mem://ch_hit_vals");
    let obj_hit_codes = register_obj(&sched_hit, "mem://ch_hit_codes");
    let obj_hit_pay = register_obj(&sched_hit, "mem://ch_hit_payload");
    let (vals_plan2, _, _) = IoBackedArrayLeaf::new(obj_hit_vals, 0, dict_values);
    let (codes_plan2, codes_reads2, _) = IoBackedArrayLeaf::new(obj_hit_codes, 0, dict_codes);
    let (payload_plan2, _, _) = IoBackedArrayLeaf::new(obj_hit_pay, 0, payload);
    let root_hit = Arc::new(Plan::Struct {
        row_count: u64::try_from(num_rows).unwrap_or(0),
        fields: Arc::new(TwoColTable {
            dtype: struct_dtype,
            c0: Arc::new(Plan::Dict {
                codes: codes_plan2,
                values: vals_plan2,
                all_values_referenced: false,
                share_id: ShareId(20),
            }),
            c1: payload_plan2,
        }),
    });
    let scan_hit = Scan::open_with_scheduler(root_hit, bp_hit, sched_hit, OrderMode::RowOrdered);
    let (hit_batches, _, _) = drive_scan_sans_io(&scan_hit)?;
    assert_eq!(codes_reads2.load(Ordering::Relaxed), 1);
    assert_eq!(ch_hit.eval_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        ch_hit.eval_rows.load(Ordering::Relaxed),
        4,
        "Selective Dict pushdown must STILL run ClickHouseAsciiLowerEq only on D=4 values!"
    );

    let expected_ids: Vec<i64> = codes_vec
        .iter()
        .enumerate()
        .filter_map(|(i, c)| (*c == Some(1)).then(|| i64::try_from(i).unwrap_or(0)))
        .collect();
    let mut ctx = make_exec_ctx();
    let mut actual_ids = Vec::new();
    for b in hit_batches {
        let st = b.execute::<StructArray>(&mut ctx)?;
        let ids = st
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(&mut ctx)?;
        actual_ids.extend_from_slice(ids.as_slice::<i64>());
    }
    assert_eq!(actual_ids, expected_ids);
    Ok(())
}

#[test]
fn duckdb_total_order_max_zero_io_when_nan_free_and_automatic_fallback_when_nan_unknown()
-> VortexResult<()> {
    let agg_fn: Arc<dyn AggregateFnProperties> = Arc::new(DuckDbTotalOrderMax);
    assert_eq!(agg_fn.float_order(), AggFloatOrder::TotalOrderNaNHigh);

    // 1. Direct property check: `nan_count == Some(0)` -> 0-I/O `Scalar`; `nan_count == None` -> `Fallback`!
    let st_nan_zero = ZoneStats {
        min: Some(Scalar::from(-5.0_f64)),
        max: Some(Scalar::from(42.5_f64)),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    };
    assert_eq!(
        agg_fn.can_answer_from_stats(&st_nan_zero, 100),
        Summary::Scalar(Scalar::from(42.5_f64))
    );

    let st_nan_unknown = ZoneStats {
        min: Some(Scalar::from(-5.0_f64)),
        max: Some(Scalar::from(42.5_f64)),
        null_count: Some(0),
        nan_count: None,
        is_exact: true,
    };
    assert_eq!(
        agg_fn.can_answer_from_stats(&st_nan_unknown, 100),
        Summary::Fallback
    );

    // 2. End-to-end `Scan` when ALL zones have `nan_count == Some(0)`:
    //    `0` leaf reads, `0` physical GETs, `0` leaf decodes!
    let float_dt = DType::Primitive(PType::F64, Nullability::NonNullable);
    let sched_clean = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_z0 = register_obj(&sched_clean, "mem://agg_z0");
    let obj_z1 = register_obj(&sched_clean, "mem://agg_z1");
    let obj_z2 = register_obj(&sched_clean, "mem://agg_z2");
    let (z0_leaf, z0_reads, z0_decodes) = IoBackedArrayLeaf::new(
        obj_z0,
        0,
        PrimitiveArray::from_iter([-10.0_f64, 3.5, 25.0, 12.0]).into_array(),
    );
    let (z1_leaf, z1_reads, z1_decodes) = IoBackedArrayLeaf::new(
        obj_z1,
        0,
        PrimitiveArray::from_iter([-0.0_f64, 0.0, -1.0, -2.0]).into_array(),
    );
    let (z2_leaf, z2_reads, z2_decodes) = IoBackedArrayLeaf::new(
        obj_z2,
        0,
        PrimitiveArray::from_iter([5.0_f64, 88.25, 19.0, 41.0]).into_array(),
    );

    let all_clean_zones = Arc::new(TestFloatZoneSource {
        bounds: ZoneBounds::Fixed {
            zone_len: 4,
            row_count: 12,
        },
        zones: vec![
            (
                0..4,
                ZoneStats {
                    min: Some(Scalar::from(-10.0_f64)),
                    max: Some(Scalar::from(25.0_f64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            ),
            (
                4..8,
                ZoneStats {
                    min: Some(Scalar::from(-2.0_f64)),
                    max: Some(Scalar::from(0.0_f64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            ),
            (
                8..12,
                ZoneStats {
                    min: Some(Scalar::from(5.0_f64)),
                    max: Some(Scalar::from(88.25_f64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            ),
        ],
    });

    let zoned_clean_plan = Arc::new(Plan::Zoned {
        zones: all_clean_zones,
        data: Arc::new(Plan::Concat {
            row_count: 12,
            row_space: RowSpace::Dense,
            dtype: float_dt.clone(),
            children: vec![z0_leaf, z1_leaf, z2_leaf],
        }),
    });

    let bp_agg = Arc::new(Blueprint::compile(
        None,
        ColMask::from_indices(Vec::new()),
        vec![AggKind::Custom {
            func: Arc::clone(&agg_fn),
            col: FieldId(0),
        }],
        RowSpace::Dense,
    ));
    let scan_clean = Scan::open_with_scheduler(
        zoned_clean_plan,
        Arc::clone(&bp_agg),
        sched_clean,
        OrderMode::RowOrdered,
    );
    let (_, clean_phys_reads, clean_aggs) = drive_scan_sans_io(&scan_clean)?;
    assert!(
        clean_phys_reads.is_empty(),
        "nan_count == Some(0) across all zones must issue 0 physical GETs!"
    );
    assert_eq!(z0_reads.load(Ordering::Relaxed), 0);
    assert_eq!(z1_reads.load(Ordering::Relaxed), 0);
    assert_eq!(z2_reads.load(Ordering::Relaxed), 0);
    assert_eq!(z0_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(z1_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(z2_decodes.load(Ordering::Relaxed), 0);
    assert_eq!(
        clean_aggs,
        vec![Scalar::primitive(88.25_f64, Nullability::Nullable)]
    );

    // 3. Hybrid 0-I/O + automatic per-zone fallback when Zone 1 has `nan_count == None`!
    //    - Zone 0 (`0..4`): `nan_count = Some(0)`, `max = 500.0` -> answered in 0 I/O!
    //    - Zone 1 (`4..8`): `nan_count = None`, contains `[10.0, NaN, 99.0, 1.0]` -> falls back,
    //      fetches ONLY `obj_h1` (Zone 1), discovers `NaN` (`NaN > 500.0` in total order)!
    //    - Zone 2 (`8..12`): `nan_count = Some(0)`, `max = 300.0` -> answered in 0 I/O!
    let sched_mixed = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let obj_h0 = register_obj(&sched_mixed, "mem://agg_h0");
    let obj_h1 = register_obj(&sched_mixed, "mem://agg_h1");
    let obj_h2 = register_obj(&sched_mixed, "mem://agg_h2");
    let (h0_leaf, h0_reads, _) = IoBackedArrayLeaf::new(
        obj_h0,
        0,
        PrimitiveArray::from_iter([1.0_f64, 500.0, 2.0, 3.0]).into_array(),
    );
    let (h1_leaf, h1_reads, h1_decodes) = IoBackedArrayLeaf::new(
        obj_h1,
        0,
        PrimitiveArray::from_iter([10.0_f64, f64::NAN, 99.0, 1.0]).into_array(),
    );
    let (h2_leaf, h2_reads, _) = IoBackedArrayLeaf::new(
        obj_h2,
        0,
        PrimitiveArray::from_iter([4.0_f64, 300.0, 5.0, 6.0]).into_array(),
    );

    let mixed_zones = Arc::new(TestFloatZoneSource {
        bounds: ZoneBounds::Fixed {
            zone_len: 4,
            row_count: 12,
        },
        zones: vec![
            (
                0..4,
                ZoneStats {
                    min: Some(Scalar::from(1.0_f64)),
                    max: Some(Scalar::from(500.0_f64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            ),
            (
                4..8,
                ZoneStats {
                    min: Some(Scalar::from(1.0_f64)),
                    max: Some(Scalar::from(99.0_f64)),
                    null_count: Some(0),
                    nan_count: None,
                    is_exact: true,
                },
            ),
            (
                8..12,
                ZoneStats {
                    min: Some(Scalar::from(4.0_f64)),
                    max: Some(Scalar::from(300.0_f64)),
                    null_count: Some(0),
                    nan_count: Some(0),
                    is_exact: true,
                },
            ),
        ],
    });

    let zoned_mixed_plan = Arc::new(Plan::Zoned {
        zones: mixed_zones,
        data: Arc::new(Plan::Concat {
            row_count: 12,
            row_space: RowSpace::Dense,
            dtype: float_dt,
            children: vec![h0_leaf, h1_leaf, h2_leaf],
        }),
    });

    let scan_mixed =
        Scan::open_with_scheduler(zoned_mixed_plan, bp_agg, sched_mixed, OrderMode::RowOrdered);
    let (_, mixed_phys_reads, mixed_aggs) = drive_scan_sans_io(&scan_mixed)?;
    assert_eq!(
        h0_reads.load(Ordering::Relaxed),
        0,
        "Zone 0 (nan_count=Some(0)) must stay 0-I/O!"
    );
    assert_eq!(
        h2_reads.load(Ordering::Relaxed),
        0,
        "Zone 2 (nan_count=Some(0)) must stay 0-I/O!"
    );
    assert_eq!(
        h1_reads.load(Ordering::Relaxed),
        1,
        "Zone 1 (nan_count=None) must automatically fall back to leaf I/O!"
    );
    assert_eq!(h1_decodes.load(Ordering::Relaxed), 1);
    assert_eq!(mixed_phys_reads.len(), 1);
    assert_eq!(mixed_phys_reads[0].object, obj_h1);

    let final_val = mixed_aggs[0]
        .as_primitive_opt()
        .and_then(|p| p.as_::<f64>())
        .ok_or_else(|| vortex_err!("expected f64 scalar"))?;
    assert!(
        final_val.is_nan(),
        "DuckDbTotalOrderMax must return NaN (> 500.0) discovered in fallback Zone 1, got {final_val}"
    );

    // 4. Finite-winner hybrid fallback + cross-worker `ScanAggState::merge` (`+0.0 > -0.0`):
    //    Zone 0 (`nan_count == Some(0)`, `max = 500.0`, 0 I/O) beats fallback Zone 1 (`99.0`),
    //    and cross-worker `merge` preserves IEEE-754 total-order signed zero (`+0.0 > -0.0`).
    let mut st_neg_zero = scandal::scan::ScanAggState::new(&[AggKind::Custom {
        func: Arc::clone(&agg_fn),
        col: FieldId(0),
    }]);
    let mut st_pos_zero = st_neg_zero.clone();
    assert!(st_neg_zero.fold_summary(0, &Summary::Scalar(Scalar::from(-0.0_f64))));
    assert!(st_pos_zero.fold_summary(0, &Summary::Scalar(Scalar::from(0.0_f64))));
    st_neg_zero.merge(&st_pos_zero);
    let merged_zero = st_neg_zero.finish()[0]
        .as_primitive_opt()
        .and_then(|p| p.as_::<f64>())
        .ok_or_else(|| vortex_err!("expected f64 scalar"))?;
    assert!(
        merged_zero == 0.0 && merged_zero.is_sign_positive(),
        "Total-order merge of -0.0 and +0.0 must pick +0.0!"
    );

    Ok(())
}
