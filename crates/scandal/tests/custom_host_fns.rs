//! End-to-end validation of Vortex v3 external `ScalarFnVTable` / `AggregateFnVTable` host seams:
//! 1. `DuckDbCheckedDiv`: external `ScalarFnVTable` with `is_strict() == true` and
//!    `is_infallible() == false` -> rejected from `Plan::Dict` pushdown (`R5`), avoiding spurious
//!    divide-by-zero on unreferenced dictionary entries while still surfacing runtime errors on
//!    live zero-divisor rows.
//! 2. `CoalesceZeroEq`: external `ScalarFnVTable` with `is_strict() == false` -> rejected from
//!    `Plan::Dict` pushdown (`NotNullStrict`).
//! 3. `ClickHouseAsciiLowerEq`: external `ScalarFnVTable` with `is_strict() == true` and
//!    `is_infallible() == true` -> pushed onto `Plan::Dict::values` with **0 `codes` I/O** on
//!    `all_false` dictionaries, single-$D$ evaluation on selective dictionaries (preserving `NULL`
//!    codes -> `false`), AND executed inside `Emit::Project(BoundExpression)`!
//! 4. `DuckDbTotalOrderMax`: custom external `AggregateFnVTable` implementing IEEE-754
//!    `f64::total_cmp` (`NaN > +inf > finite`, `+0.0 > -0.0`) -> 0-I/O zone folding when
//!    `nan_count == Some(0)` and automatic per-zone leaf-decode fallback when `nan_count == None`.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::filter_map_bool_then,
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
use vortex_array::AnyColumnar;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::kernel::SupportsFn;
use vortex_array::require_input;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Columnar, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

use scandal::cache::{CanonicalFingerprint, PlanCacheIdentity};
use scandal::compile::{
    DictPushdownCompiler, DictPushdownEligibility, EvidenceEvaluator, IneligibleReason, ZoneStats,
};
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectId, ObjectIdentity,
    ObjectSpec, PhysicalRead, PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOrder, ScanWorkerProgress};
use scandal::plan::Emit;
use scandal::plan::{
    AggRequest, AggregateArgs, AggregateEmptyOptions, AggregateFnId, AggregateFnVTable,
    AggregateFnVTableExt, Arity, BoundFieldExt, ChildName, ColumnSelection, DecodeContext,
    ExecutionArgs, FieldMaskExt, FieldOrdinal, FieldSource, IoContext, LeafNode, Plan, ReadBuffers,
    RowSet, ScalarEmptyOptions, ScalarFnExecutionResult, ScalarFnExprExt, ScalarFnId,
    ScalarFnVTable, ShareId, ZoneBounds, ZoneSelection, ZoneSource, and, col, eq, lit, not, pack,
};

fn make_exec_ctx() -> ExecutionCtx {
    EvidenceEvaluator::pruning_execution_ctx()
}

// ============================================================================
// 1. Host ScalarFnVTable #1: `DuckDbCheckedDiv` (`dividend / col > gt_threshold`)
//    - `is_strict()     == true`
//    - `is_infallible() == false` (checked division errors on `denom == 0`!)
// ============================================================================

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CheckedDivOpts {
    dividend: i64,
    gt_threshold: i64,
}

impl std::fmt::Display for CheckedDivOpts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "dividend={},gt={}", self.dividend, self.gt_threshold)
    }
}

#[derive(Clone, Debug)]
struct DuckDbCheckedDiv;

impl ScalarFnVTable for DuckDbCheckedDiv {
    type Options = CheckedDivOpts;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("duckdb.checked_div_gt");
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
        vortex_bail!("DuckDbCheckedDiv is an in-memory host function")
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _child_idx: usize) -> ChildName {
        ChildName::from("denom")
    }

    fn return_dtype(&self, _options: &Self::Options, arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(DType::Bool(arg_dtypes[0].nullability()))
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Primitive(PType::I64, _)])
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        let len = args.row_count();
        let valid_mask = input.validity()?.execute_mask(len, ctx)?;
        let prim = input.execute::<PrimitiveArray>(ctx)?;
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
            let quot = options.dividend.checked_div(denom).ok_or_else(|| {
                vortex_err!("DuckDB Division by zero (dividend={})", options.dividend)
            })?;
            out_bits.append(quot > options.gt_threshold);
            valid_bits.append(true);
        }

        let validity = if any_null {
            Validity::from(valid_bits.freeze())
        } else if prim.dtype().is_nullable() {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        Ok(BoolArray::new(out_bits.freeze(), validity).into_array())
    }

    fn execute_step(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        require_input!(args, 0 => AnyColumnar);
        self.execute(options, args, ctx)
            .map(ScalarFnExecutionResult::done)
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        true
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        false
    }
}

// ============================================================================
// 2. Host ScalarFnVTable #2: `CoalesceZeroEq` (`COALESCE(col, 0) == 0`)
//    - `is_strict()     == false` (turns `NULL` into `true`!)
//    - `is_infallible() == true`
// ============================================================================

#[derive(Clone, Debug)]
struct CoalesceZeroEq;

impl ScalarFnVTable for CoalesceZeroEq {
    type Options = ScalarEmptyOptions;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("host.coalesce_zero_eq");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(Vec::new()))
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        Ok(ScalarEmptyOptions)
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _child_idx: usize) -> ChildName {
        ChildName::from("input")
    }

    fn return_dtype(&self, _options: &Self::Options, _arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(DType::Bool(Nullability::NonNullable))
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Primitive(PType::I64, _)])
    }

    fn execute(
        &self,
        _options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        let len = args.row_count();
        let valid_mask = input.validity()?.execute_mask(len, ctx)?;
        let prim = input.execute::<PrimitiveArray>(ctx)?;
        let vals = prim.as_slice::<i64>();
        let mut bits = BitBufferMut::with_capacity(len);
        for (i, &v) in vals.iter().enumerate() {
            let effective = if valid_mask.value(i) { v } else { 0 };
            bits.append(effective == 0);
        }
        Ok(BoolArray::new(bits.freeze(), Validity::NonNullable).into_array())
    }

    fn execute_step(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        require_input!(args, 0 => AnyColumnar);
        self.execute(options, args, ctx)
            .map(ScalarFnExecutionResult::done)
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        false
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        true
    }
}

// ============================================================================
// 3. Host ScalarFnVTable #3: `ClickHouseAsciiLowerEq` (`lowerUTF8(col) == needle_lower`)
//    - `is_strict()     == true`
//    - `is_infallible() == true`
// ============================================================================

#[derive(Clone, Debug)]
struct AsciiLowerEqOpts {
    needle_lower: String,
    eval_calls: Arc<AtomicUsize>,
    eval_rows: Arc<AtomicUsize>,
}

impl PartialEq for AsciiLowerEqOpts {
    fn eq(&self, other: &Self) -> bool {
        self.needle_lower == other.needle_lower
    }
}
impl Eq for AsciiLowerEqOpts {}
impl std::hash::Hash for AsciiLowerEqOpts {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.needle_lower.hash(state);
    }
}
impl std::fmt::Display for AsciiLowerEqOpts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "needle={}", self.needle_lower)
    }
}

#[derive(Clone, Debug)]
struct ClickHouseAsciiLowerEq;

impl ClickHouseAsciiLowerEq {
    fn new_opts(needle: &str) -> (AsciiLowerEqOpts, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let rows = Arc::new(AtomicUsize::new(0));
        (
            AsciiLowerEqOpts {
                needle_lower: needle.to_ascii_lowercase(),
                eval_calls: Arc::clone(&calls),
                eval_rows: Arc::clone(&rows),
            },
            calls,
            rows,
        )
    }
}

impl ScalarFnVTable for ClickHouseAsciiLowerEq {
    type Options = AsciiLowerEqOpts;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("clickhouse.ascii_lower_eq");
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
        vortex_bail!("ClickHouseAsciiLowerEq is an in-memory host function")
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _child_idx: usize) -> ChildName {
        ChildName::from("input")
    }

    fn return_dtype(&self, _options: &Self::Options, arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(DType::Bool(arg_dtypes[0].nullability()))
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Utf8(_)])
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        let len = args.row_count();
        options.eval_calls.fetch_add(1, Ordering::Relaxed);
        options.eval_rows.fetch_add(len, Ordering::Relaxed);

        let valid_mask = input.validity()?.execute_mask(len, ctx)?;
        let vbv = input.clone().execute::<VarBinViewArray>(ctx)?;
        let mut bits = BitBufferMut::with_capacity(len);
        for idx in 0..len {
            if valid_mask.value(idx) {
                let raw = vbv.bytes_at(idx);
                bits.append(
                    raw.as_slice()
                        .eq_ignore_ascii_case(options.needle_lower.as_bytes()),
                );
            } else {
                bits.append(false);
            }
        }
        Ok(BoolArray::new(bits.freeze(), input.validity()?).into_array())
    }

    fn execute_step(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        require_input!(args, 0 => AnyColumnar);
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
// 4. Host AggregateFnVTable: `DuckDbTotalOrderMax` (`NaN > +Inf > +0.0 > -0.0 > -Inf`)
// ============================================================================

#[derive(Clone, Debug)]
struct DuckDbTotalOrderMax;

impl DuckDbTotalOrderMax {
    fn total_max_opt(lhs: Option<f64>, rhs: Option<f64>) -> Option<f64> {
        match (lhs, rhs) {
            (None, y) => y,
            (x, None) => x,
            (Some(a), Some(b)) => Some(if b.total_cmp(&a).is_gt() { b } else { a }),
        }
    }

    fn try_satisfy_zone(stats: &ZoneStats, row_count: u64) -> Option<Scalar> {
        if row_count == 0 || stats.null_count == Some(row_count) {
            return Some(Scalar::null(DType::Primitive(
                PType::F64,
                Nullability::Nullable,
            )));
        }
        if stats.is_exact
            && stats.nan_count == Some(0)
            && let Some(max_sc) = &stats.max
        {
            return Some(max_sc.clone().into_nullable());
        }
        None
    }
}

impl AggregateFnVTable for DuckDbTotalOrderMax {
    type Options = AggregateEmptyOptions;
    type Partial = Option<f64>;

    fn id(&self) -> AggregateFnId {
        static ID: CachedId = CachedId::new("duckdb.total_order_max");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(Some(Vec::new()))
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        Ok(AggregateEmptyOptions)
    }

    fn return_dtype(&self, _options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        matches!(input_dtype, DType::Primitive(PType::F32 | PType::F64, _))
            .then_some(DType::Primitive(PType::F64, Nullability::Nullable))
    }

    fn partial_dtype(&self, options: &Self::Options, input_dtype: &DType) -> Option<DType> {
        self.return_dtype(options, input_dtype)
    }

    fn empty_partial(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
    ) -> VortexResult<Self::Partial> {
        Ok(None)
    }

    fn partial_from_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        scalar: &Scalar,
    ) -> VortexResult<Self::Partial> {
        if scalar.is_null() {
            return Ok(None);
        }
        let prim = scalar
            .as_primitive_opt()
            .ok_or_else(|| vortex_err!("expected float scalar, got {}", scalar.dtype()))?;
        match prim.pvalue() {
            Some(PValue::F64(v)) => Ok(Some(v)),
            Some(PValue::F32(v)) => Ok(Some(f64::from(v))),
            other => vortex_bail!("expected f32/f64 pvalue, got {other:?}"),
        }
    }

    fn merge_partials(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        first: Self::Partial,
        second: Self::Partial,
    ) -> VortexResult<Self::Partial> {
        Ok(Self::total_max_opt(first, second))
    }

    fn to_scalar(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        match partial {
            Some(v) => Ok(Scalar::primitive(*v, Nullability::Nullable)),
            None => Ok(Scalar::null(DType::Primitive(
                PType::F64,
                Nullability::Nullable,
            ))),
        }
    }

    fn is_saturated(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> bool {
        partial.is_some_and(f64::is_nan)
    }

    fn accumulate(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        partial: &mut Self::Partial,
        batch: &Columnar,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<()> {
        let col_arr = match batch {
            Columnar::Canonical(c) => c.clone().into_array(),
            Columnar::Constant(c) => c.clone().into_array(),
        };
        let len = col_arr.len();
        let valid_mask = col_arr.validity()?.execute_mask(len, ctx)?;
        let prim = col_arr.execute::<PrimitiveArray>(ctx)?;
        for (idx, &v) in prim.as_slice::<f64>().iter().enumerate() {
            if valid_mask.value(idx) {
                *partial = Self::total_max_opt(*partial, Some(v));
            }
        }
        Ok(())
    }

    fn finalize(
        &self,
        _args: AggregateArgs<'_, Self::Options>,
        states: ArrayRef,
    ) -> VortexResult<ArrayRef> {
        Ok(states)
    }

    fn finalize_scalar(
        &self,
        args: AggregateArgs<'_, Self::Options>,
        partial: &Self::Partial,
    ) -> VortexResult<Scalar> {
        self.to_scalar(args, partial)
    }
}

// ============================================================================
// Sans-IO Tracked Test Fixtures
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

    fn reads(
        &self,
        rows: &RowSet,
        _: &scandal::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        if rows.is_empty() {
            return Ok(scandal::plan::ReadDiscovery::Complete);
        }
        self.reads_requested.fetch_add(1, Ordering::Relaxed);
        out.push(IoRequest::new(
            ReadTarget::new(self.object, ByteRead::range(self.offset, self.len_bytes)),
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _cx: &mut DecodeContext<'_>,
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

impl FieldSource for TwoColTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(
        &self,
        masks: &[scandal::plan::FieldMask],
    ) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let mut out = Vec::new();
        for idx in masks.resolve_struct_indices(&self.dtype) {
            match idx {
                0 => out.push((0, Arc::clone(&self.c0))),
                1 => out.push((1, Arc::clone(&self.c1))),
                _ => {}
            }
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

    fn bind_zone_stats<'a>(
        &'a self,
        requests: &'a [scandal::plan::ZoneStatRequest<'a>],
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Option<ArrayRef>>>> {
        let zs: Vec<Option<ZoneStats>> = self.zones.iter().map(|(_, s)| Some(s.clone())).collect();
        let results: VortexResult<Vec<Option<ArrayRef>>> = requests
            .iter()
            .map(|req| {
                if !req
                    .input
                    .pure_field_path()
                    .is_some_and(|fp| fp.parts().is_empty())
                {
                    return Ok(None);
                }
                ZoneStats::bind_stat_array(
                    &zs,
                    &self.bounds,
                    req.input.dtype(),
                    req.agg,
                    req.stat_dtype,
                )
            })
            .collect();
        Box::pin(async move { results })
    }

    fn eval_aggregates<'a>(
        &'a self,
        requests: &'a [AggRequest],
        live_zones: &'a ZoneSelection,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Vec<Vec<Option<Scalar>>>>> {
        let zones = &self.zones;
        Box::pin(async move {
            let mut results = Vec::with_capacity(requests.len());
            for req in requests {
                let mut out = Vec::with_capacity(live_zones.selected_count());
                for z in live_zones.ordinals() {
                    let (range, st) = &zones[z];
                    let z_rows = range.end.saturating_sub(range.start);
                    let partial = if req.func().is::<DuckDbTotalOrderMax>() {
                        DuckDbTotalOrderMax::try_satisfy_zone(st, z_rows)
                    } else {
                        req.try_satisfy_from_zone_stats(Some(st), z_rows, None)
                    };
                    out.push(partial);
                }
                results.push(out);
            }
            Ok(results)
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
    let mut batches = Vec::new();
    let mut all_phys_reads = Vec::new();
    let mut scratch_reads = Vec::new();

    for _ in 0..64 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => batches.push(arr),
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
        }
        scratch_reads.clear();
        scan.scheduler().take_reads(32, &mut scratch_reads);
        for pr in &scratch_reads {
            all_phys_reads.push(pr.clone());
            let byte_len = match pr.read {
                ByteRead::Range { len_bytes: len, .. } | ByteRead::Suffix { len_bytes: len } => {
                    usize::try_from(len).unwrap_or(0)
                }
            };
            scan.scheduler().complete(
                pr.id,
                Ok(PhysicalReadResult {
                    bytes: BufferHandle::new_host(ByteBuffer::from(Bytes::from(vec![
                        0_u8;
                        byte_len
                    ]))),
                    object_len_bytes: None,
                }),
            );
        }
    }

    let aggs = if scan.emit().is_scalar_aggregate() {
        worker.finish_aggregates()?
    } else {
        Vec::new()
    };
    Ok((batches, all_phys_reads, aggs))
}

// ============================================================================
// Tests
// ============================================================================

#[test]
fn duckdb_checked_div_rejected_from_dict_pushdown_and_safe_on_unreferenced_zero() -> VortexResult<()>
{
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

    // 1. Property-driven `DictPushdownCompiler` checks `signature().is_strict() && signature().is_infallible()`
    //    with ZERO hardcoded function IDs!
    let pred_div = DuckDbCheckedDiv
        .new_expr(
            CheckedDivOpts {
                dividend: 100,
                gt_threshold: 7,
            },
            [col("denom")],
        )
        .bind(&struct_dtype)?;
    assert_eq!(
        DictPushdownCompiler::check(&pred_div),
        DictPushdownEligibility::Ineligible(IneligibleReason::Fallible)
    );

    let pred_not_null_strict = CoalesceZeroEq
        .new_expr(ScalarEmptyOptions, [col("denom")])
        .bind(&struct_dtype)?;
    assert_eq!(
        DictPushdownCompiler::check(&pred_not_null_strict),
        DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict)
    );

    let pred_multi_col = eq(col("denom"), col("payload")).bind(&struct_dtype)?;
    assert_eq!(
        DictPushdownCompiler::check(&pred_multi_col),
        DictPushdownEligibility::Ineligible(IneligibleReason::MultiColumn)
    );

    // 2. End-to-end `Plan::Dict` safety (`R5`): `dict.values` contains an unreferenced `0` at
    //    dictionary index `2` (`[10, 20, 0]`), while `codes` (`[0, 1, 0, 1]`) never references `2`.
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

    let dict_plan = Arc::new(Plan::dict(codes_plan, Arc::clone(&vals_plan), ShareId(1)));
    let root_plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(TwoColTable {
            dtype: struct_dtype.clone(),
            c0: dict_plan,
            c1: payload_plan,
        }),
    });

    let request = ScanRequest::project_columns(
        &struct_dtype,
        Some(pred_div),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let scan =
        Scan::open_with_scheduler(root_plan, request.clone(), scheduler, ScanOrder::RowOrdered)?;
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
            c0: Arc::new(Plan::dict(zero_codes_plan, vals_plan2, ShareId(2))),
            c1: payload_plan2,
        }),
    });
    let bad_scan = Scan::open_with_scheduler(bad_root, request, bad_sched, ScanOrder::RowOrdered)?;
    let err = drive_scan_sans_io(&bad_scan).expect_err("live denom == 0 must fail");
    assert!(
        err.to_string().contains("Division by zero"),
        "unexpected error: {err}"
    );
    Ok(())
}

#[test]
fn clickhouse_ascii_lower_eq_pushes_to_dict_values_and_executes_in_emit_project() -> VortexResult<()>
{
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

    // 1. `DictPushdownCompiler` marks `ClickHouseAsciiLowerEq` eligible (both standalone and composed).
    let (ch_miss_opts, ch_miss_calls, ch_miss_rows) = ClickHouseAsciiLowerEq::new_opts("delta");
    let pred_miss_expr = ClickHouseAsciiLowerEq.new_expr(ch_miss_opts, [col("tag")]);
    let pred_miss = pred_miss_expr.clone().bind(&struct_dtype)?;
    assert_eq!(
        DictPushdownCompiler::check(&pred_miss),
        DictPushdownEligibility::Eligible(FieldOrdinal(0))
    );
    let composed = and(pred_miss_expr, not(eq(col("tag"), lit("NONE")))).bind(&struct_dtype)?;
    assert_eq!(
        DictPushdownCompiler::check(&composed),
        DictPushdownEligibility::Eligible(FieldOrdinal(0))
    );

    let request_miss = ScanRequest::project_columns(
        &struct_dtype,
        Some(pred_miss),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;

    // 2. `Plan::Dict` `all_false` -> `ClickHouseAsciiLowerEq` runs ONCE over `D = 4` dictionary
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

    let root_miss = Arc::new(Plan::Struct {
        row_count: u64::try_from(num_rows).unwrap_or(0),
        fields: Arc::new(TwoColTable {
            dtype: struct_dtype.clone(),
            c0: Arc::new(Plan::dict(codes_plan, vals_plan, ShareId(10))),
            c1: payload_plan,
        }),
    });

    let scan_miss =
        Scan::open_with_scheduler(root_miss, request_miss, sched_miss, ScanOrder::RowOrdered)?;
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
    assert_eq!(ch_miss_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        ch_miss_rows.load(Ordering::Relaxed),
        4,
        "ClickHouseAsciiLowerEq must evaluate over D=4 dictionary values, NOT N=1024 rows!"
    );

    // 3. Selective match (`"beta"` matches `values[1] == "BeTa"`), AND ALSO execute
    //    `ClickHouseAsciiLowerEq` inside `Emit::Project(BoundExpression)`!
    let (ch_hit_opts, ch_hit_calls, ch_hit_rows) = ClickHouseAsciiLowerEq::new_opts("beta");
    let pred_hit = ClickHouseAsciiLowerEq
        .new_expr(ch_hit_opts, [col("tag")])
        .bind(&struct_dtype)?;
    let (ch_proj_opts, ch_proj_calls, _) = ClickHouseAsciiLowerEq::new_opts("beta");
    let proj_expr = pack(
        [
            (
                "is_beta",
                ClickHouseAsciiLowerEq.new_expr(ch_proj_opts, [col("tag")]),
            ),
            ("id", col("id")),
        ],
        Nullability::NonNullable,
    )
    .bind(&struct_dtype)?;

    let request_hit = ScanRequest::new(Some(pred_hit), Emit::Project(proj_expr));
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
            c0: Arc::new(Plan::dict(codes_plan2, vals_plan2, ShareId(20))),
            c1: payload_plan2,
        }),
    });
    let scan_hit =
        Scan::open_with_scheduler(root_hit, request_hit, sched_hit, ScanOrder::RowOrdered)?;
    let (hit_batches, _, _) = drive_scan_sans_io(&scan_hit)?;
    assert_eq!(codes_reads2.load(Ordering::Relaxed), 1);
    assert_eq!(ch_hit_calls.load(Ordering::Relaxed), 1);
    assert_eq!(
        ch_hit_rows.load(Ordering::Relaxed),
        4,
        "Selective Dict pushdown must STILL run ClickHouseAsciiLowerEq only on D=4 values!"
    );
    assert!(
        ch_proj_calls.load(Ordering::Relaxed) >= 1,
        "Emit::Project(BoundExpression) must execute custom ScalarFnVTable!"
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
        let is_beta = st
            .unmasked_field(0)
            .clone()
            .execute::<BoolArray>(&mut ctx)?;
        assert_eq!(is_beta.into_bit_buffer().true_count(), st.len());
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
    let st_nan_zero = ZoneStats {
        min: Some(Scalar::from(-5.0_f64)),
        max: Some(Scalar::from(42.5_f64)),
        null_count: Some(0),
        nan_count: Some(0),
        is_exact: true,
    };
    assert_eq!(
        DuckDbTotalOrderMax::try_satisfy_zone(&st_nan_zero, 100),
        Some(Scalar::primitive(42.5_f64, Nullability::Nullable))
    );

    let st_nan_unknown = ZoneStats {
        min: Some(Scalar::from(-5.0_f64)),
        max: Some(Scalar::from(42.5_f64)),
        null_count: Some(0),
        nan_count: None,
        is_exact: true,
    };
    assert_eq!(
        DuckDbTotalOrderMax::try_satisfy_zone(&st_nan_unknown, 100),
        None
    );

    let float_dt = DType::Primitive(PType::F64, Nullability::NonNullable);
    let req_max = AggRequest::root(
        float_dt.clone(),
        DuckDbTotalOrderMax.bind(AggregateEmptyOptions),
    );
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
            rows_per_zone: 4,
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

    let zoned_clean_plan = Arc::new(Plan::zoned(
        Plan::from_partitions(float_dt.clone(), vec![z0_leaf, z1_leaf, z2_leaf]),
        all_clean_zones,
    ));

    let request_agg = ScanRequest::new(None, Emit::scalar_aggregate(vec![req_max.clone()]))
        .with_reorderable_aggregates(|req| req.func().is::<DuckDbTotalOrderMax>());
    let scan_clean = Scan::open_with_scheduler(
        zoned_clean_plan,
        request_agg.clone(),
        sched_clean,
        ScanOrder::RowOrdered,
    )?;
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
            rows_per_zone: 4,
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

    let zoned_mixed_plan = Arc::new(Plan::zoned(
        Plan::from_partitions(float_dt, vec![h0_leaf, h1_leaf, h2_leaf]),
        mixed_zones,
    ));

    let scan_mixed = Scan::open_with_scheduler(
        zoned_mixed_plan,
        request_agg,
        sched_mixed,
        ScanOrder::RowOrdered,
    )?;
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

    let mut st_neg_zero =
        scandal::operator::scan::AccumulatorSet::try_new(std::slice::from_ref(&req_max))?;
    let mut st_pos_zero =
        scandal::operator::scan::AccumulatorSet::try_new(std::slice::from_ref(&req_max))?;
    st_neg_zero.merge_partial(0, &Scalar::primitive(-0.0_f64, Nullability::Nullable))?;
    st_pos_zero.merge_partial(0, &Scalar::primitive(0.0_f64, Nullability::Nullable))?;
    st_neg_zero.merge_from(&mut st_pos_zero)?;
    let merged_zero = st_neg_zero.finish()?[0]
        .as_primitive_opt()
        .and_then(|p| p.as_::<f64>())
        .ok_or_else(|| vortex_err!("expected f64 scalar"))?;
    assert!(
        merged_zero == 0.0 && merged_zero.is_sign_positive(),
        "Total-order merge of -0.0 and +0.0 must pick +0.0!"
    );

    Ok(())
}

/// A host function whose options serialize is still refused as a cache-key component: nothing
/// declares it free of clocks, randomness or I/O, so sharing its results could serve stale or
/// another caller's values. Wrapping it in a deterministic built-in must not launder it.
#[test]
fn host_scalar_fns_are_never_cache_key_components() -> VortexResult<()> {
    let struct_dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["denom"]),
            vec![DType::Primitive(PType::I64, Nullability::Nullable)],
        ),
        Nullability::NonNullable,
    );
    let host = CoalesceZeroEq
        .new_expr(ScalarEmptyOptions, [col("denom")])
        .bind(&struct_dtype)?;
    let wrapped =
        not(CoalesceZeroEq.new_expr(ScalarEmptyOptions, [col("denom")])).bind(&struct_dtype)?;
    let builtin = eq(col("denom"), lit(0_i64)).bind(&struct_dtype)?;

    let plan = PlanCacheIdentity::new("test", ObjectIdentity::named("host"), 0..100);
    let key = |expr| CanonicalFingerprint::conjunct_key(&plan, expr, &struct_dtype);
    assert!(key(&host).is_none());
    assert!(key(&wrapped).is_none());
    assert!(key(&builtin).is_some());
    Ok(())
}
