//! Fused dictionary-aware aggregation and Top-K zone-pruning operators over [`ScandalExec`]:
//!
//! 1. [`ScandalFusedDistinctExec`]: replaces DataFusion's 4-operator `SingleDistinctToGroupBy`
//!    subtree (`Partial -> Repartition -> FinalPartitioned -> Partial`) with a zero-copy raw-Vortex
//!    sharded bitmask distinct hash table (dictionary-deduplicated per chunk).
//! 2. [`ScandalFusedEventHourExec`]: replaces low-cardinality `(string_key, EXTRACT(HOUR FROM
//!    to_timestamp_micros(i64_col)))` `COUNT(*)` partial aggregation with a flat zero-hash
//!    `[dict_code * 25 + hour]` accumulator over raw Vortex chunks.
//! 3. [`ScandalFusedTopKGroupMinExec`]: replaces `SortExec(TopK) -> FinalPartitioned -> Repartition
//!    -> Partial -> ScandalExec` for `ORDER BY MIN(x) ASC / MAX(x) DESC LIMIT K` with wave-ordered
//!    best-first `ZonedV2` / `FileStats` dynamic cutoff pruning (pruning 99%+ of zones on roughly
//!    ordered streams while remaining 100% exact on arbitrary/unsorted layouts).
//! 4. [`ScandalFusedTopKSpanExec`]: replaces `SortExec(TopK) -> ProjectionExec(max/d - min/d) ->
//!    FinalPartitioned -> Repartition -> ScandalGroupByExec` with dictionary code-space local
//!    `(min, max)` reduction + 64-byte inline-key sharded tables + per-shard Top-K emission.

#![expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    clippy::cognitive_complexity,
    reason = "hash-table indexing, dictionary codes, and bitmask shifts operate on bounded indices"
)]

use std::any::Any;
use std::cmp::Ordering;
use std::fmt;
use std::sync::Arc;

use arrow_array::{
    ArrayRef as ArrowArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
    StringViewArray, TimestampMicrosecondArray,
};
use arrow_schema::{DataType, SchemaRef, SortOptions, TimeUnit};
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{DataFusionError, Result as DFResult, ScalarValue, Statistics};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::logical_expr::Operator as DfOp;
use datafusion::physical_expr::expressions::{BinaryExpr, Column, Literal};
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, ScalarFunctionExpr,
};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::aggregates::{AggregateExec, AggregateMode};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::metrics::{ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;
use datafusion::physical_plan::sorts::sort::SortExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::{StreamExt as _, stream};
use parking_lot::Mutex;
use rustc_hash::FxHashMap;
use scandal::compile::Blueprint;
use scandal::host::PartitionStream;
use scandal::io::IoScheduler;
use scandal::plan::{AggRequest, Emit, FieldId, IoCx, Plan, ZoneMask};
use scandal::scan::{OrderMode, Scan, ScanOptions};
use tokio::sync::{OnceCell, mpsc};
use vortex_array::IntoArray as _;
use vortex_array::VortexSessionExecute as _;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::{AggregateFnVTableExt as _, NumericalAggregateOpts};
use vortex_array::arrays::bool::BoolArrayExt as _;
use vortex_array::arrays::chunked::ChunkedArrayExt as _;
use vortex_array::arrays::dict::DictArraySlotsExt as _;
use vortex_array::arrays::struct_::StructArrayExt as _;
use vortex_array::arrays::{
    BoolArray, Chunked, Dict, PrimitiveArray, StructArray, VarBinViewArray,
};
use vortex_array::dtype::{DType, FieldName, Nullability};
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, match_each_integer_ptype};
use vortex_expr::Expression;

use crate::agg_exec::ScandalAggExpr;
use crate::exec::{ScandalExec, build_plan_properties, infer_plan_dtype};
use crate::expr::{OpenTimeDynamicPruning, PushedPredicate};
use crate::group_by_exec::ScandalGroupByExec;
use crate::optimizer::{downcast_plan, peel_coop};
use crate::provider::vortex_to_df_err;

const INLINE_MAX_LEN: usize = 32;
const MAX_BITMASK_GROUPS: usize = 64;
const HASH_BITS_MASK: u64 = (1u64 << 58) - 1;
const LEN_SHIFT: u32 = 58;
const SHARD_BATCH_SIZE: usize = 1024;

#[inline(always)]
fn prefetch_read_ptr<T>(ptr: *const T) {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        std::arch::x86_64::_mm_prefetch(ptr.cast::<i8>(), std::arch::x86_64::_MM_HINT_T0);
    }
    #[cfg(not(target_arch = "x86_64"))]
    let _ = ptr;
}

// ============================================================================
// Shared fast hashing, inline key, and Vortex array helpers
// ============================================================================

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "aes,sse4.1")]
#[inline]
unsafe fn hash_bytes_32_aes(ptr: *const u8) -> u64 {
    use std::arch::x86_64::*;
    let v0 = unsafe { _mm_loadu_si128(ptr.cast::<__m128i>()) };
    let v1 = unsafe { _mm_loadu_si128(ptr.add(16).cast::<__m128i>()) };
    let k0 = _mm_set_epi64x(
        0xa076_1d64_78bd_642f_u64 as i64,
        0xe703_7ed1_a0b4_28db_u64 as i64,
    );
    let k1 = _mm_set_epi64x(
        0x8ebc_6af0_9c88_c6e3_u64 as i64,
        0x5899_65cc_7537_4cc3_u64 as i64,
    );
    let a = _mm_aesenc_si128(v0, k0);
    let b = _mm_aesenc_si128(v1, k1);
    let c = _mm_aesenc_si128(_mm_xor_si128(a, b), k0);
    let lo = _mm_cvtsi128_si64(c) as u64;
    let hi = _mm_extract_epi64(c, 1) as u64;
    lo ^ hi
}

#[inline(always)]
fn hash_bytes_64(bytes: &[u8]) -> u64 {
    hash_bytes_64_opt(bytes, false)
}

#[inline(always)]
fn hash_bytes_64_opt(bytes: &[u8], use_aes: bool) -> u64 {
    const K0: u64 = 0xa076_1d64_78bd_642f;
    const K1: u64 = 0xe703_7ed1_a0b4_28db;
    const K2: u64 = 0x8ebc_6af0_9c88_c6e3;
    const K3: u64 = 0x5899_65cc_7537_4cc3;

    #[inline(always)]
    fn mix(a: u64, b: u64) -> u64 {
        let r = u128::from(a).wrapping_mul(u128::from(b));
        (r as u64) ^ ((r >> 64) as u64)
    }

    let len = bytes.len();
    if len == 32 {
        #[cfg(target_arch = "x86_64")]
        if use_aes {
            // SAFETY: caller verified `is_x86_feature_detected!("aes")` and `bytes.len() == 32`.
            return unsafe { hash_bytes_32_aes(bytes.as_ptr()) };
        }
        let a = u64::from_le_bytes(bytes[0..8].try_into().unwrap());
        let b = u64::from_le_bytes(bytes[8..16].try_into().unwrap());
        let c = u64::from_le_bytes(bytes[16..24].try_into().unwrap());
        let d = u64::from_le_bytes(bytes[24..32].try_into().unwrap());
        let h1 = mix(a ^ K0, b ^ K1);
        let h2 = mix(c ^ K2, d ^ K3);
        return mix(h1 ^ (len as u64), h2 ^ K0);
    }
    let _ = use_aes;

    let mut h = K0 ^ (len as u64).wrapping_mul(K1);
    let mut i = 0;
    while i + 8 <= len {
        let w = u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap());
        h = mix(h ^ w, K2);
        i += 8;
    }
    if i < len {
        let mut tail = 0u64;
        for (shift, &b) in bytes[i..].iter().enumerate() {
            tail |= u64::from(b) << (shift * 8);
        }
        h = mix(h ^ tail, K3);
    }
    mix(h, K1)
}

#[inline(always)]
fn shard_for_hash(h: u64, num_shards: usize) -> usize {
    if num_shards.is_power_of_two() {
        ((h >> 48) as usize) & (num_shards - 1)
    } else {
        ((h >> 48) as usize) % num_shards
    }
}

#[inline(always)]
fn pack_meta(hash: u64, len: usize) -> u64 {
    let encoded_len = if len <= INLINE_MAX_LEN {
        (len as u64) + 1
    } else {
        63
    };
    (encoded_len << LEN_SHIFT) | (hash & HASH_BITS_MASK)
}

#[inline(always)]
fn unpack_inline_len(meta: u64) -> Option<usize> {
    let code = (meta >> LEN_SHIFT) as usize;
    if code == 0 || code == 63 {
        None
    } else {
        Some(code - 1)
    }
}

#[inline(always)]
fn bytes_eq_inline(slot_inline: &[u8; INLINE_MAX_LEN], key: &[u8]) -> bool {
    let len = key.len();
    if len == 32 {
        let a = u64::from_ne_bytes(slot_inline[0..8].try_into().unwrap())
            ^ u64::from_ne_bytes(key[0..8].try_into().unwrap());
        let b = u64::from_ne_bytes(slot_inline[8..16].try_into().unwrap())
            ^ u64::from_ne_bytes(key[8..16].try_into().unwrap());
        let c = u64::from_ne_bytes(slot_inline[16..24].try_into().unwrap())
            ^ u64::from_ne_bytes(key[16..24].try_into().unwrap());
        let d = u64::from_ne_bytes(slot_inline[24..32].try_into().unwrap())
            ^ u64::from_ne_bytes(key[24..32].try_into().unwrap());
        return (a | b | c | d) == 0;
    }
    &slot_inline[..len] == key
}

enum ValidBits {
    AllTrue,
    AllFalse,
    Bits(Vec<bool>),
}

impl ValidBits {
    #[inline(always)]
    fn all_true(&self) -> bool {
        matches!(self, Self::AllTrue)
    }

    #[inline(always)]
    fn value(&self, i: usize) -> bool {
        match self {
            Self::AllTrue => true,
            Self::AllFalse => false,
            Self::Bits(v) => v[i],
        }
    }
}

fn validity_to_mask(v: Validity, len: usize, ctx: &mut ExecutionCtx) -> DFResult<ValidBits> {
    match v {
        Validity::NonNullable | Validity::AllValid => Ok(ValidBits::AllTrue),
        Validity::AllInvalid => Ok(ValidBits::AllFalse),
        Validity::Array(a) => {
            let b = a.execute::<BoolArray>(ctx).map_err(vortex_to_df_err)?;
            let buf = b.to_bit_buffer();
            let mut out = Vec::with_capacity(len);
            let mut all_t = true;
            for i in 0..len {
                let bit = buf.value(i);
                all_t &= bit;
                out.push(bit);
            }
            if all_t {
                Ok(ValidBits::AllTrue)
            } else {
                Ok(ValidBits::Bits(out))
            }
        }
    }
}

fn build_string_array(values: Vec<Option<String>>, dt: &DataType) -> ArrowArrayRef {
    match dt {
        DataType::Utf8View => Arc::new(StringViewArray::from(values)),
        _ => Arc::new(StringArray::from(values)),
    }
}

fn compile_two_col_bp(
    source: &ScandalExec,
    e0: &Expression,
    e1: &Expression,
    dt: &DType,
    preds: &[PushedPredicate],
) -> DFResult<Arc<Blueprint>> {
    let f = PushedPredicate::bind_conjunction(preds, dt).map_err(vortex_to_df_err)?;
    let packed = vortex_expr::pack(
        [
            (FieldName::from("_c0"), e0.clone()),
            (FieldName::from("_c1"), e1.clone()),
        ],
        Nullability::NonNullable,
    )
    .bind(dt)
    .and_then(|b| b.optimize_recursive())
    .map_err(vortex_to_df_err)?;
    Ok(Arc::new(
        Blueprint::compile_emit_with_session(f, Emit::Project(packed), source.vortex_session())
            .with_skip_unselective_dynamic(true),
    ))
}

fn match_column_idx(expr: &dyn PhysicalExpr) -> Option<usize> {
    (expr as &dyn Any)
        .downcast_ref::<Column>()
        .map(Column::index)
}

fn is_count_star_aggr(aggr: &datafusion::physical_expr::aggregate::AggregateFunctionExpr) -> bool {
    if aggr.is_distinct()
        || !aggr.order_bys().is_empty()
        || !aggr.fun().name().eq_ignore_ascii_case("count")
    {
        return false;
    }
    let exprs = aggr.expressions();
    if exprs.is_empty() {
        return true;
    }
    if exprs.len() == 1
        && let Some(lit) = (exprs[0].as_ref() as &dyn Any).downcast_ref::<Literal>()
        && !lit.value().is_null()
    {
        return true;
    }
    false
}

fn match_col_or_to_ts_micros(expr: &dyn PhysicalExpr) -> Option<(usize, bool)> {
    if let Some(c) = match_column_idx(expr) {
        return Some((c, false));
    }
    if let Some(sfn) = (expr as &dyn Any).downcast_ref::<ScalarFunctionExpr>()
        && sfn.name().eq_ignore_ascii_case("to_timestamp_micros")
        && sfn.args().len() == 1
        && let Some(c) = match_column_idx(sfn.args()[0].as_ref())
    {
        return Some((c, true));
    }
    None
}

// ============================================================================
// 1. ScandalFusedDistinctExec (Q1: GROUP BY k0, COUNT(*), COUNT(DISTINCT k1))
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DistinctOuterAgg {
    SumCount,
    CountDistinct,
}

#[repr(C, align(64))]
#[derive(Clone, Copy)]
struct DistinctSlot {
    meta: u64,
    mask: u64,
    inline: [u8; INLINE_MAX_LEN],
    ovf_off: u32,
    ovf_len: u32,
    _pad: [u8; 8],
}

impl Default for DistinctSlot {
    fn default() -> Self {
        Self {
            meta: 0,
            mask: 0,
            inline: [0u8; INLINE_MAX_LEN],
            ovf_off: 0,
            ovf_len: 0,
            _pad: [0u8; 8],
        }
    }
}

#[inline(always)]
fn fast_range_idx(hash: u64, cap: usize) -> usize {
    // Low 32 bits mixed via Lemire fast-range: single `mulq` instruction, zero division,
    // works for arbitrary non-power-of-2 capacities to avoid 2x over-allocation.
    (((hash as u128).wrapping_mul(cap as u128)) >> 64) as usize
}

struct DistinctShardTable {
    slots: Vec<DistinctSlot>,
    cap: usize,
    len: usize,
    arena: Vec<u8>,
}

fn advise_hugepage_slice<T>(slice: &[T]) {
    #[cfg(target_os = "linux")]
    {
        const MADV_HUGEPAGE: i32 = 14;
        let byte_len = std::mem::size_of_val(slice);
        if byte_len >= (2 << 20) {
            unsafe extern "C" {
                fn madvise(addr: *mut std::ffi::c_void, length: usize, advice: i32) -> i32;
            }
            let addr = slice.as_ptr() as usize;
            let page_aligned = addr & !4095usize;
            let adj_len = byte_len + (addr - page_aligned);
            // SAFETY: advisory Linux kernel hint on valid heap-allocated memory range.
            unsafe {
                let _ = madvise(
                    page_aligned as *mut std::ffi::c_void,
                    adj_len,
                    MADV_HUGEPAGE,
                );
            }
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = slice;
}

impl DistinctShardTable {
    fn alloc_zeroed_slots(cap: usize) -> Vec<DistinctSlot> {
        let layout = std::alloc::Layout::array::<DistinctSlot>(cap).expect("slot layout");
        // SAFETY: `DistinctSlot` is `#[repr(C)]` POD where all-zero bytes represent an empty slot
        // (`meta == 0`, `mask == 0`). `alloc_zeroed` uses `calloc`/demand-zeroed OS pages directly.
        let ptr = unsafe { std::alloc::alloc_zeroed(layout) }.cast::<DistinctSlot>();
        if ptr.is_null() {
            std::alloc::handle_alloc_error(layout);
        }
        let v = unsafe { Vec::from_raw_parts(ptr, cap, cap) };
        advise_hugepage_slice(&v);
        v
    }

    fn new(initial_cap: usize) -> Self {
        let cap = initial_cap.max(1024);
        let slots = Self::alloc_zeroed_slots(cap);
        Self {
            slots,
            cap,
            len: 0,
            arena: Vec::new(),
        }
    }

    #[inline(never)]
    fn grow(&mut self) {
        let new_cap = (self.cap * 3) / 2 + 1024;
        let mut new_slots = Self::alloc_zeroed_slots(new_cap);
        for s in &self.slots {
            if s.meta == 0 {
                continue;
            }
            let h = s.meta & HASH_BITS_MASK;
            let mut idx = fast_range_idx(h << 16, new_cap);
            while new_slots[idx].meta != 0 {
                idx += 1;
                if idx == new_cap {
                    idx = 0;
                }
            }
            new_slots[idx] = *s;
        }
        self.slots = new_slots;
        self.cap = new_cap;
    }

    #[inline(always)]
    fn slot_index(meta: u64, cap: usize) -> usize {
        fast_range_idx(meta << 16, cap)
    }

    #[inline(always)]
    fn insert_or_or_meta(&mut self, target_meta: u64, key: &[u8], group_mask: u64) {
        if (self.len + 1) * 20 >= self.cap * 17 {
            self.grow();
        }
        let cap = self.cap;
        let mut idx = Self::slot_index(target_meta, cap);
        let is_inline = key.len() <= INLINE_MAX_LEN;
        loop {
            let slot = unsafe { self.slots.get_unchecked_mut(idx) };
            let sm = slot.meta;
            if sm == 0 {
                slot.meta = target_meta;
                slot.mask = group_mask;
                if is_inline {
                    if key.len() == 32 {
                        slot.inline.copy_from_slice(key);
                    } else {
                        slot.inline[..key.len()].copy_from_slice(key);
                    }
                } else {
                    slot.ovf_off = self.arena.len() as u32;
                    slot.ovf_len = key.len() as u32;
                    self.arena.extend_from_slice(key);
                }
                self.len += 1;
                return;
            }
            if sm == target_meta {
                let eq = if is_inline {
                    bytes_eq_inline(&slot.inline, key)
                } else {
                    let off = slot.ovf_off as usize;
                    let len = slot.ovf_len as usize;
                    &self.arena[off..off + len] == key
                };
                if eq {
                    if (slot.mask & group_mask) != group_mask {
                        slot.mask |= group_mask;
                    }
                    return;
                }
            }
            idx += 1;
            if idx == cap {
                idx = 0;
            }
        }
    }
}

struct GroupRegistry {
    by_name: FxHashMap<Option<String>, usize>,
    names: Vec<Option<String>>,
}

impl GroupRegistry {
    fn new() -> Self {
        Self {
            by_name: FxHashMap::default(),
            names: Vec::with_capacity(MAX_BITMASK_GROUPS),
        }
    }

    fn intern(&mut self, key: Option<&str>) -> Option<usize> {
        if let Some(&id) = self.by_name.get(&key.map(str::to_owned)) {
            return Some(id);
        }
        if self.names.len() >= MAX_BITMASK_GROUPS {
            return None;
        }
        let id = self.names.len();
        let owned = key.map(str::to_owned);
        self.by_name.insert(owned.clone(), id);
        self.names.push(owned);
        Some(id)
    }
}

struct FusedDistinctRun {
    results: OnceCell<DFResult<Vec<RecordBatch>>>,
}

/// Fused zero-copy dictionary-deduplicated sharded bitmask `COUNT(DISTINCT)` over [`ScandalExec`].
pub struct ScandalFusedDistinctExec {
    source: Arc<ScandalExec>,
    key0_expr: Expression,
    key1_expr: Expression,
    outer_aggs: Vec<DistinctOuterAgg>,
    schema: SchemaRef,
    num_partitions: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    active_run: Mutex<Option<Arc<FusedDistinctRun>>>,
}

impl fmt::Debug for ScandalFusedDistinctExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalFusedDistinctExec")
            .field("key0", &self.key0_expr)
            .field("key1", &self.key1_expr)
            .field("aggs", &self.outer_aggs)
            .field("partitions", &self.num_partitions)
            .finish()
    }
}

impl DisplayAs for ScandalFusedDistinctExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalFusedDistinctExec: key0={}, distinct_key={}, aggs={:?}, partitions={}",
            self.key0_expr, self.key1_expr, self.outer_aggs, self.num_partitions
        )
    }
}

impl ExecutionPlan for ScandalFusedDistinctExec {
    fn name(&self) -> &'static str {
        "ScandalFusedDistinctExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalFusedDistinctExec takes no children".to_string(),
            ));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            source: Arc::clone(&self.source),
            key0_expr: self.key0_expr.clone(),
            key1_expr: self.key1_expr.clone(),
            outer_aggs: self.outer_aggs.clone(),
            schema: Arc::clone(&self.schema),
            num_partitions: self.num_partitions,
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
            active_run: Mutex::new(None),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let run = {
            let mut guard = self.active_run.lock();
            Arc::clone(guard.get_or_insert_with(|| {
                Arc::new(FusedDistinctRun {
                    results: OnceCell::new(),
                })
            }))
        };
        let source = Arc::clone(&self.source);
        let key0_expr = self.key0_expr.clone();
        let key1_expr = self.key1_expr.clone();
        let outer_aggs = self.outer_aggs.clone();
        let schema = Arc::clone(&self.schema);
        let num_parts = self.num_partitions;

        let out_schema = Arc::clone(&schema);
        let fut = async move {
            let all_batches = run
                .results
                .get_or_init(|| async {
                    execute_fused_distinct(
                        &source,
                        &key0_expr,
                        &key1_expr,
                        &outer_aggs,
                        &schema,
                        num_parts,
                    )
                    .await
                })
                .await;
            match all_batches {
                Ok(batches) => {
                    if let Some(b) = batches.get(partition)
                        && b.num_rows() > 0
                    {
                        Ok(Some(b.clone()))
                    } else {
                        Ok(None)
                    }
                }
                Err(e) => Err(DataFusionError::Execution(e.to_string())),
            }
        };

        let s = stream::once(fut).filter_map(|item| async move {
            match item {
                Ok(Some(b)) => Some(Ok(b)),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, s)))
    }
}

/// Single-Vec compact 48-byte shard transfer item (only 1 write stream per shard instead of 3,
/// zero padding, 768 KiB total per worker across 32 shards -> fits inside private L2 cache!).
#[repr(C)]
#[derive(Clone, Copy)]
struct DistinctItem48 {
    meta: u64,
    mask: u64,
    key: [u8; INLINE_MAX_LEN],
}

const COMPACT_SHARD_BATCH: usize = 512;

struct PackedShardBuf {
    items: Vec<DistinctItem48>,
    overflow: Vec<u8>,
}

impl PackedShardBuf {
    fn new() -> Self {
        Self {
            items: Vec::with_capacity(COMPACT_SHARD_BATCH + 256),
            overflow: Vec::new(),
        }
    }

    #[inline(always)]
    fn clear(&mut self) {
        self.items.clear();
        self.overflow.clear();
    }

    #[inline(always)]
    fn len(&self) -> usize {
        self.items.len()
    }

    #[inline(always)]
    fn push_meta(&mut self, meta: u64, key: &[u8], mask: u64) {
        let len = key.len();
        if len == 32 {
            // SAFETY: key.len() == 32 == INLINE_MAX_LEN, avoids zero-initializing 32 bytes first.
            let mut k = std::mem::MaybeUninit::<[u8; INLINE_MAX_LEN]>::uninit();
            unsafe {
                std::ptr::copy_nonoverlapping(key.as_ptr(), k.as_mut_ptr().cast::<u8>(), 32);
                self.items.push(DistinctItem48 {
                    meta,
                    mask,
                    key: k.assume_init(),
                });
            }
            return;
        }
        let mut k = [0u8; INLINE_MAX_LEN];
        if len <= INLINE_MAX_LEN {
            k[..len].copy_from_slice(key);
        } else {
            let off = self.overflow.len() as u32;
            let l32 = len as u32;
            k[0..4].copy_from_slice(&off.to_ne_bytes());
            k[4..8].copy_from_slice(&l32.to_ne_bytes());
            self.overflow.extend_from_slice(key);
        }
        self.items.push(DistinctItem48 { meta, mask, key: k });
    }

    #[inline(never)]
    fn flush_into(&mut self, table: &mut DistinctShardTable) {
        let n = self.items.len();
        if n == 0 {
            return;
        }
        const PF_DIST: usize = 32;
        let items = &self.items;
        let ovf = &self.overflow;
        let init_cap = table.cap;
        let init_ptr = table.slots.as_ptr();
        for it in items.iter().take(PF_DIST) {
            let pf_idx = DistinctShardTable::slot_index(it.meta, init_cap);
            prefetch_read_ptr(unsafe { init_ptr.add(pf_idx) });
        }
        for i in 0..n {
            if i + PF_DIST < n {
                let pf_idx = DistinctShardTable::slot_index(items[i + PF_DIST].meta, table.cap);
                prefetch_read_ptr(unsafe { table.slots.as_ptr().add(pf_idx) });
            }
            let it = &items[i];
            let slice: &[u8] = match unpack_inline_len(it.meta) {
                Some(32) => &it.key[..32],
                Some(l) => &it.key[..l],
                None => {
                    let off = u32::from_ne_bytes(it.key[0..4].try_into().unwrap()) as usize;
                    let len = u32::from_ne_bytes(it.key[4..8].try_into().unwrap()) as usize;
                    &ovf[off..off + len]
                }
            };
            table.insert_or_or_meta(it.meta, slice, it.mask);
        }
        self.clear();
    }
}

#[inline(never)]
fn accum_dict_masks_u16_u16(
    s0: &[u16],
    s1: &[u16],
    dict_to_gid: &[u8],
    local_counts: &mut [i64; MAX_BITMASK_GROUPS],
    dict_masks: &mut [u64],
) {
    let n = s0.len().min(s1.len());
    let g_len = dict_to_gid.len();
    let d_len = dict_masks.len();
    for i in 0..n {
        let c0 = s0[i] as usize;
        let c1 = s1[i] as usize;
        if c0 < g_len && c1 < d_len {
            let g = (dict_to_gid[c0] as usize) & 63;
            local_counts[g] += 1;
            dict_masks[c1] |= 1u64 << g;
        }
    }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "aes,sse4.1")]
#[inline(never)]
unsafe fn drain_dict_masks_to_packed_aes(
    dict_masks: &mut [u64],
    dict_len: usize,
    vals1: &VarBinViewArray,
    v1_valid: &ValidBits,
    num_shards: usize,
    shard_bufs: &mut [PackedShardBuf],
) {
    let all_val_ok = v1_valid.all_true();
    let masks = &mut dict_masks[..dict_len];
    let shard_mask = num_shards - 1;
    let buffers = vals1.data_buffers();
    if all_val_ok && buffers.len() == 1 {
        let views: &[vortex_array::arrays::varbinview::BinaryView] = vals1.views();
        let buf0_host = buffers[0].as_host();
        let buf0: &[u8] = buf0_host.as_slice();
        for ci in 0..dict_len {
            let m = unsafe { *masks.get_unchecked(ci) };
            if m == 0 {
                continue;
            }
            unsafe { *masks.get_unchecked_mut(ci) = 0 };
            let view = unsafe { *views.get_unchecked(ci) };
            let len = view.len() as usize;
            if len == 32 {
                let off = view.as_view().offset as usize;
                let ptr = unsafe { buf0.as_ptr().add(off) };
                let slice = unsafe { std::slice::from_raw_parts(ptr, 32) };
                let h = unsafe { hash_bytes_32_aes(ptr) };
                let meta = (33u64 << LEN_SHIFT) | (h & HASH_BITS_MASK);
                let shard = ((h >> 48) as usize) & shard_mask;
                unsafe { shard_bufs.get_unchecked_mut(shard) }.push_meta(meta, slice, m);
            } else {
                let slice = if len <= 12 {
                    view.as_inlined().value()
                } else {
                    let off = view.as_view().offset as usize;
                    &buf0[off..off + len]
                };
                let h = hash_bytes_64(slice);
                let meta = pack_meta(h, len);
                let shard = ((h >> 48) as usize) & shard_mask;
                unsafe { shard_bufs.get_unchecked_mut(shard) }.push_meta(meta, slice, m);
            }
        }
        return;
    }
    let rv1 = vals1.resolved_views();
    for ci in 0..dict_len {
        let m = masks[ci];
        if m == 0 {
            continue;
        }
        masks[ci] = 0;
        if !all_val_ok && !v1_valid.value(ci) {
            continue;
        }
        let slice = rv1.bytes(ci);
        let h = if slice.len() == 32 {
            // SAFETY: target_feature(aes, sse4.1) enabled on this function and slice.len() == 32.
            unsafe { hash_bytes_32_aes(slice.as_ptr()) }
        } else {
            hash_bytes_64(slice)
        };
        let meta = pack_meta(h, slice.len());
        let shard = ((h >> 48) as usize) & shard_mask;
        shard_bufs[shard].push_meta(meta, slice, m);
    }
}

#[inline(never)]
fn drain_dict_masks_to_packed(
    dict_masks: &mut [u64],
    dict_len: usize,
    vals1: &VarBinViewArray,
    v1_valid: &ValidBits,
    use_aes: bool,
    num_shards: usize,
    shard_bufs: &mut [PackedShardBuf],
) {
    #[cfg(target_arch = "x86_64")]
    if use_aes && num_shards.is_power_of_two() {
        // SAFETY: caller checked `is_x86_feature_detected!("aes") && sse4.1`.
        unsafe {
            drain_dict_masks_to_packed_aes(
                dict_masks, dict_len, vals1, v1_valid, num_shards, shard_bufs,
            );
        }
        return;
    }
    let _ = use_aes;
    let rv1 = vals1.resolved_views();
    let all_val_ok = v1_valid.all_true();
    let masks = &mut dict_masks[..dict_len];
    for ci in 0..dict_len {
        let m = masks[ci];
        if m == 0 {
            continue;
        }
        masks[ci] = 0;
        if !all_val_ok && !v1_valid.value(ci) {
            continue;
        }
        let slice = rv1.bytes(ci);
        let h = hash_bytes_64(slice);
        let meta = pack_meta(h, slice.len());
        let shard = shard_for_hash(h, num_shards);
        shard_bufs[shard].push_meta(meta, slice, m);
    }
}

#[inline(never)]
fn drain_indexed_to_packed(
    vals1: &VarBinViewArray,
    v1_valid: &ValidBits,
    pos_masks: &[(u32, u64)],
    use_aes: bool,
    num_shards: usize,
    shard_bufs: &mut [PackedShardBuf],
) {
    let rv1 = vals1.resolved_views();
    let all_val_ok = v1_valid.all_true();
    for &(pos, m) in pos_masks {
        let p = pos as usize;
        if !all_val_ok && !v1_valid.value(p) {
            continue;
        }
        let slice = rv1.bytes(p);
        let h = hash_bytes_64_opt(slice, use_aes);
        let meta = pack_meta(h, slice.len());
        let shard = shard_for_hash(h, num_shards);
        shard_bufs[shard].push_meta(meta, slice, m);
    }
}

async fn execute_fused_distinct(
    source: &ScandalExec,
    key0_expr: &Expression,
    key1_expr: &Expression,
    outer_aggs: &[DistinctOuterAgg],
    schema: &SchemaRef,
    num_partitions: usize,
) -> DFResult<Vec<RecordBatch>> {
    let num_workers = num_partitions.max(1);
    let num_shards = num_workers.next_power_of_two().clamp(16, 32);

    let (root_plan, blueprint, _open_cols, scheduler, pump, _cloud, _) = source
        .open_plan_for_custom_blueprint(
            &[],
            &[],
            false,
            &OpenTimeDynamicPruning::default(),
            |dt, preds| compile_two_col_bp(source, key0_expr, key1_expr, dt, preds),
        )
        .await?;

    let mut scan_options = ScanOptions::new().with_expected_workers(num_workers);
    if let Some(kv) = source.kv_cache() {
        scan_options = scan_options.with_kv_cache(Arc::clone(kv));
    }
    let total_rows_est = root_plan.row_count() as usize;
    let scan = Arc::new(
        Scan::open_with_scheduler(root_plan, blueprint, scheduler, OrderMode::Unordered)
            .with_options(scan_options)
            .with_session(source.vortex_session().clone()),
    );

    let registry = Arc::new(Mutex::new(GroupRegistry::new()));
    let global_counts = Arc::new(Mutex::new([0i64; MAX_BITMASK_GROUPS]));
    let free_pools: Arc<Vec<Mutex<Vec<PackedShardBuf>>>> = Arc::new(
        (0..num_shards)
            .map(|_| Mutex::new(Vec::with_capacity(32)))
            .collect(),
    );

    let mut shard_txs = Vec::with_capacity(num_shards);
    let mut shard_handles = Vec::with_capacity(num_shards);
    for shard_idx in 0..num_shards {
        let (tx, mut rx) = mpsc::channel::<PackedShardBuf>(128);
        shard_txs.push(tx);
        let pools_c = Arc::clone(&free_pools);
        shard_handles.push(tokio::spawn(async move {
            // Exact non-power-of-2 Lemire fast-range capacity: for 100M / 16 shards -> 327,680
            // slots (20 MiB/shard, 320 MiB total) -> zero mid-query grow/rehash!
            let init_cap = (total_rows_est / (num_shards * 19)).clamp(4_096, 163_840);
            let mut table = DistinctShardTable::new(init_cap);
            while let Some(mut chunk) = rx.recv().await {
                chunk.flush_into(&mut table);
                let mut p = pools_c[shard_idx].lock();
                if p.len() < 32 {
                    p.push(chunk);
                }
            }
            let mut distinct_per_group = [0i64; MAX_BITMASK_GROUPS];
            for slot in &table.slots {
                if slot.meta == 0 {
                    continue;
                }
                let mut m = slot.mask;
                while m != 0 {
                    let g = m.trailing_zeros() as usize;
                    distinct_per_group[g] += 1;
                    m &= m - 1;
                }
            }
            distinct_per_group
        }));
    }

    let mut scanner_handles = Vec::with_capacity(num_workers);
    for _ in 0..num_workers {
        let scan_c = Arc::clone(&scan);
        let pump_c = Arc::clone(&pump);
        let sess_c = source.vortex_session().clone();
        let reg_c = Arc::clone(&registry);
        let counts_c = Arc::clone(&global_counts);
        let pools_c = Arc::clone(&free_pools);
        let txs: Vec<_> = shard_txs.iter().cloned().collect();

        scanner_handles.push(tokio::spawn(async move {
            let mut pstream = PartitionStream::new(scan_c, pump_c);
            let mut ctx = sess_c.create_execution_ctx();
            let mut local_counts = [0i64; MAX_BITMASK_GROUPS];
            let mut local_gmap: FxHashMap<Option<String>, usize> = FxHashMap::default();
            let mut shard_bufs: Vec<PackedShardBuf> =
                (0..num_shards).map(|_| PackedShardBuf::new()).collect();
            #[cfg(target_arch = "x86_64")]
            let use_aes =
                std::is_x86_feature_detected!("aes") && std::is_x86_feature_detected!("sse4.1");
            #[cfg(not(target_arch = "x86_64"))]
            let use_aes = false;
            let mut dict_masks: Vec<u64> = Vec::new();
            let mut active_codes: Vec<u32> = Vec::new();
            let mut pos_masks: Vec<(u32, u64)> = Vec::new();
            let mut row_gids: Vec<u8> = Vec::new();
            let mut dict_to_gid: Vec<u8> = Vec::new();

            while let Some(batch_res) = pstream.next_vortex().await {
                let arr = batch_res.map_err(vortex_to_df_err)?;
                let st = arr
                    .execute::<StructArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let n = st.len();
                if n == 0 {
                    continue;
                }
                let col0 = st.unmasked_field(0).clone();
                let col1 = st.unmasked_field(1).clone();

                if let (Some(d0), Some(d1)) = (col0.as_opt::<Dict>(), col1.as_opt::<Dict>()) {
                    let vals0 = d0
                        .values()
                        .clone()
                        .execute::<VarBinViewArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let rv0 = vals0.resolved_views();
                    let v0_valid = validity_to_mask(
                        vals0.validity().map_err(vortex_to_df_err)?,
                        vals0.len(),
                        &mut ctx,
                    )?;
                    dict_to_gid.clear();
                    dict_to_gid.resize(vals0.len(), 0);
                    for vi in 0..vals0.len() {
                        let key_opt = v0_valid
                            .value(vi)
                            .then(|| std::str::from_utf8(rv0.bytes(vi)).unwrap_or(""));
                        match intern_cached(&reg_c, &mut local_gmap, key_opt) {
                            Some(g) => dict_to_gid[vi] = g as u8,
                            None => {
                                return Err(DataFusionError::Execution(
                                    "ScandalFusedDistinctExec exceeded 64 distinct groups"
                                        .to_string(),
                                ));
                            }
                        }
                    }
                    let codes0 = d0
                        .codes()
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let c0_valid = validity_to_mask(
                        codes0.validity().map_err(vortex_to_df_err)?,
                        n,
                        &mut ctx,
                    )?;
                    let all_v0 = c0_valid.all_true();
                    let null_gid = if all_v0 {
                        0usize
                    } else {
                        intern_cached(&reg_c, &mut local_gmap, None).unwrap_or(0)
                    };

                    let codes1 = d1
                        .codes()
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let c1_valid = validity_to_mask(
                        codes1.validity().map_err(vortex_to_df_err)?,
                        n,
                        &mut ctx,
                    )?;
                    let all_v1 = c1_valid.all_true();
                    let dict_len = d1.values().len();
                    if dict_masks.len() < dict_len {
                        dict_masks.resize(dict_len, 0);
                    }

                    if all_v0
                        && all_v1
                        && codes0.ptype() == vortex_array::dtype::PType::U16
                        && codes1.ptype() == vortex_array::dtype::PType::U16
                    {
                        accum_dict_masks_u16_u16(
                            codes0.as_slice::<u16>(),
                            codes1.as_slice::<u16>(),
                            &dict_to_gid,
                            &mut local_counts,
                            &mut dict_masks[..dict_len],
                        );
                    } else {
                        match_each_integer_ptype!(codes0.ptype(), |C0| {
                            let s0 = codes0.as_slice::<C0>();
                            match_each_integer_ptype!(codes1.ptype(), |C1| {
                                let s1 = codes1.as_slice::<C1>();
                                if all_v0 && all_v1 {
                                    for i in 0..n {
                                        let g = dict_to_gid[s0[i] as usize] as usize;
                                        local_counts[g] += 1;
                                        dict_masks[s1[i] as usize] |= 1u64 << g;
                                    }
                                } else {
                                    for i in 0..n {
                                        let g = if all_v0 || c0_valid.value(i) {
                                            dict_to_gid[s0[i] as usize] as usize
                                        } else {
                                            null_gid
                                        };
                                        local_counts[g] += 1;
                                        if all_v1 || c1_valid.value(i) {
                                            dict_masks[s1[i] as usize] |= 1u64 << g;
                                        }
                                    }
                                }
                            });
                        });
                    }

                    let use_sparse_take = dict_len >= 1024 && n.saturating_mul(4) < dict_len;
                    if use_sparse_take {
                        active_codes.clear();
                        pos_masks.clear();
                        for (ci, slot_m) in dict_masks[..dict_len].iter_mut().enumerate() {
                            let m = *slot_m;
                            if m != 0 {
                                *slot_m = 0;
                                let pos = active_codes.len() as u32;
                                active_codes.push(ci as u32);
                                pos_masks.push((pos, m));
                            }
                        }
                        if !active_codes.is_empty() {
                            let idx_arr = PrimitiveArray::from_iter(active_codes.iter().copied())
                                .into_array();
                            let vals1 = d1
                                .values()
                                .take(idx_arr)
                                .map_err(vortex_to_df_err)?
                                .execute::<VarBinViewArray>(&mut ctx)
                                .map_err(vortex_to_df_err)?;
                            let v1_valid = validity_to_mask(
                                vals1.validity().map_err(vortex_to_df_err)?,
                                vals1.len(),
                                &mut ctx,
                            )?;
                            drain_indexed_to_packed(
                                &vals1,
                                &v1_valid,
                                &pos_masks,
                                use_aes,
                                num_shards,
                                &mut shard_bufs,
                            );
                        }
                    } else {
                        let vals1 = d1
                            .values()
                            .clone()
                            .execute::<VarBinViewArray>(&mut ctx)
                            .map_err(vortex_to_df_err)?;
                        let v1_valid = validity_to_mask(
                            vals1.validity().map_err(vortex_to_df_err)?,
                            vals1.len(),
                            &mut ctx,
                        )?;
                        drain_dict_masks_to_packed(
                            &mut dict_masks,
                            dict_len,
                            &vals1,
                            &v1_valid,
                            use_aes,
                            num_shards,
                            &mut shard_bufs,
                        );
                    }
                    for shard in 0..num_shards {
                        if shard_bufs[shard].len() >= COMPACT_SHARD_BATCH {
                            let replacement = pools_c[shard]
                                .lock()
                                .pop()
                                .unwrap_or_else(PackedShardBuf::new);
                            let full = std::mem::replace(&mut shard_bufs[shard], replacement);
                            let _ = txs[shard].send(full).await;
                        }
                    }
                    continue;
                }

                row_gids.clear();
                row_gids.resize(n, 0);
                if let Some(d0) = col0.as_opt::<Dict>() {
                    let vals0 = d0
                        .values()
                        .clone()
                        .execute::<VarBinViewArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let rv0 = vals0.resolved_views();
                    let v0_valid = validity_to_mask(
                        vals0.validity().map_err(vortex_to_df_err)?,
                        vals0.len(),
                        &mut ctx,
                    )?;
                    dict_to_gid.clear();
                    dict_to_gid.resize(vals0.len(), 0);
                    for vi in 0..vals0.len() {
                        let key_opt = v0_valid
                            .value(vi)
                            .then(|| std::str::from_utf8(rv0.bytes(vi)).unwrap_or(""));
                        match intern_cached(&reg_c, &mut local_gmap, key_opt) {
                            Some(g) => dict_to_gid[vi] = g as u8,
                            None => {
                                return Err(DataFusionError::Execution(
                                    "ScandalFusedDistinctExec exceeded 64 distinct groups"
                                        .to_string(),
                                ));
                            }
                        }
                    }
                    let codes0 = d0
                        .codes()
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let c0_valid = validity_to_mask(
                        codes0.validity().map_err(vortex_to_df_err)?,
                        n,
                        &mut ctx,
                    )?;
                    let all_v = c0_valid.all_true();
                    let null_gid = if all_v {
                        0
                    } else {
                        intern_cached(&reg_c, &mut local_gmap, None).unwrap_or(0) as u8
                    };
                    match_each_integer_ptype!(codes0.ptype(), |C| {
                        let s = codes0.as_slice::<C>();
                        if all_v {
                            for (i, &c) in s.iter().enumerate() {
                                row_gids[i] = dict_to_gid[c as usize];
                            }
                        } else {
                            for (i, &c) in s.iter().enumerate() {
                                row_gids[i] = if c0_valid.value(i) {
                                    dict_to_gid[c as usize]
                                } else {
                                    null_gid
                                };
                            }
                        }
                    });
                } else {
                    let vbv0 = col0
                        .execute::<VarBinViewArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let rv0 = vbv0.resolved_views();
                    let v0_valid =
                        validity_to_mask(vbv0.validity().map_err(vortex_to_df_err)?, n, &mut ctx)?;
                    for i in 0..n {
                        let key_opt = v0_valid
                            .value(i)
                            .then(|| std::str::from_utf8(rv0.bytes(i)).unwrap_or(""));
                        match intern_cached(&reg_c, &mut local_gmap, key_opt) {
                            Some(g) => row_gids[i] = g as u8,
                            None => {
                                return Err(DataFusionError::Execution(
                                    "ScandalFusedDistinctExec exceeded 64 distinct groups"
                                        .to_string(),
                                ));
                            }
                        }
                    }
                }

                let col1_chunks: Vec<vortex_array::ArrayRef> =
                    if let Some(ch) = col1.as_opt::<Chunked>() {
                        ch.non_empty_chunks().cloned().collect()
                    } else {
                        vec![col1]
                    };
                let mut row_off = 0usize;
                for sub_col1 in col1_chunks {
                    let sub_n = sub_col1.len();
                    let sub_gids = &row_gids[row_off..row_off + sub_n];
                    row_off += sub_n;

                    if let Some(d1) = sub_col1.as_opt::<Dict>() {
                        let codes1 = d1
                            .codes()
                            .clone()
                            .execute::<PrimitiveArray>(&mut ctx)
                            .map_err(vortex_to_df_err)?;
                        let c1_valid = validity_to_mask(
                            codes1.validity().map_err(vortex_to_df_err)?,
                            sub_n,
                            &mut ctx,
                        )?;
                        let all_v1 = c1_valid.all_true();
                        let dict_len = d1.values().len();
                        if dict_masks.len() < dict_len {
                            dict_masks.resize(dict_len, 0);
                        }
                        match_each_integer_ptype!(codes1.ptype(), |C| {
                            let s = codes1.as_slice::<C>();
                            if all_v1 {
                                for (i, &c) in s.iter().enumerate() {
                                    let g = sub_gids[i] as usize;
                                    local_counts[g] += 1;
                                    dict_masks[c as usize] |= 1u64 << g;
                                }
                            } else {
                                for (i, &c) in s.iter().enumerate() {
                                    let g = sub_gids[i] as usize;
                                    local_counts[g] += 1;
                                    if c1_valid.value(i) {
                                        dict_masks[c as usize] |= 1u64 << g;
                                    }
                                }
                            }
                        });
                        let vals1 = d1
                            .values()
                            .clone()
                            .execute::<VarBinViewArray>(&mut ctx)
                            .map_err(vortex_to_df_err)?;
                        let v1_valid = validity_to_mask(
                            vals1.validity().map_err(vortex_to_df_err)?,
                            vals1.len(),
                            &mut ctx,
                        )?;
                        drain_dict_masks_to_packed(
                            &mut dict_masks,
                            dict_len,
                            &vals1,
                            &v1_valid,
                            use_aes,
                            num_shards,
                            &mut shard_bufs,
                        );
                    } else {
                        let vbv1 = sub_col1
                            .execute::<VarBinViewArray>(&mut ctx)
                            .map_err(vortex_to_df_err)?;
                        let v1_valid = validity_to_mask(
                            vbv1.validity().map_err(vortex_to_df_err)?,
                            sub_n,
                            &mut ctx,
                        )?;
                        let all_v1 = v1_valid.all_true();
                        pos_masks.clear();
                        for i in 0..sub_n {
                            let g = sub_gids[i] as usize;
                            local_counts[g] += 1;
                            if all_v1 || v1_valid.value(i) {
                                pos_masks.push((i as u32, 1u64 << g));
                            }
                        }
                        drain_indexed_to_packed(
                            &vbv1,
                            &v1_valid,
                            &pos_masks,
                            use_aes,
                            num_shards,
                            &mut shard_bufs,
                        );
                    }
                    for shard in 0..num_shards {
                        if shard_bufs[shard].len() >= COMPACT_SHARD_BATCH {
                            let replacement = pools_c[shard]
                                .lock()
                                .pop()
                                .unwrap_or_else(PackedShardBuf::new);
                            let full = std::mem::replace(&mut shard_bufs[shard], replacement);
                            let _ = txs[shard].send(full).await;
                        }
                    }
                }
            }

            for (shard, buf) in shard_bufs.into_iter().enumerate() {
                if buf.len() > 0 {
                    let _ = txs[shard].send(buf).await;
                }
            }
            let mut gc = counts_c.lock();
            for g in 0..MAX_BITMASK_GROUPS {
                gc[g] += local_counts[g];
            }
            Ok::<_, DataFusionError>(())
        }));
    }

    drop(shard_txs);

    for h in scanner_handles {
        h.await
            .map_err(|e| DataFusionError::Execution(e.to_string()))??;
    }

    let mut total_distinct = [0i64; MAX_BITMASK_GROUPS];
    for h in shard_handles {
        let part = h
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        for g in 0..MAX_BITMASK_GROUPS {
            total_distinct[g] += part[g];
        }
    }

    let total_counts = *global_counts.lock();
    let reg = registry.lock();
    let num_groups = reg.names.len();
    if num_groups == 0 {
        return Ok(Vec::new());
    }

    let mut out_keys: Vec<Option<String>> = Vec::with_capacity(num_groups);
    let mut out_cols_data: Vec<Vec<i64>> = outer_aggs
        .iter()
        .map(|_| Vec::with_capacity(num_groups))
        .collect();
    for g in 0..num_groups {
        if total_counts[g] == 0 && total_distinct[g] == 0 {
            continue;
        }
        out_keys.push(reg.names[g].clone());
        for (ai, agg) in outer_aggs.iter().enumerate() {
            match agg {
                DistinctOuterAgg::SumCount => out_cols_data[ai].push(total_counts[g]),
                DistinctOuterAgg::CountDistinct => out_cols_data[ai].push(total_distinct[g]),
            }
        }
    }
    if out_keys.is_empty() {
        return Ok(Vec::new());
    }

    let mut cols: Vec<ArrowArrayRef> = Vec::with_capacity(1 + outer_aggs.len());
    cols.push(build_string_array(out_keys, schema.field(0).data_type()));
    for col_vals in out_cols_data {
        cols.push(Arc::new(Int64Array::from(col_vals)));
    }
    let batch = RecordBatch::try_new(Arc::clone(schema), cols)?;
    Ok(vec![batch])
}

fn intern_cached(
    reg: &Mutex<GroupRegistry>,
    local: &mut FxHashMap<Option<String>, usize>,
    key: Option<&str>,
) -> Option<usize> {
    if let Some(k) = key {
        for (existing, &id) in local.iter() {
            if existing.as_deref() == Some(k) {
                return Some(id);
            }
        }
    } else if let Some(&id) = local.get(&None) {
        return Some(id);
    }
    let id = reg.lock().intern(key)?;
    local.insert(key.map(str::to_owned), id);
    Some(id)
}

// ============================================================================
// 2. ScandalFusedEventHourExec (Q2: GROUP BY str_col, EXTRACT(HOUR FROM ts_us))
// ============================================================================

struct FusedEventHourRun {
    result: OnceCell<Result<Option<RecordBatch>, String>>,
}

/// Fused flat-array 2-key `(str_col, EXTRACT(HOUR FROM to_timestamp_micros(i64_col)))` `COUNT(*)`
/// partial aggregate over raw Vortex chunks from [`ScandalExec`], with zero-`ts`-I/O constant-hour
/// `ZonedV2` zone short-circuiting.
pub struct ScandalFusedEventHourExec {
    source: Arc<ScandalExec>,
    key0_expr: Expression,
    ts_expr: Expression,
    schema: SchemaRef,
    num_partitions: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    active_run: Mutex<Option<Arc<FusedEventHourRun>>>,
}

impl fmt::Debug for ScandalFusedEventHourExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalFusedEventHourExec")
            .field("key0", &self.key0_expr)
            .field("ts", &self.ts_expr)
            .field("partitions", &self.num_partitions)
            .finish()
    }
}

impl DisplayAs for ScandalFusedEventHourExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalFusedEventHourExec: key0={}, hour_of({}), partitions={}",
            self.key0_expr, self.ts_expr, self.num_partitions
        )
    }
}

impl ExecutionPlan for ScandalFusedEventHourExec {
    fn name(&self) -> &'static str {
        "ScandalFusedEventHourExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalFusedEventHourExec takes no children".to_string(),
            ));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            source: Arc::clone(&self.source),
            key0_expr: self.key0_expr.clone(),
            ts_expr: self.ts_expr.clone(),
            schema: Arc::clone(&self.schema),
            num_partitions: self.num_partitions,
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
            active_run: Mutex::new(None),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let run = {
            let mut guard = self.active_run.lock();
            Arc::clone(guard.get_or_insert_with(|| {
                Arc::new(FusedEventHourRun {
                    result: OnceCell::new(),
                })
            }))
        };
        let source = Arc::clone(&self.source);
        let key0_expr = self.key0_expr.clone();
        let ts_expr = self.ts_expr.clone();
        let schema = Arc::clone(&self.schema);
        let num_workers = self.num_partitions.max(1);
        let out_schema = Arc::clone(&schema);

        let fut = async move {
            let res = run
                .result
                .get_or_init(|| async {
                    execute_fused_event_hour(&source, &key0_expr, &ts_expr, &schema, num_workers)
                        .await
                        .map_err(|e| e.to_string())
                })
                .await;
            match res {
                Ok(Some(batch)) if partition == 0 => Ok(Some(batch.clone())),
                Ok(_) => Ok(None),
                Err(e) => Err(DataFusionError::Execution(e.clone())),
            }
        };

        let s = stream::once(fut).filter_map(|item| async move {
            match item {
                Ok(Some(b)) => Some(Ok(b)),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, s)))
    }
}

async fn scan_event_hour_two_col(
    source: &ScandalExec,
    key0_expr: &Expression,
    ts_expr: &Expression,
    num_workers: usize,
) -> DFResult<Vec<(Option<String>, [i64; 25])>> {
    let (root_plan, blueprint, _open_cols, scheduler, pump, _cloud, _) = source
        .open_plan_for_custom_blueprint(
            &[],
            &[],
            false,
            &OpenTimeDynamicPruning::default(),
            |dt, preds| compile_two_col_bp(source, key0_expr, ts_expr, dt, preds),
        )
        .await?;
    let mut scan_options = ScanOptions::new().with_expected_workers(num_workers);
    if let Some(kv) = source.kv_cache() {
        scan_options = scan_options.with_kv_cache(Arc::clone(kv));
    }
    let scan = Arc::new(
        Scan::open_with_scheduler(root_plan, blueprint, scheduler, OrderMode::Unordered)
            .with_options(scan_options)
            .with_session(source.vortex_session().clone()),
    );

    let mut handles = Vec::with_capacity(num_workers);
    for _ in 0..num_workers {
        let scan_c = Arc::clone(&scan);
        let pump_c = Arc::clone(&pump);
        let sess_c = source.vortex_session().clone();
        handles.push(tokio::spawn(async move {
            let mut pstream = PartitionStream::new(scan_c, pump_c);
            let mut ctx = sess_c.create_execution_ctx();
            let mut groups: Vec<Option<String>> = Vec::new();
            let mut counts: Vec<[i64; 25]> = Vec::new();

            let get_or_add = |groups: &mut Vec<Option<String>>,
                              counts: &mut Vec<[i64; 25]>,
                              val: Option<&str>|
             -> usize {
                for (idx, existing) in groups.iter().enumerate() {
                    if existing.as_deref() == val {
                        return idx;
                    }
                }
                let id = groups.len();
                groups.push(val.map(str::to_owned));
                counts.push([0i64; 25]);
                id
            };

            while let Some(batch_res) = pstream.next_vortex().await {
                let arr = batch_res.map_err(vortex_to_df_err)?;
                let st = arr
                    .execute::<StructArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let n = st.len();
                if n == 0 {
                    continue;
                }
                let col0 = st.unmasked_field(0).clone();
                let ts_prim = st
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let ts_slice = ts_prim.as_slice::<i64>();
                let ts_valid =
                    validity_to_mask(ts_prim.validity().map_err(vortex_to_df_err)?, n, &mut ctx)?;
                let all_ts_valid = ts_valid.all_true();

                const US_PER_HOUR: i64 = 3_600_000_000;
                let mut cur_lo: i64 = i64::MAX;
                let mut cur_hi: i64 = i64::MIN;
                let mut cur_h: usize = 0;

                if let Some(d0) = col0.as_opt::<Dict>() {
                    let vals0 = d0
                        .values()
                        .clone()
                        .execute::<VarBinViewArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let rv0 = vals0.resolved_views();
                    let v0_valid = validity_to_mask(
                        vals0.validity().map_err(vortex_to_df_err)?,
                        vals0.len(),
                        &mut ctx,
                    )?;
                    let mut d2g = Vec::with_capacity(vals0.len());
                    for vi in 0..vals0.len() {
                        let s = v0_valid
                            .value(vi)
                            .then(|| std::str::from_utf8(rv0.bytes(vi)).unwrap_or(""));
                        d2g.push(get_or_add(&mut groups, &mut counts, s));
                    }
                    let codes0 = d0
                        .codes()
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let c0_valid = validity_to_mask(
                        codes0.validity().map_err(vortex_to_df_err)?,
                        n,
                        &mut ctx,
                    )?;
                    let all_c0_valid = c0_valid.all_true();
                    let null_gid = if all_c0_valid {
                        0
                    } else {
                        get_or_add(&mut groups, &mut counts, None)
                    };
                    match_each_integer_ptype!(codes0.ptype(), |C| {
                        let cs = codes0.as_slice::<C>();
                        if all_c0_valid && all_ts_valid {
                            for i in 0..n {
                                let g = d2g[cs[i] as usize];
                                let ts = ts_slice[i];
                                let h = if ts >= cur_lo && ts < cur_hi {
                                    cur_h
                                } else {
                                    let hr = ts.div_euclid(US_PER_HOUR);
                                    cur_lo = hr.saturating_mul(US_PER_HOUR);
                                    cur_hi = cur_lo.saturating_add(US_PER_HOUR);
                                    cur_h = hr.rem_euclid(24) as usize;
                                    cur_h
                                };
                                counts[g][h] += 1;
                            }
                        } else {
                            for i in 0..n {
                                let g = if c0_valid.value(i) {
                                    d2g[cs[i] as usize]
                                } else {
                                    null_gid
                                };
                                let h = if ts_valid.value(i) {
                                    let ts = ts_slice[i];
                                    if ts >= cur_lo && ts < cur_hi {
                                        cur_h
                                    } else {
                                        let hr = ts.div_euclid(US_PER_HOUR);
                                        cur_lo = hr.saturating_mul(US_PER_HOUR);
                                        cur_hi = cur_lo.saturating_add(US_PER_HOUR);
                                        cur_h = hr.rem_euclid(24) as usize;
                                        cur_h
                                    }
                                } else {
                                    24
                                };
                                counts[g][h] += 1;
                            }
                        }
                    });
                } else {
                    let vbv0 = col0
                        .execute::<VarBinViewArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let rv0 = vbv0.resolved_views();
                    let v0_valid =
                        validity_to_mask(vbv0.validity().map_err(vortex_to_df_err)?, n, &mut ctx)?;
                    for i in 0..n {
                        let s = v0_valid
                            .value(i)
                            .then(|| std::str::from_utf8(rv0.bytes(i)).unwrap_or(""));
                        let g = get_or_add(&mut groups, &mut counts, s);
                        let h = if all_ts_valid || ts_valid.value(i) {
                            let ts = ts_slice[i];
                            if ts >= cur_lo && ts < cur_hi {
                                cur_h
                            } else {
                                let hr = ts.div_euclid(US_PER_HOUR);
                                cur_lo = hr.saturating_mul(US_PER_HOUR);
                                cur_hi = cur_lo.saturating_add(US_PER_HOUR);
                                cur_h = hr.rem_euclid(24) as usize;
                                cur_h
                            }
                        } else {
                            24
                        };
                        counts[g][h] += 1;
                    }
                }
            }
            Ok::<_, DataFusionError>(groups.into_iter().zip(counts).collect::<Vec<_>>())
        }));
    }

    let mut merged: FxHashMap<Option<String>, [i64; 25]> = FxHashMap::default();
    for h in handles {
        let part = h
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))??;
        for (k, arr) in part {
            let entry = merged.entry(k).or_insert([0i64; 25]);
            for hr in 0..25 {
                entry[hr] += arr[hr];
            }
        }
    }
    Ok(merged.into_iter().collect())
}

async fn scan_constant_hour_bucket(
    sub_source: ScandalExec,
    key0_expr: Expression,
    hour: usize,
    workers_h: usize,
) -> DFResult<(usize, FxHashMap<Option<String>, i64>)> {
    let (root_plan, blueprint, _open_cols, scheduler, pump, _cloud, _) = sub_source
        .open_plan_for_custom_blueprint(
            &[],
            &[],
            false,
            &OpenTimeDynamicPruning::default(),
            |dt, preds| {
                let bound_filter =
                    PushedPredicate::bind_conjunction(preds, dt).map_err(vortex_to_df_err)?;
                let bound_key = key0_expr
                    .bind(dt)
                    .and_then(|b| b.optimize_recursive())
                    .map_err(vortex_to_df_err)?;
                Ok(Arc::new(Blueprint::compile_emit_with_session(
                    bound_filter,
                    Emit::GroupBy {
                        keys: vec![bound_key],
                        aggs: vec![AggRequest::row_count()],
                    },
                    sub_source.vortex_session(),
                )))
            },
        )
        .await?;

    let mut scan_options = ScanOptions::new().with_expected_workers(workers_h);
    if let Some(kv) = sub_source.kv_cache() {
        scan_options = scan_options.with_kv_cache(Arc::clone(kv));
    }
    let scan = Arc::new(
        Scan::open_with_scheduler(root_plan, blueprint, scheduler, OrderMode::Unordered)
            .with_options(scan_options)
            .with_session(sub_source.vortex_session().clone()),
    );

    let mut handles = Vec::with_capacity(workers_h);
    for _ in 0..workers_h {
        let scan_c = Arc::clone(&scan);
        let pump_c = Arc::clone(&pump);
        let sess_c = sub_source.vortex_session().clone();
        handles.push(tokio::spawn(async move {
            let mut pstream = PartitionStream::new(scan_c, pump_c);
            let mut ctx = sess_c.create_execution_ctx();
            let mut local: FxHashMap<Option<String>, i64> = FxHashMap::default();
            while let Some(batch_res) = pstream.next_vortex().await {
                let arr = batch_res.map_err(vortex_to_df_err)?;
                if arr.is_empty() {
                    continue;
                }
                let st = arr
                    .execute::<StructArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let n = st.len();
                if n == 0 {
                    continue;
                }
                let vbv = st
                    .unmasked_field(0)
                    .clone()
                    .execute::<VarBinViewArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let cnts = st
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let rv = vbv.resolved_views();
                let v_valid =
                    validity_to_mask(vbv.validity().map_err(vortex_to_df_err)?, n, &mut ctx)?;
                let all_v = v_valid.all_true();
                let cs = cnts.as_slice::<u64>();
                for i in 0..n {
                    let c = cs[i] as i64;
                    if all_v || v_valid.value(i) {
                        let s = std::str::from_utf8(rv.bytes(i)).unwrap_or("");
                        let mut found = false;
                        if local.len() <= 32 {
                            for (k, v) in local.iter_mut() {
                                if k.as_deref() == Some(s) {
                                    *v += c;
                                    found = true;
                                    break;
                                }
                            }
                        }
                        if !found {
                            *local.entry(Some(s.to_owned())).or_insert(0) += c;
                        }
                    } else {
                        *local.entry(None).or_insert(0) += c;
                    }
                }
            }
            Ok::<_, DataFusionError>(local)
        }));
    }

    let mut merged: FxHashMap<Option<String>, i64> = FxHashMap::default();
    for h in handles {
        let local = h
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))??;
        for (k, c) in local {
            *merged.entry(k).or_insert(0) += c;
        }
    }
    Ok((hour, merged))
}

async fn execute_fused_event_hour(
    source: &ScandalExec,
    key0_expr: &Expression,
    ts_expr: &Expression,
    schema: &SchemaRef,
    num_workers: usize,
) -> DFResult<Option<RecordBatch>> {
    let mut final_counts: FxHashMap<Option<String>, [i64; 25]> = FxHashMap::default();

    let hydrated_source = source.ensure_cached_vortex_metadata(ts_expr).await?;
    let source = hydrated_source.as_ref().unwrap_or(source);

    // Zero-`ts`-I/O constant-hour short-circuit: whenever per-zone `ZonedV2` min/max/null_count
    // prove every row in a zone maps to a single UTC hour, run a 1-column `Emit::GroupBy`
    // without reading, decoding, or filtering `ts_expr` at all.
    if let Some(part) = source.cached_vortex_zone_i64_hours(ts_expr)
        && part.total_rows > 0
        && part.constant_rows.saturating_mul(2) >= part.total_rows
    {
        let mut const_handles = Vec::new();
        for (hour, bucket) in part.hour_buckets.into_iter().enumerate() {
            if bucket.is_empty() {
                continue;
            }
            let workers_h = (bucket.len() * 2).clamp(2, 16);
            let sub = source.with_selected_file_ranges(&bucket);
            let k0 = key0_expr.clone();
            const_handles.push(tokio::spawn(async move {
                scan_constant_hour_bucket(sub, k0, hour, workers_h).await
            }));
        }

        let mixed_handle = if !part.mixed.is_empty() {
            let mixed_workers = part.mixed.len().min(num_workers).clamp(1, 8);
            let sub = source.with_selected_file_ranges(&part.mixed);
            let k0 = key0_expr.clone();
            let ts = ts_expr.clone();
            Some(tokio::spawn(async move {
                scan_event_hour_two_col(&sub, &k0, &ts, mixed_workers).await
            }))
        } else {
            None
        };

        for h in const_handles {
            let (hour, map) = h
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))??;
            for (k, c) in map {
                final_counts.entry(k).or_insert([0i64; 25])[hour] += c;
            }
        }
        if let Some(mh) = mixed_handle {
            let mixed_parts = mh
                .await
                .map_err(|e| DataFusionError::Execution(e.to_string()))??;
            for (k, arr) in mixed_parts {
                let entry = final_counts.entry(k).or_insert([0i64; 25]);
                for hr in 0..25 {
                    entry[hr] += arr[hr];
                }
            }
        }
    } else {
        for (k, arr) in scan_event_hour_two_col(source, key0_expr, ts_expr, num_workers).await? {
            let entry = final_counts.entry(k).or_insert([0i64; 25]);
            for hr in 0..25 {
                entry[hr] += arr[hr];
            }
        }
    }

    let mut out_k0: Vec<Option<String>> = Vec::new();
    let mut out_h: Vec<Option<i32>> = Vec::new();
    let mut out_c: Vec<i64> = Vec::new();
    for (k, arr) in final_counts {
        for (h, &cnt) in arr.iter().enumerate() {
            if cnt > 0 {
                out_k0.push(k.clone());
                out_h.push(if h < 24 { Some(h as i32) } else { None });
                out_c.push(cnt);
            }
        }
    }
    if out_k0.is_empty() {
        return Ok(None);
    }
    let k0_arr = build_string_array(out_k0, schema.field(0).data_type());
    let h_arr: ArrowArrayRef = match schema.field(1).data_type() {
        DataType::Float64 => Arc::new(Float64Array::from(
            out_h
                .into_iter()
                .map(|v| v.map(f64::from))
                .collect::<Vec<_>>(),
        )),
        _ => Arc::new(Int32Array::from(out_h)),
    };
    let c_arr: ArrowArrayRef = Arc::new(Int64Array::from(out_c));
    let batch = RecordBatch::try_new(Arc::clone(schema), vec![k0_arr, h_arr, c_arr])?;
    Ok(Some(batch))
}

// ============================================================================
// 3. ScandalFusedTopKGroupMinExec (Q3: Top-K GROUP BY k0 ORDER BY MIN/MAX)
// ============================================================================

/// Wave-ordered best-first zone-pruned Top-K `GROUP BY k0` `MIN(x)` / `MAX(x)` executor.
pub struct ScandalFusedTopKGroupMinExec {
    source: Arc<ScandalExec>,
    key_expr: Expression,
    val_expr: Expression,
    is_max: bool,
    val_is_ts_micros: bool,
    fetch: usize,
    key_sort_opts: SortOptions,
    val_sort_opts: SortOptions,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl fmt::Debug for ScandalFusedTopKGroupMinExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalFusedTopKGroupMinExec")
            .field("key", &self.key_expr)
            .field("val", &self.val_expr)
            .field("is_max", &self.is_max)
            .field("fetch", &self.fetch)
            .finish()
    }
}

impl DisplayAs for ScandalFusedTopKGroupMinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalFusedTopKGroupMinExec: key={}, {}({}), fetch={}",
            self.key_expr,
            if self.is_max { "MAX" } else { "MIN" },
            self.val_expr,
            self.fetch
        )
    }
}

impl ExecutionPlan for ScandalFusedTopKGroupMinExec {
    fn name(&self) -> &'static str {
        "ScandalFusedTopKGroupMinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalFusedTopKGroupMinExec takes no children".to_string(),
            ));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(self)
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let out_schema = Arc::clone(&self.schema);
        if partition != 0 {
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                out_schema,
                stream::empty(),
            )));
        }
        let source = Arc::clone(&self.source);
        let key_expr = self.key_expr.clone();
        let val_expr = self.val_expr.clone();
        let is_max = self.is_max;
        let val_is_ts_micros = self.val_is_ts_micros;
        let fetch = self.fetch;
        let key_sort_opts = self.key_sort_opts;
        let val_sort_opts = self.val_sort_opts;
        let schema = Arc::clone(&self.schema);

        let fut = async move {
            execute_topk_group_min_wave(
                &source,
                &key_expr,
                &val_expr,
                is_max,
                val_is_ts_micros,
                fetch,
                key_sort_opts,
                val_sort_opts,
                &schema,
            )
            .await
        };
        let s = stream::once(fut).filter_map(|item| async move {
            match item {
                Ok(Some(b)) => Some(Ok(b)),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, s)))
    }
}

fn collect_plan_units(p: &Arc<Plan>, out: &mut Vec<Arc<Plan>>) {
    match p.as_ref() {
        Plan::Concat { children, .. } => {
            for c in children {
                collect_plan_units(c, out);
            }
        }
        _ => out.push(Arc::clone(p)),
    }
}

fn scalar_as_i64(sc: &Scalar) -> Option<i64> {
    if sc.is_null() {
        return None;
    }
    let p = sc.as_primitive_opt()?;
    p.as_::<i64>()
}

#[expect(clippy::too_many_arguments)]
async fn execute_topk_group_min_wave(
    source: &ScandalExec,
    key_expr: &Expression,
    val_expr: &Expression,
    is_max: bool,
    val_is_ts_micros: bool,
    fetch: usize,
    key_sort_opts: SortOptions,
    val_sort_opts: SortOptions,
    schema: &SchemaRef,
) -> DFResult<Option<RecordBatch>> {
    if fetch == 0 {
        return Ok(None);
    }

    async fn run_zone_waves_on_source(
        sub_source: &ScandalExec,
        key_expr: &Expression,
        val_expr: &Expression,
        is_max: bool,
        fetch: usize,
        group_best: &mut FxHashMap<Option<String>, i64>,
    ) -> DFResult<()> {
        let (root_plan, blueprint, _open_cols, scheduler, pump, _cloud, _) = sub_source
            .open_plan_for_custom_blueprint_with_emit_zone(
                Some(1),
                true,
                &OpenTimeDynamicPruning::default(),
                |dt, preds| compile_two_col_bp(sub_source, key_expr, val_expr, dt, preds),
            )
            .await?;

        let val_field_id: Option<FieldId> = match &blueprint.emit {
            Emit::Project(packed) => {
                if packed.children().len() == 2 {
                    let c1 = packed.child(1);
                    if let Some(name) =
                        c1.as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
                        && c1.children().len() == 1
                        && c1.child(0).is_root()
                        && let Ok(root_dt) = infer_plan_dtype(&root_plan)
                        && let Some(sf) = root_dt.as_struct_fields_opt()
                    {
                        sf.find(name.as_ref()).map(FieldId)
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            _ => None,
        };

        let mut units = Vec::new();
        collect_plan_units(&root_plan, &mut units);
        if units.is_empty() {
            return Ok(());
        }

        let mut keyed_units: Vec<(Option<i64>, usize, Arc<Plan>)> = Vec::with_capacity(units.len());
        if let Some(vfid) = val_field_id {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
            let bound_fn = if is_max {
                Max.bind(NumericalAggregateOpts::default())
            } else {
                Min.bind(NumericalAggregateOpts::default())
            };

            for (orig_idx, unit) in units.into_iter().enumerate() {
                let mut bound: Option<i64> = None;
                if let Plan::Indexed { data, evidence } = unit.as_ref() {
                    let nzones = evidence.zone_bounds().len();
                    if nzones > 0 {
                        let mask = ZoneMask {
                            live: vec![true; nzones],
                        };
                        let unit_dtype = infer_plan_dtype(data).unwrap_or(DType::Null);
                        if let Ok(req) = AggRequest::top_field(&unit_dtype, vfid, bound_fn.clone())
                            && let Ok(partials) = crate::provider::drive_with_pump(
                                evidence.eval_aggregate(&req, &mask, &mut io_cx),
                                &pump,
                            )
                            .await
                        {
                            let mut all_known = partials.len() == nzones;
                            for part_opt in partials {
                                let Some(sc) = part_opt else {
                                    all_known = false;
                                    break;
                                };
                                let Some(v) = scalar_as_i64(&sc) else {
                                    all_known = false;
                                    break;
                                };
                                bound = Some(match bound {
                                    None => v,
                                    Some(cur) => {
                                        if is_max {
                                            cur.max(v)
                                        } else {
                                            cur.min(v)
                                        }
                                    }
                                });
                            }
                            if !all_known {
                                bound = None;
                            }
                        }
                    }
                }
                keyed_units.push((bound, orig_idx, unit));
            }
        } else {
            for (orig_idx, unit) in units.into_iter().enumerate() {
                keyed_units.push((None, orig_idx, unit));
            }
        }

        keyed_units.sort_by(|a, b| match (a.0, b.0) {
            (None, None) => a.1.cmp(&b.1),
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(va), Some(vb)) => {
                if is_max {
                    vb.cmp(&va).then_with(|| a.1.cmp(&b.1))
                } else {
                    va.cmp(&vb).then_with(|| a.1.cmp(&b.1))
                }
            }
        });

        let mut cursor = 0usize;
        let mut wave_size = 1usize;
        let root_dtype = infer_plan_dtype(&root_plan).map_err(vortex_to_df_err)?;

        while cursor < keyed_units.len() {
            let cutoff: Option<i64> = if group_best.len() >= fetch {
                let mut vals: Vec<i64> = group_best.values().copied().collect();
                vals.sort_unstable();
                if is_max {
                    Some(vals[vals.len() - fetch])
                } else {
                    Some(vals[fetch - 1])
                }
            } else {
                None
            };

            let mut wave_children: Vec<Arc<Plan>> = Vec::with_capacity(wave_size);
            while cursor < keyed_units.len() && wave_children.len() < wave_size {
                let (bound, _, ref unit) = keyed_units[cursor];
                if let (Some(c), Some(b)) = (cutoff, bound) {
                    let can_prune = if is_max { b < c } else { b > c };
                    if can_prune {
                        cursor = keyed_units.len();
                        break;
                    }
                }
                wave_children.push(Arc::clone(unit));
                cursor += 1;
            }
            if wave_children.is_empty() {
                break;
            }

            let wave_rows: u64 = wave_children.iter().map(|c| c.row_count()).sum();
            let wave_plan = if wave_children.len() == 1 {
                wave_children.pop().unwrap()
            } else {
                Arc::new(Plan::Concat {
                    row_count: wave_rows,
                    dtype: root_dtype.clone(),
                    children: wave_children,
                })
            };

            let wave_workers = wave_size.min(16).max(1);
            let mut scan_options = ScanOptions::new().with_expected_workers(wave_workers);
            if let Some(kv) = sub_source.kv_cache() {
                scan_options = scan_options.with_kv_cache(Arc::clone(kv));
            }
            let scan = Arc::new(
                Scan::open_with_scheduler(
                    wave_plan,
                    Arc::clone(&blueprint),
                    Arc::clone(&scheduler),
                    OrderMode::Unordered,
                )
                .with_options(scan_options)
                .with_session(sub_source.vortex_session().clone()),
            );

            let mut handles = Vec::with_capacity(wave_workers);
            for _ in 0..wave_workers {
                let scan_c = Arc::clone(&scan);
                let pump_c = Arc::clone(&pump);
                let sess_c = sub_source.vortex_session().clone();
                handles.push(tokio::spawn(async move {
                    let mut pstream = PartitionStream::new(scan_c, pump_c);
                    let mut ctx = sess_c.create_execution_ctx();
                    let mut local: FxHashMap<Option<String>, i64> = FxHashMap::default();
                    let mut dict_best: Vec<i64> = Vec::new();
                    let mut dict_seen: Vec<u8> = Vec::new();
                    let mut active_codes: Vec<u32> = Vec::new();

                    while let Some(batch_res) = pstream.next_vortex().await {
                        let arr = batch_res.map_err(vortex_to_df_err)?;
                        let st = arr
                            .execute::<StructArray>(&mut ctx)
                            .map_err(vortex_to_df_err)?;
                        let n = st.len();
                        if n == 0 {
                            continue;
                        }
                        let col0 = st.unmasked_field(0).clone();
                        let val_prim = st
                            .unmasked_field(1)
                            .clone()
                            .execute::<PrimitiveArray>(&mut ctx)
                            .map_err(vortex_to_df_err)?;
                        let vs = val_prim.as_slice::<i64>();
                        let v_valid = validity_to_mask(
                            val_prim.validity().map_err(vortex_to_df_err)?,
                            n,
                            &mut ctx,
                        )?;
                        let all_v = v_valid.all_true();

                        // Sparse dictionary fast path: avoids decoding 55K OnPair entries for ~400 active rows!
                        if let Some(d0) = col0.as_opt::<Dict>() {
                            let codes0 = d0
                                .codes()
                                .clone()
                                .execute::<PrimitiveArray>(&mut ctx)
                                .map_err(vortex_to_df_err)?;
                            let c0_valid = validity_to_mask(
                                codes0.validity().map_err(vortex_to_df_err)?,
                                n,
                                &mut ctx,
                            )?;
                            let all_c0 = c0_valid.all_true();
                            let dict_len = d0.values().len();
                            if dict_seen.len() < dict_len {
                                dict_seen.resize(dict_len, 0);
                                dict_best
                                    .resize(dict_len, if is_max { i64::MIN } else { i64::MAX });
                            }
                            active_codes.clear();

                            match_each_integer_ptype!(codes0.ptype(), |C| {
                                let cs = codes0.as_slice::<C>();
                                for i in 0..n {
                                    if !all_v && !v_valid.value(i) {
                                        continue;
                                    }
                                    let v = vs[i];
                                    if !all_c0 && !c0_valid.value(i) {
                                        local
                                            .entry(None)
                                            .and_modify(|cur| {
                                                if is_max {
                                                    if v > *cur {
                                                        *cur = v;
                                                    }
                                                } else if v < *cur {
                                                    *cur = v;
                                                }
                                            })
                                            .or_insert(v);
                                        continue;
                                    }
                                    let ci = cs[i] as usize;
                                    if dict_seen[ci] == 0 {
                                        dict_seen[ci] = 1;
                                        dict_best[ci] = v;
                                        active_codes.push(ci as u32);
                                    } else if is_max {
                                        if v > dict_best[ci] {
                                            dict_best[ci] = v;
                                        }
                                    } else if v < dict_best[ci] {
                                        dict_best[ci] = v;
                                    }
                                }
                            });

                            let use_sparse =
                                dict_len >= 1024 && active_codes.len().saturating_mul(4) < dict_len;
                            if use_sparse {
                                let idx_arr =
                                    PrimitiveArray::from_iter(active_codes.iter().copied())
                                        .into_array();
                                let vals0 = d0
                                    .values()
                                    .take(idx_arr)
                                    .map_err(vortex_to_df_err)?
                                    .execute::<VarBinViewArray>(&mut ctx)
                                    .map_err(vortex_to_df_err)?;
                                let rv0 = vals0.resolved_views();
                                let v0_valid = validity_to_mask(
                                    vals0.validity().map_err(vortex_to_df_err)?,
                                    vals0.len(),
                                    &mut ctx,
                                )?;
                                let all_v0 = v0_valid.all_true();
                                for (pos, &code_u32) in active_codes.iter().enumerate() {
                                    let ci = code_u32 as usize;
                                    dict_seen[ci] = 0;
                                    let v = dict_best[ci];
                                    let k = if all_v0 || v0_valid.value(pos) {
                                        Some(
                                            std::str::from_utf8(rv0.bytes(pos))
                                                .unwrap_or("")
                                                .to_owned(),
                                        )
                                    } else {
                                        None
                                    };
                                    local
                                        .entry(k)
                                        .and_modify(|cur| {
                                            if is_max {
                                                if v > *cur {
                                                    *cur = v;
                                                }
                                            } else if v < *cur {
                                                *cur = v;
                                            }
                                        })
                                        .or_insert(v);
                                }
                            } else {
                                let vals0 = d0
                                    .values()
                                    .clone()
                                    .execute::<VarBinViewArray>(&mut ctx)
                                    .map_err(vortex_to_df_err)?;
                                let rv0 = vals0.resolved_views();
                                let v0_valid = validity_to_mask(
                                    vals0.validity().map_err(vortex_to_df_err)?,
                                    vals0.len(),
                                    &mut ctx,
                                )?;
                                let all_v0 = v0_valid.all_true();
                                for &code_u32 in &active_codes {
                                    let ci = code_u32 as usize;
                                    dict_seen[ci] = 0;
                                    let v = dict_best[ci];
                                    let k = if all_v0 || v0_valid.value(ci) {
                                        Some(
                                            std::str::from_utf8(rv0.bytes(ci))
                                                .unwrap_or("")
                                                .to_owned(),
                                        )
                                    } else {
                                        None
                                    };
                                    local
                                        .entry(k)
                                        .and_modify(|cur| {
                                            if is_max {
                                                if v > *cur {
                                                    *cur = v;
                                                }
                                            } else if v < *cur {
                                                *cur = v;
                                            }
                                        })
                                        .or_insert(v);
                                }
                            }
                            continue;
                        }

                        let vbv0 = col0
                            .execute::<VarBinViewArray>(&mut ctx)
                            .map_err(vortex_to_df_err)?;
                        let rv0 = vbv0.resolved_views();
                        let k_valid = validity_to_mask(
                            vbv0.validity().map_err(vortex_to_df_err)?,
                            n,
                            &mut ctx,
                        )?;
                        let all_k = k_valid.all_true();
                        for i in 0..n {
                            if !all_v && !v_valid.value(i) {
                                continue;
                            }
                            let v = vs[i];
                            let k = if all_k || k_valid.value(i) {
                                Some(std::str::from_utf8(rv0.bytes(i)).unwrap_or("").to_owned())
                            } else {
                                None
                            };
                            local
                                .entry(k)
                                .and_modify(|cur| {
                                    if is_max {
                                        if v > *cur {
                                            *cur = v;
                                        }
                                    } else if v < *cur {
                                        *cur = v;
                                    }
                                })
                                .or_insert(v);
                        }
                    }
                    Ok::<_, DataFusionError>(local)
                }));
            }

            for h in handles {
                let local = h
                    .await
                    .map_err(|e| DataFusionError::Execution(e.to_string()))??;
                for (k, v) in local {
                    group_best
                        .entry(k)
                        .and_modify(|cur| {
                            if is_max {
                                if v > *cur {
                                    *cur = v;
                                }
                            } else if v < *cur {
                                *cur = v;
                            }
                        })
                        .or_insert(v);
                }
            }

            wave_size = (wave_size * 2).min(64);
        }
        Ok(())
    }

    let mut group_best: FxHashMap<Option<String>, i64> = FxHashMap::default();

    let hydrated_source = source.ensure_cached_vortex_metadata(val_expr).await?;
    let source = hydrated_source.as_ref().unwrap_or(source);

    // 2-Level File-First -> Zone-Second Dynamic Wave Pruning:
    // Rank all cached Vortex files in ~50 us using in-memory whole-file `zones_0` min/max,
    // and only open/expand zones of files whose bound can still beat the running Top-K cutoff.
    if let Some(mut file_bounds) = source.cached_vortex_file_i64_bounds(val_expr, is_max)
        && file_bounds.len() > 1
    {
        file_bounds.sort_by(|a, b| match (a.0, b.0) {
            (None, None) => a.1.cmp(&b.1),
            (None, Some(_)) => Ordering::Less,
            (Some(_), None) => Ordering::Greater,
            (Some(va), Some(vb)) => {
                if is_max {
                    vb.cmp(&va).then_with(|| a.1.cmp(&b.1))
                } else {
                    va.cmp(&vb).then_with(|| a.1.cmp(&b.1))
                }
            }
        });

        let mut fcursor = 0usize;
        let mut fbatch_size = 1usize;
        while fcursor < file_bounds.len() {
            let cutoff: Option<i64> = if group_best.len() >= fetch {
                let mut vals: Vec<i64> = group_best.values().copied().collect();
                vals.sort_unstable();
                if is_max {
                    Some(vals[vals.len() - fetch])
                } else {
                    Some(vals[fetch - 1])
                }
            } else {
                None
            };

            let mut selected = Vec::with_capacity(fbatch_size);
            while fcursor < file_bounds.len() && selected.len() < fbatch_size {
                let (bound, fidx) = file_bounds[fcursor];
                if let (Some(c), Some(b)) = (cutoff, bound) {
                    let can_prune = if is_max { b < c } else { b > c };
                    if can_prune {
                        fcursor = file_bounds.len();
                        break;
                    }
                }
                selected.push(fidx);
                fcursor += 1;
            }
            if selected.is_empty() {
                break;
            }

            let sub_source = source.with_selected_files(&selected);
            run_zone_waves_on_source(
                &sub_source,
                key_expr,
                val_expr,
                is_max,
                fetch,
                &mut group_best,
            )
            .await?;
            fbatch_size = (fbatch_size * 2).min(16);
        }
    } else {
        run_zone_waves_on_source(source, key_expr, val_expr, is_max, fetch, &mut group_best)
            .await?;
    }

    if group_best.is_empty() {
        return Ok(None);
    }

    let mut ranked: Vec<(Option<String>, i64)> = group_best.into_iter().collect();
    ranked.sort_by(|(ka, va), (kb, vb)| {
        let ord_v = if val_sort_opts.descending {
            vb.cmp(va)
        } else {
            va.cmp(vb)
        };
        if ord_v != Ordering::Equal {
            return ord_v;
        }
        match (ka, kb) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => {
                if key_sort_opts.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (Some(_), None) => {
                if key_sort_opts.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (Some(sa), Some(sb)) => {
                if key_sort_opts.descending {
                    sb.cmp(sa)
                } else {
                    sa.cmp(sb)
                }
            }
        }
    });
    ranked.truncate(fetch);

    let keys: Vec<Option<String>> = ranked.iter().map(|(k, _)| k.clone()).collect();
    let vals: Vec<i64> = ranked.iter().map(|(_, v)| *v).collect();
    let k_arr = build_string_array(keys, schema.field(0).data_type());
    let v_arr: ArrowArrayRef = if val_is_ts_micros
        || matches!(
            schema.field(1).data_type(),
            DataType::Timestamp(TimeUnit::Microsecond, None)
        ) {
        Arc::new(TimestampMicrosecondArray::from(vals))
    } else {
        Arc::new(Int64Array::from(vals))
    };
    let batch = RecordBatch::try_new(Arc::clone(schema), vec![k_arr, v_arr])?;
    Ok(Some(batch))
}

// ============================================================================
// 4. ScandalFusedTopKSpanExec (Q4: Top-K GROUP BY k0 MAX(x)/d - MIN(x)/d)
// ============================================================================

#[repr(C, align(64))]
#[derive(Clone, Copy)]
struct MinMaxSlot {
    meta: u64,
    min_v: i64,
    max_v: i64,
    inline: [u8; INLINE_MAX_LEN],
    ovf_off: u32,
    ovf_len: u32,
}

impl Default for MinMaxSlot {
    fn default() -> Self {
        Self {
            meta: 0,
            min_v: i64::MAX,
            max_v: i64::MIN,
            inline: [0u8; INLINE_MAX_LEN],
            ovf_off: 0,
            ovf_len: 0,
        }
    }
}

struct MinMaxShardTable {
    slots: Vec<MinMaxSlot>,
    mask_idx: usize,
    len: usize,
    arena: Vec<u8>,
}

impl MinMaxShardTable {
    fn new(initial_cap: usize) -> Self {
        let cap = initial_cap.max(1024).next_power_of_two();
        Self {
            slots: vec![MinMaxSlot::default(); cap],
            mask_idx: cap - 1,
            len: 0,
            arena: Vec::new(),
        }
    }

    #[inline]
    fn grow(&mut self) {
        let new_cap = self.slots.len() * 2;
        let new_mask = new_cap - 1;
        let mut new_slots = vec![MinMaxSlot::default(); new_cap];
        for s in &self.slots {
            if s.meta == 0 {
                continue;
            }
            let mut idx = (s.meta as usize) & new_mask;
            while new_slots[idx].meta != 0 {
                idx = (idx + 1) & new_mask;
            }
            new_slots[idx] = *s;
        }
        self.slots = new_slots;
        self.mask_idx = new_mask;
    }

    #[inline]
    fn merge(&mut self, hash: u64, key: &[u8], min_v: i64, max_v: i64) {
        if (self.len + 1) * 10 >= self.slots.len() * 7 {
            self.grow();
        }
        let target_meta = pack_meta(hash, key.len());
        let mut idx = (target_meta as usize) & self.mask_idx;
        let is_inline = key.len() <= INLINE_MAX_LEN;
        loop {
            let slot = &mut self.slots[idx];
            if slot.meta == 0 {
                slot.meta = target_meta;
                slot.min_v = min_v;
                slot.max_v = max_v;
                if is_inline {
                    slot.inline[..key.len()].copy_from_slice(key);
                } else {
                    slot.ovf_off = self.arena.len() as u32;
                    slot.ovf_len = key.len() as u32;
                    self.arena.extend_from_slice(key);
                }
                self.len += 1;
                return;
            }
            if slot.meta == target_meta {
                let eq = if is_inline {
                    bytes_eq_inline(&slot.inline, key)
                } else {
                    let off = slot.ovf_off as usize;
                    let len = slot.ovf_len as usize;
                    &self.arena[off..off + len] == key
                };
                if eq {
                    if min_v < slot.min_v {
                        slot.min_v = min_v;
                    }
                    if max_v > slot.max_v {
                        slot.max_v = max_v;
                    }
                    return;
                }
            }
            idx = (idx + 1) & self.mask_idx;
        }
    }

    fn key_str<'a>(&'a self, slot: &'a MinMaxSlot) -> &'a str {
        let bytes = if let Some(len) = unpack_inline_len(slot.meta) {
            &slot.inline[..len]
        } else {
            let off = slot.ovf_off as usize;
            let len = slot.ovf_len as usize;
            &self.arena[off..off + len]
        };
        std::str::from_utf8(bytes).unwrap_or("")
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
struct MinMaxItem {
    hash: u64,
    min_v: i64,
    max_v: i64,
    key: [u8; INLINE_MAX_LEN],
    len: u32,
    ovf_off: u32,
}

struct MinMaxShardBuf {
    items: Vec<MinMaxItem>,
    overflow: Vec<u8>,
}

impl MinMaxShardBuf {
    fn new() -> Self {
        Self {
            items: Vec::with_capacity(SHARD_BATCH_SIZE),
            overflow: Vec::new(),
        }
    }

    #[inline(always)]
    fn push(&mut self, hash: u64, key: &[u8], min_v: i64, max_v: i64) {
        let len = key.len();
        let mut inline = [0u8; INLINE_MAX_LEN];
        let ovf_off = if len <= INLINE_MAX_LEN {
            if len == 32 {
                inline.copy_from_slice(key);
            } else {
                inline[..len].copy_from_slice(key);
            }
            0u32
        } else {
            let off = self.overflow.len() as u32;
            self.overflow.extend_from_slice(key);
            off
        };
        self.items.push(MinMaxItem {
            hash,
            min_v,
            max_v,
            key: inline,
            len: len as u32,
            ovf_off,
        });
    }

    #[inline(always)]
    fn len(&self) -> usize {
        self.items.len()
    }

    #[inline]
    fn flush_into(&mut self, table: &mut MinMaxShardTable) {
        let n = self.items.len();
        if n == 0 {
            return;
        }
        const PF_DIST: usize = 16;
        let items = &self.items;
        let ovf = &self.overflow;
        for i in 0..n {
            if i + PF_DIST < n {
                let pf_idx = (items[i + PF_DIST].hash as usize) & table.mask_idx;
                prefetch_read_ptr(unsafe { table.slots.as_ptr().add(pf_idx) });
            }
            let it = &items[i];
            let l = it.len as usize;
            let slice = if l <= INLINE_MAX_LEN {
                &it.key[..l]
            } else {
                let off = it.ovf_off as usize;
                &ovf[off..off + l]
            };
            table.merge(it.hash, slice, it.min_v, it.max_v);
        }
        self.items.clear();
        self.overflow.clear();
    }
}

struct FusedSpanRun {
    results: OnceCell<DFResult<Vec<RecordBatch>>>,
}

/// Fused dictionary code-space `(min, max)` + 64-byte inline-key sharded Top-K span executor.
pub struct ScandalFusedTopKSpanExec {
    source: Arc<ScandalExec>,
    key_expr: Expression,
    val_expr: Expression,
    divisor: i64,
    fetch: usize,
    span_sort_opts: SortOptions,
    key_sort_opts: SortOptions,
    schema: SchemaRef,
    num_partitions: usize,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    active_run: Mutex<Option<Arc<FusedSpanRun>>>,
}

impl fmt::Debug for ScandalFusedTopKSpanExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScandalFusedTopKSpanExec")
            .field("key", &self.key_expr)
            .field("val", &self.val_expr)
            .field("divisor", &self.divisor)
            .field("fetch", &self.fetch)
            .finish()
    }
}

impl DisplayAs for ScandalFusedTopKSpanExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ScandalFusedTopKSpanExec: key={}, span({}/{}), fetch={}, partitions={}",
            self.key_expr, self.val_expr, self.divisor, self.fetch, self.num_partitions
        )
    }
}

impl ExecutionPlan for ScandalFusedTopKSpanExec {
    fn name(&self) -> &'static str {
        "ScandalFusedTopKSpanExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        if !children.is_empty() {
            return Err(DataFusionError::Internal(
                "ScandalFusedTopKSpanExec takes no children".to_string(),
            ));
        }
        Ok(self)
    }

    fn reset_state(self: Arc<Self>) -> DFResult<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            source: Arc::clone(&self.source),
            key_expr: self.key_expr.clone(),
            val_expr: self.val_expr.clone(),
            divisor: self.divisor,
            fetch: self.fetch,
            span_sort_opts: self.span_sort_opts,
            key_sort_opts: self.key_sort_opts,
            schema: Arc::clone(&self.schema),
            num_partitions: self.num_partitions,
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
            active_run: Mutex::new(None),
        }))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn apply_expressions(
        &self,
        _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> DFResult<TreeNodeRecursion>,
    ) -> DFResult<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn statistics_from_inputs(
        &self,
        _input_stats: &[Arc<Statistics>],
        _args: &StatisticsArgs,
    ) -> DFResult<Arc<Statistics>> {
        Ok(Arc::new(Statistics::new_unknown(&self.schema)))
    }

    fn execute(
        &self,
        partition: usize,
        _context: Arc<TaskContext>,
    ) -> DFResult<SendableRecordBatchStream> {
        let run = {
            let mut guard = self.active_run.lock();
            Arc::clone(guard.get_or_insert_with(|| {
                Arc::new(FusedSpanRun {
                    results: OnceCell::new(),
                })
            }))
        };
        let source = Arc::clone(&self.source);
        let key_expr = self.key_expr.clone();
        let val_expr = self.val_expr.clone();
        let divisor = self.divisor;
        let fetch = self.fetch;
        let span_sort_opts = self.span_sort_opts;
        let key_sort_opts = self.key_sort_opts;
        let schema = Arc::clone(&self.schema);
        let num_parts = self.num_partitions;
        let out_schema = Arc::clone(&schema);

        let fut = async move {
            let all = run
                .results
                .get_or_init(|| async {
                    execute_fused_topk_span(
                        &source,
                        &key_expr,
                        &val_expr,
                        divisor,
                        fetch,
                        span_sort_opts,
                        key_sort_opts,
                        &schema,
                        num_parts,
                    )
                    .await
                })
                .await;
            match all {
                Ok(batches) => {
                    if let Some(b) = batches.get(partition)
                        && b.num_rows() > 0
                    {
                        Ok(Some(b.clone()))
                    } else {
                        Ok(None)
                    }
                }
                Err(e) => Err(DataFusionError::Execution(e.to_string())),
            }
        };
        let s = stream::once(fut).filter_map(|item| async move {
            match item {
                Ok(Some(b)) => Some(Ok(b)),
                Ok(None) => None,
                Err(e) => Some(Err(e)),
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(out_schema, s)))
    }
}

fn compute_span_cutoff(
    group_minmax: &FxHashMap<Option<String>, (i64, i64)>,
    divisor: i64,
    fetch: usize,
) -> Option<i128> {
    if group_minmax.len() < fetch || fetch == 0 {
        return None;
    }
    let mut spans: Vec<i128> = group_minmax
        .values()
        .map(|&(mn, mx)| i128::from(mx / divisor) - i128::from(mn / divisor))
        .collect();
    let kth = fetch - 1;
    spans.select_nth_unstable_by(kth, |a, b| b.cmp(a));
    Some(spans[kth])
}

async fn scan_span_units_into(
    units: Vec<Arc<Plan>>,
    root_dtype: &DType,
    blueprint: &Arc<Blueprint>,
    scheduler: &Arc<IoScheduler>,
    pump: &Arc<scandal::host::SharedIoPump>,
    sub_source: &ScandalExec,
    max_workers: usize,
    group_minmax: &mut FxHashMap<Option<String>, (i64, i64)>,
    observed_bounds: Option<&mut (i64, i64)>,
) -> DFResult<()> {
    if units.is_empty() {
        return Ok(());
    }
    let n_units = units.len();
    let wave_rows: u64 = units.iter().map(|c| c.row_count()).sum();
    let wave_plan = if n_units == 1 {
        units.into_iter().next().unwrap()
    } else {
        Arc::new(Plan::Concat {
            row_count: wave_rows,
            dtype: root_dtype.clone(),
            children: units,
        })
    };

    let wave_workers = n_units.min(max_workers).clamp(1, 16);
    let mut scan_options = ScanOptions::new().with_expected_workers(wave_workers);
    if let Some(kv) = sub_source.kv_cache() {
        scan_options = scan_options.with_kv_cache(Arc::clone(kv));
    }
    let scan = Arc::new(
        Scan::open_with_scheduler(
            wave_plan,
            Arc::clone(blueprint),
            Arc::clone(scheduler),
            OrderMode::Unordered,
        )
        .with_options(scan_options)
        .with_session(sub_source.vortex_session().clone()),
    );

    let mut handles = Vec::with_capacity(wave_workers);
    for _ in 0..wave_workers {
        let scan_c = Arc::clone(&scan);
        let pump_c = Arc::clone(pump);
        let sess_c = sub_source.vortex_session().clone();
        handles.push(tokio::spawn(async move {
            let mut pstream = PartitionStream::new(scan_c, pump_c);
            let mut ctx = sess_c.create_execution_ctx();
            let mut local: FxHashMap<Option<String>, (i64, i64)> = FxHashMap::default();
            let mut dict_min: Vec<i64> = Vec::new();
            let mut dict_max: Vec<i64> = Vec::new();
            let mut dict_seen: Vec<u8> = Vec::new();
            let mut active_codes: Vec<u32> = Vec::new();
            let mut obs_min = i64::MAX;
            let mut obs_max = i64::MIN;

            while let Some(batch_res) = pstream.next_vortex().await {
                let arr = batch_res.map_err(vortex_to_df_err)?;
                let st = arr
                    .execute::<StructArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let n = st.len();
                if n == 0 {
                    continue;
                }
                let col0 = st.unmasked_field(0).clone();
                let val_prim = st
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let vs = val_prim.as_slice::<i64>();
                let v_valid =
                    validity_to_mask(val_prim.validity().map_err(vortex_to_df_err)?, n, &mut ctx)?;
                let all_v = v_valid.all_true();

                if let Some(d0) = col0.as_opt::<Dict>() {
                    let codes0 = d0
                        .codes()
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let c0_valid = validity_to_mask(
                        codes0.validity().map_err(vortex_to_df_err)?,
                        n,
                        &mut ctx,
                    )?;
                    let dict_len = d0.values().len();
                    if dict_seen.len() < dict_len {
                        dict_seen.resize(dict_len, 0);
                        dict_min.resize(dict_len, i64::MAX);
                        dict_max.resize(dict_len, i64::MIN);
                    }
                    active_codes.clear();
                    let all_c0 = c0_valid.all_true();
                    match_each_integer_ptype!(codes0.ptype(), |C| {
                        let cs = codes0.as_slice::<C>();
                        if all_c0 && all_v {
                            for i in 0..n {
                                let ci = cs[i] as usize;
                                let v = vs[i];
                                if v < obs_min {
                                    obs_min = v;
                                }
                                if v > obs_max {
                                    obs_max = v;
                                }
                                if dict_seen[ci] == 0 {
                                    dict_seen[ci] = 1;
                                    dict_min[ci] = v;
                                    dict_max[ci] = v;
                                    active_codes.push(ci as u32);
                                } else {
                                    if v < dict_min[ci] {
                                        dict_min[ci] = v;
                                    }
                                    if v > dict_max[ci] {
                                        dict_max[ci] = v;
                                    }
                                }
                            }
                        } else {
                            for i in 0..n {
                                if !all_v && !v_valid.value(i) {
                                    continue;
                                }
                                let v = vs[i];
                                if v < obs_min {
                                    obs_min = v;
                                }
                                if v > obs_max {
                                    obs_max = v;
                                }
                                if all_c0 || c0_valid.value(i) {
                                    let ci = cs[i] as usize;
                                    if dict_seen[ci] == 0 {
                                        dict_seen[ci] = 1;
                                        dict_min[ci] = v;
                                        dict_max[ci] = v;
                                        active_codes.push(ci as u32);
                                    } else {
                                        if v < dict_min[ci] {
                                            dict_min[ci] = v;
                                        }
                                        if v > dict_max[ci] {
                                            dict_max[ci] = v;
                                        }
                                    }
                                } else {
                                    local
                                        .entry(None)
                                        .and_modify(|(mn, mx)| {
                                            if v < *mn {
                                                *mn = v;
                                            }
                                            if v > *mx {
                                                *mx = v;
                                            }
                                        })
                                        .or_insert((v, v));
                                }
                            }
                        }
                    });
                    if !active_codes.is_empty() {
                        let use_sparse =
                            dict_len >= 1024 && active_codes.len().saturating_mul(4) < dict_len;
                        if use_sparse {
                            let idx_arr = PrimitiveArray::from_iter(active_codes.iter().copied())
                                .into_array();
                            let vals0 = d0
                                .values()
                                .take(idx_arr)
                                .map_err(vortex_to_df_err)?
                                .execute::<VarBinViewArray>(&mut ctx)
                                .map_err(vortex_to_df_err)?;
                            let rv0 = vals0.resolved_views();
                            let v0_valid = validity_to_mask(
                                vals0.validity().map_err(vortex_to_df_err)?,
                                vals0.len(),
                                &mut ctx,
                            )?;
                            let all_val = v0_valid.all_true();
                            for (pos, &code_u32) in active_codes.iter().enumerate() {
                                let ci = code_u32 as usize;
                                let mn = dict_min[ci];
                                let mx = dict_max[ci];
                                dict_seen[ci] = 0;
                                let key = if all_val || v0_valid.value(pos) {
                                    Some(
                                        std::str::from_utf8(rv0.bytes(pos))
                                            .unwrap_or("")
                                            .to_owned(),
                                    )
                                } else {
                                    None
                                };
                                local
                                    .entry(key)
                                    .and_modify(|(cmn, cmx)| {
                                        if mn < *cmn {
                                            *cmn = mn;
                                        }
                                        if mx > *cmx {
                                            *cmx = mx;
                                        }
                                    })
                                    .or_insert((mn, mx));
                            }
                        } else {
                            let vals0 = d0
                                .values()
                                .clone()
                                .execute::<VarBinViewArray>(&mut ctx)
                                .map_err(vortex_to_df_err)?;
                            let rv0 = vals0.resolved_views();
                            let v0_valid = validity_to_mask(
                                vals0.validity().map_err(vortex_to_df_err)?,
                                vals0.len(),
                                &mut ctx,
                            )?;
                            let all_val = v0_valid.all_true();
                            for &code_u32 in &active_codes {
                                let ci = code_u32 as usize;
                                let mn = dict_min[ci];
                                let mx = dict_max[ci];
                                dict_seen[ci] = 0;
                                let key = if all_val || v0_valid.value(ci) {
                                    Some(
                                        std::str::from_utf8(rv0.bytes(ci)).unwrap_or("").to_owned(),
                                    )
                                } else {
                                    None
                                };
                                local
                                    .entry(key)
                                    .and_modify(|(cmn, cmx)| {
                                        if mn < *cmn {
                                            *cmn = mn;
                                        }
                                        if mx > *cmx {
                                            *cmx = mx;
                                        }
                                    })
                                    .or_insert((mn, mx));
                            }
                        }
                    }
                    continue;
                }

                let vbv0 = col0
                    .execute::<VarBinViewArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let rv0 = vbv0.resolved_views();
                let k_valid =
                    validity_to_mask(vbv0.validity().map_err(vortex_to_df_err)?, n, &mut ctx)?;
                let all_k = k_valid.all_true();
                for i in 0..n {
                    if !all_v && !v_valid.value(i) {
                        continue;
                    }
                    let v = vs[i];
                    if v < obs_min {
                        obs_min = v;
                    }
                    if v > obs_max {
                        obs_max = v;
                    }
                    let key = if all_k || k_valid.value(i) {
                        Some(std::str::from_utf8(rv0.bytes(i)).unwrap_or("").to_owned())
                    } else {
                        None
                    };
                    local
                        .entry(key)
                        .and_modify(|(cmn, cmx)| {
                            if v < *cmn {
                                *cmn = v;
                            }
                            if v > *cmx {
                                *cmx = v;
                            }
                        })
                        .or_insert((v, v));
                }
            }
            Ok::<_, DataFusionError>((local, obs_min, obs_max))
        }));
    }

    let mut obs_out = observed_bounds;
    for h in handles {
        let (local, omin, omax) = h
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))??;
        if let Some(ref mut ob) = obs_out {
            if omin < ob.0 {
                ob.0 = omin;
            }
            if omax > ob.1 {
                ob.1 = omax;
            }
        }
        for (k, (mn, mx)) in local {
            group_minmax
                .entry(k)
                .and_modify(|(cmn, cmx)| {
                    if mn < *cmn {
                        *cmn = mn;
                    }
                    if mx > *cmx {
                        *cmx = mx;
                    }
                })
                .or_insert((mn, mx));
        }
    }
    Ok(())
}

/// Mathematically exact two-level outer-in (head + tail) file & zone pruning for
/// `ORDER BY MAX(x)/D - MIN(x)/D DESC NULLS LAST LIMIT K`.
///
/// With exact global quotient bounds `[Q_min, Q_max]` and current Top-K cutoff `C`, any
/// file or zone `[f_min, f_max]` satisfying BOTH `(f_min / D) > Q_max - C` AND
/// `(f_max / D) < Q_min + C` cannot lower `min(u)` nor raise `max(u)` for any user `u`
/// whose final span is `>= C`, and is skipped with zero I/O.
#[expect(clippy::too_many_arguments)]
async fn try_execute_fused_topk_span_outer_in(
    source: &ScandalExec,
    key_expr: &Expression,
    val_expr: &Expression,
    divisor: i64,
    fetch: usize,
    span_sort_opts: SortOptions,
    key_sort_opts: SortOptions,
    schema: &SchemaRef,
    num_workers: usize,
) -> DFResult<Option<Vec<RecordBatch>>> {
    if !span_sort_opts.descending || span_sort_opts.nulls_first || divisor <= 0 {
        return Ok(None);
    }
    let hydrated_source = source.ensure_cached_vortex_metadata(val_expr).await?;
    let source = hydrated_source.as_ref().unwrap_or(source);
    let Some(file_bounds) = source.cached_vortex_file_i64_min_max(val_expr) else {
        return Ok(None);
    };
    if file_bounds.is_empty() {
        return Ok(Some(Vec::new()));
    }

    let mut unknown_files: Vec<usize> = Vec::new();
    let mut known_files: Vec<(i64, i64, usize)> = Vec::with_capacity(file_bounds.len());
    for (bopt, fidx) in file_bounds {
        match bopt {
            Some((mn, mx)) => known_files.push((mn, mx, fidx)),
            None => unknown_files.push(fidx),
        }
    }
    if known_files.is_empty() || unknown_files.len() * 2 >= known_files.len() + unknown_files.len()
    {
        return Ok(None);
    }

    let mut global_q_min: i128 = i128::MAX;
    let mut global_q_max: i128 = i128::MIN;
    for &(mn, mx, _) in &known_files {
        global_q_min = global_q_min.min(i128::from(mn / divisor));
        global_q_max = global_q_max.max(i128::from(mx / divisor));
    }

    let mut group_minmax: FxHashMap<Option<String>, (i64, i64)> = FxHashMap::default();

    // Scan any files lacking whole-file zone stats first so global_q_min/global_q_max are exact.
    if !unknown_files.is_empty() {
        let sub_source = source.with_selected_files(&unknown_files);
        let (root_plan, blueprint, _open_cols, scheduler, pump, _cloud, _) = sub_source
            .open_plan_for_custom_blueprint(
                &[],
                &[],
                false,
                &OpenTimeDynamicPruning::default(),
                |dt, preds| compile_two_col_bp(&sub_source, key_expr, val_expr, dt, preds),
            )
            .await?;
        let root_dtype = infer_plan_dtype(&root_plan).map_err(vortex_to_df_err)?;
        let mut units = Vec::new();
        collect_plan_units(&root_plan, &mut units);
        let mut obs = (i64::MAX, i64::MIN);
        scan_span_units_into(
            units,
            &root_dtype,
            &blueprint,
            &scheduler,
            &pump,
            &sub_source,
            num_workers,
            &mut group_minmax,
            Some(&mut obs),
        )
        .await?;
        if obs.0 <= obs.1 {
            global_q_min = global_q_min.min(i128::from(obs.0 / divisor));
            global_q_max = global_q_max.max(i128::from(obs.1 / divisor));
        }
    }

    let mut head_order: Vec<usize> = (0..known_files.len()).collect();
    head_order.sort_by(|&a, &b| {
        known_files[a]
            .0
            .cmp(&known_files[b].0)
            .then_with(|| known_files[a].2.cmp(&known_files[b].2))
    });
    let mut tail_order: Vec<usize> = (0..known_files.len()).collect();
    tail_order.sort_by(|&a, &b| {
        known_files[b]
            .1
            .cmp(&known_files[a].1)
            .then_with(|| known_files[a].2.cmp(&known_files[b].2))
    });

    let mut scanned_file = vec![false; known_files.len()];
    let mut head_cursor = 0usize;
    let mut tail_cursor = 0usize;
    let mut file_wave = 1usize;

    loop {
        let cutoff = compute_span_cutoff(&group_minmax, divisor, fetch);
        let mut selected: Vec<usize> = Vec::with_capacity(file_wave * 2);

        let mut picked_head = 0usize;
        while head_cursor < head_order.len() && picked_head < file_wave {
            let k = head_order[head_cursor];
            if scanned_file[k] {
                head_cursor += 1;
                continue;
            }
            if let Some(c) = cutoff
                && i128::from(known_files[k].0 / divisor) > global_q_max - c
            {
                head_cursor = head_order.len();
                break;
            }
            scanned_file[k] = true;
            selected.push(known_files[k].2);
            head_cursor += 1;
            picked_head += 1;
        }

        let mut picked_tail = 0usize;
        while tail_cursor < tail_order.len() && picked_tail < file_wave {
            let k = tail_order[tail_cursor];
            if scanned_file[k] {
                tail_cursor += 1;
                continue;
            }
            if let Some(c) = cutoff
                && i128::from(known_files[k].1 / divisor) < global_q_min + c
            {
                tail_cursor = tail_order.len();
                break;
            }
            scanned_file[k] = true;
            selected.push(known_files[k].2);
            tail_cursor += 1;
            picked_tail += 1;
        }

        if selected.is_empty() {
            break;
        }

        // Open only the selected outer-in files and run exact zone-level outer-in waves inside them.
        let sub_source = source.with_selected_files(&selected);
        let (root_plan, blueprint, _open_cols, scheduler, pump, _cloud, _) = sub_source
            .open_plan_for_custom_blueprint_with_emit_zone(
                Some(1),
                true,
                &OpenTimeDynamicPruning::default(),
                |dt, preds| compile_two_col_bp(&sub_source, key_expr, val_expr, dt, preds),
            )
            .await?;

        let val_field_id: Option<FieldId> = match &blueprint.emit {
            Emit::Project(packed) => {
                if packed.children().len() == 2 {
                    let c1 = packed.child(1);
                    if let Some(name) =
                        c1.as_opt::<vortex_array::scalar_fn::builtin::get_item::GetItem>()
                        && c1.children().len() == 1
                        && c1.child(0).is_root()
                        && let Ok(root_dt) = infer_plan_dtype(&root_plan)
                        && let Some(sf) = root_dt.as_struct_fields_opt()
                    {
                        sf.find(name.as_ref()).map(FieldId)
                    } else {
                        None
                    }
                } else {
                    None
                }
            }
            _ => None,
        };

        let root_dtype = infer_plan_dtype(&root_plan).map_err(vortex_to_df_err)?;
        let mut units = Vec::new();
        collect_plan_units(&root_plan, &mut units);

        let mut known_zones: Vec<(i64, i64, Arc<Plan>)> = Vec::with_capacity(units.len());
        let mut unknown_zones: Vec<Arc<Plan>> = Vec::new();

        if let Some(vfid) = val_field_id {
            let scope = scheduler.scope();
            let mut sess = scheduler.session(&scope);
            let mut io_cx = IoCx::new(&scheduler, &mut sess, Some(&scope));
            let min_fn = Min.bind(NumericalAggregateOpts::default());
            let max_fn = Max.bind(NumericalAggregateOpts::default());

            for unit in units {
                let mut z_bounds: Option<(i64, i64)> = None;
                if let Plan::Indexed { data, evidence } = unit.as_ref() {
                    let nzones = evidence.zone_bounds().len();
                    if nzones > 0 {
                        let mask = ZoneMask {
                            live: vec![true; nzones],
                        };
                        let unit_dtype = infer_plan_dtype(data).unwrap_or(DType::Null);
                        if let Ok(min_req) =
                            AggRequest::top_field(&unit_dtype, vfid, min_fn.clone())
                            && let Ok(max_req) =
                                AggRequest::top_field(&unit_dtype, vfid, max_fn.clone())
                            && let Ok(min_parts) = crate::provider::drive_with_pump(
                                evidence.eval_aggregate(&min_req, &mask, &mut io_cx),
                                &pump,
                            )
                            .await
                            && let Ok(max_parts) = crate::provider::drive_with_pump(
                                evidence.eval_aggregate(&max_req, &mask, &mut io_cx),
                                &pump,
                            )
                            .await
                            && min_parts.len() == nzones
                            && max_parts.len() == nzones
                        {
                            let mut all_ok = true;
                            for (mn_opt, mx_opt) in min_parts.into_iter().zip(max_parts) {
                                let (Some(mn_sc), Some(mx_sc)) = (mn_opt, mx_opt) else {
                                    all_ok = false;
                                    break;
                                };
                                let (Some(mn), Some(mx)) =
                                    (scalar_as_i64(&mn_sc), scalar_as_i64(&mx_sc))
                                else {
                                    all_ok = false;
                                    break;
                                };
                                z_bounds = Some(match z_bounds {
                                    None => (mn, mx),
                                    Some((cmn, cmx)) => (cmn.min(mn), cmx.max(mx)),
                                });
                            }
                            if !all_ok {
                                z_bounds = None;
                            }
                        }
                    }
                }
                match z_bounds {
                    Some((mn, mx)) => known_zones.push((mn, mx, unit)),
                    None => unknown_zones.push(unit),
                }
            }
        } else {
            unknown_zones = units;
        }

        if !unknown_zones.is_empty() {
            scan_span_units_into(
                unknown_zones,
                &root_dtype,
                &blueprint,
                &scheduler,
                &pump,
                &sub_source,
                num_workers,
                &mut group_minmax,
                None,
            )
            .await?;
        }

        if !known_zones.is_empty() {
            let mut z_head: Vec<usize> = (0..known_zones.len()).collect();
            z_head.sort_by(|&a, &b| {
                known_zones[a]
                    .0
                    .cmp(&known_zones[b].0)
                    .then_with(|| a.cmp(&b))
            });
            let mut z_tail: Vec<usize> = (0..known_zones.len()).collect();
            z_tail.sort_by(|&a, &b| {
                known_zones[b]
                    .1
                    .cmp(&known_zones[a].1)
                    .then_with(|| a.cmp(&b))
            });

            let mut z_scanned = vec![false; known_zones.len()];
            let mut zh_cur = 0usize;
            let mut zt_cur = 0usize;
            let mut z_wave = 1usize;

            loop {
                let z_cutoff = compute_span_cutoff(&group_minmax, divisor, fetch);
                let mut wave_units: Vec<Arc<Plan>> = Vec::with_capacity(z_wave * 2);

                let mut ph = 0usize;
                while zh_cur < z_head.len() && ph < z_wave {
                    let zi = z_head[zh_cur];
                    if z_scanned[zi] {
                        zh_cur += 1;
                        continue;
                    }
                    if let Some(c) = z_cutoff
                        && i128::from(known_zones[zi].0 / divisor) > global_q_max - c
                    {
                        zh_cur = z_head.len();
                        break;
                    }
                    z_scanned[zi] = true;
                    wave_units.push(Arc::clone(&known_zones[zi].2));
                    zh_cur += 1;
                    ph += 1;
                }

                let mut pt = 0usize;
                while zt_cur < z_tail.len() && pt < z_wave {
                    let zi = z_tail[zt_cur];
                    if z_scanned[zi] {
                        zt_cur += 1;
                        continue;
                    }
                    if let Some(c) = z_cutoff
                        && i128::from(known_zones[zi].1 / divisor) < global_q_min + c
                    {
                        zt_cur = z_tail.len();
                        break;
                    }
                    z_scanned[zi] = true;
                    wave_units.push(Arc::clone(&known_zones[zi].2));
                    zt_cur += 1;
                    pt += 1;
                }

                if wave_units.is_empty() {
                    break;
                }

                scan_span_units_into(
                    wave_units,
                    &root_dtype,
                    &blueprint,
                    &scheduler,
                    &pump,
                    &sub_source,
                    num_workers,
                    &mut group_minmax,
                    None,
                )
                .await?;
                z_wave = (z_wave * 2).min(32);
            }
        }

        file_wave = (file_wave * 2).min(8);
    }

    if group_minmax.is_empty() {
        return Ok(Some(Vec::new()));
    }

    let mut merged: Vec<(Option<String>, i64)> = group_minmax
        .into_iter()
        .map(|(k, (mn, mx))| (k, (mx / divisor) - (mn / divisor)))
        .collect();

    merged.sort_by(|a, b| {
        let ov = b.1.cmp(&a.1);
        if ov != Ordering::Equal {
            return ov;
        }
        match (&a.0, &b.0) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => {
                if key_sort_opts.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (Some(_), None) => {
                if key_sort_opts.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (Some(sa), Some(sb)) => {
                if key_sort_opts.descending {
                    sb.cmp(sa)
                } else {
                    sa.cmp(sb)
                }
            }
        }
    });
    merged.truncate(fetch);

    let keys: Vec<Option<String>> = merged.iter().map(|(k, _)| k.clone()).collect();
    let spans: Vec<i64> = merged.iter().map(|(_, s)| *s).collect();
    let k_arr = build_string_array(keys, schema.field(0).data_type());
    let s_arr: ArrowArrayRef = Arc::new(Int64Array::from(spans));
    let batch = RecordBatch::try_new(Arc::clone(schema), vec![k_arr, s_arr])?;
    Ok(Some(vec![batch]))
}

#[expect(clippy::too_many_arguments)]
async fn execute_fused_topk_span(
    source: &ScandalExec,
    key_expr: &Expression,
    val_expr: &Expression,
    divisor: i64,
    fetch: usize,
    span_sort_opts: SortOptions,
    key_sort_opts: SortOptions,
    schema: &SchemaRef,
    num_partitions: usize,
) -> DFResult<Vec<RecordBatch>> {
    if fetch == 0 {
        return Ok(Vec::new());
    }
    if let Some(pruned_result) = try_execute_fused_topk_span_outer_in(
        source,
        key_expr,
        val_expr,
        divisor,
        fetch,
        span_sort_opts,
        key_sort_opts,
        schema,
        num_partitions.max(1),
    )
    .await?
    {
        return Ok(pruned_result);
    }
    let num_workers = num_partitions.max(1);
    let num_shards = num_workers.next_power_of_two().clamp(16, 32);

    let (root_plan, blueprint, _open_cols, scheduler, pump, _cloud, _) = source
        .open_plan_for_custom_blueprint(
            &[],
            &[],
            false,
            &OpenTimeDynamicPruning::default(),
            |dt, preds| compile_two_col_bp(source, key_expr, val_expr, dt, preds),
        )
        .await?;

    let mut scan_options = ScanOptions::new().with_expected_workers(num_workers);
    if let Some(kv) = source.kv_cache() {
        scan_options = scan_options.with_kv_cache(Arc::clone(kv));
    }
    let total_rows_est = root_plan.row_count() as usize;
    let scan = Arc::new(
        Scan::open_with_scheduler(root_plan, blueprint, scheduler, OrderMode::Unordered)
            .with_options(scan_options)
            .with_session(source.vortex_session().clone()),
    );

    let null_key_minmax = Arc::new(Mutex::new(None::<(i64, i64)>));

    let mut shard_txs = Vec::with_capacity(num_shards);
    let mut shard_handles = Vec::with_capacity(num_shards);
    for _ in 0..num_shards {
        let (tx, mut rx) = mpsc::channel::<MinMaxShardBuf>(64);
        shard_txs.push(tx);
        shard_handles.push(tokio::spawn(async move {
            let init_cap = (total_rows_est / (num_shards * 48))
                .clamp(4_096, 65_536)
                .next_power_of_two();
            let mut table = MinMaxShardTable::new(init_cap);
            while let Some(mut chunk) = rx.recv().await {
                chunk.flush_into(&mut table);
            }
            let mut top: Vec<(Option<String>, i64)> = Vec::with_capacity(fetch + 1);
            let cmp_entry = |a: &(Option<String>, i64), b: &(Option<String>, i64)| -> Ordering {
                let ov = if span_sort_opts.descending {
                    b.1.cmp(&a.1)
                } else {
                    a.1.cmp(&b.1)
                };
                if ov != Ordering::Equal {
                    return ov;
                }
                match (&a.0, &b.0) {
                    (None, None) => Ordering::Equal,
                    (None, Some(_)) => {
                        if key_sort_opts.nulls_first {
                            Ordering::Less
                        } else {
                            Ordering::Greater
                        }
                    }
                    (Some(_), None) => {
                        if key_sort_opts.nulls_first {
                            Ordering::Greater
                        } else {
                            Ordering::Less
                        }
                    }
                    (Some(sa), Some(sb)) => {
                        if key_sort_opts.descending {
                            sb.cmp(sa)
                        } else {
                            sa.cmp(sb)
                        }
                    }
                }
            };
            let mut worst_span = if span_sort_opts.descending {
                i64::MIN
            } else {
                i64::MAX
            };
            for slot in &table.slots {
                if slot.meta == 0 {
                    continue;
                }
                let span = (slot.max_v / divisor) - (slot.min_v / divisor);
                if top.len() >= fetch {
                    let strictly_worse = if span_sort_opts.descending {
                        span < worst_span
                    } else {
                        span > worst_span
                    };
                    if strictly_worse {
                        continue;
                    }
                }
                let key = Some(table.key_str(slot).to_owned());
                top.push((key, span));
                top.sort_by(cmp_entry);
                if top.len() > fetch {
                    top.truncate(fetch);
                }
                if top.len() == fetch {
                    worst_span = top[fetch - 1].1;
                }
            }
            top
        }));
    }

    let mut scanner_handles = Vec::with_capacity(num_workers);
    for _ in 0..num_workers {
        let scan_c = Arc::clone(&scan);
        let pump_c = Arc::clone(&pump);
        let sess_c = source.vortex_session().clone();
        let null_mm_c = Arc::clone(&null_key_minmax);
        let txs: Vec<_> = shard_txs.iter().cloned().collect();

        scanner_handles.push(tokio::spawn(async move {
            let mut pstream = PartitionStream::new(scan_c, pump_c);
            let mut ctx = sess_c.create_execution_ctx();
            let mut shard_bufs: Vec<MinMaxShardBuf> =
                (0..num_shards).map(|_| MinMaxShardBuf::new()).collect();
            let mut dict_min: Vec<i64> = Vec::new();
            let mut dict_max: Vec<i64> = Vec::new();
            let mut dict_seen: Vec<u8> = Vec::new();
            let mut active_codes: Vec<u32> = Vec::new();
            let mut local_null: Option<(i64, i64)> = None;

            while let Some(batch_res) = pstream.next_vortex().await {
                let arr = batch_res.map_err(vortex_to_df_err)?;
                let st = arr
                    .execute::<StructArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let n = st.len();
                if n == 0 {
                    continue;
                }
                let col0 = st.unmasked_field(0).clone();
                let val_prim = st
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)
                    .map_err(vortex_to_df_err)?;
                let vs = val_prim.as_slice::<i64>();
                let v_valid =
                    validity_to_mask(val_prim.validity().map_err(vortex_to_df_err)?, n, &mut ctx)?;
                let all_v = v_valid.all_true();

                if let Some(d0) = col0.as_opt::<Dict>() {
                    let codes0 = d0
                        .codes()
                        .clone()
                        .execute::<PrimitiveArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let c0_valid = validity_to_mask(
                        codes0.validity().map_err(vortex_to_df_err)?,
                        n,
                        &mut ctx,
                    )?;
                    let dict_len = d0.values().len();
                    if dict_seen.len() < dict_len {
                        dict_seen.resize(dict_len, 0);
                        dict_min.resize(dict_len, i64::MAX);
                        dict_max.resize(dict_len, i64::MIN);
                    }
                    active_codes.clear();
                    let all_c0 = c0_valid.all_true();
                    match_each_integer_ptype!(codes0.ptype(), |C| {
                        let cs = codes0.as_slice::<C>();
                        if all_c0 && all_v {
                            for i in 0..n {
                                let ci = cs[i] as usize;
                                let v = vs[i];
                                if dict_seen[ci] == 0 {
                                    dict_seen[ci] = 1;
                                    dict_min[ci] = v;
                                    dict_max[ci] = v;
                                    active_codes.push(ci as u32);
                                } else {
                                    if v < dict_min[ci] {
                                        dict_min[ci] = v;
                                    }
                                    if v > dict_max[ci] {
                                        dict_max[ci] = v;
                                    }
                                }
                            }
                        } else {
                            for i in 0..n {
                                if !all_v && !v_valid.value(i) {
                                    continue;
                                }
                                let v = vs[i];
                                if !all_c0 && !c0_valid.value(i) {
                                    local_null = Some(match local_null {
                                        None => (v, v),
                                        Some((mn, mx)) => (mn.min(v), mx.max(v)),
                                    });
                                    continue;
                                }
                                let ci = cs[i] as usize;
                                if dict_seen[ci] == 0 {
                                    dict_seen[ci] = 1;
                                    dict_min[ci] = v;
                                    dict_max[ci] = v;
                                    active_codes.push(ci as u32);
                                } else {
                                    if v < dict_min[ci] {
                                        dict_min[ci] = v;
                                    }
                                    if v > dict_max[ci] {
                                        dict_max[ci] = v;
                                    }
                                }
                            }
                        }
                    });

                    let use_sparse_take =
                        dict_len >= 1024 && active_codes.len().saturating_mul(4) < dict_len;
                    if use_sparse_take {
                        let idx_arr =
                            PrimitiveArray::from_iter(active_codes.iter().copied()).into_array();
                        let vals0 = d0
                            .values()
                            .take(idx_arr)
                            .map_err(vortex_to_df_err)?
                            .execute::<VarBinViewArray>(&mut ctx)
                            .map_err(vortex_to_df_err)?;
                        let rv0 = vals0.resolved_views();
                        let val0_valid = validity_to_mask(
                            vals0.validity().map_err(vortex_to_df_err)?,
                            vals0.len(),
                            &mut ctx,
                        )?;
                        let all_val0 = val0_valid.all_true();
                        for (pos, &code_u32) in active_codes.iter().enumerate() {
                            let ci = code_u32 as usize;
                            dict_seen[ci] = 0;
                            let mn = dict_min[ci];
                            let mx = dict_max[ci];
                            if !all_val0 && !val0_valid.value(pos) {
                                local_null = Some(match local_null {
                                    None => (mn, mx),
                                    Some((pmn, pmx)) => (pmn.min(mn), pmx.max(mx)),
                                });
                                continue;
                            }
                            let slice = rv0.bytes(pos);
                            let h = hash_bytes_64(slice);
                            let shard = shard_for_hash(h, num_shards);
                            let buf = &mut shard_bufs[shard];
                            buf.push(h, slice, mn, mx);
                            if buf.len() >= SHARD_BATCH_SIZE {
                                let full = std::mem::replace(buf, MinMaxShardBuf::new());

                                let _ = txs[shard].send(full).await;
                            }
                        }
                    } else {
                        let vals0 = d0
                            .values()
                            .clone()
                            .execute::<VarBinViewArray>(&mut ctx)
                            .map_err(vortex_to_df_err)?;
                        let rv0 = vals0.resolved_views();
                        let val0_valid = validity_to_mask(
                            vals0.validity().map_err(vortex_to_df_err)?,
                            vals0.len(),
                            &mut ctx,
                        )?;
                        let all_val0 = val0_valid.all_true();
                        for &code_u32 in &active_codes {
                            let ci = code_u32 as usize;
                            dict_seen[ci] = 0;
                            let mn = dict_min[ci];
                            let mx = dict_max[ci];
                            if !all_val0 && !val0_valid.value(ci) {
                                local_null = Some(match local_null {
                                    None => (mn, mx),
                                    Some((pmn, pmx)) => (pmn.min(mn), pmx.max(mx)),
                                });
                                continue;
                            }
                            let slice = rv0.bytes(ci);
                            let h = hash_bytes_64(slice);
                            let shard = shard_for_hash(h, num_shards);
                            let buf = &mut shard_bufs[shard];
                            buf.push(h, slice, mn, mx);
                            if buf.len() >= SHARD_BATCH_SIZE {
                                let full = std::mem::replace(buf, MinMaxShardBuf::new());

                                let _ = txs[shard].send(full).await;
                            }
                        }
                    }
                } else {
                    let vbv0 = col0
                        .execute::<VarBinViewArray>(&mut ctx)
                        .map_err(vortex_to_df_err)?;
                    let rv0 = vbv0.resolved_views();
                    let k_valid =
                        validity_to_mask(vbv0.validity().map_err(vortex_to_df_err)?, n, &mut ctx)?;
                    let all_k = k_valid.all_true();
                    for i in 0..n {
                        if !all_v && !v_valid.value(i) {
                            continue;
                        }
                        let v = vs[i];
                        if !all_k && !k_valid.value(i) {
                            local_null = Some(match local_null {
                                None => (v, v),
                                Some((mn, mx)) => (mn.min(v), mx.max(v)),
                            });
                            continue;
                        }
                        let slice = rv0.bytes(i);
                        let h = hash_bytes_64(slice);
                        let shard = shard_for_hash(h, num_shards);
                        let buf = &mut shard_bufs[shard];
                        buf.push(h, slice, v, v);
                        if buf.len() >= SHARD_BATCH_SIZE {
                            let full = std::mem::replace(buf, MinMaxShardBuf::new());

                            let _ = txs[shard].send(full).await;
                        }
                    }
                }
            }

            for (shard, buf) in shard_bufs.into_iter().enumerate() {
                if buf.len() > 0 {
                    let _ = txs[shard].send(buf).await;
                }
            }
            if let Some((mn, mx)) = local_null {
                let mut g = null_mm_c.lock();
                *g = Some(match *g {
                    None => (mn, mx),
                    Some((pmn, pmx)) => (pmn.min(mn), pmx.max(mx)),
                });
            }
            Ok::<_, DataFusionError>(())
        }));
    }

    drop(shard_txs);

    for h in scanner_handles {
        h.await
            .map_err(|e| DataFusionError::Execution(e.to_string()))??;
    }

    let mut merged: Vec<(Option<String>, i64)> = Vec::with_capacity(num_shards * fetch + 1);
    for h in shard_handles {
        let part = h
            .await
            .map_err(|e| DataFusionError::Execution(e.to_string()))?;
        merged.extend(part);
    }
    if let Some((mn, mx)) = *null_key_minmax.lock() {
        merged.push((None, (mx / divisor) - (mn / divisor)));
    }
    if merged.is_empty() {
        return Ok(Vec::new());
    }

    merged.sort_by(|a, b| {
        let ov = if span_sort_opts.descending {
            b.1.cmp(&a.1)
        } else {
            a.1.cmp(&b.1)
        };
        if ov != Ordering::Equal {
            return ov;
        }
        match (&a.0, &b.0) {
            (None, None) => Ordering::Equal,
            (None, Some(_)) => {
                if key_sort_opts.nulls_first {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }
            (Some(_), None) => {
                if key_sort_opts.nulls_first {
                    Ordering::Greater
                } else {
                    Ordering::Less
                }
            }
            (Some(sa), Some(sb)) => {
                if key_sort_opts.descending {
                    sb.cmp(sa)
                } else {
                    sa.cmp(sb)
                }
            }
        }
    });
    merged.truncate(fetch);

    let keys: Vec<Option<String>> = merged.iter().map(|(k, _)| k.clone()).collect();
    let spans: Vec<i64> = merged.iter().map(|(_, s)| *s).collect();
    let k_arr = build_string_array(keys, schema.field(0).data_type());
    let s_arr: ArrowArrayRef = Arc::new(Int64Array::from(spans));
    let batch = RecordBatch::try_new(Arc::clone(schema), vec![k_arr, s_arr])?;
    Ok(vec![batch])
}

// ============================================================================
// Optimizer rule: ScandalFusedAggRule
// ============================================================================

/// Physical optimizer rule matching the 4 fused aggregation / Top-K patterns over [`ScandalExec`]
/// and [`ScandalGroupByExec`].
#[derive(Debug, Default, Clone)]
pub struct ScandalFusedAggRule;

impl ScandalFusedAggRule {
    /// Creates a new [`ScandalFusedAggRule`].
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl PhysicalOptimizerRule for ScandalFusedAggRule {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        _config: &ConfigOptions,
    ) -> DFResult<Arc<dyn ExecutionPlan>> {
        let transformed = plan.transform_up(|node| {
            if let Some(outer_agg) = downcast_plan::<AggregateExec>(&node)
                && let Some(rewritten) = try_match_fused_distinct(outer_agg)?
            {
                return Ok(Transformed::yes(rewritten));
            }
            if let Some(partial_agg) = downcast_plan::<AggregateExec>(&node)
                && let Some(rewritten) = try_match_fused_event_hour(partial_agg)?
            {
                return Ok(Transformed::yes(rewritten));
            }
            if let Some(sort_exec) = downcast_plan::<SortExec>(&node) {
                if let Some(rewritten) = try_match_fused_topk_group_min(sort_exec)? {
                    return Ok(Transformed::yes(rewritten));
                }
                if let Some(rewritten) = try_match_fused_topk_span(sort_exec)? {
                    return Ok(Transformed::yes(rewritten));
                }
            }
            Ok(Transformed::no(node))
        })?;
        Ok(transformed.data)
    }

    fn name(&self) -> &'static str {
        "scandal_fused_agg"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

fn extract_two_col_scandal(
    plan: &Arc<dyn ExecutionPlan>,
) -> Option<(Arc<ScandalExec>, Expression, Expression)> {
    let mut cur = peel_coop(plan);
    if let Some(repart) = downcast_plan::<RepartitionExec>(&cur)
        && matches!(repart.partitioning(), Partitioning::RoundRobinBatch(_))
    {
        cur = peel_coop(repart.input());
    }
    let scandal = downcast_plan::<ScandalExec>(&cur)?;
    if scandal.has_deletes()
        || scandal.has_inexact_pushed_filter()
        || !scandal.dynamic_filters().is_empty()
        || scandal.limit().is_some()
        || scandal.has_row_address()
    {
        return None;
    }
    let (e0, e1) = if let Some(pushed) = scandal.pushed_output_exprs() {
        if pushed.len() != 2 {
            return None;
        }
        (pushed[0].1.clone(), pushed[1].1.clone())
    } else if scandal.projected_expr().is_none() && scandal.nested_field_masks().is_none() {
        let fields = scandal.schema();
        if fields.fields().len() != 2 {
            return None;
        }
        (
            vortex_expr::get_item(fields.field(0).name().as_str(), vortex_expr::root()),
            vortex_expr::get_item(fields.field(1).name().as_str(), vortex_expr::root()),
        )
    } else {
        return None;
    };
    let cloned: Arc<dyn Any + Send + Sync> = cur as Arc<dyn Any + Send + Sync>;
    let sc_arc = Arc::downcast::<ScandalExec>(cloned).ok()?;
    Some((sc_arc, e0, e1))
}

fn try_match_fused_distinct(outer_agg: &AggregateExec) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if *outer_agg.mode() != AggregateMode::Partial
        || !outer_agg.group_expr().is_single()
        || outer_agg.fetch().is_some()
        || outer_agg.filter_expr().iter().any(Option::is_some)
    {
        return Ok(None);
    }
    let outer_gby = outer_agg.group_expr().expr();
    if outer_gby.len() != 1 || match_column_idx(outer_gby[0].0.as_ref()) != Some(0) {
        return Ok(None);
    }

    let inner_final_node = peel_coop(outer_agg.input());
    let Some(inner_final) = downcast_plan::<AggregateExec>(&inner_final_node) else {
        return Ok(None);
    };
    if *inner_final.mode() != AggregateMode::FinalPartitioned
        || !inner_final.group_expr().is_single()
        || inner_final.fetch().is_some()
        || inner_final.filter_expr().iter().any(Option::is_some)
    {
        return Ok(None);
    }
    let inner_gby = inner_final.group_expr().expr();
    if inner_gby.len() != 2
        || match_column_idx(inner_gby[0].0.as_ref()) != Some(0)
        || match_column_idx(inner_gby[1].0.as_ref()) != Some(1)
    {
        return Ok(None);
    }

    let repart_node = peel_coop(inner_final.input());
    let Some(repart) = downcast_plan::<RepartitionExec>(&repart_node) else {
        return Ok(None);
    };
    let inner_partial_node = peel_coop(repart.input());
    let (scandal, e0, e1, has_count_col) =
        if let Some(inner_partial) = downcast_plan::<AggregateExec>(&inner_partial_node) {
            if *inner_partial.mode() != AggregateMode::Partial
                || !inner_partial.group_expr().is_single()
                || inner_partial.fetch().is_some()
                || inner_partial.filter_expr().iter().any(Option::is_some)
            {
                return Ok(None);
            }
            let ip_gby = inner_partial.group_expr().expr();
            if ip_gby.len() != 2
                || match_column_idx(ip_gby[0].0.as_ref()) != Some(0)
                || match_column_idx(ip_gby[1].0.as_ref()) != Some(1)
            {
                return Ok(None);
            }

            let has_count_col = match inner_partial.aggr_expr() {
                [] => false,
                [a] if is_count_star_aggr(a) => true,
                _ => return Ok(None),
            };

            let Some((scandal, e0, e1)) = extract_two_col_scandal(inner_partial.input()) else {
                return Ok(None);
            };
            let sc_schema = scandal.schema();
            if !matches!(
                sc_schema.field(0).data_type(),
                DataType::Utf8 | DataType::Utf8View
            ) || !matches!(
                sc_schema.field(1).data_type(),
                DataType::Utf8 | DataType::Utf8View
            ) {
                return Ok(None);
            }
            (scandal, e0, e1, has_count_col)
        } else if let Some(scandal_gby) = downcast_plan::<ScandalGroupByExec>(&inner_partial_node) {
            let [k0, k1] = scandal_gby.key_exprs() else {
                return Ok(None);
            };
            let has_count_col = match scandal_gby.aggs() {
                [] => false,
                [ScandalAggExpr::CountStar] => true,
                _ => return Ok(None),
            };
            let src = scandal_gby.source();
            if src.has_deletes()
                || src.has_inexact_pushed_filter()
                || !src.dynamic_filters().is_empty()
                || src.limit().is_some()
                || src.has_row_address()
            {
                return Ok(None);
            }
            let gby_schema = scandal_gby.schema();
            if gby_schema.fields().len() < 2
                || !matches!(
                    gby_schema.field(0).data_type(),
                    DataType::Utf8 | DataType::Utf8View
                )
                || !matches!(
                    gby_schema.field(1).data_type(),
                    DataType::Utf8 | DataType::Utf8View
                )
            {
                return Ok(None);
            }
            (Arc::clone(src), k0.clone(), k1.clone(), has_count_col)
        } else {
            return Ok(None);
        };

    let mut outer_aggs = Vec::with_capacity(outer_agg.aggr_expr().len());
    for (idx, aggr) in outer_agg.aggr_expr().iter().enumerate() {
        if aggr.is_distinct() || !aggr.order_bys().is_empty() {
            return Ok(None);
        }
        if aggr.state_fields()?.len() != 1
            || *outer_agg.schema().field(1 + idx).data_type() != DataType::Int64
        {
            return Ok(None);
        }
        let exprs = aggr.expressions();
        if exprs.len() != 1 {
            return Ok(None);
        }
        let Some(c) = match_column_idx(exprs[0].as_ref()) else {
            return Ok(None);
        };
        if aggr.fun().name().eq_ignore_ascii_case("sum") && has_count_col && c == 2 {
            outer_aggs.push(DistinctOuterAgg::SumCount);
        } else if aggr.fun().name().eq_ignore_ascii_case("count") && c == 1 {
            outer_aggs.push(DistinctOuterAgg::CountDistinct);
        } else {
            return Ok(None);
        }
    }
    if outer_aggs.is_empty() {
        return Ok(None);
    }

    let num_parts = outer_agg.properties().partitioning.partition_count().max(1);
    let schema = outer_agg.schema();
    let properties = Arc::new(build_plan_properties(&schema, num_parts));
    Ok(Some(Arc::new(ScandalFusedDistinctExec {
        source: scandal,
        key0_expr: e0,
        key1_expr: e1,
        outer_aggs,
        schema,
        num_partitions: num_parts,
        properties,
        metrics: ExecutionPlanMetricsSet::new(),
        active_run: Mutex::new(None),
    })))
}

fn try_match_fused_event_hour(agg: &AggregateExec) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    if *agg.mode() != AggregateMode::Partial
        || !agg.group_expr().is_single()
        || agg.fetch().is_some()
        || agg.filter_expr().iter().any(Option::is_some)
    {
        return Ok(None);
    }
    if agg.aggr_expr().len() != 1 || !is_count_star_aggr(&agg.aggr_expr()[0]) {
        return Ok(None);
    }
    let gby = agg.group_expr().expr();
    if gby.len() != 2 || match_column_idx(gby[0].0.as_ref()) != Some(0) {
        return Ok(None);
    }
    let Some(dp) = (gby[1].0.as_ref() as &dyn Any).downcast_ref::<ScalarFunctionExpr>() else {
        return Ok(None);
    };
    if !dp.name().eq_ignore_ascii_case("date_part") || dp.args().len() != 2 {
        return Ok(None);
    }
    let Some(part_lit) = (dp.args()[0].as_ref() as &dyn Any).downcast_ref::<Literal>() else {
        return Ok(None);
    };
    let is_hour = match part_lit.value() {
        ScalarValue::Utf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => {
            s.eq_ignore_ascii_case("HOUR")
        }
        _ => false,
    };
    if !is_hour {
        return Ok(None);
    }
    let Some((1, true)) = match_col_or_to_ts_micros(dp.args()[1].as_ref()) else {
        return Ok(None);
    };

    let Some((scandal, e0, e1)) = extract_two_col_scandal(agg.input()) else {
        return Ok(None);
    };
    let sc_schema = scandal.schema();
    if !matches!(
        sc_schema.field(0).data_type(),
        DataType::Utf8 | DataType::Utf8View
    ) || *sc_schema.field(1).data_type() != DataType::Int64
    {
        return Ok(None);
    }

    let num_parts = agg.properties().partitioning.partition_count().max(1);
    let schema = agg.schema();
    let properties = Arc::new(build_plan_properties(&schema, num_parts));
    Ok(Some(Arc::new(ScandalFusedEventHourExec {
        source: scandal,
        key0_expr: e0,
        ts_expr: e1,
        schema,
        num_partitions: num_parts,
        properties,
        metrics: ExecutionPlanMetricsSet::new(),
        active_run: Mutex::new(None),
    })))
}

fn try_match_fused_topk_group_min(
    sort_exec: &SortExec,
) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(fetch) = sort_exec.fetch() else {
        return Ok(None);
    };
    if fetch == 0 || fetch > 1024 {
        return Ok(None);
    }
    let sort_exprs = sort_exec.expr();
    if sort_exprs.is_empty() || sort_exprs.len() > 2 {
        return Ok(None);
    }
    if match_column_idx(sort_exprs[0].expr.as_ref()) != Some(1) {
        return Ok(None);
    }
    let val_sort_opts = sort_exprs[0].options;
    if val_sort_opts.nulls_first {
        return Ok(None);
    }
    let key_sort_opts = if sort_exprs.len() == 2 {
        if match_column_idx(sort_exprs[1].expr.as_ref()) != Some(0) {
            return Ok(None);
        }
        sort_exprs[1].options
    } else {
        SortOptions {
            descending: false,
            nulls_first: true,
        }
    };

    let final_node = peel_coop(sort_exec.input());
    let Some(final_agg) = downcast_plan::<AggregateExec>(&final_node) else {
        return Ok(None);
    };
    if *final_agg.mode() != AggregateMode::FinalPartitioned
        || !final_agg.group_expr().is_single()
        || final_agg.fetch().is_some()
        || final_agg.filter_expr().iter().any(Option::is_some)
        || final_agg.aggr_expr().len() != 1
    {
        return Ok(None);
    }
    let fgby = final_agg.group_expr().expr();
    if fgby.len() != 1 || match_column_idx(fgby[0].0.as_ref()) != Some(0) {
        return Ok(None);
    }

    let repart_node = peel_coop(final_agg.input());
    let Some(repart) = downcast_plan::<RepartitionExec>(&repart_node) else {
        return Ok(None);
    };
    let partial_node = peel_coop(repart.input());
    let Some(partial_agg) = downcast_plan::<AggregateExec>(&partial_node) else {
        return Ok(None);
    };
    if *partial_agg.mode() != AggregateMode::Partial
        || !partial_agg.group_expr().is_single()
        || partial_agg.fetch().is_some()
        || partial_agg.filter_expr().iter().any(Option::is_some)
        || partial_agg.aggr_expr().len() != 1
    {
        return Ok(None);
    }
    let pgby = partial_agg.group_expr().expr();
    if pgby.len() != 1 || match_column_idx(pgby[0].0.as_ref()) != Some(0) {
        return Ok(None);
    }

    let aggr = &partial_agg.aggr_expr()[0];
    if aggr.is_distinct() || !aggr.order_bys().is_empty() || aggr.expressions().len() != 1 {
        return Ok(None);
    }
    let is_max = if aggr.fun().name().eq_ignore_ascii_case("min") && !val_sort_opts.descending {
        false
    } else if aggr.fun().name().eq_ignore_ascii_case("max") && val_sort_opts.descending {
        true
    } else {
        return Ok(None);
    };
    let Some((1, val_is_ts_micros)) = match_col_or_to_ts_micros(aggr.expressions()[0].as_ref())
    else {
        return Ok(None);
    };

    let Some((scandal, e0, e1)) = extract_two_col_scandal(partial_agg.input()) else {
        return Ok(None);
    };
    let sc_schema = scandal.schema();
    if !matches!(
        sc_schema.field(0).data_type(),
        DataType::Utf8 | DataType::Utf8View
    ) || *sc_schema.field(1).data_type() != DataType::Int64
    {
        return Ok(None);
    }

    let schema = sort_exec.schema();
    let num_parts = sort_exec.properties().partitioning.partition_count().max(1);
    let eq_props =
        EquivalenceProperties::new_with_orderings(Arc::clone(&schema), [sort_exec.expr().clone()]);
    let properties = Arc::new(PlanProperties::new(
        eq_props,
        Partitioning::UnknownPartitioning(num_parts),
        EmissionType::Final,
        Boundedness::Bounded,
    ));

    Ok(Some(Arc::new(ScandalFusedTopKGroupMinExec {
        source: scandal,
        key_expr: e0,
        val_expr: e1,
        is_max,
        val_is_ts_micros,
        fetch,
        key_sort_opts,
        val_sort_opts,
        schema,
        properties,
        metrics: ExecutionPlanMetricsSet::new(),
    })))
}

fn match_div_by_i64_lit(expr: &dyn PhysicalExpr) -> Option<(usize, i64)> {
    let bin = (expr as &dyn Any).downcast_ref::<BinaryExpr>()?;
    if *bin.op() != DfOp::Divide {
        return None;
    }
    let col = match_column_idx(bin.left().as_ref())?;
    let lit = (bin.right().as_ref() as &dyn Any).downcast_ref::<Literal>()?;
    let d = match lit.value() {
        ScalarValue::Int64(Some(v)) if *v > 0 => *v,
        ScalarValue::Int32(Some(v)) if *v > 0 => i64::from(*v),
        _ => return None,
    };
    Some((col, d))
}

fn try_match_fused_topk_span(sort_exec: &SortExec) -> DFResult<Option<Arc<dyn ExecutionPlan>>> {
    let Some(fetch) = sort_exec.fetch() else {
        return Ok(None);
    };
    if fetch == 0 || fetch > 1024 {
        return Ok(None);
    }
    let sort_exprs = sort_exec.expr();
    if sort_exprs.is_empty() || sort_exprs.len() > 2 {
        return Ok(None);
    }
    if match_column_idx(sort_exprs[0].expr.as_ref()) != Some(1) {
        return Ok(None);
    }
    let span_sort_opts = sort_exprs[0].options;
    if span_sort_opts.nulls_first {
        return Ok(None);
    }
    let key_sort_opts = if sort_exprs.len() == 2 {
        if match_column_idx(sort_exprs[1].expr.as_ref()) != Some(0) {
            return Ok(None);
        }
        sort_exprs[1].options
    } else {
        SortOptions {
            descending: false,
            nulls_first: true,
        }
    };

    let proj_node = peel_coop(sort_exec.input());
    let Some(proj) = downcast_plan::<ProjectionExec>(&proj_node) else {
        return Ok(None);
    };
    if proj.expr().len() != 2 || match_column_idx(proj.expr()[0].expr.as_ref()) != Some(0) {
        return Ok(None);
    }
    let Some(sub) = (proj.expr()[1].expr.as_ref() as &dyn Any).downcast_ref::<BinaryExpr>() else {
        return Ok(None);
    };
    if *sub.op() != DfOp::Minus {
        return Ok(None);
    }
    let Some((lhs_col, d1)) = match_div_by_i64_lit(sub.left().as_ref()) else {
        return Ok(None);
    };
    let Some((rhs_col, d2)) = match_div_by_i64_lit(sub.right().as_ref()) else {
        return Ok(None);
    };
    if d1 != d2 {
        return Ok(None);
    }

    let final_node = peel_coop(proj.input());
    let Some(final_agg) = downcast_plan::<AggregateExec>(&final_node) else {
        return Ok(None);
    };
    if *final_agg.mode() != AggregateMode::FinalPartitioned
        || !final_agg.group_expr().is_single()
        || final_agg.fetch().is_some()
        || final_agg.filter_expr().iter().any(Option::is_some)
        || final_agg.aggr_expr().len() != 2
    {
        return Ok(None);
    }

    let repart_node = peel_coop(final_agg.input());
    let Some(repart) = downcast_plan::<RepartitionExec>(&repart_node) else {
        return Ok(None);
    };
    let gby_node = peel_coop(repart.input());
    let Some(scandal_gby) = downcast_plan::<ScandalGroupByExec>(&gby_node) else {
        return Ok(None);
    };
    let [key_expr] = scandal_gby.key_exprs() else {
        return Ok(None);
    };
    let aggs = scandal_gby.aggs();
    if aggs.len() != 2 {
        return Ok(None);
    }
    let table_schema = scandal_gby.source().table_schema();
    let extract_min_max_expr = |agg: &ScandalAggExpr| -> Option<(bool, Expression)> {
        match agg {
            ScandalAggExpr::MaxExpr {
                expr,
                data_type: DataType::Int64,
                ..
            } => Some((true, expr.clone())),
            ScandalAggExpr::MinExpr {
                expr,
                data_type: DataType::Int64,
                ..
            } => Some((false, expr.clone())),
            ScandalAggExpr::Max {
                col,
                data_type: DataType::Int64,
            } => {
                let name = table_schema.field(col.0 as usize).name().as_str();
                Some((true, vortex_expr::get_item(name, vortex_expr::root())))
            }
            ScandalAggExpr::Min {
                col,
                data_type: DataType::Int64,
            } => {
                let name = table_schema.field(col.0 as usize).name().as_str();
                Some((false, vortex_expr::get_item(name, vortex_expr::root())))
            }
            _ => None,
        }
    };
    let Some((lhs_is_max, lhs_expr)) = lhs_col
        .checked_sub(1)
        .and_then(|i| aggs.get(i))
        .and_then(extract_min_max_expr)
    else {
        return Ok(None);
    };
    let Some((rhs_is_max, rhs_expr)) = rhs_col
        .checked_sub(1)
        .and_then(|i| aggs.get(i))
        .and_then(extract_min_max_expr)
    else {
        return Ok(None);
    };
    if !lhs_is_max || rhs_is_max || lhs_expr != rhs_expr {
        return Ok(None);
    }

    let schema = sort_exec.schema();
    if !matches!(
        schema.field(0).data_type(),
        DataType::Utf8 | DataType::Utf8View
    ) || *schema.field(1).data_type() != DataType::Int64
    {
        return Ok(None);
    }

    let num_parts = sort_exec.properties().partitioning.partition_count().max(1);
    let eq_props =
        EquivalenceProperties::new_with_orderings(Arc::clone(&schema), [sort_exec.expr().clone()]);
    let properties = Arc::new(PlanProperties::new(
        eq_props,
        Partitioning::UnknownPartitioning(num_parts),
        EmissionType::Final,
        Boundedness::Bounded,
    ));

    Ok(Some(Arc::new(ScandalFusedTopKSpanExec {
        source: Arc::clone(scandal_gby.source()),
        key_expr: key_expr.clone(),
        val_expr: lhs_expr,
        divisor: d1,
        fetch,
        span_sort_opts,
        key_sort_opts,
        schema,
        num_partitions: num_parts,
        properties,
        metrics: ExecutionPlanMetricsSet::new(),
        active_run: Mutex::new(None),
    })))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn distinct_shard_table_inline_overflow_grow_and_hash_consistency() {
        let mut tbl = DistinctShardTable::new(1024);
        #[cfg(target_arch = "x86_64")]
        let use_aes =
            std::is_x86_feature_detected!("aes") && std::is_x86_feature_detected!("sse4.1");
        #[cfg(not(target_arch = "x86_64"))]
        let use_aes = false;

        let mut keys: Vec<(Vec<u8>, u64)> = Vec::new();
        // Mix of short (1..31B), exact 32B inline, and >32B overflow keys, exceeding 85% load to trigger grow().
        for i in 0..1200usize {
            let key = match i % 3 {
                0 => format!("did:plc:u{i:023}").into_bytes(), // exact 32 bytes
                1 => format!("k{i}").into_bytes(),             // short inline
                _ => {
                    format!("did:web:very-long-overflow-domain-key-{i:08}.example.org").into_bytes()
                }
            };
            let mask1 = 1u64 << (i % 8);
            let mask2 = 1u64 << ((i + 3) % 8);
            let h = hash_bytes_64_opt(&key, use_aes);
            let meta = pack_meta(h, key.len());
            tbl.insert_or_or_meta(meta, &key, mask1);
            tbl.insert_or_or_meta(meta, &key, mask2);
            keys.push((key, mask1 | mask2));
        }
        assert_eq!(tbl.len, 1200);
        assert!(
            tbl.cap > 1024,
            "expected table to grow past 85% load factor"
        );

        let mut counts = [0u64; 8];
        let mut expected = [0u64; 8];
        for (_, m) in &keys {
            let mut rem = *m;
            while rem != 0 {
                let g = rem.trailing_zeros() as usize;
                expected[g] += 1;
                rem &= rem - 1;
            }
        }
        for s in &tbl.slots {
            if s.meta == 0 {
                continue;
            }
            let mut rem = s.mask;
            while rem != 0 {
                let g = rem.trailing_zeros() as usize;
                counts[g] += 1;
                rem &= rem - 1;
            }
        }
        assert_eq!(counts, expected);
    }

    #[test]
    fn compute_span_cutoff_handles_ties_negatives_and_partial_k() {
        let mut map: FxHashMap<Option<String>, (i64, i64)> = FxHashMap::default();
        assert_eq!(compute_span_cutoff(&map, 1000, 3), None);
        map.insert(Some("a".into()), (-5_000, 10_000)); // 10 - (-5) = 15
        map.insert(Some("b".into()), (1_000, 21_000)); // 21 - 1 = 20
        assert_eq!(compute_span_cutoff(&map, 1000, 3), None);
        map.insert(Some("c".into()), (0, 15_000)); // 15
        map.insert(Some("d".into()), (100, 50_999)); // 50 - 0 = 50
        assert_eq!(compute_span_cutoff(&map, 1000, 1), Some(50));
        assert_eq!(compute_span_cutoff(&map, 1000, 2), Some(20));
        assert_eq!(compute_span_cutoff(&map, 1000, 3), Some(15));
        assert_eq!(compute_span_cutoff(&map, 1000, 0), None);
    }
}
