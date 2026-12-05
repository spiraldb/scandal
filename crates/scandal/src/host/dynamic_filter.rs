//! Lock-free generation-stamped runtime `DynamicFilter` for mid-scan HashJoin pushdown.
//!
//! Host engines (DataFusion `DynamicFilterPhysicalExpr`, DuckDB `DynamicTableFilterSet`,
//! ClickHouse runtime key-condition / Bloom pushdown) publish tightened bounds, `InSet`s, or
//! split-block Bloom filters **after** the probe `Scan` has already begun.
//!
//! - **Zero contention when unchanged**: Workers inspect a single `Acquire` `AtomicU64` generation
//!   against their worker-local cached generation (`0` locks, `0` atomic RMWs, `0` `Arc` clones).
//! - **Zero restart**: Newly claimed `Plan::Indexed` scouts prune whole zones in 0 leaf I/O, and
//!   active morsels tighten chunk filters before fetching payload projection columns.

use std::cmp::Ordering as CmpOrdering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arc_swap::ArcSwap;
use bytes::Bytes;
use parking_lot::Mutex;
use rustc_hash::{FxHashSet, FxHasher};
use vortex_array::arrays::{PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use crate::plan::FieldId;

/// Typed boundary / probe value for runtime [`DynamicFilter`] predicates.
#[derive(Clone, Debug)]
pub enum DynamicValue {
    I64(i64),
    U64(u64),
    F64(f64),
    Utf8(Arc<str>),
    Bytes(Bytes),
}

impl From<i32> for DynamicValue {
    fn from(v: i32) -> Self {
        Self::I64(i64::from(v))
    }
}

impl From<i64> for DynamicValue {
    fn from(v: i64) -> Self {
        Self::I64(v)
    }
}

impl From<u32> for DynamicValue {
    fn from(v: u32) -> Self {
        Self::U64(u64::from(v))
    }
}

impl From<u64> for DynamicValue {
    fn from(v: u64) -> Self {
        Self::U64(v)
    }
}

impl From<f32> for DynamicValue {
    fn from(v: f32) -> Self {
        Self::F64(f64::from(v))
    }
}

impl From<f64> for DynamicValue {
    fn from(v: f64) -> Self {
        Self::F64(v)
    }
}

impl From<&str> for DynamicValue {
    fn from(s: &str) -> Self {
        Self::Utf8(Arc::from(s))
    }
}

impl From<String> for DynamicValue {
    fn from(s: String) -> Self {
        Self::Utf8(Arc::from(s))
    }
}

impl From<Bytes> for DynamicValue {
    fn from(b: Bytes) -> Self {
        Self::Bytes(b)
    }
}

impl PartialEq for DynamicValue {
    fn eq(&self, other: &Self) -> bool {
        if let (Self::F64(a), Self::F64(b)) = (self, other)
            && a.is_nan()
            && b.is_nan()
        {
            return true;
        }
        self.partial_cmp_value(other) == Some(CmpOrdering::Equal)
    }
}

impl Eq for DynamicValue {}

impl Hash for DynamicValue {
    fn hash<H: Hasher>(&self, state: &mut H) {
        match self {
            Self::I64(v) => {
                if *v >= 0 {
                    0_u8.hash(state);
                    (*v as u64).hash(state);
                } else {
                    1_u8.hash(state);
                    v.hash(state);
                }
            }
            Self::U64(v) => {
                0_u8.hash(state);
                v.hash(state);
            }
            Self::F64(v) => {
                if v.is_nan() {
                    2_u8.hash(state);
                    f64::NAN.to_bits().hash(state);
                } else if v.is_finite() && v.fract() == 0.0 {
                    // Canonicalize integral `f64` values (including `-0.0` & `+0.0` and
                    // `f64`-normalized `EvidenceSource::eval_aggregate` bounds!) into the exact
                    // `0_u8` (`u64`) / `1_u8` (`i64`) domain so `a == b ==> hash(a) == hash(b)`.
                    if *v >= 0.0 && *v < 18_446_744_073_709_551_616.0 {
                        0_u8.hash(state);
                        #[expect(clippy::cast_possible_truncation)]
                        let u = *v as u64;
                        u.hash(state);
                    } else if *v < 0.0 && *v >= -9_223_372_036_854_775_808.0 {
                        1_u8.hash(state);
                        #[expect(clippy::cast_possible_truncation)]
                        let i = *v as i64;
                        i.hash(state);
                    } else {
                        2_u8.hash(state);
                        v.to_bits().hash(state);
                    }
                } else {
                    2_u8.hash(state);
                    v.to_bits().hash(state);
                }
            }
            Self::Utf8(s) => {
                3_u8.hash(state);
                s.as_bytes().hash(state);
            }
            Self::Bytes(b) => {
                4_u8.hash(state);
                b.as_ref().hash(state);
            }
        }
    }
}

#[inline]
fn hash_utf8_bytes(raw: &[u8]) -> u64 {
    let mut h = FxHasher::default();
    3_u8.hash(&mut h);
    raw.hash(&mut h);
    h.finish()
}

#[inline]
fn hash_bin_bytes(raw: &[u8]) -> u64 {
    let mut h = FxHasher::default();
    4_u8.hash(&mut h);
    raw.hash(&mut h);
    h.finish()
}

impl DynamicValue {
    /// Returns `true` iff this value is `F64(NaN)`.
    #[must_use]
    #[inline]
    pub fn is_nan(&self) -> bool {
        matches!(self, Self::F64(v) if v.is_nan())
    }

    /// Converts a Vortex `Scalar` (including `f64`-normalized `EvidenceSource::eval_aggregate` summaries)
    /// into a `DynamicValue` when non-null and non-NaN.
    #[must_use]
    pub fn from_scalar(s: &Scalar) -> Option<Self> {
        if s.is_null() {
            return None;
        }
        if let Some(prim) = s.as_primitive_opt() {
            return match prim.pvalue()? {
                PValue::I8(v) => Some(Self::I64(i64::from(v))),
                PValue::I16(v) => Some(Self::I64(i64::from(v))),
                PValue::I32(v) => Some(Self::I64(i64::from(v))),
                PValue::I64(v) => Some(Self::I64(v)),
                PValue::U8(v) => Some(Self::U64(u64::from(v))),
                PValue::U16(v) => Some(Self::U64(u64::from(v))),
                PValue::U32(v) => Some(Self::U64(u64::from(v))),
                PValue::U64(v) => Some(Self::U64(v)),
                PValue::F16(v) => {
                    let f = f64::from(v.to_f32());
                    (!f.is_nan()).then_some(Self::F64(f))
                }
                PValue::F32(v) => {
                    let f = f64::from(v);
                    (!f.is_nan()).then_some(Self::F64(f))
                }
                PValue::F64(v) => (!v.is_nan()).then_some(Self::F64(v)),
            };
        }
        if let Some(utf8) = s.as_utf8_opt() {
            let val = utf8.value()?;
            return Some(Self::Utf8(Arc::from(val.as_str())));
        }
        if let Some(bin) = s.as_binary_opt() {
            let val = bin.value()?;
            return Some(Self::Bytes(Bytes::copy_from_slice(val.as_slice())));
        }
        None
    }

    #[must_use]
    #[inline]
    pub fn hash64(&self) -> u64 {
        let mut h = FxHasher::default();
        self.hash(&mut h);
        h.finish()
    }

    /// Exact cross-numeric & string/binary comparison (`-0.0 == +0.0`, `NaN -> None`, exact `i128`
    /// comparison between `I64`/`U64` and `F64`-normalized `EvidenceSource::eval_aggregate` bounds).
    #[must_use]
    pub fn partial_cmp_value(&self, other: &Self) -> Option<CmpOrdering> {
        match (self, other) {
            (Self::I64(a), Self::I64(b)) => Some(a.cmp(b)),
            (Self::U64(a), Self::U64(b)) => Some(a.cmp(b)),
            (Self::I64(a), Self::U64(b)) => Some(i128::from(*a).cmp(&i128::from(*b))),
            (Self::U64(a), Self::I64(b)) => Some(i128::from(*a).cmp(&i128::from(*b))),
            (Self::F64(a), Self::F64(b)) => a.partial_cmp(b),
            (Self::I64(a), Self::F64(b)) => cmp_i128_f64(i128::from(*a), *b),
            (Self::F64(a), Self::I64(b)) => {
                cmp_i128_f64(i128::from(*b), *a).map(CmpOrdering::reverse)
            }
            (Self::U64(a), Self::F64(b)) => cmp_i128_f64(i128::from(*a), *b),
            (Self::F64(a), Self::U64(b)) => {
                cmp_i128_f64(i128::from(*b), *a).map(CmpOrdering::reverse)
            }
            (Self::Utf8(a), Self::Utf8(b)) => Some(a.as_ref().cmp(b.as_ref())),
            (Self::Bytes(a), Self::Bytes(b)) => Some(a.as_ref().cmp(b.as_ref())),
            _ => None,
        }
    }
}

fn cmp_i128_f64(int_val: i128, flt_val: f64) -> Option<CmpOrdering> {
    if flt_val.is_nan() {
        return None;
    }
    if flt_val == f64::INFINITY {
        return Some(CmpOrdering::Less);
    }
    if flt_val == f64::NEG_INFINITY {
        return Some(CmpOrdering::Greater);
    }
    if flt_val >= 18_446_744_073_709_551_616.0 {
        return Some(CmpOrdering::Less);
    }
    if flt_val < -9_223_372_036_854_775_808.0 {
        return Some(CmpOrdering::Greater);
    }
    let trunc = flt_val.trunc();
    #[expect(clippy::cast_possible_truncation)]
    let flt_int = trunc as i128;
    match int_val.cmp(&flt_int) {
        CmpOrdering::Equal => {
            let frac = flt_val - trunc;
            if frac > 0.0 {
                Some(CmpOrdering::Less)
            } else if frac < 0.0 {
                Some(CmpOrdering::Greater)
            } else {
                Some(CmpOrdering::Equal)
            }
        }
        ord => Some(ord),
    }
}

/// Cache-line split-block Bloom filter (`8 × u64` = 512 bits per block) for runtime HashJoin pushdown.
#[derive(Clone, Debug)]
pub struct DynamicBloom {
    blocks: Arc<[[u64; 8]]>,
}

impl DynamicBloom {
    const SALTS: [u32; 8] = [
        0x47b6_137b,
        0x4497_4d91,
        0x8824_ad5b,
        0xa2b7_289d,
        0x7054_95c7,
        0x2df1_424b,
        0x9efc_4947,
        0x5c6b_fb31,
    ];

    /// Creates a split-block Bloom filter sized to at least `min_bits` (rounded up to 512-bit blocks).
    #[must_use]
    pub fn from_hashes(min_bits: usize, hashes: impl IntoIterator<Item = u64>) -> Self {
        let num_blocks = min_bits.max(512).div_ceil(512).next_power_of_two();
        let mut blocks = vec![[0_u64; 8]; num_blocks];
        let mask = num_blocks - 1;
        for h in hashes {
            let b_idx = ((h >> 32) as usize) & mask;
            #[allow(clippy::cast_possible_truncation)]
            let low = h as u32;
            for (word_i, &salt) in Self::SALTS.iter().enumerate() {
                let bit = (low.wrapping_mul(salt)) >> 26;
                blocks[b_idx][word_i] |= 1_u64 << bit;
            }
        }
        Self {
            blocks: Arc::from(blocks),
        }
    }

    /// Probes whether `hash` may be present (`false` = definitely absent).
    #[must_use]
    #[inline]
    pub fn might_contain_hash(&self, hash: u64) -> bool {
        let mask = self.blocks.len() - 1;
        let block = &self.blocks[((hash >> 32) as usize) & mask];
        #[allow(clippy::cast_possible_truncation)]
        let low = hash as u32;
        for (word_i, &salt) in Self::SALTS.iter().enumerate() {
            let bit = (low.wrapping_mul(salt)) >> 26;
            if (block[word_i] & (1_u64 << bit)) == 0 {
                return false;
            }
        }
        true
    }
}

type RowPredFn = dyn Fn(&ArrayRef, usize, &mut ExecutionCtx) -> VortexResult<Mask> + Send + Sync;

struct DynamicRowPredicateInner {
    source_id: Option<usize>,
    tested_rows: AtomicU64,
    passed_rows: AtomicU64,
    bypassed: AtomicBool,
    eval: Box<RowPredFn>,
}

/// Vectorized single-column predicate pushed down at runtime by a host engine (e.g. DataFusion
/// `HashTableLookupExpr` when key span exceeds L1 `InSet` / Bloom pre-probe bounds), evaluated in
/// $O(N)$ directly against the decoded single-column `ArrayRef` without domain enumeration.
///
/// Includes a shared lock-free adaptive selectivity gate: once at least
/// [`Self::ADAPTIVE_BYPASS_MIN_ROWS`] (`32,768` rows) have been sampled across workers, if the
/// observed survival rate exceeds `50%` (`passed * 2 > tested`), the predicate auto-bypasses so
/// non-selective joins (e.g. TPC-H `Q9` / `Q18` / `Q21` `l_orderkey`) do not pay duplicate Arrow
/// bridge + hash-probe overhead on `60M` rows before upstream `HashJoinExec`.
#[derive(Clone)]
pub struct DynamicRowPredicate {
    inner: Arc<DynamicRowPredicateInner>,
}

impl fmt::Debug for DynamicRowPredicate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicRowPredicate")
            .field("source_id", &self.inner.source_id)
            .field(
                "tested_rows",
                &self.inner.tested_rows.load(Ordering::Relaxed),
            )
            .field(
                "passed_rows",
                &self.inner.passed_rows.load(Ordering::Relaxed),
            )
            .field("bypassed", &self.inner.bypassed.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl DynamicRowPredicate {
    /// Minimum sampled rows (`4` `8,192`-row zones) before the `> 50%` survival bypass check activates.
    pub const ADAPTIVE_BYPASS_MIN_ROWS: u64 = 32_768;

    /// Wraps a vectorized row-predicate closure over a single decoded column `ArrayRef`.
    #[must_use]
    pub fn new<F>(eval: F) -> Self
    where
        F: Fn(&ArrayRef, usize, &mut ExecutionCtx) -> VortexResult<Mask> + Send + Sync + 'static,
    {
        Self {
            inner: Arc::new(DynamicRowPredicateInner {
                source_id: None,
                tested_rows: AtomicU64::new(0),
                passed_rows: AtomicU64::new(0),
                bypassed: AtomicBool::new(false),
                eval: Box::new(eval),
            }),
        }
    }

    /// Wraps a vectorized row-predicate closure tagged with `source_id` (e.g. host expression
    /// pointer) so repeated snapshot syncs deduplicate idempotently.
    #[must_use]
    pub fn with_source_id<F>(source_id: usize, eval: F) -> Self
    where
        F: Fn(&ArrayRef, usize, &mut ExecutionCtx) -> VortexResult<Mask> + Send + Sync + 'static,
    {
        Self {
            inner: Arc::new(DynamicRowPredicateInner {
                source_id: Some(source_id),
                tested_rows: AtomicU64::new(0),
                passed_rows: AtomicU64::new(0),
                bypassed: AtomicBool::new(false),
                eval: Box::new(eval),
            }),
        }
    }

    /// Returns the optional deduplication `source_id` of this predicate.
    #[must_use]
    #[inline]
    pub fn source_id(&self) -> Option<usize> {
        self.inner.source_id
    }

    /// Returns `true` once adaptive sampling observed `> 50%` row survival after
    /// [`Self::ADAPTIVE_BYPASS_MIN_ROWS`] rows and bypassed further scan-side evaluation.
    #[must_use]
    #[inline]
    pub fn is_bypassed(&self) -> bool {
        self.inner.bypassed.load(Ordering::Relaxed)
    }

    /// Evaluates this predicate over `arr` of logical length `len`, auto-bypassing once observed
    /// survival exceeds `50%` over at least [`Self::ADAPTIVE_BYPASS_MIN_ROWS`] rows.
    pub fn eval(&self, arr: &ArrayRef, len: usize, ctx: &mut ExecutionCtx) -> VortexResult<Mask> {
        if self.inner.bypassed.load(Ordering::Relaxed) {
            return Ok(Mask::new_true(len));
        }
        let mask = (self.inner.eval)(arr, len, ctx)?;
        let n = len as u64;
        let passed = mask.true_count() as u64;
        let total_tested = self.inner.tested_rows.fetch_add(n, Ordering::Relaxed) + n;
        let total_passed = self.inner.passed_rows.fetch_add(passed, Ordering::Relaxed) + passed;
        if total_tested >= Self::ADAPTIVE_BYPASS_MIN_ROWS
            && total_passed.saturating_mul(2) > total_tested
        {
            self.inner.bypassed.store(true, Ordering::Relaxed);
        }
        Ok(mask)
    }
}

/// Accumulated monotonic runtime constraints for a single `FieldId`.
#[derive(Clone, Debug, Default)]
pub struct DynamicColumnFilter {
    pub min: Option<DynamicValue>,
    pub max: Option<DynamicValue>,
    pub in_set: Option<Arc<FxHashSet<DynamicValue>>>,
    utf8_in_set: Option<Arc<FxHashSet<Box<str>>>>,
    bytes_in_set: Option<Arc<FxHashSet<Box<[u8]>>>>,
    pub blooms: Vec<DynamicBloom>,
    pub row_preds: Vec<DynamicRowPredicate>,
}

impl DynamicColumnFilter {
    /// Returns `true` when this column filter carries a selective `InSet`, split-block Bloom
    /// filter, or non-bypassed vectorized row predicate (beyond coarse `[min, max]` range bounds alone).
    #[must_use]
    pub fn has_selective_probe(&self) -> bool {
        self.in_set.is_some()
            || !self.blooms.is_empty()
            || self.row_preds.iter().any(|rp| !rp.is_bypassed())
    }

    /// Returns `true` when scalar `[min, max]` bounds, `InSet`, or Bloom filters are present.
    #[must_use]
    pub fn has_scalar_or_bloom_checks(&self) -> bool {
        self.min.is_some() || self.max.is_some() || self.in_set.is_some() || !self.blooms.is_empty()
    }
    fn tighten_min(&mut self, candidate: DynamicValue) -> bool {
        if candidate.is_nan() {
            return false;
        }
        match &self.min {
            Some(cur)
                if candidate
                    .partial_cmp_value(cur)
                    .is_none_or(|o| o != CmpOrdering::Greater) =>
            {
                false
            }
            _ => {
                self.min = Some(candidate);
                true
            }
        }
    }

    fn tighten_max(&mut self, candidate: DynamicValue) -> bool {
        if candidate.is_nan() {
            return false;
        }
        match &self.max {
            Some(cur)
                if candidate
                    .partial_cmp_value(cur)
                    .is_none_or(|o| o != CmpOrdering::Less) =>
            {
                false
            }
            _ => {
                self.max = Some(candidate);
                true
            }
        }
    }

    fn sync_slice_sets(&mut self) {
        let Some(ref set) = self.in_set else {
            self.utf8_in_set = None;
            self.bytes_in_set = None;
            return;
        };
        let mut u_set = FxHashSet::default();
        let mut b_set = FxHashSet::default();
        for item in set.iter() {
            match item {
                DynamicValue::Utf8(s) => {
                    u_set.insert(s.as_ref().into());
                }
                DynamicValue::Bytes(b) => {
                    b_set.insert(b.as_ref().into());
                }
                _ => {}
            }
        }
        self.utf8_in_set = (!u_set.is_empty()).then(|| Arc::new(u_set));
        self.bytes_in_set = (!b_set.is_empty()).then(|| Arc::new(b_set));
    }

    fn is_contradictory(&self) -> bool {
        if let (Some(lo), Some(hi)) = (&self.min, &self.max)
            && lo.partial_cmp_value(hi) == Some(CmpOrdering::Greater)
        {
            return true;
        }
        self.in_set.as_ref().is_some_and(|s| s.is_empty())
    }

    /// Returns `true` iff a zone with `[zone_min, zone_max]` is guaranteed to contain 0 matching rows.
    #[must_use]
    pub fn falsifies_zone(&self, zone_min: Option<&Scalar>, zone_max: Option<&Scalar>) -> bool {
        let z_lo = zone_min.and_then(DynamicValue::from_scalar);
        let z_hi = zone_max.and_then(DynamicValue::from_scalar);

        if let (Some(dyn_min), Some(hi)) = (&self.min, &z_hi)
            && hi.partial_cmp_value(dyn_min) == Some(CmpOrdering::Less)
        {
            return true;
        }
        if let (Some(dyn_max), Some(lo)) = (&self.max, &z_lo)
            && lo.partial_cmp_value(dyn_max) == Some(CmpOrdering::Greater)
        {
            return true;
        }
        // Single-value constant zone (`zone_min == zone_max`): check `InSet` and all `DynamicBloom`s!
        if let (Some(lo), Some(hi)) = (&z_lo, &z_hi)
            && lo == hi
        {
            if let Some(ref set) = self.in_set
                && !set.contains(lo)
            {
                return true;
            }
            if !self.blooms.is_empty() {
                let h = lo.hash64();
                if self.blooms.iter().any(|b| !b.might_contain_hash(h)) {
                    return true;
                }
            }
        }
        false
    }

    #[inline]
    fn matches_value(&self, val: &DynamicValue) -> bool {
        if val.is_nan() {
            return false;
        }
        if let Some(ref lo) = self.min
            && !matches!(
                val.partial_cmp_value(lo),
                Some(CmpOrdering::Greater | CmpOrdering::Equal)
            )
        {
            return false;
        }
        if let Some(ref hi) = self.max
            && !matches!(
                val.partial_cmp_value(hi),
                Some(CmpOrdering::Less | CmpOrdering::Equal)
            )
        {
            return false;
        }
        if let Some(ref set) = self.in_set
            && !set.contains(val)
        {
            return false;
        }
        if !self.blooms.is_empty() {
            let h = val.hash64();
            if self.blooms.iter().any(|b| !b.might_contain_hash(h)) {
                return false;
            }
        }
        true
    }

    #[inline]
    fn matches_utf8_slice(&self, s: &str) -> bool {
        if let Some(ref lo) = self.min {
            match lo {
                DynamicValue::Utf8(lo_s) if s < lo_s.as_ref() => return false,
                DynamicValue::Utf8(_) => {}
                _ => return false,
            }
        }
        if let Some(ref hi) = self.max {
            match hi {
                DynamicValue::Utf8(hi_s) if s > hi_s.as_ref() => return false,
                DynamicValue::Utf8(_) => {}
                _ => return false,
            }
        }
        if self.in_set.is_some() {
            let Some(ref u_set) = self.utf8_in_set else {
                return false;
            };
            if !u_set.contains(s) {
                return false;
            }
        }
        if !self.blooms.is_empty() {
            let h = hash_utf8_bytes(s.as_bytes());
            if self.blooms.iter().any(|b| !b.might_contain_hash(h)) {
                return false;
            }
        }
        true
    }

    #[inline]
    fn matches_bytes_slice(&self, raw: &[u8]) -> bool {
        if let Some(ref lo) = self.min {
            match lo {
                DynamicValue::Bytes(lo_b) if raw < lo_b.as_ref() => return false,
                DynamicValue::Bytes(_) => {}
                _ => return false,
            }
        }
        if let Some(ref hi) = self.max {
            match hi {
                DynamicValue::Bytes(hi_b) if raw > hi_b.as_ref() => return false,
                DynamicValue::Bytes(_) => {}
                _ => return false,
            }
        }
        if self.in_set.is_some() {
            let Some(ref b_set) = self.bytes_in_set else {
                return false;
            };
            if !b_set.contains(raw) {
                return false;
            }
        }
        if !self.blooms.is_empty() {
            let h = hash_bin_bytes(raw);
            if self.blooms.iter().any(|b| !b.might_contain_hash(h)) {
                return false;
            }
        }
        true
    }

    /// Evaluates this dynamic column filter over a decoded chunk `arr` (`0..len`), returning a
    /// surviving row [`Mask`] (`NULL`s evaluate to `false`, zero per-row heap allocations).
    pub fn eval_array(
        &self,
        arr: &ArrayRef,
        len: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        if len == 0 || self.is_contradictory() {
            return Ok(Mask::new_false(len));
        }
        let has_active_row_preds = self.row_preds.iter().any(|rp| !rp.is_bypassed());
        if !self.has_scalar_or_bloom_checks() && !has_active_row_preds {
            return Ok(Mask::new_true(len));
        }
        let valid = arr.validity()?.execute_mask(len, ctx)?;
        if valid.true_count() == 0 {
            return Ok(Mask::new_false(len));
        }
        if !self.has_scalar_or_bloom_checks() {
            let mut mask = valid;
            for pred in &self.row_preds {
                if pred.is_bypassed() {
                    continue;
                }
                if mask.true_count() == 0 {
                    return Ok(Mask::new_false(len));
                }
                let p_mask = pred.eval(arr, len, ctx)?;
                mask = &mask & &p_mask;
            }
            return Ok(mask);
        }

        let all_valid = valid.all_true();
        let (mut mask, pred_input): (Mask, ArrayRef) = match arr.dtype() {
            DType::Primitive(ptype, _) => {
                let prim = arr.clone().execute::<PrimitiveArray>(ctx)?;
                let fast_bounds_only = self.in_set.is_none() && self.blooms.is_empty();
                let fast_mask: Option<Mask> = if fast_bounds_only {
                    match ptype {
                        PType::I32 => self.i64_bounds_pair().map(|(lo, hi)| {
                            eval_prim_i32_bounds(prim.as_slice::<i32>(), &valid, all_valid, lo, hi)
                        }),
                        PType::I64 => self.i64_bounds_pair().map(|(lo, hi)| {
                            eval_prim_i64_bounds(prim.as_slice::<i64>(), &valid, all_valid, lo, hi)
                        }),
                        _ => None,
                    }
                } else {
                    None
                };
                if let Some(m) = fast_mask {
                    (m, prim.into_array())
                } else {
                    let mut bits = BitBufferMut::with_capacity(len);
                    match ptype {
                        PType::I8 => eval_prim_slice(
                            prim.as_slice::<i8>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            |v| DynamicValue::I64(i64::from(v)),
                        ),
                        PType::I16 => eval_prim_slice(
                            prim.as_slice::<i16>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            |v| DynamicValue::I64(i64::from(v)),
                        ),
                        PType::I32 => eval_prim_slice(
                            prim.as_slice::<i32>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            |v| DynamicValue::I64(i64::from(v)),
                        ),
                        PType::I64 => eval_prim_slice(
                            prim.as_slice::<i64>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            DynamicValue::I64,
                        ),
                        PType::U8 => eval_prim_slice(
                            prim.as_slice::<u8>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            |v| DynamicValue::U64(u64::from(v)),
                        ),
                        PType::U16 => eval_prim_slice(
                            prim.as_slice::<u16>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            |v| DynamicValue::U64(u64::from(v)),
                        ),
                        PType::U32 => eval_prim_slice(
                            prim.as_slice::<u32>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            |v| DynamicValue::U64(u64::from(v)),
                        ),
                        PType::U64 => eval_prim_slice(
                            prim.as_slice::<u64>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            DynamicValue::U64,
                        ),
                        PType::F32 => eval_prim_slice(
                            prim.as_slice::<f32>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            |v| DynamicValue::F64(f64::from(v)),
                        ),
                        PType::F64 => eval_prim_slice(
                            prim.as_slice::<f64>(),
                            &valid,
                            all_valid,
                            self,
                            &mut bits,
                            DynamicValue::F64,
                        ),
                        _ => {}
                    }
                    if bits.is_empty() {
                        (valid, prim.into_array())
                    } else {
                        (Mask::from_buffer(bits.freeze()), prim.into_array())
                    }
                }
            }
            DType::Utf8(_) => {
                let vbv = arr.clone().execute::<VarBinViewArray>(ctx)?;
                let mut bits = BitBufferMut::with_capacity(len);
                for idx in 0..len {
                    if (all_valid || valid.value(idx))
                        && let Ok(s) = std::str::from_utf8(vbv.bytes_at(idx).as_slice())
                    {
                        bits.append(self.matches_utf8_slice(s));
                    } else {
                        bits.append(false);
                    }
                }
                (Mask::from_buffer(bits.freeze()), vbv.into_array())
            }
            DType::Binary(_) => {
                let vbv = arr.clone().execute::<VarBinViewArray>(ctx)?;
                let mut bits = BitBufferMut::with_capacity(len);
                for idx in 0..len {
                    if all_valid || valid.value(idx) {
                        bits.append(self.matches_bytes_slice(vbv.bytes_at(idx).as_slice()));
                    } else {
                        bits.append(false);
                    }
                }
                (Mask::from_buffer(bits.freeze()), vbv.into_array())
            }
            _ => (valid, arr.clone()),
        };

        if has_active_row_preds {
            for pred in &self.row_preds {
                if pred.is_bypassed() {
                    continue;
                }
                if mask.true_count() == 0 {
                    return Ok(Mask::new_false(len));
                }
                let p_mask = pred.eval(&pred_input, len, ctx)?;
                mask = &mask & &p_mask;
            }
        }
        Ok(mask)
    }

    #[inline]
    fn i64_bounds_pair(&self) -> Option<(i64, i64)> {
        let lo = match &self.min {
            None => i64::MIN,
            Some(DynamicValue::I64(v)) => *v,
            _ => return None,
        };
        let hi = match &self.max {
            None => i64::MAX,
            Some(DynamicValue::I64(v)) => *v,
            _ => return None,
        };
        Some((lo, hi))
    }
}

fn eval_prim_i64_bounds(slice: &[i64], valid: &Mask, all_valid: bool, lo: i64, hi: i64) -> Mask {
    let len = slice.len();
    if lo > hi || len == 0 {
        return Mask::new_false(len);
    }
    let mut bytes = BufferMut::<u8>::with_capacity(len.div_ceil(64) * 8);
    let mut all_ones = true;
    let mut any_one = false;
    let mut chunks = slice.chunks_exact(64);
    for chunk in &mut chunks {
        let mut word = 0_u64;
        for (bit, &v) in chunk.iter().enumerate() {
            word |= u64::from(v >= lo && v <= hi) << bit;
        }
        all_ones &= word == u64::MAX;
        any_one |= word != 0;
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    let rem = chunks.remainder();
    if !rem.is_empty() {
        let mut word = 0_u64;
        for (bit, &v) in rem.iter().enumerate() {
            word |= u64::from(v >= lo && v <= hi) << bit;
        }
        let full_rem = (1_u64 << rem.len()) - 1;
        all_ones &= word == full_rem;
        any_one |= word != 0;
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    if !any_one {
        return Mask::new_false(len);
    }
    if all_ones {
        return valid.clone();
    }
    let range_mask = Mask::from_buffer(BitBuffer::new(bytes.freeze(), len));
    if all_valid {
        range_mask
    } else {
        &range_mask & valid
    }
}

fn eval_prim_i32_bounds(slice: &[i32], valid: &Mask, all_valid: bool, lo: i64, hi: i64) -> Mask {
    let len = slice.len();
    if lo > hi || lo > i64::from(i32::MAX) || hi < i64::from(i32::MIN) || len == 0 {
        return Mask::new_false(len);
    }
    let lo32 = i32::try_from(lo.max(i64::from(i32::MIN))).unwrap_or(i32::MIN);
    let hi32 = i32::try_from(hi.min(i64::from(i32::MAX))).unwrap_or(i32::MAX);
    let mut bytes = BufferMut::<u8>::with_capacity(len.div_ceil(64) * 8);
    let mut all_ones = true;
    let mut any_one = false;
    let mut chunks = slice.chunks_exact(64);
    for chunk in &mut chunks {
        let mut word = 0_u64;
        for (bit, &v) in chunk.iter().enumerate() {
            word |= u64::from(v >= lo32 && v <= hi32) << bit;
        }
        all_ones &= word == u64::MAX;
        any_one |= word != 0;
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    let rem = chunks.remainder();
    if !rem.is_empty() {
        let mut word = 0_u64;
        for (bit, &v) in rem.iter().enumerate() {
            word |= u64::from(v >= lo32 && v <= hi32) << bit;
        }
        let full_rem = (1_u64 << rem.len()) - 1;
        all_ones &= word == full_rem;
        any_one |= word != 0;
        bytes.extend_from_slice(&word.to_le_bytes());
    }
    if !any_one {
        return Mask::new_false(len);
    }
    if all_ones {
        return valid.clone();
    }
    let range_mask = Mask::from_buffer(BitBuffer::new(bytes.freeze(), len));
    if all_valid {
        range_mask
    } else {
        &range_mask & valid
    }
}

fn eval_prim_slice<T: Copy>(
    slice: &[T],
    valid: &Mask,
    all_valid: bool,
    filter: &DynamicColumnFilter,
    bits: &mut BitBufferMut,
    to_dyn: fn(T) -> DynamicValue,
) {
    for (idx, &raw) in slice.iter().enumerate() {
        if all_valid || valid.value(idx) {
            bits.append(filter.matches_value(&to_dyn(raw)));
        } else {
            bits.append(false);
        }
    }
}

/// Immutable point-in-time snapshot loaded wait-freely by scan workers when `generation()` advances.
#[derive(Clone, Debug, Default)]
pub struct DynamicFilterSnapshot {
    generation: u64,
    always_false: bool,
    columns: Vec<(FieldId, DynamicColumnFilter)>,
}

impl DynamicFilterSnapshot {
    #[must_use]
    pub const fn initial() -> Self {
        Self {
            generation: 0,
            always_false: false,
            columns: Vec::new(),
        }
    }

    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.generation
    }

    #[must_use]
    pub const fn is_always_false(&self) -> bool {
        self.always_false
    }

    #[must_use]
    pub fn is_empty(&self) -> bool {
        !self.always_false && self.columns.is_empty()
    }

    #[must_use]
    pub fn columns(&self) -> &[(FieldId, DynamicColumnFilter)] {
        &self.columns
    }
}

/// Lock-free generation-stamped runtime `DynamicFilter` shared between a host HashJoin build side
/// and all `Worker`s of a probe `Scan`.
#[derive(Debug)]
pub struct DynamicFilter {
    generation: AtomicU64,
    snapshot: ArcSwap<DynamicFilterSnapshot>,
    writer_lock: Mutex<()>,
}

impl Default for DynamicFilter {
    fn default() -> Self {
        Self::new()
    }
}

impl DynamicFilter {
    /// Creates an empty `DynamicFilter` at generation `0`.
    #[must_use]
    pub fn new() -> Self {
        Self {
            generation: AtomicU64::new(0),
            snapshot: ArcSwap::from_pointee(DynamicFilterSnapshot::initial()),
            writer_lock: Mutex::new(()),
        }
    }

    /// Lock-free `Acquire` read of the current generation (`0` = no runtime filter published yet).
    #[must_use]
    #[inline]
    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    /// Wait-free snapshot load (called by workers ONLY when `generation()` differs from cached gen).
    #[must_use]
    #[inline]
    pub fn snapshot(&self) -> Arc<DynamicFilterSnapshot> {
        self.snapshot.load_full()
    }

    /// Publishes an empty HashJoin build-side signal, immediately short-circuiting all remaining
    /// zones and morsels in 0 leaf I/O.
    pub fn publish_empty(&self, _col: FieldId) -> u64 {
        self.mutate(|next| {
            next.always_false = true;
            true
        })
    }

    /// Tightens inclusive `[min, max]` bounds for `col`, returning the current generation
    /// (`NaN` bounds are ignored so they can never poison `min`/`max`).
    pub fn publish_bounds(
        &self,
        col: FieldId,
        min: impl Into<DynamicValue>,
        max: impl Into<DynamicValue>,
    ) -> u64 {
        let min_val = min.into();
        let max_val = max.into();
        self.mutate(|next| {
            let entry = Self::entry_mut(&mut next.columns, col);
            let c1 = entry.tighten_min(min_val);
            let c2 = entry.tighten_max(max_val);
            if entry.is_contradictory() {
                next.always_false = true;
                return true;
            }
            c1 || c2
        })
    }

    /// Tightens the lower bound `col >= min`.
    pub fn publish_min(&self, col: FieldId, min: impl Into<DynamicValue>) -> u64 {
        let min_val = min.into();
        self.mutate(|next| {
            let entry = Self::entry_mut(&mut next.columns, col);
            let changed = entry.tighten_min(min_val);
            if entry.is_contradictory() {
                next.always_false = true;
                return true;
            }
            changed
        })
    }

    /// Tightens the upper bound `col <= max`.
    pub fn publish_max(&self, col: FieldId, max: impl Into<DynamicValue>) -> u64 {
        let max_val = max.into();
        self.mutate(|next| {
            let entry = Self::entry_mut(&mut next.columns, col);
            let changed = entry.tighten_max(max_val);
            if entry.is_contradictory() {
                next.always_false = true;
                return true;
            }
            changed
        })
    }

    /// Publishes an exact `InSet` from HashJoin build keys, automatically deriving tightened
    /// `[min, max]` bounds for 0-I/O zone pruning (`NaN` entries are skipped under SQL inner/semi
    /// join semantics; calls `publish_empty` if zero non-NaN keys remain).
    pub fn publish_in_set<I, V>(&self, col: FieldId, values: I) -> u64
    where
        I: IntoIterator<Item = V>,
        V: Into<DynamicValue>,
    {
        let mut set = FxHashSet::default();
        let mut min_opt: Option<DynamicValue> = None;
        let mut max_opt: Option<DynamicValue> = None;
        for raw in values {
            let v = raw.into();
            if v.is_nan() {
                continue;
            }
            min_opt = Some(match min_opt {
                Some(cur)
                    if v.partial_cmp_value(&cur)
                        .is_none_or(|o| o != CmpOrdering::Less) =>
                {
                    cur
                }
                _ => v.clone(),
            });
            max_opt = Some(match max_opt {
                Some(cur)
                    if v.partial_cmp_value(&cur)
                        .is_none_or(|o| o != CmpOrdering::Greater) =>
                {
                    cur
                }
                _ => v.clone(),
            });
            set.insert(v);
        }
        if set.is_empty() {
            return self.publish_empty(col);
        }
        self.mutate(|next| {
            let entry = Self::entry_mut(&mut next.columns, col);
            if let Some(lo) = min_opt {
                let _ = entry.tighten_min(lo);
            }
            if let Some(hi) = max_opt {
                let _ = entry.tighten_max(hi);
            }
            entry.in_set = Some(match entry.in_set.take() {
                Some(prev) => Arc::new(prev.intersection(&set).cloned().collect()),
                None => Arc::new(set),
            });
            entry.sync_slice_sets();
            if entry.is_contradictory() {
                next.always_false = true;
            }
            true
        })
    }

    /// Monotonically appends a split-block [`DynamicBloom`] filter + derived `[min, max]` bounds
    /// for `col` (intersecting with any previously published Bloom filters on `col`).
    pub fn publish_bloom<I, V>(&self, col: FieldId, min_bits: usize, values: I) -> u64
    where
        I: IntoIterator<Item = V>,
        V: Into<DynamicValue>,
    {
        let mut hashes = Vec::new();
        let mut min_opt: Option<DynamicValue> = None;
        let mut max_opt: Option<DynamicValue> = None;
        for raw in values {
            let v = raw.into();
            if v.is_nan() {
                continue;
            }
            hashes.push(v.hash64());
            min_opt = Some(match min_opt {
                Some(cur)
                    if v.partial_cmp_value(&cur)
                        .is_none_or(|o| o != CmpOrdering::Less) =>
                {
                    cur
                }
                _ => v.clone(),
            });
            max_opt = Some(match max_opt {
                Some(cur)
                    if v.partial_cmp_value(&cur)
                        .is_none_or(|o| o != CmpOrdering::Greater) =>
                {
                    cur
                }
                _ => v,
            });
        }
        if hashes.is_empty() {
            return self.publish_empty(col);
        }
        let bloom = DynamicBloom::from_hashes(min_bits, hashes);
        self.mutate(|next| {
            let entry = Self::entry_mut(&mut next.columns, col);
            if let Some(lo) = min_opt {
                let _ = entry.tighten_min(lo);
            }
            if let Some(hi) = max_opt {
                let _ = entry.tighten_max(hi);
            }
            entry.blooms.push(bloom);
            if entry.is_contradictory() {
                next.always_false = true;
            }
            true
        })
    }

    /// Monotonically attaches a vectorized [`DynamicRowPredicate`] for `col` (intersecting with
    /// any previously published bounds, `InSet`, Bloom filters, or row predicates on `col`).
    pub fn publish_row_predicate(&self, col: FieldId, pred: DynamicRowPredicate) -> u64 {
        self.mutate(|next| {
            let entry = Self::entry_mut(&mut next.columns, col);
            if let Some(src_id) = pred.source_id()
                && entry
                    .row_preds
                    .iter()
                    .any(|p| p.source_id() == Some(src_id))
            {
                return false;
            }
            entry.row_preds.push(pred);
            true
        })
    }

    fn entry_mut(
        cols: &mut Vec<(FieldId, DynamicColumnFilter)>,
        col: FieldId,
    ) -> &mut DynamicColumnFilter {
        match cols.binary_search_by_key(&col, |(fid, _)| *fid) {
            Ok(pos) => &mut cols[pos].1,
            Err(pos) => {
                cols.insert(pos, (col, DynamicColumnFilter::default()));
                &mut cols[pos].1
            }
        }
    }

    fn mutate(&self, f: impl FnOnce(&mut DynamicFilterSnapshot) -> bool) -> u64 {
        let _guard = self.writer_lock.lock();
        let prev = self.snapshot.load_full();
        if prev.always_false {
            return prev.generation;
        }
        let mut next = (*prev).clone();
        if !f(&mut next) {
            return prev.generation;
        }
        let new_gen = prev.generation.saturating_add(1);
        next.generation = new_gen;
        self.snapshot.store(Arc::new(next));
        self.generation.store(new_gen, Ordering::Release);
        new_gen
    }

    /// Bridges `col` of this [`DynamicFilter`] into an open Vortex [`vortex_array::expr::BoundExpression`]
    /// via [`vortex_functions::dynamic_expression::DynamicExpressionSource`] so standard
    /// `vortex_expr::stats` `falsify`/`satisfy` and `DynamicExprUpdates` track generation updates!
    pub fn bind_column_expr(
        self: &Arc<Self>,
        root_dtype: &DType,
        col: FieldId,
    ) -> VortexResult<vortex_array::expr::BoundExpression> {
        use vortex_expr::{get_item, root};
        use vortex_functions::expr::dynamic_expression;

        let input_expr = match root_dtype {
            DType::Struct(sf, _) => {
                let Some(name) = sf.field_name(col.0) else {
                    vortex_error::vortex_bail!(
                        "DynamicFilter::bind_column_expr FieldId({}) out of bounds",
                        col.0
                    );
                };
                get_item(name.clone(), root())
            }
            _ if col.0 == 0 => root(),
            other => vortex_error::vortex_bail!(
                "DynamicFilter::bind_column_expr FieldId({}) invalid for non-struct {other}",
                col.0
            ),
        };
        let source: Arc<dyn vortex_functions::dynamic_expression::DynamicExpressionSource> =
            Arc::new(HostDynamicExprSource {
                filter: Arc::clone(self),
                col,
            });
        dynamic_expression(source, [input_expr]).bind(root_dtype)
    }
}

/// [`vortex_functions::dynamic_expression::DynamicExpressionSource`] adapter over [`DynamicFilter`].
#[derive(Clone, Debug)]
pub struct HostDynamicExprSource {
    filter: Arc<DynamicFilter>,
    col: FieldId,
}

impl HostDynamicExprSource {
    /// Wraps `filter` for column `col`.
    #[must_use]
    pub const fn new(filter: Arc<DynamicFilter>, col: FieldId) -> Self {
        Self { filter, col }
    }
}

impl std::fmt::Display for HostDynamicExprSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "scandal_dynamic_col_{}", self.col.0)
    }
}

impl vortex_functions::dynamic_expression::DynamicExpressionSource for HostDynamicExprSource {
    fn generation(&self) -> u64 {
        self.filter.generation()
    }

    fn current(&self, scope: &DType) -> VortexResult<vortex_array::expr::BoundExpression> {
        use vortex_array::scalar_fn::builtin::operators::{
            CompareMode as VxCompareMode, CompareOperator, FloatOrder,
        };
        use vortex_expr::{and_collect, compare_with_mode, get_item, lit, root};
        use vortex_functions::dynamic_expression::input_field_name;
        use vortex_functions::expr::in_list_of_with_mode;

        let snap = self.filter.snapshot();
        if snap.is_always_false() {
            return lit(false).bind(scope);
        }
        let Some((_, col_filter)) = snap.columns().iter().find(|(cid, _)| *cid == self.col) else {
            return lit(true).bind(scope);
        };
        let sf = scope
            .as_struct_fields_opt()
            .ok_or_else(|| vortex_error::vortex_err!("DynamicExpression scope must be Struct"))?;
        let col_dt = sf
            .field_by_index(0)
            .ok_or_else(|| vortex_error::vortex_err!("DynamicExpression scope missing field 0"))?;
        let mode = if col_dt.is_float() {
            VxCompareMode::new(FloatOrder::Ieee754)
        } else {
            VxCompareMode::TOTAL_ORDER
        };
        let input_ref = get_item(input_field_name(0), root());
        let mut clauses = Vec::new();

        if let Some(ref lo) = col_filter.min
            && let Some(sc) = dynamic_value_to_scalar(lo, &col_dt)
        {
            clauses.push(compare_with_mode(
                CompareOperator::Gte,
                mode,
                input_ref.clone(),
                lit(sc),
            ));
        }
        if let Some(ref hi) = col_filter.max
            && let Some(sc) = dynamic_value_to_scalar(hi, &col_dt)
        {
            clauses.push(compare_with_mode(
                CompareOperator::Lte,
                mode,
                input_ref.clone(),
                lit(sc),
            ));
        }
        if let Some(ref set) = col_filter.in_set
            && col_filter.blooms.is_empty()
        {
            let mut elems = Vec::with_capacity(set.len());
            let mut all_converted = true;
            for dv in set.iter() {
                if let Some(sc) = dynamic_value_to_scalar(dv, &col_dt) {
                    elems.push(sc);
                } else {
                    all_converted = false;
                    break;
                }
            }
            if all_converted {
                if elems.is_empty() {
                    return lit(false).bind(scope);
                }
                if let Ok(in_expr) = in_list_of_with_mode(input_ref, col_dt, elems, mode) {
                    clauses.push(in_expr);
                }
            }
        }

        match and_collect(clauses) {
            Some(combined) => combined.bind(scope),
            None => lit(true).bind(scope),
        }
    }
}

fn dynamic_value_to_scalar(val: &DynamicValue, target_dtype: &DType) -> Option<Scalar> {
    let non_null = target_dtype.as_nonnullable();
    match (val, &non_null) {
        (DynamicValue::I64(v), DType::Primitive(pt, _)) => match pt {
            PType::I8 => i8::try_from(*v).ok().map(Scalar::from),
            PType::I16 => i16::try_from(*v).ok().map(Scalar::from),
            PType::I32 => i32::try_from(*v).ok().map(Scalar::from),
            PType::I64 => Some(Scalar::from(*v)),
            PType::U8 => u8::try_from(*v).ok().map(Scalar::from),
            PType::U16 => u16::try_from(*v).ok().map(Scalar::from),
            PType::U32 => u32::try_from(*v).ok().map(Scalar::from),
            PType::U64 => u64::try_from(*v).ok().map(Scalar::from),
            _ => None,
        },
        (DynamicValue::U64(v), DType::Primitive(pt, _)) => match pt {
            PType::U8 => u8::try_from(*v).ok().map(Scalar::from),
            PType::U16 => u16::try_from(*v).ok().map(Scalar::from),
            PType::U32 => u32::try_from(*v).ok().map(Scalar::from),
            PType::U64 => Some(Scalar::from(*v)),
            PType::I64 => i64::try_from(*v).ok().map(Scalar::from),
            PType::I32 => i32::try_from(*v).ok().map(Scalar::from),
            _ => None,
        },
        (DynamicValue::F64(v), DType::Primitive(pt, _)) => match pt {
            PType::F32 => {
                #[allow(clippy::cast_possible_truncation)]
                let f = *v as f32;
                Some(Scalar::from(f))
            }
            PType::F64 => Some(Scalar::from(*v)),
            _ => None,
        },
        (DynamicValue::Utf8(s), DType::Utf8(_)) => Some(Scalar::from(s.as_ref())),
        (DynamicValue::Bytes(b), DType::Binary(_)) => Some(Scalar::from(b.as_ref())),
        _ => None,
    }
    .and_then(|s| s.cast(target_dtype).ok())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use vortex_array::arrays::PrimitiveArray;
    use vortex_array::validity::Validity;
    use vortex_array::{ExecutionCtx, IntoArray};
    use vortex_buffer::Buffer;
    use vortex_error::VortexResult;
    use vortex_mask::Mask;

    use crate::compile::EvidenceEvaluator;
    use crate::plan::FieldId;

    use super::{DynamicFilter, DynamicRowPredicate};

    #[test]
    fn adaptive_row_predicate_bypasses_high_survival_after_32k_and_keeps_selective_active()
    -> VortexResult<()> {
        let mut ctx: ExecutionCtx = EvidenceEvaluator::pruning_execution_ctx();
        let chunk_len = 8_192_usize;
        let chunk: Vec<i64> = (0..chunk_len as i64).collect();
        let arr = PrimitiveArray::new(Buffer::from(chunk), Validity::NonNullable).into_array();

        // 1. High-survival (`90%` > `50%`) `DynamicRowPredicate`: evaluates first 4 chunks (`32,768` rows),
        //    auto-bypasses on chunk 4, and never invokes the closure on chunks 5..10!
        let high_calls = Arc::new(AtomicUsize::new(0));
        let high_calls_cl = Arc::clone(&high_calls);
        let df_high = DynamicFilter::new();
        df_high.publish_row_predicate(
            FieldId(0),
            DynamicRowPredicate::new(move |a, len, exec_ctx| {
                high_calls_cl.fetch_add(1, Ordering::AcqRel);
                let prim = a.clone().execute::<PrimitiveArray>(exec_ctx)?;
                let slice = prim.as_slice::<i64>();
                Ok(Mask::from_iter((0..len).map(|i| (slice[i] % 10) != 0)))
            }),
        );
        let snap_high = df_high.snapshot();
        let (_, col_high) = &snap_high.columns()[0];
        assert!(col_high.has_selective_probe());

        for step in 0..10_usize {
            let mask = col_high.eval_array(&arr, chunk_len, &mut ctx)?;
            if step < 4 {
                assert_eq!(mask.true_count(), chunk_len - chunk_len.div_ceil(10));
            } else {
                // Bypassed: returns all-true without invoking the closure!
                assert_eq!(mask.true_count(), chunk_len);
            }
        }
        assert_eq!(high_calls.load(Ordering::Acquire), 4);
        assert!(col_high.row_preds[0].is_bypassed());
        assert!(!col_high.has_selective_probe());

        // 2. Selective (`5%` <= `50%`) `DynamicRowPredicate`: stays active permanently past `32,768` rows!
        let low_calls = Arc::new(AtomicUsize::new(0));
        let low_calls_cl = Arc::clone(&low_calls);
        let df_low = DynamicFilter::new();
        df_low.publish_row_predicate(
            FieldId(0),
            DynamicRowPredicate::new(move |a, len, exec_ctx| {
                low_calls_cl.fetch_add(1, Ordering::AcqRel);
                let prim = a.clone().execute::<PrimitiveArray>(exec_ctx)?;
                let slice = prim.as_slice::<i64>();
                Ok(Mask::from_iter((0..len).map(|i| (slice[i] % 20) == 0)))
            }),
        );
        let snap_low = df_low.snapshot();
        let (_, col_low) = &snap_low.columns()[0];
        for _ in 0..10_usize {
            let mask = col_low.eval_array(&arr, chunk_len, &mut ctx)?;
            assert_eq!(mask.true_count(), chunk_len.div_ceil(20));
        }
        assert_eq!(low_calls.load(Ordering::Acquire), 10);
        assert!(!col_low.row_preds[0].is_bypassed());
        assert!(col_low.has_selective_probe());

        Ok(())
    }

    #[test]
    fn word_packed_int_bounds_match_scalar_oracle_across_tail_and_nulls() -> VortexResult<()> {
        let mut ctx: ExecutionCtx = EvidenceEvaluator::pruning_execution_ctx();
        // 133 rows = 2 full 64-element words + 5-element tail, with periodic NULLs.
        let n = 133_usize;
        let vals64: Vec<i64> = (0..n).map(|i| (i as i64) * 3 - 50).collect();
        let vals32: Vec<i32> = (0..n).map(|i| (i as i32) * 3 - 50).collect();
        let valid_flags: Vec<bool> = (0..n).map(|i| i % 7 != 0).collect();

        let arr64 = PrimitiveArray::new(
            Buffer::from(vals64.clone()),
            Validity::from_iter(valid_flags.clone()),
        )
        .into_array();
        let arr32 = PrimitiveArray::new(
            Buffer::from(vals32.clone()),
            Validity::from_iter(valid_flags.clone()),
        )
        .into_array();

        for (lo, hi) in [(-40_i64, 120_i64), (-1000, 1000), (500, 600), (50, -10)] {
            let df = DynamicFilter::new();
            df.publish_min(FieldId(0), super::DynamicValue::I64(lo));
            df.publish_max(FieldId(0), super::DynamicValue::I64(hi));
            let snap = df.snapshot();
            if snap.is_always_false() {
                assert!(lo > hi);
                continue;
            }
            let (_, cf) = &snap.columns()[0];
            let m64 = cf.eval_array(&arr64, n, &mut ctx)?;
            let m32 = cf.eval_array(&arr32, n, &mut ctx)?;
            for i in 0..n {
                let expected = valid_flags[i] && vals64[i] >= lo && vals64[i] <= hi;
                assert_eq!(
                    m64.value(i),
                    expected,
                    "i64 mismatch at row {i} [{lo}..={hi}]"
                );
                assert_eq!(
                    m32.value(i),
                    expected,
                    "i32 mismatch at row {i} [{lo}..={hi}]"
                );
            }
        }
        Ok(())
    }
}
