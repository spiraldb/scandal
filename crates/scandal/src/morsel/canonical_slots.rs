//! Owned `CanonicalSlots` for `Plan::Dict` values (adapting PR #12625 onto pinned Vortex `abf3b3aaf`).
//!
//! Keyed by `(ShareId, ArrayRef::addr())` at the `scandal` scan/morsel boundary so compressed
//! `ScalarFn` kernels run directly on bare `values` before consulting/caching canonical `values`.
//! Each cached slot pins a clone of the source `values: ArrayRef` while resident in the bounded
//! FIFO table (`MAX_CANONICAL_SLOTS`), preventing heap-address reuse (ABA) across ephemeral lazy
//! file plans even if external callers reuse `ShareId`s, while capping resident entries across
//! multi-hundred-file scans.

use std::sync::Arc;

use vortex_array::ArrayRef;
use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::dtype::DType;
use vortex_array::expr::BoundExpression;

use crate::kernel::cardinality::AtomicGroupByCardinalityPolicy;
use crate::morsel::shared::{Shared, SharedArrayExt, SharedArraySlotsExt};
use crate::plan::{Plan, ShareId};
use crate::sync::sharded_fifo::{FifoByteBudget, ShardedFifoCache, SingleflightCell, SizedEntry};

/// Number of cache-line-padded shards in [`CanonicalSlots`].
const NUM_SHARDS: usize = 64;

/// Maximum number of canonicalized dictionary `values` arrays retained concurrently per shard
/// before FIFO eviction reclaims the oldest entry.
const MAX_CANONICAL_SLOTS_PER_SHARD: usize = 64;

/// Maximum total number of canonicalized dictionary `values` arrays retained concurrently in one
/// [`CanonicalSlots`] instance (`64 * 64 = 4,096`).
#[allow(dead_code)]
pub(crate) const MAX_CANONICAL_SLOTS: usize = NUM_SHARDS * MAX_CANONICAL_SLOTS_PER_SHARD;

/// Default byte budget for cached canonical dictionary `values` arrays (`64 MiB`).
/// Prevents multi-hundred-file scans with large string dictionaries from pinning gigabytes in RAM.
pub(crate) const DEFAULT_CANONICAL_SLOTS_BUDGET_BYTES: usize = 64 * 1024 * 1024;

const MAX_DYNAMIC_CONJUNCT_CACHE_ENTRIES: usize = 256;
const MAX_DICT_GROUP_META_ENTRIES: usize = 256;

type RawValuesKey = (ShareId, usize);

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct DictEvalSlotKey {
    values_addr: usize,
    ext_dtype: Option<DType>,
    expr: BoundExpression,
    dyn_gen: Option<u64>,
}

/// Cached per-`(c_idx, dyn_gen)` snapshot and pushdown rewrites for dynamic conjuncts.
#[derive(Clone, Debug)]
pub(crate) struct DynamicConjunctSnapshot {
    /// `true` iff `eval` simplified to a constant false/null literal (`!= Some(true)`).
    pub(crate) is_const_false: bool,
    /// `true` iff `eval` simplified to a constant `true` literal.
    pub(crate) is_const_true: bool,
    /// Rewritten single-column expression for `eval`, if any.
    pub(crate) single_col_expr: Option<BoundExpression>,
    /// Dict pushdown eligibility of `eval` with `nullable_codes = true`.
    pub(crate) dict_pushdown_nullable: bool,
    /// Dict pushdown eligibility of `eval` with `nullable_codes = false`.
    pub(crate) dict_pushdown_non_nullable: bool,
    /// Whether `eval` (or its single-col rewrite) has ordered comparisons on `Utf8`/`Binary`.
    pub(crate) needs_canonical_utf8: bool,
}

#[derive(Debug)]
struct DictGroupMetaEntry {
    /// Pinned dictionary values array so `source.addr()` cannot experience ABA reuse while cached.
    source: ArrayRef,
    hashes: Option<Arc<[u64]>>,
    all_valid_and_distinct: Option<bool>,
}

impl DictGroupMetaEntry {
    #[inline]
    fn matches(&self, values: &ArrayRef) -> bool {
        self.source.addr() == values.addr()
            && self.source.len() == values.len()
            && self.source.dtype() == values.dtype()
    }
}

#[inline]
fn array_pin_matches(source: &ArrayRef, values: &ArrayRef) -> bool {
    source.addr() == values.addr()
        && source.len() == values.len()
        && source.dtype() == values.dtype()
}

#[inline]
fn retained_array_bytes(array: &ArrayRef) -> usize {
    if let Some(shared) = array.as_opt::<Shared>() {
        let source = usize::try_from(shared.source().nbytes()).unwrap_or(usize::MAX);
        let cached = shared
            .cached_canonical()
            .map_or(0, |c| usize::try_from(c.nbytes()).unwrap_or(usize::MAX));
        source.saturating_add(cached)
    } else {
        usize::try_from(array.nbytes()).unwrap_or(usize::MAX)
    }
}

#[inline]
fn refresh_shared_bytes(array: &ArrayRef) -> Option<usize> {
    array.is::<Shared>().then(|| retained_array_bytes(array))
}

/// Scan-scoped singleflight cache of canonicalized and pushdown-evaluated `Plan::Dict` `values` arrays.
#[derive(Debug)]
pub struct CanonicalSlots {
    budget: Arc<FifoByteBudget>,
    raw: ShardedFifoCache<RawValuesKey, Arc<SingleflightCell<Arc<Plan>, ArrayRef>>>,
    eval: ShardedFifoCache<DictEvalSlotKey, Arc<SingleflightCell<ArrayRef, ArrayRef>>>,
    dynamic_conjuncts: ShardedFifoCache<(usize, u64), SizedEntry<Arc<DynamicConjunctSnapshot>>>,
    dict_group_meta: ShardedFifoCache<usize, SizedEntry<DictGroupMetaEntry>>,
    group_by_policy: AtomicGroupByCardinalityPolicy,
}

impl Default for CanonicalSlots {
    fn default() -> Self {
        Self::with_budget_bytes_inner(DEFAULT_CANONICAL_SLOTS_BUDGET_BYTES)
    }
}

impl CanonicalSlots {
    fn with_budget_bytes_inner(budget_bytes: usize) -> Self {
        let budget = Arc::new(FifoByteBudget::new(budget_bytes));
        Self {
            raw: ShardedFifoCache::new(
                NUM_SHARDS,
                MAX_CANONICAL_SLOTS_PER_SHARD,
                Arc::clone(&budget),
            ),
            eval: ShardedFifoCache::new(
                NUM_SHARDS,
                MAX_CANONICAL_SLOTS_PER_SHARD,
                Arc::clone(&budget),
            ),
            dynamic_conjuncts: ShardedFifoCache::new(
                1,
                MAX_DYNAMIC_CONJUNCT_CACHE_ENTRIES,
                Arc::clone(&budget),
            ),
            dict_group_meta: ShardedFifoCache::new(
                1,
                MAX_DICT_GROUP_META_ENTRIES,
                Arc::clone(&budget),
            ),
            budget,
            group_by_policy: AtomicGroupByCardinalityPolicy::new(),
        }
    }

    /// Creates an empty `CanonicalSlots` cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty `CanonicalSlots` cache with an explicit FIFO byte budget.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn with_budget_bytes(budget_bytes: usize) -> Self {
        Self::with_budget_bytes_inner(budget_bytes)
    }

    /// Returns the total bytes currently accounted across all cached maps.
    #[cfg(test)]
    #[must_use]
    pub(crate) fn retained_bytes(&self) -> usize {
        self.budget.retained_bytes()
    }

    /// Returns the number of currently cached raw decoded dictionary `values` entries.
    #[must_use]
    pub fn raw_len(&self) -> usize {
        self.raw.len()
    }

    /// Returns the number of currently cached pushdown-evaluated dictionary `values` entries.
    #[must_use]
    pub fn eval_len(&self) -> usize {
        self.eval.len()
    }

    /// Returns `true` when zero dictionary entries are cached across all tables.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.raw.is_empty() && self.eval.is_empty()
    }

    /// Decodes or returns the cached uncanonical `values` array for `(share_id, values_plan)`
    /// with singleflight deduplication and ABA-safe `Arc<Plan>` pinning, ensuring all morsels
    /// sharing a dictionary reuse one `values: ArrayRef` allocation (`values.addr()`).
    pub fn get_or_decode_values<F, E>(
        &self,
        share_id: ShareId,
        values_plan: &Arc<Plan>,
        decode: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce() -> Result<ArrayRef, E>,
    {
        let key = (share_id, Arc::as_ptr(values_plan) as usize);
        let shard_idx = share_id.0 as usize;
        let (decoded, still_over) = self.raw.get_or_try_init_singleflight(
            key,
            shard_idx,
            |pin| Arc::ptr_eq(pin, values_plan),
            || Arc::clone(values_plan),
            decode,
            retained_array_bytes,
            Some(refresh_shared_bytes),
        )?;
        if still_over {
            self.eval.evict_overflow(shard_idx);
        }
        Ok(decoded)
    }

    /// Evaluates or returns a cached pushdown subexpression `expr(values)` over uncanonical
    /// dictionary `values` (`O(|dict|)`) with singleflight deduplication and ABA-safe `source`
    /// pinning bounded to `MAX_CANONICAL_SLOTS` entries.
    ///
    /// For `ExtensionArray` inputs, keys on the underlying storage `values.addr()` plus extension
    /// `DType` so repeated morsels wrapping the same shared storage array hit the cache.
    pub fn eval_or_insert_with<F, E>(
        &self,
        values: &ArrayRef,
        expr: &BoundExpression,
        evaluate: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce(&ArrayRef) -> Result<ArrayRef, E>,
    {
        if let Some(ext) = values.as_opt::<Extension>() {
            let storage = ext.storage_array();
            return self.eval_ext_with_gen_or_insert_with(
                storage,
                Some(values.dtype()),
                expr,
                None,
                |_| evaluate(values),
            );
        }
        self.eval_ext_with_gen_or_insert_with(values, None, expr, None, evaluate)
    }

    /// Evaluates or returns a cached pushdown subexpression keyed by
    /// `(storage_values.addr(), ext_dtype, expr, dyn_gen)` so callers handling `Extension`-typed
    /// dictionaries can construct the `ExtensionArray` wrapper strictly inside the miss closure,
    /// and dynamic conjuncts cache per generation without thrashing or colliding with static ones.
    pub fn eval_ext_with_gen_or_insert_with<F, E>(
        &self,
        storage_values: &ArrayRef,
        ext_dtype: Option<&DType>,
        expr: &BoundExpression,
        dyn_gen: Option<u64>,
        evaluate: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce(&ArrayRef) -> Result<ArrayRef, E>,
    {
        let key = DictEvalSlotKey {
            values_addr: storage_values.addr(),
            ext_dtype: ext_dtype.cloned(),
            expr: expr.clone(),
            dyn_gen,
        };
        let shard_idx = storage_values.addr() >> 6;
        let (evaluated, still_over) = self.eval.get_or_try_init_singleflight(
            key,
            shard_idx,
            |pin| array_pin_matches(pin, storage_values),
            || storage_values.clone(),
            || evaluate(storage_values),
            |evaluated| {
                retained_array_bytes(storage_values).saturating_add(retained_array_bytes(evaluated))
            },
            None,
        )?;
        if still_over {
            self.raw.evict_overflow(shard_idx);
        }
        Ok(evaluated)
    }

    pub(crate) fn is_closed(&self) -> bool {
        self.budget.is_closed()
    }

    // Close publication before detaching any entries. Previously acquired
    // cells can finish without repopulating the cache or holding a shard.
    pub(crate) fn close(&self) {
        self.raw.close();
        self.eval.close();
        self.dynamic_conjuncts.close();
        self.dict_group_meta.close();
    }

    /// Returns the scan-shared sticky adaptive cardinality policy for grouped aggregation.
    #[inline]
    #[must_use]
    pub(crate) fn group_by_policy(&self) -> &AtomicGroupByCardinalityPolicy {
        &self.group_by_policy
    }

    /// Looks up a cached dynamic conjunct snapshot for `(c_idx, dyn_gen)`.
    #[must_use]
    pub(crate) fn get_dynamic_conjunct(
        &self,
        c_idx: usize,
        dyn_gen: u64,
    ) -> Option<Arc<DynamicConjunctSnapshot>> {
        self.dynamic_conjuncts.get(&(c_idx, dyn_gen), 0)
    }

    /// Inserts a dynamic conjunct snapshot for `(c_idx, dyn_gen)` into the bounded cache.
    pub(crate) fn insert_dynamic_conjunct(
        &self,
        c_idx: usize,
        dyn_gen: u64,
        snap: Arc<DynamicConjunctSnapshot>,
    ) {
        self.dynamic_conjuncts.insert((c_idx, dyn_gen), snap, 0, 0);
    }

    /// Looks up previously cached full-dictionary value hashes for `values` (`O(1)`).
    #[must_use]
    pub(crate) fn get_dict_hashes(&self, values: &ArrayRef) -> Option<Arc<[u64]>> {
        self.dict_group_meta.get_with(&values.addr(), 0, |entry| {
            entry
                .matches(values)
                .then(|| entry.hashes.clone())
                .flatten()
        })
    }

    /// Returns or computes full-dictionary value hashes keyed by `values.addr()` with ABA-safe pinning.
    pub(crate) fn get_or_insert_dict_hashes<E>(
        &self,
        values: &ArrayRef,
        compute: impl FnOnce() -> Result<Arc<[u64]>, E>,
    ) -> Result<Arc<[u64]>, E> {
        if let Some(hit) = self.get_dict_hashes(values) {
            return Ok(hit);
        }
        let computed = compute()?;
        let stored = self.dict_group_meta.update_or_insert(
            values.addr(),
            0,
            |existing| {
                existing.matches(values).then(|| {
                    Arc::clone(existing.hashes.get_or_insert_with(|| Arc::clone(&computed)))
                })
            },
            || {
                (
                    DictGroupMetaEntry {
                        source: values.clone(),
                        hashes: Some(Arc::clone(&computed)),
                        all_valid_and_distinct: None,
                    },
                    Arc::clone(&computed),
                )
            },
        );
        Ok(stored.unwrap_or(computed))
    }

    /// Returns or computes whether `values` is all-valid and globally distinct across entries,
    /// keyed by `values.addr()` with ABA-safe pinning.
    pub(crate) fn get_or_insert_dict_distinct<E>(
        &self,
        values: &ArrayRef,
        compute: impl FnOnce() -> Result<bool, E>,
    ) -> Result<bool, E> {
        if let Some(flag) = self.dict_group_meta.get_with(&values.addr(), 0, |entry| {
            entry
                .matches(values)
                .then_some(entry.all_valid_and_distinct)
                .flatten()
        }) {
            return Ok(flag);
        }
        let distinct = compute()?;
        let _ = self.dict_group_meta.update_or_insert(
            values.addr(),
            0,
            |existing| {
                existing.matches(values).then(|| {
                    existing.all_valid_and_distinct = Some(distinct);
                })
            },
            || {
                (
                    DictGroupMetaEntry {
                        source: values.clone(),
                        hashes: None,
                        all_valid_and_distinct: Some(distinct),
                    },
                    (),
                )
            },
        );
        Ok(distinct)
    }

    /// Non-blockingly clears all cached entries (e.g., on scan completion or `Scan::cancel`),
    /// dropping all pinned `ArrayRef`s and `Arc<Plan>`s outside the internal `RwLock`.
    pub fn clear(&self) {
        self.dynamic_conjuncts.clear();
        self.dict_group_meta.clear();
        self.raw.clear();
        self.eval.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};
    use std::sync::Arc;

    use vortex_array::IntoArray;
    use vortex_array::arrays::VarBinViewArray;
    use vortex_array::dtype::DType;
    use vortex_error::{VortexResult, vortex_err};
    use vortex_expr::{eq, lit, root};

    use crate::plan::{Plan, ShareId};

    use super::CanonicalSlots;

    #[test]
    fn retirement_before_first_dictionary_does_not_reopen_the_table() -> VortexResult<()> {
        let slots = CanonicalSlots::new();
        slots.close();
        let values = VarBinViewArray::from_iter_str(["a", "b"]).into_array();
        let dummy_plan = Arc::new(Plan::Empty { dtype: DType::Null });
        let _ = slots
            .get_or_decode_values(ShareId(1), &dummy_plan, || VortexResult::Ok(values.clone()))?;
        assert!(slots.is_empty());
        Ok(())
    }

    #[test]
    fn error_and_panic_evict_uninitialized_slots_and_clear_empties_all_maps() -> VortexResult<()> {
        let slots = CanonicalSlots::new();
        let share_id = ShareId(42);
        let values = VarBinViewArray::from_iter_str(["alpha", "beta", "gamma"]).into_array();
        let dummy_plan = Arc::new(Plan::Empty { dtype: DType::Null });
        let expr = eq(root(), lit("beta")).bind(values.dtype())?;

        // 1. Err during compute must remove the uninitialized cell from both maps.
        assert!(
            slots
                .get_or_decode_values(share_id, &dummy_plan, || Err(vortex_err!("decode failed")))
                .is_err()
        );
        assert!(
            slots
                .eval_or_insert_with(&values, &expr, |_| Err(vortex_err!("eval failed")))
                .is_err()
        );
        assert!(slots.is_empty());
        assert_eq!(slots.raw_len(), 0);
        assert_eq!(slots.eval_len(), 0);

        // 2. Panic unwind during compute must also remove uninitialized cells cleanly without deadlocking.
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _: VortexResult<_> =
                    slots.get_or_decode_values(share_id, &dummy_plan, || panic!("boom raw"));
            }))
            .is_err()
        );
        assert!(
            catch_unwind(AssertUnwindSafe(|| {
                let _: VortexResult<_> =
                    slots.eval_or_insert_with(&values, &expr, |_| panic!("boom eval"));
            }))
            .is_err()
        );
        assert!(slots.is_empty());

        // 3. Subsequent retry with the exact same keys succeeds, and `clear()` purges both tables.
        let _ = slots
            .get_or_decode_values(share_id, &dummy_plan, || VortexResult::Ok(values.clone()))?;
        let _ = slots.eval_or_insert_with(&values, &expr, |v| VortexResult::Ok(v.clone()))?;
        assert!(!slots.is_empty());
        assert_eq!(slots.raw_len(), 1);
        assert_eq!(slots.eval_len(), 1);

        slots.clear();
        assert!(slots.is_empty());
        assert_eq!(slots.raw_len(), 0);
        assert_eq!(slots.eval_len(), 0);
        assert_eq!(slots.retained_bytes(), 0);
        Ok(())
    }

    #[test]
    fn raw_and_eval_maps_evict_fifo_when_byte_budget_exceeded() -> VortexResult<()> {
        let make_values = |tag: usize| {
            VarBinViewArray::from_iter_str(
                (0..16).map(|i| format!("dict_{tag:04}_{i:04}_padding_bytes_0123456789")),
            )
            .into_array()
        };
        let sample = make_values(0);
        let one_raw_bytes = usize::try_from(sample.nbytes()).unwrap();
        let budget = one_raw_bytes * 2 + one_raw_bytes / 2;

        // 1. raw_map FIFO eviction strictly enforces byte budget.
        let raw_slots = CanonicalSlots::with_budget_bytes(budget);
        let mut plans = Vec::new();
        for i in 0..8 {
            let plan = Arc::new(Plan::Empty { dtype: DType::Null });
            let v = make_values(i);
            let _ = raw_slots.get_or_decode_values(ShareId(1), &plan, || VortexResult::Ok(v))?;
            assert!(
                raw_slots.retained_bytes() <= budget,
                "raw_map exceeded budget at iter={i}: {} > {budget}",
                raw_slots.retained_bytes()
            );
            assert!(raw_slots.raw_len() <= 2);
            plans.push(plan);
        }
        assert_eq!(raw_slots.raw_len(), 2);

        // 2. eval_map FIFO eviction strictly enforces byte budget (counting source + value).
        let expr = eq(root(), lit("never")).bind(sample.dtype())?;
        let eval_sample =
            VarBinViewArray::from_iter_str((0..16).map(|i| format!("res_{i:04}"))).into_array();
        let one_eval_bytes = one_raw_bytes + usize::try_from(eval_sample.nbytes()).unwrap();
        let eval_budget = one_eval_bytes * 2 + one_eval_bytes / 2;
        let eval_slots = CanonicalSlots::with_budget_bytes(eval_budget);
        let mut sources = Vec::new();
        for i in 0..8 {
            let v = make_values(i + 100);
            let out = eval_sample.clone();
            let _ = eval_slots.eval_or_insert_with(&v, &expr, |_| VortexResult::Ok(out))?;
            assert!(
                eval_slots.retained_bytes() <= eval_budget,
                "eval_map exceeded budget at iter={i}: {} > {eval_budget}",
                eval_slots.retained_bytes()
            );
            assert!(eval_slots.eval_len() <= 2);
            sources.push(v);
        }
        assert_eq!(eval_slots.eval_len(), 2);

        // 3. Clearing resets retained_bytes to zero.
        raw_slots.clear();
        eval_slots.clear();
        assert_eq!(raw_slots.retained_bytes(), 0);
        assert_eq!(eval_slots.retained_bytes(), 0);
        Ok(())
    }

    #[test]
    fn concurrent_inserts_and_clear_never_underflow_retained_bytes() {
        use std::sync::Barrier;
        use std::thread;

        let slots = Arc::new(CanonicalSlots::with_budget_bytes(1024 * 1024));
        let barrier = Arc::new(Barrier::new(5));
        let mut handles = Vec::new();

        for tid in 0..4usize {
            let slots = Arc::clone(&slots);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                for iter in 0..256usize {
                    let share_id = ShareId(u64::try_from((tid * 7 + iter) % 64).unwrap());
                    let values = VarBinViewArray::from_iter_str(
                        (0..8).map(|i| format!("t{tid}_i{iter}_{i:08}")),
                    )
                    .into_array();
                    let plan = Arc::new(Plan::Empty { dtype: DType::Null });
                    let _ = slots
                        .get_or_decode_values(share_id, &plan, || VortexResult::Ok(values.clone()));
                    let bytes = slots.retained_bytes();
                    assert!(
                        bytes <= 1024 * 1024 * 4,
                        "retained_bytes underflowed or blew up: {bytes}"
                    );
                }
            }));
        }

        {
            let slots = Arc::clone(&slots);
            let barrier = Arc::clone(&barrier);
            handles.push(thread::spawn(move || {
                barrier.wait();
                for _ in 0..256usize {
                    slots.clear();
                    let bytes = slots.retained_bytes();
                    assert!(
                        bytes <= 1024 * 1024 * 4,
                        "retained_bytes underflowed during clear: {bytes}"
                    );
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }
        slots.clear();
        assert!(slots.is_empty());
        assert_eq!(slots.retained_bytes(), 0);
    }

    #[test]
    fn get_or_decode_values_accounts_for_shared_canonical_growth_and_evicts() -> VortexResult<()> {
        use vortex_array::arrays::ConstantArray;
        use vortex_array::scalar::Scalar;
        use vortex_array::{Canonical, ExecutionCtx};
        use vortex_session::VortexSession;

        use crate::morsel::shared::{Shared, SharedArrayExt};

        let source = ConstantArray::new(Scalar::from(42i64), 256).into_array();
        let source_bytes = usize::try_from(source.nbytes()).unwrap();
        let canon_bytes = 256 * size_of::<i64>();
        assert!(canon_bytes > source_bytes);

        let budget = canon_bytes / 2;
        let slots = CanonicalSlots::with_budget_bytes(budget);
        let plan = Arc::new(Plan::Empty { dtype: DType::Null });
        let share_id = ShareId(7);

        let decoded = slots.get_or_decode_values(share_id, &plan, || {
            VortexResult::Ok(Shared::wrap(source.clone()))
        })?;
        assert!(decoded.is::<Shared>());
        assert_eq!(slots.retained_bytes(), source_bytes);
        assert_eq!(slots.raw_len(), 1);

        let mut ctx = ExecutionCtx::new(VortexSession::empty());
        let _ = decoded.clone().execute::<Canonical>(&mut ctx)?;
        assert!(
            decoded
                .as_opt::<Shared>()
                .unwrap()
                .cached_canonical()
                .is_some()
        );

        let _ = slots.get_or_decode_values(share_id, &plan, || -> VortexResult<_> {
            panic!("should hit cached Shared cell before eviction")
        })?;
        assert!(
            slots.retained_bytes() <= budget,
            "expected eviction after Shared growth: retained={} > budget={budget}",
            slots.retained_bytes()
        );
        assert_eq!(slots.raw_len(), 0);
        assert_eq!(slots.retained_bytes(), 0);
        Ok(())
    }

    #[test]
    fn eval_ext_and_dynamic_gen_hit_cache_without_rebuilding_wrapper() -> VortexResult<()> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use vortex_array::arrays::{ExtensionArray, PrimitiveArray};
        use vortex_array::dtype::Nullability;
        use vortex_temporal::datetime::{Date, TimeUnit};

        let slots = CanonicalSlots::new();
        let storage = PrimitiveArray::from_iter([1i32, 2, 3, 4]).into_array();
        let ext_dtype = Date::new(TimeUnit::Days, Nullability::NonNullable).erased();
        let ext_dt = DType::Extension(ext_dtype.clone());
        let expr = eq(root(), lit(2i32)).bind(storage.dtype())?;

        let misses = AtomicUsize::new(0);
        let ext1 = ExtensionArray::try_new(ext_dtype.clone(), storage.clone())?.into_array();
        let ext2 = ExtensionArray::try_new(ext_dtype.clone(), storage.clone())?.into_array();
        assert_ne!(ext1.addr(), ext2.addr());

        let r1 = slots.eval_or_insert_with(&ext1, &expr, |_| {
            misses.fetch_add(1, Ordering::Relaxed);
            VortexResult::Ok(storage.clone())
        })?;
        let r2 = slots.eval_or_insert_with(&ext2, &expr, |_| {
            misses.fetch_add(1, Ordering::Relaxed);
            VortexResult::Ok(storage.clone())
        })?;
        assert_eq!(r1.addr(), r2.addr());
        assert_eq!(misses.load(Ordering::Relaxed), 1);

        let r3 =
            slots.eval_ext_with_gen_or_insert_with(&storage, Some(&ext_dt), &expr, None, |_| {
                misses.fetch_add(1, Ordering::Relaxed);
                VortexResult::Ok(storage.clone())
            })?;
        assert_eq!(r1.addr(), r3.addr());
        assert_eq!(misses.load(Ordering::Relaxed), 1);

        let d0_a = slots.eval_ext_with_gen_or_insert_with(
            &storage,
            Some(&ext_dt),
            &expr,
            Some(0),
            |_| {
                misses.fetch_add(1, Ordering::Relaxed);
                VortexResult::Ok(storage.clone())
            },
        )?;
        let d0_b = slots.eval_ext_with_gen_or_insert_with(
            &storage,
            Some(&ext_dt),
            &expr,
            Some(0),
            |_| {
                misses.fetch_add(1, Ordering::Relaxed);
                VortexResult::Ok(storage.clone())
            },
        )?;
        assert_eq!(d0_a.addr(), d0_b.addr());
        assert_eq!(misses.load(Ordering::Relaxed), 2);

        let _d1 = slots.eval_ext_with_gen_or_insert_with(
            &storage,
            Some(&ext_dt),
            &expr,
            Some(1),
            |_| {
                misses.fetch_add(1, Ordering::Relaxed);
                VortexResult::Ok(storage.clone())
            },
        )?;
        assert_eq!(misses.load(Ordering::Relaxed), 3);
        Ok(())
    }
}
