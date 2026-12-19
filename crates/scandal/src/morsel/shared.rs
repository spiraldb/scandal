//! Lazy singleflight canonicalization wrapper for shared `Plan::Dict` `values` arrays.
//!
//! Mirrors Vortex V1's `SharedArray` (`vortex-layout::arrays::shared::Shared`), stripped of the
//! async lock because `scandal`'s compute phase is synchronous and sans-IO.
//!
//! Before materialization, callers that know how to operate on compressed encodings (negative-cost
//! dictionary projections such as `byte_length`, or compressed filters such as `LIKE`/`Eq`)
//! inspect [`Shared::unwrap_current`] to run directly on the uncanonical source without triggering
//! decompression. The first consumer that calls `.execute::<Canonical>()` (Arrow export, DuckDB
//! export, `Dict::execute`, or ordered string comparisons) canonicalizes the source once and
//! caches the canonical [`ArrayRef`] in the shared [`OnceLock`] so every subsequent morsel and
//! worker reuses it in O(1).

use std::fmt::{Display, Formatter};
use std::hash::Hasher;
use std::sync::{Arc, OnceLock};

use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Dict, DictArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::DType;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::optimizer::rules::ArrayParentReduceRule;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{
    Array, ArrayEq, ArrayHash, ArrayId, ArrayParts, ArrayRef, ArrayView, Canonical, EqMode,
    ExecutionCtx, ExecutionResult, IntoArray, OperationsVTable, ProbeState, RepeatedArrayProbe,
    TypedArrayRef, VTable, ValidityVTable, array_slots, with_empty_buffers,
};
use vortex_error::{SharedVortexResult, VortexExpect, VortexResult, vortex_panic};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

/// A [`Shared`]-encoded Vortex array.
pub type SharedArray = Array<Shared>;

#[array_slots(Shared)]
pub struct SharedSlots {
    /// The underlying uncanonical source array.
    #[slot(0)]
    pub source: ArrayRef,
}

/// One-way lazy cache transitioning from `source` to its canonicalized [`ArrayRef`].
#[derive(Debug, Clone)]
pub struct SharedData {
    cached: Arc<OnceLock<SharedVortexResult<ArrayRef>>>,
}

impl Default for SharedData {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedData {
    /// Creates an empty unmaterialized cache cell.
    #[must_use]
    pub fn new() -> Self {
        Self {
            cached: Arc::new(OnceLock::new()),
        }
    }
}

impl Display for SharedData {
    fn fmt(&self, _f: &mut Formatter<'_>) -> std::fmt::Result {
        Ok(())
    }
}

impl ArrayHash for SharedData {
    fn array_hash<H: Hasher>(&self, _state: &mut H, _accuracy: EqMode) {}
}

impl ArrayEq for SharedData {
    fn array_eq(&self, _other: &Self, _accuracy: EqMode) -> bool {
        true
    }
}

/// Extension methods for [`SharedArray`].
pub trait SharedArrayExt<'a>: TypedArrayRef<Shared> + SharedArraySlotsExt<'a> {
    /// Returns the cached canonical array if materialized, otherwise the uncanonical `source`.
    #[inline]
    fn current_array_ref(&self) -> &ArrayRef {
        match self.cached.get() {
            Some(Ok(arr)) => arr,
            _ => self.source(),
        }
    }

    /// Returns the cached canonical array if it has already been materialized successfully.
    #[inline]
    fn cached_canonical(&self) -> Option<&ArrayRef> {
        match self.cached.get() {
            Some(Ok(arr)) => Some(arr),
            _ => None,
        }
    }

    /// Computes or returns the cached canonical array using `OnceLock` singleflight.
    fn get_or_compute(
        &self,
        f: impl FnOnce(&ArrayRef) -> VortexResult<Canonical>,
    ) -> VortexResult<ArrayRef> {
        let result = self.cached.get_or_init(|| {
            f(self.source())
                .map(IntoArray::into_array)
                .map_err(Arc::new)
        });
        result.clone().map_err(Into::into)
    }
}

impl<'a, T: TypedArrayRef<Shared> + SharedArraySlotsExt<'a>> SharedArrayExt<'a> for T {}

/// VTable for lazy singleflight canonicalization of shared arrays.
#[derive(Clone, Debug)]
pub struct Shared;

impl Shared {
    /// Wraps `source` in a [`SharedArray`], returning `source` unchanged if it is already
    /// canonical or already wrapped in [`Shared`].
    #[must_use]
    pub fn wrap(source: ArrayRef) -> ArrayRef {
        if source.is_canonical() || source.is::<Self>() {
            return source;
        }
        let dtype = source.dtype().clone();
        let len = source.len();
        // SAFETY: `source` has matching `dtype` and `len`, and `SharedSlots` has a single slot.
        unsafe {
            Array::from_parts_unchecked(ArrayParts::new(
                Self,
                dtype,
                len,
                SharedData::new(),
                SharedSlots { source }.into_slots(),
            ))
        }
        .into_array()
    }

    /// If `array` is a [`SharedArray`], returns a clone of its cached canonical array when
    /// materialized or its raw uncanonical `source` otherwise. Non-[`Shared`] arrays are returned
    /// unchanged.
    #[inline]
    #[must_use]
    pub fn unwrap_current(array: &ArrayRef) -> ArrayRef {
        if let Some(shared) = array.as_opt::<Self>() {
            shared.current_array_ref().clone()
        } else {
            array.clone()
        }
    }

    /// Registers `Shared`'s parent reduction rules on `session` so sparse `Take` (`DictArray`)
    /// delegates directly to `source` without canonicalizing the full dictionary.
    pub fn register_kernels(session: &VortexSession) {
        session
            .kernels()
            .register_reduce_parent_rule(Dict, Self, const { &SharedTakeReduce });
    }
}

/// Parent reduction rule for `Dict(codes, Shared(source))`:
/// - If `Shared` is already canonicalized, delegate directly to the cached canonical array.
/// - If `codes.len() < source.len()` (sparse selection, e.g. `LIMIT` or selective filter),
///   delegate directly to `source.take(codes)` without executing/canonicalizing the full `Shared`
///   dictionary.
/// - Otherwise return `None` so `Dict::execute` canonicalizes `Shared` once and caches it.
#[derive(Clone, Debug, Default)]
pub struct SharedTakeReduce;

impl ArrayParentReduceRule<Shared> for SharedTakeReduce {
    type Parent = Dict;

    fn reduce_parent(
        &self,
        array: ArrayView<'_, Shared>,
        parent: ArrayView<'_, Dict>,
        child_idx: usize,
    ) -> VortexResult<Option<ArrayRef>> {
        if child_idx != 1 {
            return Ok(None);
        }
        let codes = parent.codes();
        if codes.is_empty() {
            return Ok(None);
        }
        if let Some(canon) = array.cached_canonical() {
            return Ok(Some(
                DictArray::try_new(codes.clone(), canon.clone())?.into_array(),
            ));
        }
        if codes.len() < array.source().len() {
            return Ok(Some(array.source().take(codes.clone())?));
        }
        Ok(None)
    }
}

impl VTable for Shared {
    type TypedArrayData = SharedData;
    type OperationsVTable = Self;
    type ValidityVTable = Self;

    fn id(&self) -> ArrayId {
        static ID: CachedId = CachedId::new("scandal.shared");
        *ID
    }

    fn validate(
        &self,
        _data: &SharedData,
        dtype: &DType,
        len: usize,
        slots: &[Option<ArrayRef>],
    ) -> VortexResult<()> {
        let source = slots[SharedSlots::SOURCE]
            .as_ref()
            .vortex_expect("SharedArray source slot must be present");
        vortex_error::vortex_ensure_eq!(source.dtype(), dtype, "SharedArray dtype mismatch");
        vortex_error::vortex_ensure_eq!(source.len(), len, "SharedArray len mismatch");
        Ok(())
    }

    fn nbuffers(_array: ArrayView<'_, Self>) -> usize {
        0
    }

    fn buffer(_array: ArrayView<'_, Self>, _idx: usize) -> BufferHandle {
        vortex_panic!("SharedArray has no buffers")
    }

    fn buffer_name(_array: ArrayView<'_, Self>, _idx: usize) -> Option<String> {
        None
    }

    fn with_buffers(
        &self,
        array: ArrayView<'_, Self>,
        buffers: &[BufferHandle],
    ) -> VortexResult<ArrayParts<Self>> {
        with_empty_buffers(self, array, buffers)
    }

    fn slot_name(_array: ArrayView<'_, Self>, idx: usize) -> String {
        SharedSlots::NAMES[idx].to_string()
    }

    fn execute(array: Array<Self>, ctx: &mut ExecutionCtx) -> VortexResult<ExecutionResult> {
        array
            .as_view()
            .get_or_compute(|source| source.clone().execute::<Canonical>(ctx))
            .map(ExecutionResult::done)
    }
}

/// Retained probe over whichever array [`SharedArrayExt::current_array_ref`] resolves to.
#[derive(Default)]
pub struct SharedProbeState {
    current: Option<RepeatedArrayProbe>,
}

impl OperationsVTable<Shared> for Shared {
    type ProbeState = SharedProbeState;

    fn probe_scalar(
        state: &mut ProbeState<'_, Shared>,
        index: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Scalar> {
        let array = state.array();
        let current = array.current_array_ref();
        let Some(retained) = state.retained() else {
            return current.probe().execute_scalar(index, ctx);
        };
        let probe = match &mut retained.current {
            Some(probe) if ArrayRef::ptr_eq(probe.array(), current) => probe,
            slot => slot.insert(RepeatedArrayProbe::new(current.clone())),
        };
        probe.execute_scalar(index, ctx)
    }

    fn scalar_at(
        array: ArrayView<'_, Shared>,
        index: usize,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Scalar> {
        Self::probe_scalar(&mut ProbeState::once(array), index, ctx)
    }
}

impl ValidityVTable<Shared> for Shared {
    fn validity(array: ArrayView<'_, Shared>) -> VortexResult<Validity> {
        array.current_array_ref().validity()
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::arrays::{ConstantArray, DictArray, PrimitiveArray};
    use vortex_array::scalar::Scalar;
    use vortex_array::{Canonical, ExecutionCtx, IntoArray};
    use vortex_error::VortexResult;
    use vortex_session::VortexSession;

    use super::{Shared, SharedArrayExt};

    #[test]
    fn sparse_take_on_shared_does_not_materialize_canonical_values() -> VortexResult<()> {
        let session = VortexSession::empty();
        Shared::register_kernels(&session);
        let mut ctx = ExecutionCtx::new(session);

        // Non-canonical source so `Shared::wrap` wraps it.
        let source = ConstantArray::new(Scalar::from(99i64), 1_000).into_array();
        let shared = Shared::wrap(source);
        assert!(shared.is::<Shared>());

        // Sparse take: 3 indices << 1_000 dictionary values.
        let codes = PrimitiveArray::from_iter([0u32, 500, 999]).into_array();
        let taken = DictArray::try_new(codes, shared.clone())?.into_array();
        let result = taken.execute::<Canonical>(&mut ctx)?.into_primitive();
        assert_eq!(result.as_slice::<i64>(), &[99, 99, 99]);

        // Sparse take MUST NOT have triggered `Shared::execute`.
        assert!(
            shared
                .as_opt::<Shared>()
                .unwrap()
                .cached_canonical()
                .is_none(),
            "sparse take must not canonicalize Shared dictionary values"
        );

        // Dense take (>= source.len()) SHOULD materialize and cache canonical values.
        let dense_codes = PrimitiveArray::from_iter((0..1_000u32).map(|i| i % 1_000)).into_array();
        let dense = DictArray::try_new(dense_codes, shared.clone())?.into_array();
        let dense_result = dense.execute::<Canonical>(&mut ctx)?.into_primitive();
        assert_eq!(dense_result.len(), 1_000);
        assert!(
            shared
                .as_opt::<Shared>()
                .unwrap()
                .cached_canonical()
                .is_some(),
            "dense take should canonicalize and cache Shared dictionary values"
        );
        Ok(())
    }
}
