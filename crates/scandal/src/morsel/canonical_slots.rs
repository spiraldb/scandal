//! Owned `CanonicalSlots` for `Plan::Dict` values (adapting PR #12625 onto pinned Vortex `abf3b3aaf`).
//!
//! Keyed by `(ShareId, ArrayRef::addr())` at the `scandal` scan/morsel boundary so compressed
//! `ScalarFn` kernels run directly on bare `values` before consulting/caching canonical `values`.

use parking_lot::RwLock;
use rustc_hash::FxHashMap;
use vortex_array::ArrayRef;
use vortex_mask::Mask;

use crate::plan::ShareId;

/// Result of a 0-`codes`-I/O short-circuit check on `Plan::Dict` `values`.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum DictShortCircuit {
    /// All dictionary values evaluate to `false` -> entire morsel is `DefinitelyFalse` (0 `codes` I/O).
    AllFalse,
    /// All dictionary values evaluate to `true` and `codes` are non-null -> `DefinitelyTrue` (0 `codes` I/O).
    AllTrueNonNullCodes,
    /// Mixed selectivity; must decode `codes`.
    Mixed,
}

/// Scan-scoped cache of canonicalized `Plan::Dict` `values` arrays.
#[derive(Debug, Default)]
pub struct CanonicalSlots {
    entries: RwLock<FxHashMap<(ShareId, usize), ArrayRef>>,
}

impl CanonicalSlots {
    /// Creates an empty `CanonicalSlots` cache.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Looks up a previously canonicalized `values` array by `(share_id, values.addr())`.
    #[must_use]
    pub fn get(&self, share_id: ShareId, values: &ArrayRef) -> Option<ArrayRef> {
        let key = (share_id, values.addr());
        self.entries.read().get(&key).cloned()
    }

    /// Inserts or returns the cached canonical `values` array.
    pub fn get_or_insert_with<F, E>(
        &self,
        share_id: ShareId,
        values: &ArrayRef,
        canonicalize: F,
    ) -> Result<ArrayRef, E>
    where
        F: FnOnce(&ArrayRef) -> Result<ArrayRef, E>,
    {
        let key = (share_id, values.addr());
        if let Some(existing) = self.entries.read().get(&key).cloned() {
            return Ok(existing);
        }
        let canonical = canonicalize(values)?;
        let mut guard = self.entries.write();
        let entry = guard.entry(key).or_insert_with(|| canonical.clone());
        Ok(entry.clone())
    }

    /// Returns `true` if `live_rows_len * 16 < dict_len` (sparse-take escape hatch:
    /// gather `values.take(codes[live_rows])` instead of canonicalizing all `D` values).
    #[must_use]
    pub fn should_sparse_take(live_rows_len: usize, dict_len: usize) -> bool {
        live_rows_len.saturating_mul(16) < dict_len
    }

    /// Evaluates the 0-`codes`-I/O short-circuit from a `D`-bit mask over `values`.
    #[must_use]
    pub fn check_short_circuit(values_mask: &Mask, codes_non_null: bool) -> DictShortCircuit {
        if values_mask.all_false() {
            DictShortCircuit::AllFalse
        } else if values_mask.all_true() && codes_non_null {
            DictShortCircuit::AllTrueNonNullCodes
        } else {
            DictShortCircuit::Mixed
        }
    }

    /// Clears all cached entries (e.g., on scan completion).
    pub fn clear(&self) {
        self.entries.write().clear();
    }
}
