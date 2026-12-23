//! Shared lazy columnar proof-column cache for [`super::ZoneTable`] implementations.
//!
//! Caches the 4 standard proof statistics (`Min`, `Max`, `NullCount`, `NaNCount`) on demand
//! as Vortex [`ArrayRef`]s, and provides sound clipped-edge projection for windowed views.

use std::ops::Range;
use std::sync::OnceLock;

use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::arrays::{Constant, PrimitiveArray};
use vortex_array::stats::Stat;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBufferMut, BufferMut};
use vortex_error::VortexResult;

/// Standard proof statistics cached lazily in [`LazyProofColumns`].
#[derive(Copy, Clone, Debug, PartialEq, Eq, Hash)]
#[repr(usize)]
pub enum ProofStat {
    Min = 0,
    Max = 1,
    NullCount = 2,
    NaNCount = 3,
}

impl ProofStat {
    /// Maps a Vortex aggregate function to its standard proof statistic slot.
    #[inline]
    #[must_use]
    pub fn from_aggregate_fn(agg: &AggregateFnRef) -> Option<Self> {
        match Stat::from_aggregate_fn(agg)? {
            Stat::Min => Some(Self::Min),
            Stat::Max => Some(Self::Max),
            Stat::NullCount => Some(Self::NullCount),
            Stat::NaNCount => Some(Self::NaNCount),
            _ => None,
        }
    }

    /// Directional bound slot: `false` -> [`Self::Min`], `true` -> [`Self::Max`].
    #[inline]
    #[must_use]
    pub const fn bound(upper: bool) -> Self {
        if upper { Self::Max } else { Self::Min }
    }

    /// Returns `true` for directional extrema (`Min` / `Max`), which remain sound on clipped subranges.
    #[inline]
    #[must_use]
    pub const fn is_bound(self) -> bool {
        matches!(self, Self::Min | Self::Max)
    }

    #[inline]
    const fn index(self) -> usize {
        self as usize
    }
}

/// Lazily initialized columnar proof cache for the 4 standard zone statistics
/// (`Min`, `Max`, `NullCount`, `NaNCount`).
#[derive(Clone, Debug, Default)]
pub struct LazyProofColumns {
    slots: [OnceLock<Option<ArrayRef>>; 4],
}

impl LazyProofColumns {
    /// Creates an empty [`LazyProofColumns`] cache.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            slots: [const { OnceLock::new() }; 4],
        }
    }

    /// Returns a previously computed proof column for `stat`, without triggering computation.
    #[inline]
    #[must_use]
    pub fn get_cached(&self, stat: ProofStat) -> Option<&ArrayRef> {
        self.slots[stat.index()].get()?.as_ref()
    }

    /// Returns a previously computed proof column for `agg`, without triggering computation.
    #[inline]
    #[must_use]
    pub fn get_cached_for_agg(&self, agg: &AggregateFnRef) -> Option<&ArrayRef> {
        self.get_cached(ProofStat::from_aggregate_fn(agg)?)
    }

    /// Returns the cached proof column for `stat`, initializing it lazily via `compute` on first use.
    pub fn get_or_try_init(
        &self,
        stat: ProofStat,
        compute: impl FnOnce() -> VortexResult<Option<ArrayRef>>,
    ) -> VortexResult<Option<ArrayRef>> {
        let slot = &self.slots[stat.index()];
        if let Some(hit) = slot.get() {
            return Ok(hit.clone());
        }
        let col = compute()?;
        Ok(slot.get_or_init(|| col).clone())
    }

    /// Returns the cached proof column for `agg`, initializing it lazily via `compute` on first use.
    pub fn get_or_try_init_for_agg(
        &self,
        agg: &AggregateFnRef,
        compute: impl FnOnce(ProofStat) -> VortexResult<Option<ArrayRef>>,
    ) -> VortexResult<Option<ArrayRef>> {
        let Some(stat) = ProofStat::from_aggregate_fn(agg) else {
            return Ok(None);
        };
        self.get_or_try_init(stat, || compute(stat))
    }

    /// Slices a full-table proof column to `slice`, preserving directional bounds zero-copy
    /// and soundly weakening clipped edge zones for `NullCount` / `NaNCount`.
    ///
    /// `first_clip` and `last_clip` supply `(clipped_rows, full_zone_rows)` when the first or
    /// last zone in `slice` is clipped to a strict subrange of its physical zone.
    pub fn slice_clipped(
        full: &ArrayRef,
        stat: ProofStat,
        slice: Range<usize>,
        first_clip: Option<(u64, u64)>,
        last_clip: Option<(u64, u64)>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let sliced = full.slice(slice.clone())?;
        if stat.is_bound() || slice.is_empty() || (first_clip.is_none() && last_clip.is_none()) {
            return Ok(sliced);
        }
        // Constant 0/null NullCount (required column) or NaNCount (non-float) stays constant across any subrange.
        if let Some(c) = sliced.as_opt::<Constant>()
            && (c.scalar().is_null()
                || c.scalar().as_primitive_opt().and_then(|p| p.as_::<u64>()) == Some(0))
        {
            return Ok(sliced);
        }
        let n = slice.len();
        let prim = sliced.execute::<PrimitiveArray>(ctx)?;
        let src = prim.as_slice::<u64>();
        let src_mask = prim.as_ref().validity()?.execute_mask(prim.len(), ctx)?;
        let mut vals = BufferMut::<u64>::with_capacity(n);
        let mut valid = BitBufferMut::new_unset(n);
        for (i, &v) in src.iter().enumerate() {
            let is_v = src_mask.value(i);
            let clip = if i == 0 {
                first_clip
            } else if i == n - 1 {
                last_clip
            } else {
                None
            };
            match (is_v, clip) {
                (false, _) => vals.push(0),
                (true, None) => {
                    vals.push(v);
                    valid.set(i);
                }
                (true, Some((clip_len, full_len))) => {
                    if v == 0 {
                        vals.push(0);
                        valid.set(i);
                    } else if stat == ProofStat::NullCount && v == full_len {
                        vals.push(clip_len);
                        valid.set(i);
                    } else {
                        vals.push(0);
                    }
                }
            }
        }
        Ok(PrimitiveArray::new(vals.freeze(), Validity::from(valid.freeze())).into_array())
    }
}
