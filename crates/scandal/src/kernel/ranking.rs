//! Estimate whether splitting surviving windows at zone boundaries helps Top-K.

use std::cmp::Ordering;
use std::ops::Range;

use vortex_array::arrays::Constant;
use vortex_array::dtype::NativePType;
use vortex_array::match_each_native_ptype;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;

use crate::plan::ZoneBounds;

/// Distinct physical zones participating in a ranking split decision.
#[derive(Debug)]
pub struct RankingZones {
    zones: Vec<usize>,
    upper: bool,
}

impl ZoneBounds {
    /// Translate surviving local windows to physical ordinals. A single zone
    /// cannot be split further, so callers can skip extracting its bounds.
    #[must_use]
    pub fn ranking_zones(
        &self,
        windows: &[Range<u64>],
        offset: usize,
        upper: bool,
    ) -> Option<RankingZones> {
        let mut zones = Vec::new();
        for window in windows {
            for zone in self.overlapping(window.clone()) {
                if let Some(physical) = offset.checked_add(zone) {
                    zones.push(physical);
                }
            }
        }
        zones.sort_unstable();
        zones.dedup();
        (zones.len() >= 2).then_some(RankingZones { zones, upper })
    }
}

impl RankingZones {
    /// Split when at least half of all participating zones have known bounds
    /// different from the best. Unknowns contribute only to the denominator.
    /// Primitive and byte columns avoid per-zone scalar materialization.
    pub fn should_split_column(
        &self,
        column: ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<bool> {
        if column.as_opt::<Constant>().is_some() {
            return Ok(false);
        }
        let len = column.len();
        let valid = column.validity()?.execute_mask(len, ctx)?;
        let known = |z: usize| z < len && valid.value(z);
        let zones = self.zones.iter().copied().filter(|&z| known(z));
        match column.execute::<Canonical>(ctx)? {
            Canonical::Primitive(prim) => {
                match_each_native_ptype!(prim.ptype(), |T| {
                    let slice = prim.as_slice::<T>();
                    Ok(self.should_split(
                        zones.map(|z| slice[z]),
                        |a, b| Some(a.total_compare(*b)),
                        |a, b| !a.total_compare(*b).is_eq(),
                    ))
                })
            }
            Canonical::VarBinView(bytes) => Ok(self.should_split(
                zones.map(|z| bytes.bytes_at(z)),
                |a, b| Some(a.as_slice().cmp(b.as_slice())),
                |a, b| a.as_slice() != b.as_slice(),
            )),
            other => {
                let array = other.into_array();
                self.should_split_scalars(|z| {
                    known(z).then(|| array.execute_scalar(z, ctx)).transpose()
                })
            }
        }
    }

    /// Extract each scalar at most once when no uniform column is available.
    pub fn should_split_scalars(
        &self,
        mut bound: impl FnMut(usize) -> VortexResult<Option<Scalar>>,
    ) -> VortexResult<bool> {
        let mut values = Vec::with_capacity(self.zones.len());
        for &zone in &self.zones {
            if let Some(value) = bound(zone)?.filter(|s| !s.is_null()) {
                values.push(value);
            }
        }
        Ok(self.should_split(values.iter(), PartialOrd::partial_cmp, PartialEq::ne))
    }

    // Scalar ordering may be partial. Preserve the first leader on incomparable
    // bounds and test equality separately when counting the remaining zones.
    fn should_split<T>(
        &self,
        values: impl Iterator<Item = T> + Clone,
        compare: impl Fn(&T, &T) -> Option<Ordering>,
        different: impl Fn(&T, &T) -> bool,
    ) -> bool {
        let better = if self.upper {
            Ordering::Greater
        } else {
            Ordering::Less
        };
        let Some(best) = values.clone().reduce(|best, value| {
            if compare(&value, &best) == Some(better) {
                value
            } else {
                best
            }
        }) else {
            return false;
        };
        let prunable = values.filter(|v| different(v, &best)).count();
        prunable.saturating_mul(2) >= self.zones.len()
    }
}

#[cfg(test)]
mod tests;
