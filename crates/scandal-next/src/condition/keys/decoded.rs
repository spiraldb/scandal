//! Exact matching on decoded rows. The calling worker supplies time.
//! No ordering claim survives a run boundary.
use std::cmp::Ordering;
use std::ops::Range;
use std::sync::atomic::Ordering::Relaxed;

use scandal::kernel::gallop::Walk;
use vortex_array::arrays::{Constant, Dict, PrimitiveArray, VarBinViewArray};
use vortex_array::scalar::{Scalar, ScalarValue};
use vortex_array::{ArrayRef, ExecutionCtx, match_each_integer_ptype};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::{Search, Values};
use crate::plan::{NullsOrder, SortDirection};

impl Search {
    /// None leaves the existing expression responsible. Dictionary order
    /// says nothing about the order of codes or vice versa.
    pub(crate) fn decoded(
        &self,
        rows: &Range<u64>,
        array: &ArrayRef,
        ctx: &mut ExecutionCtx,
        now: &dyn Fn() -> u64,
    ) -> VortexResult<Option<Mask>> {
        if array.is::<Dict>() || array.is::<Constant>() {
            return Ok(None);
        }
        let keys = self.keys();
        let n = array.len();
        if n == 0 || self.negated && keys.null {
            return Ok(Some(Mask::new_false(n)));
        }
        if keys.empty {
            return Ok(None);
        }
        let order = self.order(rows);
        let valid = array.validity()?.execute_mask(n, ctx)?;
        if valid.all_false() {
            return Ok(Some(Mask::new_false(n)));
        }
        let slice = self.window(rows);
        if slice.is_empty() {
            return Ok(Some(if self.negated {
                valid
            } else {
                Mask::new_false(n)
            }));
        }
        let run = if valid.all_true() {
            0..n
        } else {
            // A subsequence selected by the page keeps its original order.
            let start = match order.and_then(|k| k.nulls) {
                Some(NullsOrder::First) => valid.false_count(),
                Some(NullsOrder::Last) => 0,
                None => {
                    if valid.value(0) {
                        0
                    } else {
                        valid.false_count()
                    }
                }
            };
            let end = start + valid.true_count();
            if !valid.slice(start..end).all_true() {
                return Ok(None);
            }
            start..end
        };
        let direction = order.map(|k| k.direction);
        let hits = match &keys.values {
            Values::Integers(a) => {
                let values = array.clone().execute::<PrimitiveArray>(ctx)?;
                match_each_integer_ptype!(a.ptype(), |I| {
                    let values = &values.as_slice::<I>()[run.clone()];
                    let keys = &a.as_slice::<I>()[slice];
                    self.intersect(run, keys.len(), direction, |i| values[i], |i| keys[i], now)
                })
            }
            Values::Scalars(v) => {
                let array = array.clone().execute::<VarBinViewArray>(ctx)?;
                let values = array.resolved_views();
                let start = run.start;
                let keys = &v[slice];
                self.intersect(
                    run,
                    keys.len(),
                    direction,
                    |i| values.bytes(i + start),
                    |i| bytes(&keys[i]),
                    now,
                )
            }
        };
        Ok(hits.map(|hits| {
            let mask = Mask::from_indices(n, hits);
            if self.negated {
                valid.bitand_not(&mask)
            } else {
                mask
            }
        }))
    }

    fn intersect<T: Ord>(
        &self,
        run: Range<usize>,
        k: usize,
        direction: Option<SortDirection>,
        row: impl Fn(usize) -> T,
        key: impl Fn(usize) -> T,
        now: &dyn Fn() -> u64,
    ) -> Option<Vec<usize>> {
        let n = run.len();
        let desc = match direction {
            Some(direction) => direction == SortDirection::Descending,
            None => {
                let desc = row(0) > row(n - 1);
                if !(1..n).all(|i| {
                    if desc {
                        row(i - 1) >= row(i)
                    } else {
                        row(i - 1) <= row(i)
                    }
                }) {
                    return None;
                }
                desc
            }
        };
        let compare = |i, j| {
            if desc {
                key(k - 1 - j).cmp(&row(i))
            } else {
                row(i).cmp(&key(j))
            }
        };
        // Clip to the decoded endpoints too, e.g. when a page is only
        // partly selected or a file has no statistics.
        let first = scandal::kernel::ZoneGallop::partition_point_from(0, k, |j| {
            compare(0, j) == Ordering::Greater
        });
        let stop = scandal::kernel::ZoneGallop::partition_point_from(first, k, |j| {
            compare(n - 1, j) != Ordering::Less
        });
        let k = stop - first;
        if k == 0 {
            return Some(vec![]);
        }
        let prices = &self.keys().prices;
        let cost = |walk: Walk| {
            let price = f64::from_bits(prices[walk as usize].load(Relaxed));
            walk.work(n, k) * price
        };
        let walk = match (cost(Walk::Merge), cost(Walk::Gallop)) {
            (0., 0.) if Walk::Gallop.work(n, k) < Walk::Merge.work(n, k) => Walk::Gallop,
            (merge, gallop) if merge <= gallop => Walk::Merge,
            _ => Walk::Gallop,
        };
        let start = now();
        let mut hits = Vec::with_capacity(k.min(n));
        walk.hits(
            n,
            k,
            |i, j| compare(i, first + j),
            |i| hits.push(run.start + i),
        );
        let elapsed = now().saturating_sub(start);
        if elapsed != 0 {
            let price = &prices[walk as usize];
            let sample = elapsed as f64 / walk.work(n, k);
            let old = f64::from_bits(price.load(Relaxed));
            let unit = if old == 0. {
                sample
            } else {
                old.midpoint(sample)
            };
            price.store(unit.to_bits(), Relaxed);
        }
        Some(hits)
    }
}

fn bytes(x: &Scalar) -> &[u8] {
    match x.value().unwrap() {
        ScalarValue::Utf8(v) => v.as_bytes(),
        ScalarValue::Binary(v) => v.as_slice(),
        _ => unreachable!("bytewise set"),
    }
}
