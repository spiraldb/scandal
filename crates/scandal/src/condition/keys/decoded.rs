//! Exact matching on decoded rows. The calling worker supplies time.
//! No ordering claim survives a run boundary.
use std::cmp::Ordering;
use std::ops::Range;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

use scandal_vortex_kernels::gallop::{Walk, sequence_mask};
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::{Chunked, Constant, Dict, PrimitiveArray, VarBinViewArray};
use vortex_array::scalar::{Scalar, ScalarValue};
use vortex_array::stats::{Precision, Stat, StatsProviderExt};
use vortex_array::{ArrayRef, ExecutionCtx, match_each_integer_ptype};
use vortex_error::VortexResult;
use vortex_mask::Mask;
use vortex_sequence::Sequence;

use super::{Search, Values};
use crate::plan::{NullsOrder, SortDirection};

fn price(unit: &AtomicU64) -> f64 {
    f64::from_bits(unit.load(Relaxed))
}

fn observe(unit: &AtomicU64, elapsed: u64, work: f64) {
    if elapsed > 0 {
        let sample = elapsed as f64 / work;
        let old = price(unit);
        let updated = if old == 0. {
            sample
        } else {
            old.midpoint(sample)
        };
        unit.store(updated.to_bits(), Relaxed);
    }
}

impl Search {
    /// On encoded input the ordinary evaluator can avoid materialization.
    /// Only risk a trial if expanding its literal list fits in the space
    /// of one decoded page. Compare the two paths including decode time.
    pub(crate) fn filter(
        &self,
        rows: &Range<u64>,
        array: &ArrayRef,
        ctx: &mut ExecutionCtx,
        now: &dyn Fn() -> u64,
        ordinary: impl Fn(&ArrayRef, &mut ExecutionCtx) -> VortexResult<Mask>,
    ) -> VortexResult<Mask> {
        let keys = self.keys();
        // Keep page-local views. One dictionary page must not force
        // every plain page through the ordinary expression or a copy.
        if matches!(keys.values, Values::Scalars(_))
            && let Some(chunks) = array.as_opt::<Chunked>()
        {
            let mut masks = Vec::new();
            for chunk in chunks.iter_chunks() {
                // The parent window is a superset even after row selection.
                masks.push(match self.decoded(rows, chunk, ctx, now)? {
                    Some(mask) => mask,
                    None => ordinary(chunk, ctx)?,
                });
            }
            return Mask::concat(masks.iter());
        }
        // A sequence has no null rows and its endpoints cannot wrap.
        // Compare kernels already handle ranges on this encoding.
        if let Values::Integers(values) = &keys.values
            && let Some(sequence) = array.as_opt::<Sequence>()
            && let Some(base) = sequence.base().as_i128()
            && let Some(step) = sequence.multiplier().as_i128()
        {
            if self.negated && keys.null {
                return Ok(Mask::new_false(array.len()));
            }
            let window = self.window(rows);
            let mask = match_each_integer_ptype!(values.ptype(), |I| {
                sequence_mask(base, step, array.len(), &values.as_slice::<I>()[window])
            });
            return Ok(if self.negated { !mask } else { mask });
        }
        let trial = matches!(&keys.values, Values::Integers(a)
            if keys.entries.saturating_mul(size_of::<Scalar>()) <= array.len().saturating_mul(a.ptype().byte_width()))
            && !keys.empty
            && !(keys.null && self.negated)
            && !array.is_canonical()
            && !array.is::<Dict>()
            && !array.is::<Constant>();
        let [direct, decoded] = &keys.materialize;
        let start = if trial { now() } else { 0 };
        if trial && price(direct) <= price(decoded) {
            let mask = ordinary(array, ctx)?;
            observe(direct, now().saturating_sub(start), array.len() as f64);
            return Ok(mask);
        }
        let mask = match self.decoded(rows, array, ctx, now)? {
            Some(mask) => mask,
            None => ordinary(array, ctx)?,
        };
        if trial {
            observe(decoded, now().saturating_sub(start), array.len() as f64);
        }
        Ok(mask)
    }

    /// None leaves the existing expression responsible. Dictionary order
    /// says nothing about the order of codes or vice versa.
    pub(crate) fn decoded(
        &self,
        rows: &Range<u64>,
        array: &ArrayRef,
        ctx: &mut ExecutionCtx,
        now: &dyn Fn() -> u64,
    ) -> VortexResult<Option<Mask>> {
        let keys = self.keys();
        // For a larger byte set, decode the smaller side before building
        // a second lookup over every key. Test order on the actual rows.
        if array.is::<Constant>()
            || (array.is::<Dict>()
                && (!matches!(keys.values, Values::Scalars(_)) || keys.entries < array.len()))
        {
            return Ok(None);
        }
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
                let direction = direction.or_else(|| {
                    matches!(
                        array.statistics().get_as::<bool>(Stat::IsSorted),
                        Precision::Exact(true)
                    )
                    .then_some(SortDirection::Ascending)
                });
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
        let first = scandal_vortex_kernels::gallop::Gallop::partition_point_from(0, k, |j| {
            compare(0, j) == Ordering::Greater
        });
        let stop = scandal_vortex_kernels::gallop::Gallop::partition_point_from(first, k, |j| {
            compare(n - 1, j) != Ordering::Less
        });
        let k = stop - first;
        if k == 0 {
            return Some(vec![]);
        }
        let prices = &self.keys().prices;
        let cost = |walk: Walk| walk.work(n, k) * price(&prices[walk as usize]);
        let walk = match (cost(Walk::Merge), cost(Walk::Gallop)) {
            // Until both walks have a sample, price comparisons alike. An
            // unmeasured walk is not free on a million-row run.
            (0., _) | (_, 0.) => {
                if Walk::Gallop.work(n, k) < Walk::Merge.work(n, k) {
                    Walk::Gallop
                } else {
                    Walk::Merge
                }
            }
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
        observe(&prices[walk as usize], elapsed, walk.work(n, k));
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
