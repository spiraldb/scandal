//! Completion is a property of the input positions for a key. Vortex's
//! is_saturated says an accumulator cannot change with further input, which
//! neither establishes completion nor permits dropping other partials.
use std::ops::Range;

use rustc_hash::FxHashMap;
use scandal_vortex_kernels::output;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::builtin::literal::Literal;
use vortex_array::scalar_fn::builtin::operators::CompareOperator as Op;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_error::VortexResult;

use crate::condition::ZoneTable;
use crate::plan::{BoundFieldExt, FieldOrdinal, Plan, Shape};
use crate::query::{BoundQuery, Output};

struct Domain {
    low: i128,
    high: i128,
    rows: Range<u64>,
}

pub(super) struct Having {
    op: Op,
    threshold: i128,
    rows: u64,
    domains: Vec<Domain>,
}

fn integer(value: &Scalar) -> Option<i128> {
    value.as_primitive_opt()?.pvalue()?.as_i128()
}

impl Having {
    pub(super) fn bind(
        plan: &Plan,
        query: &BoundQuery,
        expr: &BoundExpression,
        ctx: &mut ExecutionCtx,
    ) -> Option<Self> {
        let Output::Aggregate { keys, requests } = query.output() else {
            return None;
        };
        let ([key], [count]) = (keys.as_slice(), requests.as_slice()) else {
            return None;
        };
        let dtype = &query.layout.as_ref()?.dtype;
        let op = expr.as_opt::<Compare>()?.operator();
        if count.input().is_some()
            || !key.dtype().is_int()
            || !expr.is_root_bound_to(dtype)
            || expr.child(0).physical_field(dtype)? != FieldOrdinal(1)
            || !expr.child(1).dtype().is_int()
        {
            return None;
        }
        let threshold = integer(expr.child(1).as_opt::<Literal>()?)?;
        let field = key.physical_field(plan.dtype())?;
        let domains = plan
            .resident_path(&[field], ctx.session())
            .filter(|table| table.dtype().eq_ignore_nullability(key.dtype()))
            .and_then(|table| Self::domains(plan, &table, ctx))
            .unwrap_or_default();
        Some(Self {
            op,
            threshold,
            rows: plan.rows(),
            domains,
        })
    }

    // Build once from complete physical coverage. Missing bounds or a
    // shared endpoint leave only the whole-scan proof available.
    fn domains(plan: &Plan, table: &ZoneTable, ctx: &mut ExecutionCtx) -> Option<Vec<Domain>> {
        let (min, max) = table.exact_bounds()?;
        // A directory reserves address slots. Records occupy a prefix of
        // each slot. Only use the physical ceiling when the zones line up
        // with those slots exactly. Live counts can exclude interior deletes.
        let records = match plan.shape() {
            Shape::Concat { row_ends, .. } if row_ends.as_ref() == table.row_ends().as_ref() => {
                plan.records()
            }
            _ => None,
        };
        let mut domains = Vec::new();
        let mut start = 0;
        for (i, &end) in table.row_ends().iter().enumerate() {
            let low = integer(&min.execute_scalar(i, ctx).ok()?)?;
            let high = integer(&max.execute_scalar(i, ctx).ok()?)?;
            if low > high {
                return None;
            }
            let limit = records.map_or(end, |files| start + files[i].physical);
            domains.push(Domain {
                low,
                high,
                rows: start..limit,
            });
            start = end;
        }
        let mut sorted = domains.iter().collect::<Vec<_>>();
        sorted.sort_unstable_by_key(|zone| zone.low);
        if sorted.windows(2).any(|pair| pair[0].high >= pair[1].low) {
            return None;
        }
        Some(domains)
    }

    fn passes(&self, count: i128) -> bool {
        match self.op {
            Op::Eq => count == self.threshold,
            Op::NotEq => count != self.threshold,
            Op::Gt => count > self.threshold,
            Op::Gte => count >= self.threshold,
            Op::Lt => count < self.threshold,
            Op::Lte => count <= self.threshold,
        }
    }

    pub(super) fn prune(
        &self,
        partials: ArrayRef,
        unique: bool,
        covered: Range<u64>,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let whole = covered == (0..self.rows);
        let start = self
            .domains
            .partition_point(|d| d.rows.start < covered.start);
        let rest = &self.domains[start..];
        let end = rest.partition_point(|d| d.rows.end <= covered.end);
        if !whole && end == 0 {
            return Ok(partials);
        }
        let mut complete: Vec<&Domain> = Vec::new();
        if !whole {
            complete.extend(rest[..end].iter());
            complete.sort_unstable_by_key(|d| d.low);
        }
        let batch = partials.clone().execute::<StructArray>(ctx)?;
        let keys = batch
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(ctx)?;
        let valid = keys.validity()?.execute_mask(keys.len(), ctx)?;
        let states = batch
            .unmasked_field(1)
            .clone()
            .execute::<PrimitiveArray>(ctx)?;
        if !states.all_valid(ctx)? {
            return Ok(partials);
        }
        let counts = states.as_slice::<u64>();
        match_each_integer_ptype!(keys.ptype(), |T| {
            let values = keys.as_slice::<T>();
            let eligible = |i: usize| {
                if !valid.value(i) {
                    return false;
                }
                if whole {
                    return true;
                }
                let k = i128::from(values[i]);
                let j = complete.partition_point(|zone| zone.high < k);
                complete.get(j).is_some_and(|zone| zone.low <= k)
            };
            // Run and singleton output can repeat a key. Indexed grouping
            // already did this work, so compare those states directly.
            let mut sums = FxHashMap::<T, u64>::default();
            if !unique {
                for (i, &count) in counts.iter().enumerate() {
                    if eligible(i) {
                        *sums.entry(values[i]).or_default() += count;
                    }
                }
            }
            let keep = (0..values.len())
                .filter(|&i| {
                    !eligible(i)
                        || self.passes(i128::from(if unique {
                            counts[i]
                        } else {
                            sums[&values[i]]
                        }))
                })
                .collect::<Vec<_>>();
            if keep.len() == values.len() {
                return Ok(partials);
            }
            // Gather both columns into session buffers. A lazy selection
            // could keep the entire discarded batch alive at the host.
            let alloc = ctx.allocator();
            let key = if keys.dtype().is_nullable() {
                output::nullable(
                    alloc,
                    keep.iter().map(|&i| valid.value(i).then_some(values[i])),
                )
            } else {
                output::primitive(alloc, keep.iter().map(|&i| values[i]))
            };
            let count = output::primitive(alloc, keep.iter().map(|&i| counts[i]));
            Ok(StructArray::try_new(
                batch.names().clone(),
                vec![key.into_array(), count.into_array()],
                keep.len(),
                Validity::NonNullable,
            )?
            .into_array())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_partials_are_decided_together_only_after_coverage() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let partials = StructArray::try_new(
            ["k0", "a0"].into(),
            vec![
                PrimitiveArray::from_iter([7i64, 8, 7]).into_array(),
                PrimitiveArray::from_iter([1u64, 1, 1]).into_array(),
            ],
            3,
            Validity::NonNullable,
        )?
        .into_array();
        for (op, expected) in [(Op::Gt, 2), (Op::Eq, 1)] {
            let test = Having {
                op,
                threshold: 1,
                rows: 4,
                domains: vec![Domain {
                    low: 7,
                    high: 8,
                    rows: 0..4,
                }],
            };
            assert_eq!(
                test.prune(partials.clone(), false, 0..3, &mut ctx)?.len(),
                3
            );
            assert_eq!(
                test.prune(partials.clone(), false, 0..4, &mut ctx)?.len(),
                expected
            );
        }
        Ok(())
    }
}
