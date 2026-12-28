//! Bind a host's range proof once to a table of bounds. A missing statistic
//! disqualifies the proof, even when a Boolean branch could avoid reading it.
use super::{Binding, Condition, Domain, NULL, Proofs};
use std::cell::Cell;
use vortex_array::aggregate_fn::AggregateFnRef;
use vortex_array::aggregate_fn::fns::{all_non_null::AllNonNull, max::Max, min::Min};
use vortex_array::arrays::{BoolArray, StructArray, bool::BoolArrayExt};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::validity::Validity;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::BufferAllocatorRef;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::bound::lit;
use vortex_expr::lambda::row_count::RowCount;
use vortex_expr::stats::StatsSession;
use vortex_expr::stats::bind::{StatBinder, bind_stats};
use vortex_expr::stats::rewrite::BoundExpressionPruneExt;
use vortex_expr::stats::stat_fn::StatFn;
use vortex_mask::Mask;
use vortex_session::SessionExt;

struct Bounds<'a> {
    field: &'a Binding,
    root: DType,
    needs_valid: Cell<bool>,
}

impl StatBinder for Bounds<'_> {
    fn bind_aggregate(
        &self,
        input: &BoundExpression,
        agg: &AggregateFnRef,
        dtype: &DType,
    ) -> VortexResult<Option<BoundExpression>> {
        if !self.field.matches(input) {
            return Ok(None);
        }
        if agg.is::<AllNonNull>() {
            self.needs_valid.set(true);
            return Ok(Some(lit(true)));
        }
        let name = if agg.is::<Min>() {
            "lo"
        } else if agg.is::<Max>() {
            "hi"
        } else {
            return Ok(None);
        };
        let col = vortex_expr::col(name).bind(&self.root)?;
        Ok((col.dtype() == dtype).then_some(col))
    }
    fn missing_stat(&self, _: DType) -> VortexResult<BoundExpression> {
        vortex_bail!("unavailable range statistic")
    }
}

pub(super) struct RangeProof {
    expr: BoundExpression,
    needs_valid: bool,
    dtype: DType,
}

impl Condition {
    pub(super) fn range<'a>(&self, p: &'a Proofs, ctx: &ExecutionCtx) -> Option<&'a RangeProof> {
        p.range
            .get_or_init(|| {
                let [field] = &self.fields[..] else {
                    return None;
                };
                if !self.is_advice
                    || !field.dtype.is_int()
                    || p.expr.children().len() != 1
                    || !field.matches(p.expr.child(0))
                {
                    return None;
                }
                ctx.session().get_opt::<StatsSession>()?;
                let proof = p.expr.falsify(ctx.session()).ok()??;
                RangeProof::bind(field, proof)
            })
            .as_ref()
    }
}

// Only aggregates can refer to the original rows. After binding, the
// expression runs over a different table, one row per zone.
fn stats_only(expr: &BoundExpression) -> bool {
    expr.is::<StatFn>()
        || (!expr.is_root() && !expr.is::<RowCount>() && expr.children().iter().all(stats_only))
}

impl RangeProof {
    fn bind(field: &Binding, proof: BoundExpression) -> Option<Self> {
        if !stats_only(&proof) {
            return None;
        }
        let dtype = field.dtype.as_nullable();
        let bounds = Bounds {
            field,
            root: DType::Struct(
                StructFields::new(
                    ["lo", "hi"].into_iter().collect(),
                    vec![dtype.clone(), dtype.clone()],
                ),
                Nullability::NonNullable,
            ),
            needs_valid: Cell::new(false),
        };
        let expr = bind_stats(proof, &bounds).ok()?;
        Some(RangeProof {
            expr,
            needs_valid: bounds.needs_valid.get(),
            dtype,
        })
    }
    pub(super) fn accepts(&self, d: &Domain) -> bool {
        (!self.needs_valid || d.kinds & NULL == 0)
            && [&d.lo, &d.hi].iter().all(|s| {
                s.as_ref()
                    .is_some_and(|v| !v.is_null() && v.dtype().eq_ignore_nullability(&self.dtype))
            })
    }
    pub(super) fn reject(
        &self,
        zones: &[(std::ops::Range<u64>, Domain)],
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Mask> {
        let mut lo =
            builder_with_capacity_in(&self.dtype, zones.len(), BufferAllocatorRef::static_ref());
        let mut hi =
            builder_with_capacity_in(&self.dtype, zones.len(), BufferAllocatorRef::static_ref());
        for (_, d) in zones {
            if let (Some(l), Some(h)) = (&d.lo, &d.hi) {
                lo.append_scalar(&l.clone().into_nullable())?;
                hi.append_scalar(&h.clone().into_nullable())?;
            }
        }
        let table = StructArray::try_new(
            ["lo", "hi"].into_iter().collect(),
            [lo.finish(), hi.finish()],
            zones.len(),
            Validity::NonNullable,
        )?
        .into_array();
        crate::recipes::apply(&table, &self.expr, ctx)?
            .execute::<BoolArray>(ctx)?
            .to_mask_fill_null_false(ctx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::fields::Fields;
    use vortex_array::dtype::PType;
    use vortex_expr::{bound, stats::rewrite::helpers};

    #[test]
    fn proof_sees_only_available_statistics_and_tests_zones_together() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = ExecutionCtx::new(session.clone());
        let dtype = DType::Primitive(PType::I32, Nullability::Nullable);
        let field = Fields::new(&dtype).get(&[])?;
        let key = bound::root(dtype);
        let valid = helpers::all_non_null(&key, &session).unwrap();
        let lo = helpers::min(&key, &session).unwrap();
        let hi = helpers::max(&key, &session).unwrap();
        let outside = bound::or(bound::gt(lo, lit(3i32)), bound::lt(hi, lit(3i32)));
        let proof = RangeProof::bind(&field, bound::and(valid, outside.clone())).unwrap();
        let mut unknown = Domain::point(1i32.into());
        unknown.kinds |= NULL;
        assert!(!proof.accepts(&unknown));
        assert!(
            RangeProof::bind(&field, outside.clone())
                .unwrap()
                .accepts(&unknown)
        );
        let zones = [1i32, 3, 5].map(|x| (0..1, Domain::point(x.into())));
        let mask = proof.reject(&zones, &mut ctx)?;
        assert_eq!([0, 1, 2].map(|i| mask.value(i)), [true, false, true]);
        let count = helpers::null_count(&key, &session).unwrap();
        let unsupported = bound::eq(count, helpers::row_count());
        assert!(RangeProof::bind(&field, bound::or(outside, unsupported)).is_none());
        assert!(RangeProof::bind(&field, helpers::null_count(&key, &session).unwrap()).is_none());
        assert!(RangeProof::bind(&field, bound::is_not_null(key)).is_none());
        Ok(())
    }
}
