//! An exact zone contributes one state of the bound function. Missing
//! statistics leave the rows for the ordinary input kernel.
use crate::condition::Zone;
use scandal_vortex_kernels::{AggRequest, NanPolicy, Reduction, SumKind, SumWidth};
use vortex_array::aggregate_fn::AggregateFnVTable;
use vortex_array::aggregate_fn::fns::{sum::Sum, sum_v2::SumV2};
use vortex_array::dtype::{DType, Nullability::Nullable, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, IntoArray, arrays::ConstantArray};

impl Zone {
    /// Even two directional bounds pinpoint a value when they coincide.
    /// A nonempty zone with no nulls or NaNs then has one group.
    pub fn constant(&self, rows: u64) -> Option<&Scalar> {
        self.constant_for(rows, true)
    }

    /// The value of a whole page of so many rows, if this zone tells it.
    pub(crate) fn key(&self, dtype: &DType, rows: u64) -> Option<Scalar> {
        if dtype.is_nullable() && self.null_count == Some(rows) {
            return Some(Scalar::null(dtype.clone()));
        }
        self.constant_for(rows, dtype.is_nullable())?
            .cast(dtype)
            .ok()
    }

    fn constant_for(&self, rows: u64, nullable: bool) -> Option<&Scalar> {
        let value = self.min.as_ref()?;
        if rows == 0
            || self.null_count.or_else(|| (!nullable).then_some(0)) != Some(0)
            || self.upper.as_ref()?.0 != *value
        {
            return None;
        }
        if crate::condition::is_float(value.dtype())
            && (self.nan_count != Some(0) || value.is_zero() != Some(false))
        {
            return None;
        }
        Some(value)
    }

    pub(crate) fn partial(
        &self,
        req: &AggRequest,
        rows: u64,
        row_bound: u64,
        ctx: &mut ExecutionCtx,
    ) -> Option<Scalar> {
        let Some(expr) = req.input() else {
            return Some(rows.into());
        };
        req.pure_field_path()?;
        let dt = expr.dtype();
        let nulls = self.null_count.or_else(|| (!dt.is_nullable()).then_some(0));
        let count = |n: Option<u64>| n.filter(|&v| v <= rows).map(Scalar::from);
        match req.reduction() {
            Reduction::Rows => Some(rows.into()),
            Reduction::Count { skip_nans } => {
                let n = rows.checked_sub(nulls?)?;
                Some(
                    if skip_nans && crate::condition::is_float(dt) {
                        n.saturating_sub(self.nan_count?)
                    } else {
                        n
                    }
                    .into(),
                )
            }
            Reduction::Nulls => count(nulls),
            Reduction::Nans => count(self.nan_count),
            Reduction::Extremum { max, order } => {
                let out = dt.as_nullable();
                if nulls == Some(rows) {
                    return Some(Scalar::null(out));
                }
                if crate::condition::is_float(dt) {
                    match order {
                        NanPolicy::Skip => {
                            if nulls
                                .zip(self.nan_count)
                                .is_some_and(|(n, k)| n.saturating_add(k) == rows)
                            {
                                return Some(Scalar::null(out));
                            }
                        }
                        NanPolicy::Propagate if self.nan_count? > 0 => {
                            return match dt {
                                DType::Primitive(PType::F32, _) => {
                                    Some(Scalar::primitive(f32::NAN, Nullable))
                                }
                                DType::Primitive(PType::F64, _) => {
                                    Some(Scalar::primitive(f64::NAN, Nullable))
                                }
                                _ => None,
                            };
                        }
                        NanPolicy::Ordered { width, .. } if !matches!(dt, DType::Primitive(p, _) if *p == width) =>
                        {
                            return None;
                        }
                        _ if self.nan_count != Some(0) => return None,
                        _ => {}
                    }
                }
                let value = self.attained(max, rows)?;
                if crate::condition::is_float(dt) && value.is_zero() == Some(true) {
                    return None;
                }
                if value.dtype().eq_ignore_nullability(dt) {
                    Some(value.clone().into_nullable())
                } else {
                    value.cast(&out).ok()
                }
            }
            Reduction::Wrapping => self.integer_sum(req, SumWidth::Wrapping, rows, nulls),
            Reduction::Sum(SumKind::Wide) => self.integer_sum(req, SumWidth::Wide, rows, nulls),
            Reduction::Sum(kind) if req.allows_float_reassociation() => {
                self.float_sum(req, kind, rows, nulls)
            }
            Reduction::Sum(SumKind::Mean { .. }) => None,
            Reduction::Other => self.constant_partial(req, dt, rows, ctx),
            Reduction::Sum(kind) => {
                let out = req.return_dtype()?;
                if !req.exact_sum(kind) && !self.fits(dt, &out, rows, row_bound)? {
                    return None;
                }
                if nulls == Some(rows) {
                    return req.func().accumulator(dt).ok()?.flush().ok();
                }
                if let Some(sum) = &self.sum
                    && !sum.is_null()
                    && (matches!(kind, SumKind::Legacy { .. }) || self.witness(rows, nulls, sum))
                {
                    if matches!(kind, SumKind::SumV2 { .. })
                        && dt.is_decimal()
                        && sum.dtype().eq_ignore_nullability(&out)
                    {
                        let value = sum.cast(&out.as_nonnullable()).ok()?;
                        return Some(Scalar::struct_(
                            req.partial_dtype()?,
                            vec![value, false.into(), false.into()],
                        ));
                    }
                    if sum
                        .dtype()
                        .eq_ignore_nullability(&Sum.return_dtype(&Default::default(), dt)?)
                    {
                        return match kind {
                            SumKind::Legacy { .. } => Some(sum.clone()),
                            SumKind::Nullable { .. } => sum.cast(&out).ok(),
                            _ => SumV2::partial_from_sum(sum.clone(), false).ok(),
                        };
                    }
                }
                self.constant_partial(req, dt, rows, ctx)
            }
        }
    }

    // An exact constant describes the complete input, even when the state
    // is opaque to the planner. Use the function's own constant kernel.
    fn constant_partial(
        &self,
        req: &AggRequest,
        dt: &DType,
        rows: u64,
        ctx: &mut ExecutionCtx,
    ) -> Option<Scalar> {
        let value = self.key(dt, rows)?;
        let input = ConstantArray::new(value, usize::try_from(rows).ok()?).into_array();
        let mut acc = req.func().accumulator(dt).ok()?;
        acc.accumulate(&input, ctx).ok()?;
        acc.flush().ok()
    }

    fn attained(&self, max: bool, rows: u64) -> Option<&Scalar> {
        match max {
            true if self.max_exact => Some(&self.upper.as_ref()?.0),
            false if self.min_exact => self.min.as_ref(),
            _ => self.constant(rows),
        }
    }

    // A stored zero alone cannot distinguish all-null input from cancellation.
    fn witness(&self, rows: u64, nulls: Option<u64>, sum: &Scalar) -> bool {
        nulls.is_some_and(|n| n < rows)
            || self.attained(false, rows).is_some()
            || self.attained(true, rows).is_some()
            || sum.is_zero() == Some(false)
    }

    fn float_sum(
        &self,
        req: &AggRequest,
        kind: SumKind,
        rows: u64,
        nulls: Option<u64>,
    ) -> Option<Scalar> {
        if rows == 0 || nulls == Some(rows) {
            return req
                .func()
                .accumulator(&req.input_dtype())
                .ok()?
                .flush()
                .ok();
        }
        let skip = match kind {
            SumKind::Legacy { skip_nans }
            | SumKind::Nullable { skip_nans }
            | SumKind::SumV2 { skip_nans } => skip_nans,
            SumKind::Wide | SumKind::Mean { .. } => return None,
        };
        let stored = self.sum.as_ref()?;
        if stored.is_null() || !matches!(stored.dtype(), DType::Primitive(PType::F64, _)) {
            return None;
        }
        let sum = if skip == self.sum_skips_nans || self.nan_count == Some(0) {
            // The row accumulator starts at positive zero, even for a lone -0.
            Scalar::primitive(0.0 + stored.as_primitive().as_::<f64>()?, Nullable)
        } else if !skip && self.nan_count? > 0 {
            Scalar::primitive(f64::NAN, Nullable)
        } else {
            return None;
        };
        match kind {
            SumKind::Legacy { .. } => Some(sum),
            _ if !self.witness(rows, nulls, &sum)
                && self.nan_count.unwrap_or(0) == 0
                && self.distinct_count.unwrap_or(0) == 0 =>
            {
                None
            }
            SumKind::Nullable { .. } => Some(sum),
            SumKind::SumV2 { .. } => SumV2::partial_from_sum(sum, false).ok(),
            SumKind::Wide | SumKind::Mean { .. } => None,
        }
    }

    fn integer_sum(
        &self,
        req: &AggRequest,
        width: SumWidth,
        rows: u64,
        nulls: Option<u64>,
    ) -> Option<Scalar> {
        if nulls == Some(rows) {
            return Some(Scalar::null(req.partial_dtype()?));
        }
        if let Some(sum) = &self.sum
            && self.witness(rows, nulls, sum)
        {
            if sum.dtype().eq_ignore_nullability(&req.partial_dtype()?) {
                return Some(sum.clone().into_nullable());
            }
            if sum
                .dtype()
                .eq_ignore_nullability(&Sum.return_dtype(&Default::default(), &req.input_dtype())?)
            {
                return width.repeated(sum, 1);
            }
        }
        let value = self.attained(false, rows)?;
        if self.attained(true, rows)? != value
            || !value.dtype().eq_ignore_nullability(&req.input_dtype())
        {
            return None;
        }
        width.repeated(value, rows.checked_sub(nulls?)?)
    }

    // Bound every prefix, including those across other zones in the same sum.
    fn fits(&self, dt: &DType, out: &DType, rows: u64, row_bound: u64) -> Option<bool> {
        Some(match (dt, out) {
            (DType::Primitive(p, _), _) if p.is_int() => {
                AggRequest::integer_sum_fits(*p, row_bound)
                    || rows == row_bound && rows != 0 && {
                        let lo = self.min.as_ref()?.as_primitive().as_::<i64>()?;
                        let hi = self.upper.as_ref()?.0.as_primitive().as_::<i64>()?;
                        lo.unsigned_abs().max(hi.unsigned_abs()) <= i64::MAX as u64 / rows
                    }
            }
            (DType::Decimal(d, _), DType::Decimal(out, _)) => {
                AggRequest::decimal_sum_fits(*d, *out, row_bound)
            }
            (DType::Bool(_), _) => true,
            _ => false,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::condition::{InclusiveUpper, ZoneTable};
    use crate::plan::{AggregateFnVTableExt, NullableSum};
    use vortex_array::aggregate_fn::NumericalAggregateOpts;
    use vortex_array::aggregate_fn::fns::count::Count;
    use vortex_array::arrays::{DecimalArray, PrimitiveArray};
    use vortex_array::dtype::DecimalDType;
    use vortex_error::VortexResult;

    #[test]
    fn floating_totals_match_rows_after_slicing() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let skip = NumericalAggregateOpts::skip_nans();
        let include = NumericalAggregateOpts::include_nans();
        for (values, total, nans, nulls) in [
            ([Some(3f32), Some(f32::NAN), None], 3f64, 1, 1),
            ([Some(3.), Some(-3.), None], 0., 0, 1),
            ([Some(f32::NAN), None, None], 0., 1, 2),
            ([None; 3], 0., 0, 3),
        ] {
            let batch = PrimitiveArray::from_option_iter(values).into_array();
            let zone = Zone {
                sum: Some(total.into()),
                sum_skips_nans: true,
                nan_count: Some(nans),
                null_count: Some(nulls),
                ..Default::default()
            };
            let table = ZoneTable::from_zones(
                batch.dtype().clone(),
                [1, 4].into(),
                &[Zone::default(), zone],
                &mut ctx,
            )?;
            let claim = table.single_zone(1)?.claim(0, &mut ctx)?;
            let wide = table.widen(&DType::Primitive(PType::F64, Nullable), &mut ctx)?;
            let widened = wide.claim(1, &mut ctx)?;
            assert_eq!(widened.sum, claim.sum);
            assert!(widened.sum_skips_nans);
            for opts in [skip, include] {
                for func in [Sum.bind(opts), NullableSum.bind(opts), SumV2.bind(opts)] {
                    let strict = AggRequest::root(batch.dtype().clone(), func);
                    assert!(claim.partial(&strict, 3, 3, &mut ctx).is_none());
                    let req = strict.with_float_reassociation();
                    let mut acc = req.func().accumulator(batch.dtype())?;
                    acc.accumulate(&batch, &mut ctx)?;
                    assert_eq!(claim.partial(&req, 3, 3, &mut ctx), Some(acc.flush()?));
                }
            }
        }
        Ok(())
    }

    #[test]
    fn floating_totals_require_compatible_nan_and_count_evidence() {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        let skip = NumericalAggregateOpts::skip_nans();
        let include = NumericalAggregateOpts::include_nans();
        let dtype = DType::Primitive(PType::F64, Nullable);
        let partial = |func| AggRequest::root(dtype.clone(), func).with_float_reassociation();
        let mut zone = Zone {
            sum: Some(4f64.into()),
            null_count: Some(0),
            ..Default::default()
        };
        let sum = partial(SumV2.bind(skip));
        assert!(zone.partial(&sum, 2, 2, &mut ctx).is_none());
        zone.sum_skips_nans = true;
        assert!(zone.partial(&sum, 2, 2, &mut ctx).is_some());
        let count = partial(Count.bind(skip));
        assert!(zone.partial(&count, 2, 2, &mut ctx).is_none());
        let count = partial(Count.bind(include));
        assert!(zone.partial(&count, 2, 2, &mut ctx).is_some());
        zone.null_count = None;
        assert!(zone.partial(&count, 2, 2, &mut ctx).is_none());
        zone.sum = Some(0f64.into());
        assert!(zone.partial(&sum, 2, 2, &mut ctx).is_none());
        zone.distinct_count = Some(2);
        assert!(zone.partial(&sum, 2, 2, &mut ctx).is_some());
    }

    #[test]
    fn exact_totals_match_rows_without_optional_counts() -> VortexResult<()> {
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        for batch in [
            DecimalArray::from_iter([-17i64; 4], DecimalDType::new(15, 2)).into_array(),
            PrimitiveArray::from_iter([-17i32; 4]).into_array(),
            PrimitiveArray::from_iter([1i32, -1, 2, -2]).into_array(),
        ] {
            let value = batch.execute_scalar(0, &mut ctx)?;
            let zone = if value == Scalar::from(1i32) {
                Zone {
                    sum: Some(0i64.into()),
                    ..Default::default()
                }
            } else {
                Zone {
                    min: Some(value.clone()),
                    upper: Some(InclusiveUpper(value)),
                    ..Default::default()
                }
            };
            for func in [
                SumV2.bind(Default::default()),
                NullableSum.bind(Default::default()),
            ] {
                let req = AggRequest::root(batch.dtype().clone(), func);
                let mut acc = req.func().accumulator(batch.dtype())?;
                acc.accumulate(&batch, &mut ctx)?;
                assert_eq!(zone.partial(&req, 4, 4, &mut ctx), Some(acc.flush()?));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod reassociation {
    use super::*;
    use crate::plan::{AggregateFnVTableExt, NullableSum};
    use vortex_array::aggregate_fn::{
        NumericalAggregateOpts, combined::PairOptions, fns::mean::Mean,
    };
    use vortex_error::VortexResult;
    use vortex_expr::{gt, lit, root};
    use vortex_functions::expr::case_when;
    #[test]
    fn reassociation_survives_case_removal_and_allows_zone_sums() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::F64, Nullable);
        let input = case_when(gt(root(), lit(0f64)), root(), lit(None::<f64>)).bind(&dtype)?;
        let opts = NumericalAggregateOpts::default();
        let zone = Zone {
            sum: Some(1f64.into()),
            nan_count: Some(0),
            null_count: Some(0),
            ..Default::default()
        };
        let mut ctx = ExecutionCtx::new(crate::session::new_scan_session());
        for func in [
            Sum.bind(opts),
            SumV2.bind(opts),
            NullableSum.bind(opts),
            Mean::combined().bind(PairOptions(opts, opts)),
        ] {
            let strict = AggRequest::expr(input.clone(), func);
            assert!(!strict.permits_reordered_partials());
            assert!(!strict.permits_concatenated_partials());
            assert!(strict.conditional().is_none());
            let relaxed = strict.with_float_reassociation();
            let (_, value, _) = relaxed.conditional().unwrap();
            let plain = relaxed.with_input(value.clone());
            assert!(plain.allows_float_reassociation());
            assert!(plain.permits_reordered_partials());
            assert!(plain.permits_concatenated_partials());
            if let Some(children) = plain.components() {
                for child in children {
                    assert!(zone.partial(&child, 2, 2, &mut ctx).is_some());
                }
            } else {
                assert!(zone.partial(&plain, 2, 2, &mut ctx).is_some());
            }
        }
        Ok(())
    }
}
