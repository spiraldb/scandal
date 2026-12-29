//! An exact zone contributes one state of the bound function. Missing
//! evidence leaves the rows for the ordinary input kernel.
use crate::condition::Zone;
use crate::plan::{AggRequest, NanPolicy, Reduction, SumKind, SumWidth};
use vortex_array::aggregate_fn::AggregateFnVTable;
use vortex_array::aggregate_fn::fns::{sum::Sum, sum_v2::SumV2};
use vortex_array::dtype::{DType, Nullability::Nullable, PType};
use vortex_array::scalar::Scalar;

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
        if value.dtype().is_float() && (self.nan_count != Some(0) || value.is_zero() != Some(false))
        {
            return None;
        }
        Some(value)
    }

    #[doc(hidden)]
    pub fn partial(&self, req: &AggRequest, rows: u64, row_bound: u64) -> Option<Scalar> {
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
                    if skip_nans && dt.is_float() {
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
                if dt.is_float() {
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
                        NanPolicy::Total(width) if !matches!(dt,DType::Primitive(p,_) if *p==width) => {
                            return None;
                        }
                        _ if self.nan_count != Some(0) => return None,
                        _ => {}
                    }
                }
                let value = self.attained(max, rows)?;
                if dt.is_float() && value.is_zero() == Some(true) {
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
            Reduction::Sum(SumKind::Mean { .. }) | Reduction::Other => None,
            Reduction::Sum(kind) => {
                let out = req.return_dtype()?;
                if !req.permits_reordered_partials() && !self.fits(dt, &out, rows, row_bound)? {
                    return None;
                }
                if nulls == Some(rows) {
                    return match kind {
                        SumKind::Legacy => {
                            Some(Scalar::zero_value(&out.as_nonnullable()).into_nullable())
                        }
                        SumKind::SumV2 { .. } => {
                            SumV2::partial_from_sum(Scalar::zero_value(&out.as_nonnullable()), true)
                                .ok()
                        }
                        _ => Some(Scalar::null(out)),
                    };
                }
                if let Some(sum) = &self.sum
                    && !sum.is_null()
                    && (matches!(kind, SumKind::Legacy) || self.witness(rows, sum))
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
                            SumKind::Legacy => Some(sum.clone()),
                            SumKind::Nullable { .. } => sum.cast(&out).ok(),
                            _ => SumV2::partial_from_sum(sum.clone(), false).ok(),
                        };
                    }
                }
                if nulls != Some(0) || self.nan_count != Some(0) {
                    return None;
                }
                let value = self.constant_for(rows, dt.is_nullable())?;
                let total = if let Some(b) = value.as_bool_opt() {
                    Scalar::primitive(if b.value()? { rows } else { 0 }, Nullable)
                } else if dt.is_signed_int() {
                    let v = value.as_primitive_opt()?.as_::<i64>()?;
                    Scalar::primitive(
                        i64::try_from(i128::from(v) * i128::from(rows)).ok()?,
                        Nullable,
                    )
                } else if dt.is_unsigned_int() {
                    let v = value.as_primitive_opt()?.as_::<u64>()?;
                    match v.checked_mul(rows) {
                        Some(total) => Scalar::primitive(total, Nullable),
                        None if matches!(kind, SumKind::Nullable { .. }) => return None,
                        None => Scalar::null(out.as_nullable()),
                    }
                } else {
                    return None;
                };
                if matches!(kind, SumKind::SumV2 { .. }) {
                    SumV2::partial_from_sum(total, false).ok()
                } else {
                    Some(total)
                }
            }
        }
    }

    fn attained(&self, max: bool, rows: u64) -> Option<&Scalar> {
        match max {
            true if self.max_exact => Some(&self.upper.as_ref()?.0),
            false if self.min_exact => self.min.as_ref(),
            _ => self.constant(rows),
        }
    }

    // A stored zero alone cannot distinguish all-null input from cancellation.
    fn witness(&self, rows: u64, sum: &Scalar) -> bool {
        self.null_count.is_some_and(|n| n < rows)
            || self.attained(false, rows).is_some()
            || self.attained(true, rows).is_some()
            || sum.is_zero() == Some(false)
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
            && self.witness(rows, sum)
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
                row_bound
                    <= 10u64.saturating_pow(u32::from(out.precision().checked_sub(d.precision())?))
            }
            (DType::Bool(_), _) => true,
            _ => false,
        })
    }
}
