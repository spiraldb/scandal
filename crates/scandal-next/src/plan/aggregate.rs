use crate::plan::{AggregateFnVTable, AggregateFnVTableExt, ScalarFnVTableExt};
use crate::plan::{BoundFieldExt, FieldOrdinal, TotalOrderFloatExtremum};
use vortex_array::aggregate_fn::combined::Combined;
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnRef, NumericalAggregateOpts};
use vortex_array::dtype::{DType, Field, FieldMask, FieldPath, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::{PValue, Scalar};
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_error::{VortexResult, vortex_bail};

/// Aggregate evaluated by a scan, [`crate::plan::LazyNode::metadata_query`] or [`crate::plan::ZoneSource::eval_aggregates`].
/// Each partial must represent exactly its input rows. Use [`crate::plan::ValueBound`] for conservative bounds.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AggRequest {
    /// `None` for row-count (`COUNT(*)` — 0-I/O fast path);
    /// `Some(BoundExpression)` for column or arbitrary scalar-expression aggregates (e.g. `a * (1 - b)`).
    input: Option<BoundExpression>,
    /// Any Vortex built-in or host custom `AggregateFnVTable`.
    func: AggregateFnRef,
}

impl AggRequest {
    /// The bound expression, absent only for COUNT(*).
    #[must_use]
    pub const fn input(&self) -> Option<&BoundExpression> {
        self.input.as_ref()
    }

    /// The bound aggregate, including Count for COUNT(*).
    #[must_use]
    pub const fn func(&self) -> &AggregateFnRef {
        &self.func
    }

    /// Constructs a 0-I/O `COUNT(*)` row-count aggregate request.
    #[must_use]
    pub fn row_count() -> Self {
        Self {
            input: None,
            func: Count.bind(NumericalAggregateOpts::default()),
        }
    }

    /// Constructs an aggregate over a bound `GetItem` chain `path` rooted at `root_dtype`.
    pub fn column(
        root_dtype: &DType,
        path: &FieldPath,
        func: AggregateFnRef,
    ) -> VortexResult<Self> {
        crate::plan::ColumnSelection::from_paths([path.clone()]).bind(root_dtype)?;
        let mut expr = BoundExpression::new_root(root_dtype.clone());
        for part in path.parts() {
            let Field::Name(name) = part else {
                vortex_bail!("AggRequest::column expects struct field names, got {path}");
            };
            expr = BoundExpression::try_new(GetItem.bind(name.clone()), [expr])?;
        }
        Ok(Self {
            input: Some(expr),
            func,
        })
    }

    /// Constructs an aggregate over top-level `field_ordinal` of `root_dtype` (supporting both `DType::Struct`
    /// and single-column non-struct roots when `field_ordinal == FieldOrdinal(0)`).
    pub fn top_field(
        root_dtype: &DType,
        field_ordinal: FieldOrdinal,
        func: AggregateFnRef,
    ) -> VortexResult<Self> {
        Ok(Self::expr(field_ordinal.bind_input(root_dtype)?, func))
    }

    /// Constructs an aggregate directly over a single-column root `col_dtype`.
    #[must_use]
    pub fn root(col_dtype: DType, func: AggregateFnRef) -> Self {
        Self {
            input: Some(BoundExpression::new_root(col_dtype)),
            func,
        }
    }

    /// Constructs an aggregate over an arbitrary pre-bound scalar expression (e.g. `a * (1 - b)`).
    #[must_use]
    pub const fn expr(input: BoundExpression, func: AggregateFnRef) -> Self {
        Self {
            input: Some(input),
            func,
        }
    }

    /// Returns `true` iff this request is `COUNT(*)` (`self.input.is_none()`).
    #[inline]
    #[must_use]
    pub const fn is_row_count(&self) -> bool {
        self.input.is_none()
    }

    /// Floating sums and means for hosts that allow parallel reduction.
    /// Explicit ordering or compensated summation must be handled at binding.
    #[must_use]
    pub fn is_floating_sum(&self) -> bool {
        (self.is_checked_sum() || self.func.is::<Combined<Mean>>())
            && self
                .input
                .as_ref()
                .is_some_and(|input| input.dtype().is_float())
    }

    pub(crate) fn is_checked_sum(&self) -> bool {
        self.func.is::<Sum>() || self.func.is::<SumV2>() || self.func.is::<super::NullableSum>()
    }

    /// An exact decimal total fits in any order, including every prefix.
    /// At the maximum Vortex precision the widening itself can be capped.
    fn exact_decimal_sum(&self) -> bool {
        const ROW_DIGITS: u8 = u64::MAX.ilog10() as u8 + 1;
        let Some(input) = self.input().and_then(|expr| expr.dtype().as_decimal_opt()) else {
            return false;
        };
        self.func.is::<super::NullableSum>()
            && self.partial_dtype().is_some_and(|state| {
                state
                    .as_decimal_opt()
                    .is_some_and(|d| d.precision() >= input.precision() + ROW_DIGITS)
            })
    }

    /// A partial may precede earlier decoded rows only for functions known
    /// to preserve the result under permutation.
    pub fn permits_reordered_partials(&self) -> bool {
        self.func.is::<Count>()
            || self.func.is::<super::IntegerSum>()
            || self.exact_decimal_sum()
            || self.func.is::<NullCount>()
            || self.func.is::<NanCount>()
            || self.func.is::<Min>()
            || self.func.is::<Max>()
            || self.func.is::<TotalOrderFloatExtremum>()
            // With signed values or decimals an early overflow can be
            // irreversible even when the sum in physical order fits.
            || (self.is_checked_sum() && self.input_dtype().is_unsigned_int())
    }

    /// Vortex partials normally merge in input order. Regrouping even
    /// adjacent inputs can hide a transient overflow or change rounding in
    /// a sum (including the sum inside Mean). Those need a separate proof.
    pub(crate) fn permits_concatenated_partials(&self) -> bool {
        if self.is_checked_sum() || self.func.is::<Combined<Mean>>() {
            return self.exact_decimal_sum() || self.input_dtype().is_unsigned_int();
        }
        self.partial_dtype().is_some()
    }

    /// Input element `DType` fed into `self.func` (`DType::Null` for `COUNT(*)`).
    #[must_use]
    pub fn input_dtype(&self) -> DType {
        self.input
            .as_ref()
            .map_or(DType::Null, |e| e.dtype().clone())
    }

    /// Mergeable state consumed by Vortex accumulators and emitted by grouped
    /// scans. A function without a state type cannot be split across groups.
    #[must_use]
    pub fn partial_dtype(&self) -> Option<DType> {
        match &self.input {
            Some(input) => self.func.state_dtype(input.dtype()),
            None => Some(DType::Primitive(PType::U64, Nullability::NonNullable)),
        }
    }

    /// Output scalar `DType` produced by finalizing this aggregate.
    #[must_use]
    pub fn return_dtype(&self) -> Option<DType> {
        if self.input.is_none() {
            Some(DType::Primitive(PType::U64, Nullability::NonNullable))
        } else {
            self.func.return_dtype(self.input.as_ref()?.dtype())
        }
    }

    /// Extracts `Some(FieldPath)` iff `self.input` is a pure `GetItem` chain from `BoundExpression::Root`
    /// (`FieldPath::root()` when `self.input` is `BoundExpression::Root`), or `None` for `COUNT(*)` and
    /// compound scalar expressions.
    #[must_use]
    pub fn pure_field_path(&self) -> Option<FieldPath> {
        self.input.as_ref()?.pure_field_path()
    }

    /// Extracts the top-level `FieldOrdinal` when `self.input` is a pure column reference (`FieldOrdinal(idx)` on
    /// `DType::Struct`, or `FieldOrdinal(0)` on a non-struct single-column root).
    #[must_use]
    pub fn top_field_ordinal(&self) -> Option<FieldOrdinal> {
        self.input.as_ref()?.top_field_ordinal()
    }

    /// The physical column whose statistics describe this input, if any.
    #[must_use]
    pub fn physical_field(&self, physical: &DType) -> Option<FieldOrdinal> {
        self.input.as_ref()?.physical_field(physical)
    }

    /// Extracts minimal [`FieldMask`]s required to evaluate `self.input` on fallback morsels
    /// (empty for `COUNT(*)`, exact maximal `GetItem`/`Select` paths for column/expression aggregates).
    #[must_use]
    pub fn referenced_field_masks(&self) -> Vec<FieldMask> {
        let Some(expr) = &self.input else {
            return Vec::new();
        };
        crate::compile::ScanMasks::referenced_field_masks(expr)
    }

    /// Synthesizes an exact `partial_dtype` `Scalar` from `(stats, zone_rows, col_dtype)` for built-in
    /// Vortex aggregate functions (`Count`, `NullCount`, `NanCount`, `Min`, `Max`, `Sum`, `SumV2`)
    /// when zone statistics are provably exact (`R8`), returning `None` whenever leaf decode is required.
    #[must_use]
    pub fn try_satisfy_from_zone_stats(
        &self,
        stats: Option<&crate::compile::ZoneStats>,
        zone_rows: u64,
        col_dtype: Option<&DType>,
    ) -> Option<Scalar> {
        if self.input.is_none() {
            return Some(Scalar::primitive(zone_rows, Nullability::NonNullable));
        }
        let _ = self.pure_field_path()?;
        let st = stats?;
        let dt = col_dtype.or_else(|| self.input.as_ref().map(BoundExpression::dtype))?;

        self.column_partial(st, zone_rows, dt)
    }

    /// Options for a stored Vortex sum convertible into this measure.
    #[must_use]
    pub fn stored_sum_options(&self) -> Option<NumericalAggregateOpts> {
        if self.func.is::<super::IntegerSum>() {
            Some(NumericalAggregateOpts::default())
        } else {
            self.func
                .as_opt::<SumV2>()
                .or_else(|| self.func.as_opt::<super::NullableSum>())
                .or_else(|| self.func.as_opt::<Sum>())
                .copied()
        }
    }

    /// Convert an exact, non-overflowed stored sum. Legacy sums use zero
    /// for all-null regions, so SQL aggregates also need a non-null witness.
    #[must_use]
    pub fn partial_from_stored_sum(&self, sum: &Scalar, has_values: bool) -> Option<Scalar> {
        let input = self.input.as_ref()?.dtype();
        let expected = Sum.return_dtype(&self.stored_sum_options()?, input)?;
        if sum.is_null() || !sum.dtype().eq_ignore_nullability(&expected) {
            return None;
        }
        if self.func.is::<Sum>() {
            return Some(sum.clone());
        }
        if let Some(width) = self.func.as_opt::<super::IntegerSum>() {
            super::SumWidth::stored(sum, has_values)?;
            return width.repeated(sum, 1);
        }
        if !has_values {
            return None;
        }
        if self.func.is::<super::NullableSum>() {
            return sum.cast(&self.partial_dtype()?).ok();
        }
        SumV2::partial_from_sum(sum.clone(), false).ok()
    }

    fn column_partial(
        &self,
        st: &crate::compile::ZoneStats,
        zone_rows: u64,
        dt: &DType,
    ) -> Option<Scalar> {
        if let Some(opts) = self.func.as_opt::<Count>() {
            let nc = st.null_count?;
            if nc > zone_rows {
                return None;
            }
            if dt.is_float() && opts.skip_nans {
                let nans = st.nan_count?;
                return Some(Scalar::primitive(
                    zone_rows.saturating_sub(nc).saturating_sub(nans),
                    Nullability::NonNullable,
                ));
            }
            return Some(Scalar::primitive(
                zone_rows.saturating_sub(nc),
                Nullability::NonNullable,
            ));
        }

        if self.func.is::<NullCount>() {
            return st
                .null_count
                .filter(|&nc| nc <= zone_rows)
                .map(|nc| Scalar::primitive(nc, Nullability::NonNullable));
        }

        if self.func.is::<NanCount>() {
            return st
                .nan_count
                .filter(|&nc| nc <= zone_rows)
                .map(|nc| Scalar::primitive(nc, Nullability::NonNullable));
        }

        if let Some(opts) = self.func.as_opt::<Min>() {
            return satisfy_extremum_from_zone_stats(st, zone_rows, dt, opts.skip_nans, false);
        }

        if let Some(opts) = self.func.as_opt::<Max>() {
            return satisfy_extremum_from_zone_stats(st, zone_rows, dt, opts.skip_nans, true);
        }

        if let Some(opts) = self.func.as_opt::<TotalOrderFloatExtremum>() {
            return satisfy_total_order_float_from_zone_stats(st, zone_rows, dt, opts.is_max);
        }

        if let Some(width) = self.func.as_opt::<super::IntegerSum>() {
            let count = zone_rows.checked_sub(st.null_count?)?;
            if count == 0 {
                return Some(Scalar::null(self.func.return_dtype(dt)?));
            }
            let value = st.min.as_ref()?;
            if st.is_exact
                && st.max.as_ref() == Some(value)
                && value.dtype().eq_ignore_nullability(dt)
            {
                return width.repeated(value, count);
            }
            return None;
        }

        if self.func.is::<super::NullableSum>() {
            let dtype = self.partial_dtype()?;
            if st.null_count == Some(zone_rows) {
                return Some(Scalar::null(dtype));
            }
            if st.is_exact_constant() {
                let value = multiply_constant_sum_scalar(st.min.as_ref()?, zone_rows, &dtype)?;
                // A null product signals overflow. Leave it for the checked reducer.
                return (!value.is_null()).then_some(value);
            }
            return None;
        }
        let is_sum_v2 = self.func.is::<SumV2>();
        if let Some(opts) = self
            .func
            .as_opt::<Sum>()
            .or_else(|| self.func.as_opt::<SumV2>())
        {
            let ret_dt = self.func.return_dtype(dt)?;
            if st.null_count == Some(zone_rows) {
                let zero = Scalar::zero_value(&ret_dt.as_nonnullable());
                return if is_sum_v2 {
                    SumV2::partial_from_sum(zero, true).ok()
                } else {
                    Some(zero.into_nullable())
                };
            }
            if !opts.skip_nans && dt.is_float() && st.nan_count.is_some_and(|n| n > 0) {
                let nan_s = Scalar::primitive(f64::NAN, Nullability::Nullable);
                return if is_sum_v2 {
                    SumV2::partial_from_sum(nan_s, false).ok()
                } else {
                    Some(nan_s)
                };
            }
            if st.is_exact_constant() {
                let val = st.min.as_ref()?;
                let prod = multiply_constant_sum_scalar(val, zone_rows, &ret_dt)?;
                return if is_sum_v2 {
                    SumV2::partial_from_sum(prod, zone_rows == 0).ok()
                } else {
                    Some(prod)
                };
            }
        }

        None
    }
}

fn satisfy_extremum_from_zone_stats(
    st: &crate::compile::ZoneStats,
    zone_rows: u64,
    dt: &DType,
    skip_nans: bool,
    is_max: bool,
) -> Option<Scalar> {
    let nullable_dt = dt.as_nullable();
    if st.null_count == Some(zone_rows) {
        return Some(Scalar::null(nullable_dt));
    }
    if dt.is_float() {
        if !skip_nans {
            if st.nan_count.is_some_and(|n| n > 0) {
                return match dt {
                    DType::Primitive(PType::F32, _) => {
                        Some(Scalar::primitive(f32::NAN, Nullability::Nullable))
                    }
                    DType::Primitive(PType::F64, _) => {
                        Some(Scalar::primitive(f64::NAN, Nullability::Nullable))
                    }
                    _ => None,
                };
            }
            if st.nan_count != Some(0) {
                return None;
            }
        } else if st
            .null_count
            .zip(st.nan_count)
            .is_some_and(|(nc, nans)| nc.saturating_add(nans) == zone_rows)
        {
            return Some(Scalar::null(nullable_dt));
        }
    }
    if !st.is_exact {
        return None;
    }
    let bound = if is_max {
        st.max.as_ref()?
    } else {
        st.min.as_ref()?
    };
    if dt.is_float() && is_float_zero_scalar(bound) {
        return None;
    }
    let nullable_bound = bound.clone().into_nullable();
    if nullable_bound.dtype() == &nullable_dt {
        Some(nullable_bound)
    } else {
        nullable_bound.cast(&nullable_dt).ok()
    }
}

fn is_float_zero_scalar(s: &Scalar) -> bool {
    let Some(prim) = s.as_primitive_opt() else {
        return false;
    };
    match prim.pvalue() {
        Some(PValue::F16(v)) => v.to_f32() == 0.0,
        Some(PValue::F32(v)) => v == 0.0,
        Some(PValue::F64(v)) => v == 0.0,
        _ => false,
    }
}

fn satisfy_total_order_float_from_zone_stats(
    st: &crate::compile::ZoneStats,
    zone_rows: u64,
    dt: &DType,
    is_max: bool,
) -> Option<Scalar> {
    let nullable_dt = dt.as_nullable();
    if st.null_count == Some(zone_rows) {
        return Some(Scalar::null(nullable_dt));
    }
    if !st.is_exact || st.nan_count != Some(0) {
        return None;
    }
    let bound = if is_max {
        st.max.as_ref()?
    } else {
        st.min.as_ref()?
    };
    if is_float_zero_scalar(bound) {
        return None;
    }
    let nullable_bound = bound.clone().into_nullable();
    if nullable_bound.dtype() == &nullable_dt {
        Some(nullable_bound)
    } else {
        nullable_bound.cast(&nullable_dt).ok()
    }
}

fn multiply_constant_sum_scalar(val: &Scalar, count: u64, return_dtype: &DType) -> Option<Scalar> {
    if count == 0 {
        return Some(Scalar::zero_value(&return_dtype.as_nonnullable()).into_nullable());
    }
    if let Some(b) = val.as_bool_opt() {
        let v = if b.value()? { count } else { 0 };
        return Some(Scalar::primitive(v, Nullability::Nullable));
    }
    let prim = val.as_primitive_opt()?;
    let pv = prim.pvalue()?;
    match return_dtype {
        DType::Primitive(PType::I64, _) => {
            let vi: i128 = match pv {
                PValue::I8(v) => i128::from(v),
                PValue::I16(v) => i128::from(v),
                PValue::I32(v) => i128::from(v),
                PValue::I64(v) => i128::from(v),
                _ => return None,
            };
            let prod = vi.checked_mul(i128::from(count));
            match prod.and_then(|p| i64::try_from(p).ok()) {
                Some(sum64) => Some(Scalar::primitive(sum64, Nullability::Nullable)),
                None => Some(Scalar::null(return_dtype.as_nullable())),
            }
        }
        DType::Primitive(PType::U64, _) => {
            let vu: u128 = match pv {
                PValue::U8(v) => u128::from(v),
                PValue::U16(v) => u128::from(v),
                PValue::U32(v) => u128::from(v),
                PValue::U64(v) => u128::from(v),
                _ => return None,
            };
            let prod = vu.checked_mul(u128::from(count));
            match prod.and_then(|p| u64::try_from(p).ok()) {
                Some(sum64) => Some(Scalar::primitive(sum64, Nullability::Nullable)),
                None => Some(Scalar::null(return_dtype.as_nullable())),
            }
        }
        DType::Primitive(PType::F64, _) => {
            #[allow(clippy::cast_precision_loss)]
            let vf = match pv {
                PValue::F16(v) => f64::from(v.to_f32()),
                PValue::F32(v) => f64::from(v),
                PValue::F64(v) => v,
                _ => return None,
            };
            #[allow(clippy::cast_precision_loss)]
            let prod = vf * (count as f64);
            Some(Scalar::primitive(prod, Nullability::Nullable))
        }
        _ => None,
    }
}

/// Test the entire type range against the accumulator limits. Divide
/// toward zero so even a u64 row count and u64 value cannot overflow.
fn covers_type(ptype: PType, row_count: u64, lower: i128, upper: i128) -> bool {
    if !ptype.is_int() {
        return false;
    }
    let max = i128::from(ptype.max_value_as_u64());
    let min = if ptype.is_signed_int() { -max - 1 } else { 0 };
    let rows = i128::from(row_count.max(1));
    min >= lower / rows && max <= upper / rows
}

impl AggRequest {
    /// Can Vortex's integer SUM represent every subset of this many inputs?
    /// Hosts merging states across scans must supply a bound for the entire
    /// merge domain, including all files and repeated occurrences.
    #[must_use]
    pub fn integer_sum_fits(ptype: PType, row_count: u64) -> bool {
        if ptype.is_signed_int() {
            covers_type(ptype, row_count, i128::from(i64::MIN), i128::from(i64::MAX))
        } else {
            covers_type(ptype, row_count, 0, i128::from(u64::MAX))
        }
    }
}
