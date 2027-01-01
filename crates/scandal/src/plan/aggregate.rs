use crate::plan::{AggregateFnVTableExt, ScalarFnVTableExt};
use crate::plan::{BoundFieldExt, CanonicalFloatExtremum, FieldOrdinal, TotalOrderFloatExtremum};
use vortex_array::aggregate_fn::combined::{BinaryCombined, Combined, CombinedOptions};
use vortex_array::aggregate_fn::fns::count::Count;
use vortex_array::aggregate_fn::fns::max::Max;
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::aggregate_fn::fns::min::Min;
use vortex_array::aggregate_fn::fns::nan_count::NanCount;
use vortex_array::aggregate_fn::fns::null_count::NullCount;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::aggregate_fn::{AggregateFnRef, NumericalAggregateOpts};
use vortex_array::dtype::{DType, DecimalDType, Field, FieldMask, FieldPath, Nullability, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::get_item::GetItem;
use vortex_error::{VortexResult, vortex_bail};

/// A bound aggregate. Each partial represents exactly the rows supplied to it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AggRequest {
    /// `None` for row-count (`COUNT(*)` — 0-I/O fast path);
    /// `Some(BoundExpression)` for column or arbitrary scalar-expression aggregates (e.g. `a * (1 - b)`).
    input: Option<BoundExpression>,
    /// Any Vortex built-in or host custom `AggregateFnVTable`.
    func: AggregateFnRef,
    float_reassociation: bool,
    children: Option<Box<[AggregateFnRef; 2]>>,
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
            float_reassociation: false,
            children: None,
            func: Count.bind(NumericalAggregateOpts::default()),
        }
    }

    /// Constructs an aggregate over a bound `GetItem` chain `path` rooted at `root_dtype`.
    pub fn column(
        root_dtype: &DType,
        path: &FieldPath,
        func: AggregateFnRef,
    ) -> VortexResult<Self> {
        super::fields::check_names(root_dtype)?;
        let mut expr = BoundExpression::new_root(root_dtype.clone());
        for (depth, part) in path.parts().iter().enumerate() {
            if depth != 0 {
                super::fields::check_names(expr.dtype())?;
            }
            let Field::Name(name) = part else {
                vortex_bail!("AggRequest::column expects struct field names, got {path}");
            };
            expr = BoundExpression::try_new(GetItem.bind(name.clone()), [expr])?;
        }
        Ok(Self::expr(expr, func))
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
        Self::expr(BoundExpression::new_root(col_dtype), func)
    }

    /// Constructs an aggregate over an arbitrary pre-bound scalar expression (e.g. `a * (1 - b)`).
    #[must_use]
    pub const fn expr(input: BoundExpression, func: AggregateFnRef) -> Self {
        Self {
            input: Some(input),
            float_reassociation: false,
            children: None,
            func,
        }
    }

    /// Bind a binary aggregate while retaining its children for state sharing.
    /// Built-in Mean is also recognized through `expr`. Custom binary aggregates
    /// must use this typed Rust constructor for decomposition. Their children
    /// are not serialized, and custom functions are not registered by the C API.
    #[must_use]
    pub fn combined<T: BinaryCombined>(
        input: BoundExpression,
        combined: T,
        options: CombinedOptions<T>,
    ) -> Self {
        let children = [
            combined.left().bind(options.0.clone()),
            combined.right().bind(options.1.clone()),
        ];
        let mut request = Self::expr(input, Combined(combined).bind(options));
        if !request.func.is::<Combined<Mean>>() {
            request.children = Some(Box::new(children));
        }
        request
    }

    pub(crate) fn components(&self) -> Option<[Self; 2]> {
        let input = self.input()?;
        let funcs = if let Some(children) = &self.children {
            (**children).clone()
        } else {
            let options = self.func.as_opt::<Combined<Mean>>()?;
            [Sum.bind(options.0), Count.bind(options.1)]
        };
        Some(funcs.map(|func| {
            let child = Self::expr(input.clone(), func);
            if self.allows_float_reassociation() {
                child.with_float_reassociation()
            } else {
                child
            }
        }))
    }

    /// Returns `true` iff this request is `COUNT(*)` (`self.input.is_none()`).
    #[inline]
    #[must_use]
    pub const fn is_row_count(&self) -> bool {
        self.input.is_none()
    }

    /// The Vortex function owns the partial type and arithmetic. This describes
    /// the operations ScanDAL can specialize without evaluating that function.
    pub(crate) fn reduction(&self) -> Reduction {
        let f = self.func();
        if self.is_row_count() {
            Reduction::Rows
        } else if let Some(opts) = f.as_opt::<Count>() {
            Reduction::Count {
                skip_nans: opts.skip_nans,
            }
        } else if f.is::<NullCount>() {
            Reduction::Nulls
        } else if f.is::<NanCount>() {
            Reduction::Nans
        } else if let Some(opts) = f.as_opt::<Min>().or_else(|| f.as_opt::<Max>()) {
            Reduction::Extremum {
                max: f.is::<Max>(),
                order: if opts.skip_nans {
                    NanPolicy::Skip
                } else {
                    NanPolicy::Propagate
                },
            }
        } else if let Some(opts) = f
            .as_opt::<TotalOrderFloatExtremum>()
            .or_else(|| f.as_opt::<CanonicalFloatExtremum>())
        {
            Reduction::Extremum {
                max: opts.is_max,
                order: NanPolicy::Ordered {
                    width: if opts.is_f32 { PType::F32 } else { PType::F64 },
                    canonical: f.is::<CanonicalFloatExtremum>(),
                },
            }
        } else if let Some(width) = f.as_opt::<super::IntegerSum>() {
            match width {
                super::SumWidth::Wrapping => Reduction::Wrapping,
                super::SumWidth::Wide => Reduction::Sum(SumKind::Wide),
            }
        } else if let Some(opts) = f.as_opt::<Sum>() {
            Reduction::Sum(SumKind::Legacy {
                skip_nans: opts.skip_nans,
            })
        } else if let Some(opts) = f.as_opt::<SumV2>() {
            Reduction::Sum(SumKind::SumV2 {
                skip_nans: opts.skip_nans,
            })
        } else if let Some(opts) = f.as_opt::<super::NullableSum>() {
            Reduction::Sum(SumKind::Nullable {
                skip_nans: opts.skip_nans,
            })
        } else if let Some(opts) = f.as_opt::<Combined<Mean>>() {
            Reduction::Sum(SumKind::Mean {
                skip_nans: opts.0.skip_nans,
                skip_count_nans: opts.1.skip_nans,
            })
        } else {
            Reduction::Other
        }
    }

    /// Accept rounding differences from regrouping floating-point sums and means.
    /// Other reductions retain their existing arithmetic and ordering requirements.
    #[must_use]
    pub fn with_float_reassociation(mut self) -> Self {
        self.float_reassociation = self.is_floating_sum();
        self
    }

    /// Whether the host opted this floating-point sum or mean into regrouping.
    #[must_use]
    pub fn allows_float_reassociation(&self) -> bool {
        self.float_reassociation
    }

    pub(crate) fn with_input(&self, input: BoundExpression) -> Self {
        let mut request = self.clone();
        request.input = Some(input);
        if self.allows_float_reassociation() {
            request.with_float_reassociation()
        } else {
            request
        }
    }

    fn floating_sum_kind(&self) -> Option<SumKind> {
        if !self.input()?.dtype().is_float() {
            return None;
        }
        match self.reduction() {
            Reduction::Sum(SumKind::Wide) => None,
            Reduction::Sum(kind) => Some(kind),
            _ => None,
        }
    }

    /// A subtotal cannot be appended to an unknown floating-point prefix.
    pub(crate) fn strict_float_sum(&self) -> Option<SumKind> {
        if self.allows_float_reassociation() {
            return None;
        }
        self.floating_sum_kind()
    }

    /// Whether this reduction sums floating-point inputs, including for a mean.
    pub fn is_floating_sum(&self) -> bool {
        self.floating_sum_kind().is_some()
            || self.children.as_ref().is_some_and(|children| {
                children.iter().any(|func| {
                    Self::expr(self.input().unwrap().clone(), func.clone())
                        .floating_sum_kind()
                        .is_some()
                })
            })
    }

    /// Every prefix fits, even for a bag of u64::MAX rows. Decimal widening
    /// may be capped at the maximum precision.
    pub(crate) fn exact_sum(&self, kind: SumKind) -> bool {
        let dt = self.input().unwrap().dtype();
        matches!(kind, SumKind::Wide)
            || dt.is_unsigned_int()
            // Each true contributes one, so every subset fits the u64 SUM state.
            || (dt.is_boolean() && matches!(kind, SumKind::SumV2 { .. }))
            || matches!(kind, SumKind::Nullable { .. })
                && dt.as_decimal_opt().is_some_and(|input| {
                    self.partial_dtype().is_some_and(|state| {
                        state
                            .as_decimal_opt()
                            .is_some_and(|d| super::NullableSum::covers(*input, *d))
                    })
                })
    }

    pub fn permits_reordered_partials(&self) -> bool {
        match self.reduction() {
            Reduction::Other => self
                .components()
                .is_some_and(|children| children.iter().all(Self::permits_reordered_partials)),
            Reduction::Sum(kind) => {
                self.allows_float_reassociation()
                    || !matches!(kind, SumKind::Mean { .. }) && self.exact_sum(kind)
            }
            _ => true,
        }
    }

    /// Even adjacent partials can hide transient overflow or change rounding.
    pub(crate) fn permits_concatenated_partials(&self) -> bool {
        match self.reduction() {
            Reduction::Sum(kind) => self.allows_float_reassociation() || self.exact_sum(kind),
            Reduction::Other if let Some(children) = self.components() => {
                children.iter().all(Self::permits_concatenated_partials)
            }
            _ => self.partial_dtype().is_some(),
        }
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
        crate::fields::ScanMasks::referenced_field_masks(expr)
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
    pub(crate) fn decimal_sum_fits(input: DecimalDType, output: DecimalDType, rows: u64) -> bool {
        output
            .precision()
            .checked_sub(input.precision())
            .is_some_and(|extra| rows <= 10u64.saturating_pow(u32::from(extra)))
    }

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

/// A specialization is optional. Other functions use their bound accumulator.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Reduction {
    Rows,
    Count { skip_nans: bool },
    Nulls,
    Nans,
    Extremum { max: bool, order: NanPolicy },
    Wrapping,
    Sum(SumKind),
    Other,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum NanPolicy {
    Skip,
    Propagate,
    Ordered { width: PType, canonical: bool },
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum SumKind {
    Legacy {
        skip_nans: bool,
    },
    Nullable {
        skip_nans: bool,
    },
    Wide,
    SumV2 {
        skip_nans: bool,
    },
    Mean {
        skip_nans: bool,
        skip_count_nans: bool,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::condition::Zone;
    use crate::plan::NullableSum;
    use vortex_array::ExecutionCtx;
    use vortex_array::aggregate_fn::EmptyOptions;
    use vortex_array::aggregate_fn::combined::PairOptions;
    use vortex_array::aggregate_fn::fns::first::First;
    use vortex_array::dtype::{DecimalDType, Nullability::Nullable};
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

    #[test]
    fn boolean_sum_merges_without_host_permission() -> VortexResult<()> {
        let sum = SumV2.bind(NumericalAggregateOpts::default());
        for nullability in [Nullable, Nullability::NonNullable] {
            let request = AggRequest::root(DType::Bool(nullability), sum.clone());
            assert!(request.permits_concatenated_partials());
            crate::kernel::AccumulatorSet::new(&[request], |_| false)?;
        }
        let checked = AggRequest::root(DType::Primitive(PType::I64, Nullable), sum);
        assert!(crate::kernel::AccumulatorSet::new(&[checked], |_| false).is_err());
        Ok(())
    }

    #[test]
    fn float_reassociation_leaves_other_reductions_unchanged() {
        let float = DType::Primitive(PType::F32, Nullable);
        let decimal = DType::Decimal(DecimalDType::new(38, 2), Nullable);
        let opts = NumericalAggregateOpts::default();
        for req in [
            AggRequest::root(DType::Primitive(PType::I64, Nullable), SumV2.bind(opts)),
            AggRequest::root(decimal, NullableSum.bind(opts)),
            AggRequest::root(float.clone(), First.bind(EmptyOptions)),
            AggRequest::root(float, Max.bind(opts)),
            AggRequest::row_count(),
        ] {
            assert_eq!(req.clone().with_float_reassociation(), req);
        }
    }
}
