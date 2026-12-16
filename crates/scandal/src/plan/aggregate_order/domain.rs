//! Root-domain arithmetic proofs for reductions over arbitrary subsets.

use vortex_array::aggregate_fn::combined::Combined;
use vortex_array::aggregate_fn::fns::mean::Mean;
use vortex_array::aggregate_fn::fns::sum::Sum;
use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
use vortex_array::dtype::{DType, PType};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar_fn::builtin::cast::Cast;

use crate::plan::AggRequest;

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

    /// `row_count` must bound the number of physical inputs to any one
    /// accumulator. Optional extrema must cover the same domain, including
    /// every non-null value of the requested integer expression.
    pub(crate) fn permits_permutation_in(
        &self,
        row_count: u64,
        bounds: impl FnOnce(&BoundExpression) -> Option<(i64, i64)>,
    ) -> bool {
        // Mean combines Sum and Count, dividing only after both have merged.
        // SumV2 additionally tracks emptiness and overflow.
        if !(self.func().is::<Sum>()
            || self.func().is::<SumV2>()
            || self.func().is::<Combined<Mean>>())
        {
            return false;
        }
        let Some(input) = self.input() else {
            return false;
        };
        let (source, lower, upper) = match input.dtype() {
            DType::Primitive(p, _) if p.is_signed_int() => {
                if Self::integer_sum_fits(*p, row_count) {
                    return true;
                }
                (input, i64::MIN, i64::MAX)
            }
            DType::Primitive(PType::F64, _) if input.is::<Cast>() => {
                let child = input.child(0);
                if child.dtype().is_nullable() && !input.dtype().is_nullable() {
                    return false;
                }
                // All integers in this closed interval are exactly representable.
                // Require that of the cast itself and every intermediate sum.
                const EXACT: i64 = 1 << f64::MANTISSA_DIGITS;
                if let DType::Primitive(p, _) = child.dtype()
                    && covers_type(*p, row_count, -i128::from(EXACT), i128::from(EXACT))
                {
                    return true;
                }
                (child, -EXACT, EXACT)
            }
            _ => return false,
        };
        let DType::Primitive(ptype, _) = source.dtype() else {
            return false;
        };
        if !ptype.is_int() {
            return false;
        }

        // Any subset (including a SIMD lane or a group) contains at most
        // row_count values. Divide toward zero to avoid overflowing even
        // for u64 inputs, and never rely on opposite signs cancelling.
        let rows = i128::from(row_count.max(1));
        let fits = |lo: i128, hi: i128| {
            lo <= hi && lo >= i128::from(lower) / rows && hi <= i128::from(upper) / rows
        };
        bounds(source).is_some_and(|(lo, hi)| fits(i128::from(lo), i128::from(hi)))
    }
}

#[cfg(test)]
mod tests {
    use vortex_array::aggregate_fn::combined::PairOptions;
    use vortex_array::aggregate_fn::fns::first::First;
    use vortex_array::aggregate_fn::{AggregateFnVTableExt, EmptyOptions, NumericalAggregateOpts};
    use vortex_array::dtype::Nullability::Nullable;
    use vortex_array::scalar_fn::ScalarFnVTableExt;

    use super::*;

    fn cast_to_double(ptype: PType) -> BoundExpression {
        BoundExpression::try_new(
            Cast.bind(DType::Primitive(PType::F64, Nullable)),
            [BoundExpression::new_root(DType::Primitive(ptype, Nullable))],
        )
        .unwrap()
    }

    #[test]
    fn unsigned_sum_checks_the_whole_merge_domain() {
        for p in [PType::U8, PType::U16, PType::U32, PType::U64] {
            let limit = u64::MAX / p.max_value_as_u64();
            assert!(AggRequest::integer_sum_fits(p, limit));
            assert!(!AggRequest::integer_sum_fits(p, limit + 1));
        }
        assert!(!AggRequest::integer_sum_fits(PType::F64, 1));
    }

    #[test]
    fn signed_type_limits_precede_metadata_lookup() {
        let opts = NumericalAggregateOpts::default();
        for func in [
            Sum.bind(opts),
            SumV2.bind(opts),
            Mean::combined().bind(PairOptions(opts, opts)),
        ] {
            for (ptype, limit) in [
                (PType::I8, 1_u64 << 56),
                (PType::I16, 1 << 48),
                (PType::I32, 1 << 32),
                (PType::I64, 1),
            ] {
                let req = AggRequest::root(DType::Primitive(ptype, Nullable), func.clone());
                assert!(req.permits_permutation_in(limit, |_| panic!("unexpected lookup")));
                assert!(!req.permits_permutation_in(limit + 1, |_| None));
                assert!(req.permits_permutation_in(limit + 1, |_| Some((-1, 1))));
            }
        }
    }

    #[test]
    fn extrema_match_checked_prefixes_for_every_short_endpoint_sequence() {
        let req = AggRequest::root(
            DType::Primitive(PType::I64, Nullable),
            SumV2.bind(NumericalAggregateOpts::default()),
        );
        for rows in 1..=6 {
            for (lo, hi) in [
                (i64::MIN, i64::MAX),
                (i64::MIN / rows, i64::MAX / rows),
                (i64::MIN / rows, (i64::MAX / rows).saturating_add(1)),
                ((i64::MIN / rows).saturating_sub(1), 1),
            ] {
                let safe = (0..1 << rows).all(|bits| {
                    (0..rows)
                        .try_fold(0_i64, |acc, bit| {
                            acc.checked_add(if bits & (1 << bit) == 0 { lo } else { hi })
                        })
                        .is_some()
                });
                assert_eq!(
                    req.permits_permutation_in(rows as u64, |_| Some((lo, hi))),
                    safe
                );
            }
        }
        assert!(!req.permits_permutation_in(2, |_| Some((1, -1))));
        assert!(!req.permits_permutation_in(u64::MAX, |_| Some((-1, 0))));
    }

    #[test]
    fn double_cast_requires_exact_integer_prefixes_and_pre_cast_bounds() {
        let opts = NumericalAggregateOpts::default();
        let req = AggRequest::expr(cast_to_double(PType::I64), Sum.bind(opts));
        let limit = 1_i64 << 52;
        assert!(req.permits_permutation_in(2, |source| {
            assert!(source.is_root());
            assert_eq!(source.dtype(), &DType::Primitive(PType::I64, Nullable));
            Some((-limit, limit))
        }));
        assert!(!req.permits_permutation_in(2, |_| Some((-limit, limit + 1))));
        assert!(!req.permits_permutation_in(2, |_| Some((-limit - 1, limit))));
        let narrow = AggRequest::expr(cast_to_double(PType::I32), Sum.bind(opts));
        assert!(narrow.permits_permutation_in(1 << 22, |_| panic!("unexpected lookup")));
        assert!(!narrow.permits_permutation_in((1 << 22) + 1, |_| None));
        let wide = AggRequest::expr(cast_to_double(PType::U64), Sum.bind(opts));
        assert!(!wide.permits_permutation_in(u64::MAX, |_| None));
    }

    #[test]
    fn extrema_cannot_prove_float_integrality_or_order_independence_of_first() {
        let opts = NumericalAggregateOpts::default();
        for req in [
            AggRequest::expr(cast_to_double(PType::F32), Sum.bind(opts)),
            AggRequest::root(DType::Primitive(PType::F64, Nullable), SumV2.bind(opts)),
            AggRequest::root(
                DType::Primitive(PType::I8, Nullable),
                First.bind(EmptyOptions),
            ),
        ] {
            assert!(!req.permits_permutation_in(2, |_| panic!("irrelevant bounds")));
        }
    }
}
