//! Stage 1 query compilation and symbolic stat pruning.

pub mod blueprint;
pub mod conjunct;
pub mod dict_pushdown;
pub mod fn_props;
pub mod mask;
pub mod stats_expr;

pub use blueprint::{AggFloatOrder, Blueprint, SumEmpty, SumNanPolicy, SumOverflow};
pub use conjunct::{CompareMode, CompareOp, ConjunctSplitter, CustomPredicateEval, PredicateExpr};
pub use dict_pushdown::{DictPushdownCompiler, DictPushdownEligibility, IneligibleReason};
pub use fn_props::ScalarFnProperties;
pub use mask::QueryMasks;
pub use stats_expr::{CompiledConjunct, FalsifyExpr, SatisfyExpr, ZoneStats};

#[cfg(test)]
mod tests {
    use vortex_array::aggregate_fn::AggregateFnVTableExt;
    use vortex_array::aggregate_fn::NumericalAggregateOpts;
    use vortex_array::aggregate_fn::fns::max::Max;
    use vortex_array::aggregate_fn::fns::min::Min;
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::Scalar;

    use crate::plan::{AggRequest, FieldId};

    use super::{
        Blueprint, CompareMode, CompareOp, DictPushdownCompiler, DictPushdownEligibility,
        FalsifyExpr, IneligibleReason, PredicateExpr, SatisfyExpr, ZoneStats,
    };

    #[test]
    fn float_falsify_f32_nan_and_signed_zero_soundness() {
        let pred = PredicateExpr::Compare {
            op: CompareOp::Eq,
            mode: CompareMode::Float,
            col: FieldId(0),
            lit: Scalar::from(0.0_f32),
        };
        let falsify = FalsifyExpr::compile(&pred);

        // f32::NAN in min/max must NEVER falsify
        let st_nan = ZoneStats {
            min: Some(Scalar::from(f32::NAN)),
            max: Some(Scalar::from(5.0_f32)),
            null_count: Some(0),
            nan_count: None,
            is_exact: true,
        };
        assert!(!falsify.eval(&|_| Some(&st_nan)));

        // f32::NAN literal must NEVER falsify
        let nan_lit = FalsifyExpr::compile(&PredicateExpr::Compare {
            op: CompareOp::Eq,
            mode: CompareMode::Float,
            col: FieldId(0),
            lit: Scalar::from(f32::NAN),
        });
        let st_clean = ZoneStats {
            min: Some(Scalar::from(1.0_f32)),
            max: Some(Scalar::from(5.0_f32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        };
        assert!(!nan_lit.eval(&|_| Some(&st_clean)));

        // f32 +0.0 min widens to -0.0 so Eq(+0.0) does NOT falsify
        let st_pos_zero = ZoneStats {
            min: Some(Scalar::from(0.0_f32)),
            max: Some(Scalar::from(5.0_f32)),
            null_count: Some(0),
            nan_count: None,
            is_exact: true,
        };
        assert!(!falsify.eval(&|_| Some(&st_pos_zero)));

        // f32 [1.0, 5.0] falsifies Eq(0.0) without nan_count
        assert!(falsify.eval(&|_| Some(&st_clean)));
    }

    #[test]
    fn satisfy_float_signed_zero_and_falsify_truncated_neq() {
        // x != +0.0 (CompareMode::Float) on a zone of -0.0 must NOT be satisfied!
        let satisfy = SatisfyExpr::compile(&PredicateExpr::Compare {
            op: CompareOp::NotEq,
            mode: CompareMode::Float,
            col: FieldId(0),
            lit: Scalar::from(0.0_f32),
        });
        let st_neg_zero = ZoneStats {
            min: Some(Scalar::from(-0.0_f32)),
            max: Some(Scalar::from(-0.0_f32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        };
        assert!(!satisfy.eval(&|_| Some(&st_neg_zero)));

        // NotEq on truncated (is_exact: false) bounds must NOT falsify!
        let falsify_neq = FalsifyExpr::compile(&PredicateExpr::Compare {
            op: CompareOp::NotEq,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from("aaa"),
        });
        let st_truncated = ZoneStats {
            min: Some(Scalar::from("aaa")),
            max: Some(Scalar::from("aaa")),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: false,
        };
        assert!(!falsify_neq.eval(&|_| Some(&st_truncated)));
    }

    #[test]
    fn dict_pushdown_rejects_literal_inside_or_and_not() {
        let cmp = PredicateExpr::Compare {
            op: CompareOp::Eq,
            mode: CompareMode::TotalOrder,
            col: FieldId(0),
            lit: Scalar::from(5_i64),
        };
        let or_lit = PredicateExpr::Or(
            Box::new(PredicateExpr::Literal(true)),
            Box::new(cmp.clone()),
        );
        assert_eq!(
            DictPushdownCompiler::check(&or_lit),
            DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict)
        );

        let not_and_lit = PredicateExpr::Not(Box::new(PredicateExpr::And(vec![
            PredicateExpr::Literal(false),
            cmp,
        ])));
        assert_eq!(
            DictPushdownCompiler::check(&not_and_lit),
            DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict)
        );
    }

    #[test]
    fn blueprint_folds_aggregate_cols_and_computes_extremal_self_prune() {
        let i64_dt = DType::Primitive(PType::I64, Nullability::Nullable);
        let root_dt = DType::struct_(
            [
                ("c0", i64_dt.clone()),
                ("c1", i64_dt.clone()),
                ("c2", i64_dt.clone()),
                ("c3", i64_dt.clone()),
                ("c4", i64_dt),
            ],
            Nullability::NonNullable,
        );
        let min_req = AggRequest::top_field(
            &root_dt,
            FieldId(3),
            Min.bind(NumericalAggregateOpts::default()),
        )
        .expect("min req");
        let max_req = AggRequest::top_field(
            &root_dt,
            FieldId(3),
            Max.bind(NumericalAggregateOpts::default()),
        )
        .expect("max req");
        let bp_extremal = Blueprint::compile_aggregates(None, vec![min_req.clone(), max_req]);
        assert!(bp_extremal.masks.total_cols.contains(FieldId(3)));
        assert_eq!(bp_extremal.extremal_self_prune_col, Some(FieldId(3)));

        let sum_req = AggRequest::top_field(
            &root_dt,
            FieldId(4),
            SumV2.bind(NumericalAggregateOpts::default()),
        )
        .expect("sum req");
        let bp_mixed = Blueprint::compile_aggregates(None, vec![min_req, sum_req]);
        assert!(bp_mixed.masks.total_cols.contains(FieldId(3)));
        assert!(bp_mixed.masks.total_cols.contains(FieldId(4)));
        assert_eq!(bp_mixed.extremal_self_prune_col, None);
    }
}
