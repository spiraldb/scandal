//! Stage 1 query compilation and symbolic stat pruning.

pub mod blueprint;
pub mod conjunct;
pub mod dict_pushdown;
pub mod fn_props;
pub mod mask;
pub mod stats_expr;

pub use blueprint::{AggFloatOrder, AggKind, Blueprint, SumEmpty, SumNanPolicy, SumOverflow};
pub use conjunct::{CompareMode, CompareOp, ConjunctSplitter, CustomPredicateEval, PredicateExpr};
pub use dict_pushdown::{DictPushdownCompiler, DictPushdownEligibility, IneligibleReason};
pub use fn_props::{AggregateFnProperties, CustomAggAccumulator, ScalarFnProperties};
pub use mask::QueryMasks;
pub use stats_expr::{CompiledConjunct, FalsifyExpr, SatisfyExpr, ZoneStats};

#[cfg(test)]
mod tests {
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::Scalar;

    use crate::plan::{ColMask, FieldId, RowSpace};

    use super::{
        AggFloatOrder, AggKind, Blueprint, CompareMode, CompareOp, DictPushdownCompiler,
        DictPushdownEligibility, FalsifyExpr, IneligibleReason, PredicateExpr, SatisfyExpr,
        SumEmpty, SumNanPolicy, SumOverflow, ZoneStats,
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
        let bp_extremal = Blueprint::compile(
            None,
            ColMask::from_indices(vec![]),
            vec![
                AggKind::Min {
                    col: FieldId(3),
                    order: AggFloatOrder::SkipNaN,
                },
                AggKind::Max {
                    col: FieldId(3),
                    order: AggFloatOrder::SkipNaN,
                },
            ],
            RowSpace::Dense,
        );
        assert!(bp_extremal.masks.total_cols.contains(FieldId(3)));
        assert_eq!(bp_extremal.extremal_self_prune_col, Some(FieldId(3)));

        let bp_mixed = Blueprint::compile(
            None,
            ColMask::from_indices(vec![]),
            vec![
                AggKind::Min {
                    col: FieldId(3),
                    order: AggFloatOrder::SkipNaN,
                },
                AggKind::Sum {
                    col: FieldId(4),
                    accum_type: DType::Primitive(PType::I64, Nullability::Nullable),
                    overflow: SumOverflow::Checked,
                    empty: SumEmpty::Null,
                    nan_policy: SumNanPolicy::Propagate,
                },
            ],
            RowSpace::Dense,
        );
        assert!(bp_mixed.masks.total_cols.contains(FieldId(3)));
        assert!(bp_mixed.masks.total_cols.contains(FieldId(4)));
        assert_eq!(bp_mixed.extremal_self_prune_col, None);
    }
}
