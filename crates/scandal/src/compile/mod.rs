//! Stage 1 request compilation, `BoundExpression` analysis, and vectorized `EvidenceEvaluator`.

pub mod dict_pushdown;
pub mod evidence;
pub mod mask;
pub mod membership;
pub(crate) mod program;
#[cfg(test)]
mod properties;
pub mod stats_expr;

pub use dict_pushdown::{DictPushdownCompiler, DictPushdownEligibility, IneligibleReason};
pub use evidence::EvidenceEvaluator;
pub use mask::{ScanMasks, UnnestMaskSplit, apply_bound_rebound, rebind_bound_expr};
pub use membership::MembershipClause;
pub use program::EqSet;
pub(crate) use program::{CompiledUnnest, ScanProgram};
pub use stats_expr::{CompiledConjunct, DisjunctBranch, DisjunctiveConjunct, ZoneStats};

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures::FutureExt;
    use futures::future::{BoxFuture, ready};
    use vortex_array::aggregate_fn::fns::max::Max;
    use vortex_array::aggregate_fn::fns::min::Min;
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
    use vortex_array::aggregate_fn::{
        AggregateFnRef, AggregateFnVTableExt, NumericalAggregateOpts,
    };
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::scalar::Scalar;
    use vortex_array::scalar_fn::builtin::operators::{
        CompareMode as VxCompareMode, CompareOperator, FloatOrder,
    };
    use vortex_array::{ArrayRef, ExecutionCtx};
    use vortex_error::VortexResult;
    use vortex_expr::{compare_with_mode, eq, lit, not, not_eq, or, root};

    use crate::io::{IoLimits, IoScheduler};
    use crate::plan::{
        AggRequest, BoundExpression, FieldOrdinal, FieldPath, IoContext, ZoneBounds, ZoneSelection,
        ZoneSource,
    };

    use super::{
        DictPushdownCompiler, DictPushdownEligibility, EvidenceEvaluator, IneligibleReason,
        ScanProgram, ZoneStats,
    };

    #[derive(Debug)]
    struct SingleColZones {
        col_dtype: DType,
        zones: Vec<Option<ZoneStats>>,
    }

    impl ZoneSource for SingleColZones {
        fn zone_bounds(&self) -> ZoneBounds {
            ZoneBounds::Fixed {
                rows_per_zone: 100,
                row_count: (self.zones.len() as u64) * 100,
            }
        }

        fn bind_zone_stat(
            &self,
            _input: &BoundExpression,
            agg: &AggregateFnRef,
            stat_dtype: &DType,
            _io: &mut IoContext<'_>,
        ) -> BoxFuture<'_, VortexResult<Option<ArrayRef>>> {
            let bounds = self.zone_bounds();
            let res =
                ZoneStats::bind_stat_array(&self.zones, &bounds, &self.col_dtype, agg, stat_dtype);
            ready(res).boxed()
        }

        fn eval_aggregate(
            &self,
            _req: &AggRequest,
            selected: &ZoneSelection,
            _io: &mut IoContext<'_>,
        ) -> BoxFuture<'_, VortexResult<Vec<Option<Scalar>>>> {
            ready(Ok(vec![None; selected.selected_count()])).boxed()
        }
    }

    fn eval_proof_single(proof: Option<&BoundExpression>, dt: DType, st: ZoneStats) -> bool {
        let Some(proof) = proof else {
            return false;
        };
        let ev = SingleColZones {
            col_dtype: dt,
            zones: vec![Some(st)],
        };
        let sched = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let scope = sched.scope();
        let mut sess = scope.session();
        let mut node_io = IoContext::new(&scope, &mut sess);
        let mut exec_ctx = ExecutionCtx::new(EvidenceEvaluator::default_session().clone());
        let bounds = ev.zone_bounds();
        EvidenceEvaluator::eval_proof_now(proof, &ev, &bounds, &mut node_io, &mut exec_ctx)
            .expect("sync proof")
            .expect("valid proof")
            .value(0)
    }

    #[test]
    fn finite_bounds_do_not_prove_nan_including_extrema() -> VortexResult<()> {
        let dtype = DType::Primitive(PType::F64, Nullability::NonNullable);
        let bounds = ZoneBounds::Fixed {
            rows_per_zone: 2,
            row_count: 2,
        };
        let zones = [Some(ZoneStats {
            min: Some(Scalar::from(4.0_f64)),
            max: Some(Scalar::from(4.0_f64)),
            null_count: Some(0),
            nan_count: Some(1),
            is_exact: true,
        })];
        for opts in [
            NumericalAggregateOpts::include_nans(),
            NumericalAggregateOpts::skip_nans(),
        ] {
            for agg in [Min.bind(opts), Max.bind(opts)] {
                let values = ZoneStats::bind_stat_array(&zones, &bounds, &dtype, &agg, &dtype)?;
                assert_eq!(values.is_some(), opts.skip_nans);
            }
        }
        Ok(())
    }

    #[test]
    fn float_falsify_f32_nan_and_signed_zero_soundness() {
        let f32_dt = DType::Primitive(PType::F32, Nullability::Nullable);
        let ieee = VxCompareMode::new(FloatOrder::Ieee754);
        let pred = compare_with_mode(CompareOperator::Eq, ieee, root(), lit(0.0_f32))
            .bind(&f32_dt)
            .expect("bind");
        let falsify = EvidenceEvaluator::compile_falsify(&pred);

        // f32::NAN in min/max must NEVER falsify
        let st_nan = ZoneStats {
            min: Some(Scalar::from(f32::NAN)),
            max: Some(Scalar::from(5.0_f32)),
            null_count: Some(0),
            nan_count: None,
            is_exact: true,
        };
        assert!(!eval_proof_single(falsify.as_ref(), f32_dt.clone(), st_nan));

        // f32::NAN literal must NEVER falsify
        let nan_pred = compare_with_mode(CompareOperator::Eq, ieee, root(), lit(f32::NAN))
            .bind(&f32_dt)
            .expect("bind");
        let nan_falsify = EvidenceEvaluator::compile_falsify(&nan_pred);
        let st_clean = ZoneStats {
            min: Some(Scalar::from(1.0_f32)),
            max: Some(Scalar::from(5.0_f32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        };
        assert!(!eval_proof_single(
            nan_falsify.as_ref(),
            f32_dt.clone(),
            st_clean.clone()
        ));

        // f32 +0.0 min widens to -0.0 so Eq(+0.0) does NOT falsify
        let st_pos_zero = ZoneStats {
            min: Some(Scalar::from(0.0_f32)),
            max: Some(Scalar::from(5.0_f32)),
            null_count: Some(0),
            nan_count: None,
            is_exact: true,
        };
        assert!(!eval_proof_single(
            falsify.as_ref(),
            f32_dt.clone(),
            st_pos_zero
        ));

        // f32 [1.0, 5.0] falsifies Eq(0.0) in IEEE-754 mode even when nan_count is None!
        let st_no_nan_count = ZoneStats {
            min: Some(Scalar::from(1.0_f32)),
            max: Some(Scalar::from(5.0_f32)),
            null_count: Some(0),
            nan_count: None,
            is_exact: true,
        };
        assert!(eval_proof_single(falsify.as_ref(), f32_dt, st_no_nan_count));
    }

    #[test]
    fn satisfy_float_signed_zero_and_falsify_truncated_neq() {
        let f32_dt = DType::Primitive(PType::F32, Nullability::Nullable);
        let ieee = VxCompareMode::new(FloatOrder::Ieee754);
        // x != +0.0 (FloatOrder::Ieee754) on a zone of -0.0 must NOT be satisfied!
        let neq_zero = compare_with_mode(CompareOperator::NotEq, ieee, root(), lit(0.0_f32))
            .bind(&f32_dt)
            .expect("bind");
        let satisfy = EvidenceEvaluator::compile_satisfy(&neq_zero);
        let st_neg_zero = ZoneStats {
            min: Some(Scalar::from(-0.0_f32)),
            max: Some(Scalar::from(-0.0_f32)),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: true,
        };
        assert!(!eval_proof_single(satisfy.as_ref(), f32_dt, st_neg_zero));

        // NotEq on truncated (is_exact: false) bounds must NOT falsify!
        let utf8_dt = DType::Utf8(Nullability::Nullable);
        let neq_str = not_eq(root(), lit("aaa")).bind(&utf8_dt).expect("bind");
        let falsify_neq = EvidenceEvaluator::compile_falsify(&neq_str);
        let st_truncated = ZoneStats {
            min: Some(Scalar::from("aaa")),
            max: Some(Scalar::from("aaa")),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: false,
        };
        assert!(!eval_proof_single(
            falsify_neq.as_ref(),
            utf8_dt,
            st_truncated
        ));
    }

    #[test]
    fn p0_9_directional_bounds_and_truncated_utf8_never_unsafely_satisfy() {
        use crate::plan::{LowerBound, UpperBound};
        use vortex_expr::lt_eq;

        let utf8_dt = DType::Utf8(Nullability::Nullable);
        let eq_aaa = eq(root(), lit("aaa")).bind(&utf8_dt).expect("bind eq");
        let lte_aaa = lt_eq(root(), lit("aaa")).bind(&utf8_dt).expect("bind lte");
        let lte_aab = lt_eq(root(), lit("aab"))
            .bind(&utf8_dt)
            .expect("bind lte aab");
        let gt_aab = vortex_expr::gt(root(), lit("aab"))
            .bind(&utf8_dt)
            .expect("bind gt aab");

        let sat_eq = EvidenceEvaluator::compile_satisfy(&eq_aaa);
        let sat_lte = EvidenceEvaluator::compile_satisfy(&lte_aaa);
        let sat_lte_aab = EvidenceEvaluator::compile_satisfy(&lte_aab);
        let falsify_gt_aab = EvidenceEvaluator::compile_falsify(&gt_aab);

        // 1. Raw unincremented truncated bounds (`min == max == "aaa", is_exact: false`)
        //    must NEVER satisfy `col == "aaa"` or `col <= "aaa"`!
        let raw_unincremented = ZoneStats {
            min: Some(Scalar::from("aaa")),
            max: Some(Scalar::from("aaa")),
            null_count: Some(0),
            nan_count: Some(0),
            is_exact: false,
        };
        assert_eq!(raw_unincremented.upper_bound(), None);
        assert!(!eval_proof_single(
            sat_eq.as_ref(),
            utf8_dt.clone(),
            raw_unincremented.clone()
        ));
        assert!(!eval_proof_single(
            sat_lte.as_ref(),
            utf8_dt.clone(),
            raw_unincremented
        ));

        // 2. `ZoneStats::from_truncated_utf8("aaa", "aaa")` increments `max -> "aab"` (`InclusiveUpper`),
        //    sets `nan_count = Some(0)` and `is_exact = false`:
        //    - `col == "aaa"` and `col <= "aaa"` are NOT satisfied (zone could hold `"aaa_z"`),
        //    - `col <= "aab"` IS soundly satisfied (since every string `< "aab"` is `<= "aab"`),
        //    - `col > "aab"` IS soundly falsified!
        let trunc = ZoneStats::from_truncated_utf8(
            Some(Scalar::from("aaa")),
            Some(Scalar::from("aaa")),
            Some(0),
        );
        assert!(!trunc.is_exact);
        assert_eq!(trunc.nan_count, Some(0));
        assert_eq!(
            trunc.lower_bound(),
            Some(LowerBound::InclusiveLower(Scalar::from("aaa")))
        );
        assert_eq!(
            trunc.upper_bound(),
            Some(UpperBound::InclusiveUpper(Scalar::from("aab")))
        );
        assert!(!eval_proof_single(
            sat_eq.as_ref(),
            utf8_dt.clone(),
            trunc.clone()
        ));
        assert!(!eval_proof_single(
            sat_lte.as_ref(),
            utf8_dt.clone(),
            trunc.clone()
        ));
        assert!(eval_proof_single(
            sat_lte_aab.as_ref(),
            utf8_dt.clone(),
            trunc.clone()
        ));
        assert!(eval_proof_single(
            falsify_gt_aab.as_ref(),
            utf8_dt.clone(),
            trunc
        ));

        // 3. Overflowing `\u{10FFFF}` truncated max discards `max` (`None`) cleanly.
        let overflow_max = "\u{10FFFF}\u{10FFFF}";
        let trunc_overflow = ZoneStats::from_truncated_utf8(
            Some(Scalar::from("aaa")),
            Some(Scalar::from(overflow_max)),
            Some(0),
        );
        assert_eq!(trunc_overflow.max, None);
        assert_eq!(trunc_overflow.upper_bound(), None);

        // 4. Exact directional bounds (`LowerBound::Exact`, `UpperBound::Exact`) set `is_exact = true`
        //    and DO satisfy `col == "aaa"`!
        let exact_dir = ZoneStats::from_directional_bounds(
            Some(LowerBound::Exact(Scalar::from("aaa"))),
            Some(UpperBound::Exact(Scalar::from("aaa"))),
            Some(0),
            None,
        );
        assert!(exact_dir.is_exact);
        assert_eq!(exact_dir.nan_count, Some(0));
        assert!(eval_proof_single(sat_eq.as_ref(), utf8_dt, exact_dir));
    }

    #[test]
    fn dict_pushdown_rejects_literal_inside_or_and_not() {
        let dt = DType::Primitive(PType::I64, Nullability::Nullable);
        let or_lit = or(lit(true), eq(root(), lit(5_i64)))
            .bind(&dt)
            .expect("bind");
        assert_eq!(
            DictPushdownCompiler::check(&or_lit),
            DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict)
        );

        assert_eq!(
            DictPushdownCompiler::check_path(&or_lit),
            DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict)
        );
        assert_eq!(
            DictPushdownCompiler::check_with_nullability(&or_lit, false),
            DictPushdownEligibility::Eligible(FieldOrdinal(0))
        );
        assert_eq!(
            DictPushdownCompiler::check_path_with_nullability(&or_lit, false),
            DictPushdownEligibility::Eligible(FieldPath::root())
        );

        let not_and_lit = not(vortex_expr::and(lit(false), eq(root(), lit(5_i64))))
            .bind(&dt)
            .expect("bind");
        assert_eq!(
            DictPushdownCompiler::check(&not_and_lit),
            DictPushdownEligibility::Ineligible(IneligibleReason::NotNullStrict)
        );
    }

    #[test]
    fn program_folds_aggregate_cols_and_computes_extremal_self_prune() {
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
            FieldOrdinal(3),
            Min.bind(NumericalAggregateOpts::default()),
        )
        .expect("min req");
        let max_req = AggRequest::top_field(
            &root_dt,
            FieldOrdinal(3),
            Max.bind(NumericalAggregateOpts::default()),
        )
        .expect("max req");
        let program_extremal =
            ScanProgram::compile_aggregates(None, vec![min_req.clone(), max_req]);
        assert!(
            program_extremal
                .masks
                .total_cols
                .may_contain(FieldOrdinal(3))
        );
        assert_eq!(
            program_extremal.extremal_self_prune_col,
            Some(FieldOrdinal(3))
        );

        let sum_req = AggRequest::top_field(
            &root_dt,
            FieldOrdinal(4),
            SumV2.bind(NumericalAggregateOpts::default()),
        )
        .expect("sum req");
        let program_mixed = ScanProgram::compile_aggregates(None, vec![min_req, sum_req]);
        assert!(program_mixed.masks.total_cols.may_contain(FieldOrdinal(3)));
        assert!(program_mixed.masks.total_cols.may_contain(FieldOrdinal(4)));
        assert_eq!(program_mixed.extremal_self_prune_col, None);
    }

    #[test]
    fn q19_or_common_conjunct_extraction_unlocks_single_col_dict_pushdown() -> VortexResult<()> {
        use crate::plan::in_list;
        use vortex_array::IntoArray;
        use vortex_array::arrays::bool::BoolArrayExt;
        use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinViewArray};
        use vortex_array::dtype::FieldNames;
        use vortex_array::validity::Validity;
        use vortex_expr::{ArrayExprExt, and, col, gt_eq, lt_eq};

        let utf8_dt = DType::Utf8(Nullability::Nullable);
        let f64_dt = DType::Primitive(PType::F64, Nullability::Nullable);
        let root_dt = DType::struct_(
            [
                ("l_shipinstruct", utf8_dt.clone()),
                ("l_shipmode", utf8_dt.clone()),
                ("l_quantity", f64_dt.clone()),
                ("l_extendedprice", f64_dt),
            ],
            Nullability::NonNullable,
        );

        let air_list = Scalar::list(
            Arc::new(DType::Utf8(Nullability::NonNullable)),
            vec![
                Scalar::utf8("AIR", Nullability::NonNullable),
                Scalar::utf8("REG AIR", Nullability::NonNullable),
            ],
            Nullability::NonNullable,
        );
        let shipinstruct_eq = || eq(col("l_shipinstruct"), lit("DELIVER IN PERSON"));
        let shipmode_in = || in_list(col("l_shipmode"), lit(air_list.clone()));
        let qty_between = |lo: f64, hi: f64| {
            and(
                gt_eq(col("l_quantity"), lit(lo)),
                lt_eq(col("l_quantity"), lit(hi)),
            )
        };

        let b0 = and(
            and(shipinstruct_eq(), shipmode_in()),
            qty_between(1.0, 11.0),
        );
        let b1 = and(
            and(shipinstruct_eq(), shipmode_in()),
            qty_between(10.0, 20.0),
        );
        let b2 = and(
            and(shipinstruct_eq(), shipmode_in()),
            qty_between(20.0, 30.0),
        );
        let q19_filter = or(or(b0, b1), b2).bind(&root_dt)?;

        let program = ScanProgram::compile(
            &root_dt,
            Some(q19_filter.clone()),
            crate::plan::ColumnSelection::from_indices(vec![FieldOrdinal(3)]),
        )?;

        assert_eq!(
            program.conjuncts.len(),
            3,
            "Q19 3-branch OR must factor into [shipinstruct, shipmode, residual_qty_or]"
        );
        assert_eq!(
            program.conjuncts[0].dict_pushdown(),
            DictPushdownEligibility::Eligible(FieldOrdinal(0)),
            "l_shipinstruct = 'DELIVER IN PERSON' must be DictPushdownEligibility::Eligible(FieldOrdinal(0))"
        );
        assert_eq!(
            program.conjuncts[1].dict_pushdown(),
            DictPushdownEligibility::Eligible(FieldOrdinal(1)),
            "l_shipmode IN ('AIR', 'REG AIR') must be DictPushdownEligibility::Eligible(FieldOrdinal(1))"
        );
        assert_eq!(
            program.conjuncts[2].filter_cols,
            crate::plan::ColumnSelection::from_indices(vec![FieldOrdinal(2)]),
            "Residual OR must reference ONLY l_quantity (FieldOrdinal(2))"
        );
        assert!(program.conjuncts[2].single_col_expr.is_some());

        // Verify exact Kleene 3VL parity across NULLs, hits, and misses against raw unfactored `q19_filter`!
        let batch = StructArray::try_new(
            FieldNames::from([
                "l_shipinstruct",
                "l_shipmode",
                "l_quantity",
                "l_extendedprice",
            ]),
            vec![
                VarBinViewArray::from_iter(
                    vec![
                        Some("DELIVER IN PERSON"),
                        Some("DELIVER IN PERSON"),
                        None,
                        Some("NONE"),
                        Some("DELIVER IN PERSON"),
                        Some("DELIVER IN PERSON"),
                    ],
                    utf8_dt.clone(),
                )
                .into_array(),
                VarBinViewArray::from_iter(
                    vec![
                        Some("AIR"),
                        Some("TRUCK"),
                        Some("REG AIR"),
                        Some("AIR"),
                        None,
                        Some("REG AIR"),
                    ],
                    utf8_dt,
                )
                .into_array(),
                PrimitiveArray::from_option_iter([
                    Some(5.0_f64),
                    Some(15.0),
                    Some(25.0),
                    Some(5.0),
                    Some(12.0),
                    None,
                ])
                .into_array(),
                PrimitiveArray::from_option_iter([
                    Some(100.0_f64),
                    Some(200.0),
                    Some(300.0),
                    Some(400.0),
                    Some(500.0),
                    Some(600.0),
                ])
                .into_array(),
            ],
            6,
            Validity::NonNullable,
        )?
        .into_array();

        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let raw_mask = batch
            .clone()
            .apply_bound(&q19_filter)?
            .execute::<BoolArray>(&mut ctx)?
            .to_mask_fill_null_false(&mut ctx)?;
        let factored_expr = program
            .conjuncts
            .iter()
            .map(|c| c.eval.clone())
            .reduce(crate::plan::bound::and)
            .expect("non-empty factored conjuncts");
        let factored_mask = batch
            .apply_bound(&factored_expr)?
            .execute::<BoolArray>(&mut ctx)?
            .to_mask_fill_null_false(&mut ctx)?;
        assert_eq!(raw_mask, factored_mask);
        assert_eq!(factored_mask.true_count(), 1);
        Ok(())
    }
}
