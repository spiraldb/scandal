use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::expr::BoundExpression;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::builtin::compare::Compare;
use vortex_array::scalar_fn::{ScalarFnId, ScalarFnVTable};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::buffer;
use vortex_error::VortexResult;
use vortex_expr::stats::rewrite::StatsRewriteRule;
use vortex_expr::stats::session::StatsSessionExt;
use vortex_expr::{ArrayExprExt, and_collect};
use vortex_functions::between::Between;
use vortex_session::VortexSession;

use crate::compile::EvidenceEvaluator;
use crate::operator::scan::ScanRequest;
use crate::plan::{
    ColMask, CompareOperator, FieldId, FieldMask, FieldPath, FloatOrder, ScalarCompareMode, SlotId,
    and, bound, col, compare_with_mode, gt_eq, lit, lt_eq, or,
};

use super::ScanProgram;

fn eval_tri_bool(arr: &ArrayRef, expr: &BoundExpression) -> VortexResult<Vec<Option<bool>>> {
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let b = arr
        .clone()
        .apply_bound(expr)?
        .execute::<BoolArray>(&mut ctx)?;
    let mut out = Vec::with_capacity(b.len());
    for i in 0..b.len() {
        if b.is_valid(i, &mut ctx)? {
            out.push(Some(b.to_bit_buffer().value(i)));
        } else {
            out.push(None);
        }
    }
    Ok(out)
}

#[test]
fn touching_and_overlapping_intervals_collapse_with_exact_3vl_nan_and_zero_parity()
-> VortexResult<()> {
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["qty", "other"]),
            vec![
                DType::Primitive(PType::F64, Nullability::Nullable),
                DType::Primitive(PType::F64, Nullability::Nullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let ieee = ScalarCompareMode::new(FloatOrder::Ieee754);
    let mk_iv = |lo: f64, lo_op: CompareOperator, hi: f64, hi_op: CompareOperator, mode| {
        and(
            compare_with_mode(lo_op, mode, col("qty"), lit(lo)),
            compare_with_mode(hi_op, mode, col("qty"), lit(hi)),
        )
    };
    let q19_or = or(
        or(
            mk_iv(1.0, CompareOperator::Gte, 11.0, CompareOperator::Lte, ieee),
            mk_iv(10.0, CompareOperator::Gte, 20.0, CompareOperator::Lte, ieee),
        ),
        mk_iv(20.0, CompareOperator::Gte, 30.0, CompareOperator::Lte, ieee),
    )
    .bind(&st_dt)?;

    let program = ScanProgram::compile(
        &st_dt,
        Some(q19_or.clone()),
        ColMask::from_indices(vec![FieldId(0)]),
    )?;
    assert_eq!(program.conjuncts.len(), 1);
    assert!(
        program.conjuncts[0].falsify_proof.is_some(),
        "Collapsed [1, 30] interval must compile a static ZoneStats falsify proof!"
    );
    assert!(program.conjuncts[0].satisfy_proof.is_some());

    let probe_vals = vec![
        None,
        Some(f64::NAN),
        Some(-f64::NAN),
        Some(f64::NEG_INFINITY),
        Some(-0.0),
        Some(0.0),
        Some(0.999),
        Some(1.0),
        Some(10.0),
        Some(11.0),
        Some(20.0),
        Some(30.0),
        Some(30.001),
        Some(f64::INFINITY),
    ];
    let n = probe_vals.len();
    let batch = StructArray::try_new(
        FieldNames::from(["qty", "other"]),
        vec![
            PrimitiveArray::from_option_iter(probe_vals.clone()).into_array(),
            PrimitiveArray::from_option_iter(probe_vals).into_array(),
        ],
        n,
        Validity::NonNullable,
    )?
    .into_array();

    assert_eq!(
        eval_tri_bool(&batch, &program.conjuncts[0].eval)?,
        eval_tri_bool(&batch, &q19_or)?,
    );

    let open_hole = or(
        mk_iv(1.0, CompareOperator::Gte, 10.0, CompareOperator::Lt, ieee),
        mk_iv(10.0, CompareOperator::Gt, 20.0, CompareOperator::Lte, ieee),
    )
    .bind(&st_dt)?;
    let program_hole = ScanProgram::compile(&st_dt, Some(open_hole.clone()), ColMask::all())?;
    assert_eq!(
        eval_tri_bool(&batch, &program_hole.conjuncts[0].eval)?,
        eval_tri_bool(&batch, &open_hole)?,
    );

    let total = ScalarCompareMode::TOTAL_ORDER;
    let zeros_eq = ScalarCompareMode::new(FloatOrder::ZerosEqual);
    let signed_total = or(
        mk_iv(-1.0, CompareOperator::Gte, -0.0, CompareOperator::Lt, total),
        mk_iv(0.0, CompareOperator::Gte, 1.0, CompareOperator::Lte, total),
    )
    .bind(&st_dt)?;
    let program_total = ScanProgram::compile(&st_dt, Some(signed_total.clone()), ColMask::all())?;
    assert_eq!(
        eval_tri_bool(&batch, &program_total.conjuncts[0].eval)?,
        eval_tri_bool(&batch, &signed_total)?,
    );

    let signed_zeq = or(
        mk_iv(
            -1.0,
            CompareOperator::Gte,
            -0.0,
            CompareOperator::Lte,
            zeros_eq,
        ),
        mk_iv(
            0.0,
            CompareOperator::Gte,
            1.0,
            CompareOperator::Lte,
            zeros_eq,
        ),
    )
    .bind(&st_dt)?;
    let program_zeq = ScanProgram::compile(&st_dt, Some(signed_zeq.clone()), ColMask::all())?;
    assert_eq!(
        eval_tri_bool(&batch, &program_zeq.conjuncts[0].eval)?,
        eval_tri_bool(&batch, &signed_zeq)?,
    );

    let diff_col = or(
        and(gt_eq(col("qty"), lit(1.0)), lt_eq(col("qty"), lit(11.0))),
        and(
            gt_eq(col("other"), lit(10.0)),
            lt_eq(col("other"), lit(20.0)),
        ),
    )
    .bind(&st_dt)?;
    let program_diff_col = ScanProgram::compile(&st_dt, Some(diff_col.clone()), ColMask::all())?;
    assert_eq!(program_diff_col.conjuncts[0].eval, diff_col);

    let diff_mode = or(
        mk_iv(1.0, CompareOperator::Gte, 11.0, CompareOperator::Lte, ieee),
        mk_iv(
            10.0,
            CompareOperator::Gte,
            20.0,
            CompareOperator::Lte,
            total,
        ),
    )
    .bind(&st_dt)?;
    let program_diff_mode = ScanProgram::compile(&st_dt, Some(diff_mode.clone()), ColMask::all())?;
    assert_eq!(program_diff_mode.conjuncts[0].eval, diff_mode);

    Ok(())
}

#[test]
fn fuses_same_column_conjunctive_ranges_q6_and_3vl_float_date_parity() -> VortexResult<()> {
    let st_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["l_shipdate", "l_discount", "l_quantity"]),
            vec![
                DType::Primitive(PType::I32, Nullability::Nullable),
                DType::Primitive(PType::F64, Nullability::Nullable),
                DType::Primitive(PType::F64, Nullability::Nullable),
            ],
        ),
        Nullability::NonNullable,
    );

    let ieee = ScalarCompareMode::new(FloatOrder::Ieee754);
    let total = ScalarCompareMode::TOTAL_ORDER;
    let lo_date = Scalar::primitive(8766_i32, Nullability::Nullable);
    let hi_date = Scalar::primitive(9131_i32, Nullability::Nullable);

    let q6_filter = and_collect([
        compare_with_mode(CompareOperator::Gte, total, col("l_shipdate"), lit(lo_date)),
        compare_with_mode(CompareOperator::Lt, total, col("l_shipdate"), lit(hi_date)),
        compare_with_mode(
            CompareOperator::Gte,
            ieee,
            col("l_discount"),
            lit(Scalar::primitive(0.05_f64, Nullability::NonNullable)),
        ),
        compare_with_mode(
            CompareOperator::Lte,
            ieee,
            col("l_discount"),
            lit(Scalar::primitive(0.07_f64, Nullability::NonNullable)),
        ),
        compare_with_mode(
            CompareOperator::Lt,
            ieee,
            col("l_quantity"),
            lit(Scalar::primitive(24.0_f64, Nullability::NonNullable)),
        ),
    ])
    .expect("non-empty conjuncts")
    .bind(&st_dt)?;

    let program = ScanProgram::compile(&st_dt, Some(q6_filter.clone()), ColMask::all())?;
    assert_eq!(program.conjuncts.len(), 3);
    for c in &program.conjuncts {
        assert!(c.single_col_expr.is_some());
        assert!(c.falsify_proof.is_some());
        assert!(c.satisfy_proof.is_some());
    }

    let ship_arr = PrimitiveArray::new(
        buffer![8765_i32, 8766, 9000, 9131, 8800, 8800, 8800],
        Validity::from_iter([true, true, true, true, false, true, true]),
    )
    .into_array();
    let disc_arr = PrimitiveArray::new(
        buffer![0.06_f64, 0.05, 0.07, 0.06, 0.06, f64::NAN, -0.0],
        Validity::from_iter([true, true, true, true, true, true, false]),
    )
    .into_array();
    let qty_arr = PrimitiveArray::new(
        buffer![10.0_f64, 23.9, 24.0, 10.0, 10.0, 10.0, 10.0],
        Validity::AllValid,
    )
    .into_array();
    let batch = StructArray::try_new(
        FieldNames::from(["l_shipdate", "l_discount", "l_quantity"]),
        vec![ship_arr, disc_arr, qty_arr],
        7,
        Validity::NonNullable,
    )?
    .into_array();

    let fused_all = program
        .conjuncts
        .iter()
        .map(|c| c.eval.clone())
        .reduce(bound::and)
        .expect("3 conjuncts");
    assert_eq!(
        eval_tri_bool(&batch, &fused_all)?,
        eval_tri_bool(&batch, &q6_filter)?
    );

    let nonnull_ship = and_collect([
        compare_with_mode(
            CompareOperator::Gte,
            total,
            col("l_shipdate"),
            lit(Scalar::primitive(8766_i32, Nullability::NonNullable)),
        ),
        compare_with_mode(
            CompareOperator::Lt,
            total,
            col("l_shipdate"),
            lit(Scalar::primitive(9131_i32, Nullability::NonNullable)),
        ),
    ])
    .expect("2 bounds")
    .bind(&st_dt)?;
    let program_between = ScanProgram::compile(&st_dt, Some(nonnull_ship.clone()), ColMask::all())?;
    assert_eq!(program_between.conjuncts.len(), 1);
    assert!(program_between.conjuncts[0].eval.is::<Between>());
    assert!(!program.conjuncts[1].eval.is::<Between>());
    assert_eq!(
        eval_tri_bool(&batch, &program_between.conjuncts[0].eval)?,
        eval_tri_bool(&batch, &nonnull_ship)?
    );

    Ok(())
}

#[test]
fn conjunct_priors_rank_q6_and_q12_tight_before_open_and_multicolumn() -> VortexResult<()> {
    use crate::plan::{eq, lt};

    let st_dt = DType::Struct(
        StructFields::new(
            [
                "l_shipdate",
                "l_discount",
                "l_quantity",
                "l_commitdate",
                "l_receiptdate",
                "l_shipmode",
            ]
            .into(),
            vec![
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::F64, Nullability::NonNullable),
                DType::Primitive(PType::F64, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Primitive(PType::I32, Nullability::NonNullable),
                DType::Utf8(Nullability::NonNullable),
            ],
        ),
        Nullability::NonNullable,
    );

    // Q6: l_shipdate BETWEEN 8766 AND 9131, l_discount BETWEEN 0.05 AND 0.07, l_quantity < 24.0
    let q6_filter = and(
        and(
            and(
                gt_eq(col("l_shipdate"), lit(8766_i32)),
                lt(col("l_shipdate"), lit(9131_i32)),
            ),
            and(
                gt_eq(col("l_discount"), lit(0.05_f64)),
                lt(col("l_discount"), lit(0.07_f64)),
            ),
        ),
        lt(col("l_quantity"), lit(24.0_f64)),
    )
    .bind(&st_dt)?;
    let program_q6 = ScanProgram::compile(&st_dt, Some(q6_filter), ColMask::all())?;
    assert_eq!(program_q6.conjuncts.len(), 3);
    let open_idx = program_q6
        .conjuncts
        .iter()
        .position(|c| !c.eval.is::<Between>())
        .unwrap_or(usize::MAX);
    assert!(open_idx < 3, "expected one open range conjunct in Q6");
    for (i, c) in program_q6.conjuncts.iter().enumerate() {
        if c.eval.is::<Between>() {
            assert!(
                program_q6.conjunct_priors[i] < program_q6.conjunct_priors[open_idx],
                "Between conjunct {i} prior {} must beat open range {open_idx} prior {}",
                program_q6.conjunct_priors[i],
                program_q6.conjunct_priors[open_idx]
            );
        }
    }

    // Q12: (l_shipmode = 'MAIL' OR l_shipmode = 'SHIP') AND l_receiptdate >= 8766 AND l_receiptdate < 9131
    //      AND l_commitdate < l_receiptdate AND l_shipdate < l_commitdate
    let q12_filter = and(
        and(
            or(
                eq(col("l_shipmode"), lit("MAIL")),
                eq(col("l_shipmode"), lit("SHIP")),
            ),
            and(
                gt_eq(col("l_receiptdate"), lit(8766_i32)),
                lt(col("l_receiptdate"), lit(9131_i32)),
            ),
        ),
        and(
            lt(col("l_commitdate"), col("l_receiptdate")),
            lt(col("l_shipdate"), col("l_commitdate")),
        ),
    )
    .bind(&st_dt)?;
    let program_q12 = ScanProgram::compile(&st_dt, Some(q12_filter), ColMask::all())?;
    // Single-col tight (l_shipmode = 'MAIL' OR l_shipmode = 'SHIP') must rank ahead of multi-col predicates.
    let shipmode_idx = program_q12
        .conjuncts
        .iter()
        .position(|c| c.single_col_expr.is_some() && !c.eval.is::<Between>());
    let multi_idx = program_q12
        .conjuncts
        .iter()
        .position(|c| c.single_col_expr.is_none());
    assert!(shipmode_idx.is_some());
    assert!(multi_idx.is_some());
    if let (Some(s), Some(m)) = (shipmode_idx, multi_idx) {
        assert!(program_q12.conjunct_priors[s] < program_q12.conjunct_priors[m]);
    }

    Ok(())
}

#[derive(Debug)]
struct ObserveComparison(Arc<AtomicBool>);

impl StatsRewriteRule for ObserveComparison {
    fn scalar_fn_id(&self) -> ScalarFnId {
        Compare.id()
    }

    fn falsify(
        &self,
        _: &BoundExpression,
        _: &VortexSession,
    ) -> VortexResult<Option<BoundExpression>> {
        self.0.store(true, Ordering::Relaxed);
        Ok(None)
    }
}

#[test]
fn session_projections_keep_nested_slots_and_extension_rules() -> VortexResult<()> {
    let number = DType::Primitive(PType::I64, Nullability::NonNullable);
    let field = |name: &'static str, dtype| {
        DType::Struct(
            StructFields::new(FieldNames::from([name]), vec![dtype]),
            Nullability::NonNullable,
        )
    };
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["id", "user"]),
            vec![number.clone(), field("address", field("zip", number))],
        ),
        Nullability::NonNullable,
    );
    let zip_path = FieldPath::from_name("user").push("address").push("zip");
    let masks = [FieldMask::Exact(zip_path.clone())];
    let session = VortexSession::empty();
    let invoked = Arc::new(AtomicBool::new(false));
    session
        .stats()
        .register_rewrite(ObserveComparison(invoked.clone()));
    let filter = |threshold| gt_eq(col("id"), lit(threshold)).bind(&dtype);
    let nested =
        ScanRequest::project_masks_with_session(&dtype, Some(filter(1_i64)?), &masks, &session)?;
    assert!(invoked.swap(false, Ordering::Relaxed));
    assert_eq!(nested.program.slot_for_path(&zip_path), Some(SlotId(0)));
    let columns = ScanRequest::project_columns_with_session(
        &dtype,
        Some(filter(2_i64)?),
        ColMask::from_masks(masks.to_vec()),
        &session,
    )?;
    assert!(invoked.load(Ordering::Relaxed));
    assert_eq!(columns.decode_columns(), nested.decode_columns());
    assert_eq!(columns.program.slot_for_path(&zip_path), Some(SlotId(0)));
    Ok(())
}
