use super::*;
use scandal_next_core::seam::{Buffer, Kinds, Selection};
use vortex_buffer::ByteBuffer;

use crate::split::{Child, Expressions, Node};
use crate::plan::{Cell, ColumnPlan};
use vortex_array::dtype::{DType, StructFields};
use scandal::kernel::RowSet;
use vortex_array::arrays::{Dict, PrimitiveArray, Struct};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::dtype::Nullability::NonNullable;
use vortex_array::scalar::NumericOperator;
use vortex_expr::ArrayExprExt;
use vortex_expr::{Expression, and, binary, col, eq, gt, lit, not, or, pack, root};
use vortex_functions::expr::{case_when, in_list, is_null, list_length};

#[test]
fn landed_slices_share_storage() {
    let bytes = Bytes(ByteBuffer::from(vec![1, 2, 3, 4]));
    let cut = bytes.slice(1..3);
    assert_eq!(cut.0.as_ptr(), bytes.0[1..].as_ptr());
    assert_eq!(Bytes::concat(&[cut, bytes]).0.as_slice(), &[2,3,1,2,3,4]);
    let rows: <Engine as Kinds>::Selection = Rows::all(4..11);
    assert_eq!(rows.first(3), Rows::all(4..7));
}

fn run(recipe: &Recipe, rows: Range<u64>, under: &Rows, values: &[Value]) -> VortexResult<Value> {
    match recipe(Inputs { scratch: &mut Default::default(), rows, under, values: &values.iter().map(Some).collect::<Vec<_>>(), bytes: &[] })? {
        Step::Ready(value, _) => Ok(value),
        Step::More(_) => panic!("engine recipe requested bytes"),
    }
}

fn session() -> VortexSession { scandal::session::new_scan_session() }

#[test]
fn narrow_uses_ranks_and_preserves_dictionary() -> VortexResult<()> {
    let from = Rows::from(RowSet::from_ranges([10..12, 21..24]));
    let to = Rows::from(RowSet::from_ranges([11..12, 22..24]));
    let codes = PrimitiveArray::from_iter([0u8,1,1,0,1]).into_array();
    let values = PrimitiveArray::from_iter([4i32,8]).into_array();
    let array = DictArray::try_new(codes, values)?.into_array();
    let input = [Value::new(array)];
    let recipe = narrow(session(), from);
    let out = run(&recipe, 10..24, &to, &input)?;
    let a = out.downcast_ref::<ArrayRef>().unwrap();
    assert!(a.is::<Dict>());
    let mut ctx = ExecutionCtx::new(session());
    for (i, v) in [8i32,4,8].into_iter().enumerate() {
        assert_eq!(a.execute_scalar(i, &mut ctx)?, v.into());
    }
    assert!(run(&recipe, 10..24, &Rows::all(12..13), &input).is_err());
    Ok(())
}

fn dictionary(session: &VortexSession, values: ArrayRef, codes: ArrayRef, expr: Expression,
              under: &Rows, cut: usize, filter: bool) -> VortexResult<Value> {
    let dtype = values.dtype().union_nullability(codes.dtype().nullability());
    let n = values.len() as u64;
    let node = Node::Dict { codes: codes.dtype(), values: values.dtype(), entries: n };
    let split = Expressions::default().split(node, &dtype, &expr.bind(&dtype)?, &|_| true)?;
    let mut inputs = vec![];
    let mut widths = vec![];
    for part in &split.parts {
        let start = inputs.len();
        match part.child {
            Child::Codes => inputs.push(Value::new(codes.clone())),
            Child::Values => {
                let recipe = entries(session.clone(), part.expr.clone());
                let input = [Value::new(values.clone())];
                for span in [0..cut as u64, cut as u64..n] {
                    if span.is_empty() { continue }
                    inputs.push(run(&recipe, span.clone(), &Rows::all(span), &input)?);
                }
            }
            _ => unreachable!(),
        }
        widths.push(inputs.len() - start);
    }
    let residual = Residual::new(split, widths)?;
    let recipe = if filter { residual.conjunct(session.clone()) } else { residual.project(session.clone()) };
    run(&recipe, 100..1100, under, &inputs)
}

#[test]
fn errors_follow_codes_and_written_guards() -> VortexResult<()> {
    let session = session();
    let ratio = binary(NumericOperator::Div, lit(12i32), root());
    let test = gt(ratio.clone(), lit(1i32));
    let zero = eq(root(), lit(0i32));
    let check = |expr, codes: &[u32]| {
        let values = PrimitiveArray::from_iter([0i32,2,12,0]).into_array();
        let codes = PrimitiveArray::from_iter(codes.iter().copied()).into_array();
        let rows = Rows::all(100..100 + codes.len() as u64);
        dictionary(&session, values, codes, expr, &rows, 2, true)
    };
    assert_eq!(check(test.clone(), &[1,2])?.downcast_ref::<Rows>(), Some(&Rows::all(100..101)));
    assert!(check(test.clone(), &[0]).unwrap_err().to_string().contains("zero"));
    for expr in [and(not(zero.clone()), test.clone()), case_when(zero.clone(), lit(false), test.clone())] {
        assert_eq!(check(expr, &[0,1,2])?.downcast_ref::<Rows>(), Some(&Rows::all(101..102)));
    }
    assert_eq!(check(or(zero, test), &[0,1,2])?.downcast_ref::<Rows>(), Some(&Rows::all(100..102)));
    Ok(())
}

#[test]
fn project_computed_and_encoded() -> VortexResult<()> {
    let session = session();
    let expr = pack([("x", root()), ("positive", gt(root(), lit(0i32)))], NonNullable);
    let values = PrimitiveArray::from_iter([-2i32, 2, 3]).into_array();
    let codes = PrimitiveArray::from_iter([1u8,0,1,2]).into_array();
    let result = dictionary(&session, values, codes, expr, &Rows::all(100..104), 1, false)?;
    let array = result.downcast_ref::<ArrayRef>().unwrap();
    let output = array.as_opt::<Struct>().unwrap();
    assert!(output.unmasked_field(0).is::<Dict>());
    let mut ctx = ExecutionCtx::new(session);
    for (i, positive) in [true,false,true,true].into_iter().enumerate() {
        assert_eq!(output.unmasked_field(1).execute_scalar(i, &mut ctx)?, positive.into());
    }
    Ok(())
}

#[test]
fn decoded_oracle() -> VortexResult<()> {
    let session = session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let mut state = 7429u64;
    let mut draw = |n| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (state >> 32) as usize % n
    };
    for case in 0..20_000 {
        let rate = [0,1,500,999,1000][case % 5];
        let n = 6 + draw(24);
        let mut data = (0..n).map(|_| Some(draw(8) as i32 + 1)).collect::<Vec<_>>();
        data[..4].copy_from_slice(&[None, Some(2), Some(2), Some(0)]);
        let mut ids = vec![];
        let mut plain = vec![];
        let mut selected = vec![];
        for row in 100..1100 {
            if draw(1000) >= rate { continue }
            selected.push(row..row+1);
            let code = match draw(n) { 3 => None, i => Some(i as i16) };
            ids.push(code);
            plain.push(code.and_then(|i| data[i as usize]));
        }
        let rows = Rows::from(RowSet::from_ranges(selected));
        let codes = PrimitiveArray::from_option_iter(ids).into_array();
        let k = draw(9) as i32;
        let (table, flat, test) = match draw(4) {
            0 => (PrimitiveArray::from_option_iter(data.into_iter().map(|v| v.map(f64::from))).into_array(),
                  PrimitiveArray::from_option_iter(plain.into_iter().map(|v| v.map(f64::from))).into_array(),
                  gt(root(), lit(k as f64))),
            1 => (PrimitiveArray::from_option_iter(data.into_iter().map(|v| v.map(i64::from))).into_array(),
                  PrimitiveArray::from_option_iter(plain.into_iter().map(|v| v.map(i64::from))).into_array(),
                  eq(root(), lit(k as i64))),
            i => (PrimitiveArray::from_option_iter(data).into_array(), PrimitiveArray::from_option_iter(plain).into_array(),
                  if i == 2 { gt(binary(NumericOperator::Div, lit(12i32), root()), lit(k)) }
                  else { gt(root(), lit(k)) }),
        };
        let expr = match draw(5) {
            0 => is_null(root()),
            1 => or(test, is_null(root())),
            2 => and(not(is_null(root())), not(test)),
            3 => not(test),
            _ => test,
        };
        let expected = if flat.is_empty() { Rows::empty() } else {
            let bound = expr.bind(flat.dtype())?;
            let expected = flat.apply_bound(&bound)?.execute::<BoolArray>(&mut ctx)?;
            let hits = expected.to_mask_fill_null_false(&mut ctx)?;
            if case % 17 == 0 {
                let project = dictionary(&session, table.clone(), codes.clone(), expr.clone(), &rows, n, false)?;
                let actual = project.downcast_ref::<ArrayRef>().unwrap().clone().execute::<BoolArray>(&mut ctx)?;
                assert_eq!(actual.dtype(), expected.dtype(), "case {case}");
                assert_eq!(actual.to_mask_fill_null_false(&mut ctx)?, hits, "case {case}");
                assert_eq!(actual.validity()?.execute_mask(actual.len(), &mut ctx)?,
                    expected.validity()?.execute_mask(expected.len(), &mut ctx)?, "case {case}");
            }
            Rows::from(rows.as_set().try_intersect_by_rank(&hits)?)
        };
        let result = dictionary(&session, table, codes, expr, &rows, 1 + draw(n), true)?;
        assert_eq!(result.downcast_ref::<Rows>(), Some(&expected), "case {case}");
    }
    Ok(())
}

#[test]
fn invalid_code_and_empty_table() -> VortexResult<()> {
    let session = session();
    let test = |code| dictionary(&session, PrimitiveArray::from_iter([] as [i32;0]).into_array(),
        PrimitiveArray::from_option_iter([code]).into_array(), is_null(root()), &Rows::all(100..101), 0, true);
    assert!(test(Some(-1i16)).is_err());
    assert_eq!(test(None)?.downcast_ref::<Rows>(), Some(&Rows::all(100..101)));
    Ok(())
}

#[test]
fn a_single_late_range_uses_absolute_codes() -> VortexResult<()> {
    let session = session();
    let table = PrimitiveArray::from_iter([7i32,1]).into_array();
    let codes = PrimitiveArray::from_iter([65537i32,65536,65537]).into_array();
    let expr = gt(root(), lit(3i32)).bind(table.dtype())?;
    let node = Node::Dict { codes: codes.dtype(), values: table.dtype(), entries: 65538 };
    let split = Expressions::default().split(node, table.dtype(), &expr, &|_| true)?;
    let part = entries(session.clone(), split.parts[1].expr.clone());
    let span = 65536..65538;
    let made = run(&part, span.clone(), &Rows::all(span), &[Value::new(table)])?;
    let recipe = Residual::new(split, vec![1,1])?.conjunct(session);
    let rows = Rows::from(RowSet::from_ranges([100..101, 150..152]));
    let result = run(&recipe, 100..152, &rows, &[Value::new(codes), made])?;
    assert_eq!(result.downcast_ref::<Rows>(), Some(&Rows::all(150..151)));
    Ok(())
}

#[test]
fn a_sibling_field_guards_a_failed_part() -> VortexResult<()> {
    let session = session();
    let flag = PrimitiveArray::from_iter([0i32,1,1]).into_array();
    let divisor = PrimitiveArray::from_iter([0i32,2,12]).into_array();
    let scope = vortex_array::dtype::DType::Struct(vortex_array::dtype::StructFields::new(
        ["flag","x"].into(), vec![flag.dtype().clone(), divisor.dtype().clone()]), NonNullable);
    let ratio = binary(NumericOperator::Div, lit(12i32), vortex_expr::col("x"));
    let expr = and(gt(vortex_expr::col("flag"), lit(0i32)), gt(ratio, lit(1i32))).bind(&scope)?;
    let split = Expressions::default().split(Node::Struct, &scope, &expr, &|_| true)?;
    let mut inputs = vec![];
    let columns = [flag, divisor];
    for part in &split.parts {
        let Child::Field(i) = part.child else { unreachable!() };
        let eval = entries(session.clone(), part.expr.clone());
        inputs.push(run(&eval, 0..3, &Rows::all(0..3), &[Value::new(columns[i].clone())])?);
    }
    let recipe = Residual::new(split, vec![1; inputs.len()])?.conjunct(session);
    let result = run(&recipe, 10..13, &Rows::all(10..13), &inputs)?;
    assert_eq!(result.downcast_ref::<Rows>(), Some(&Rows::all(11..12)));
    Ok(())
}

#[test]
fn guard_applies_when_the_division_stays_in_the_residual() -> VortexResult<()> {
    let session = session();
    let x = PrimitiveArray::from_iter([12i32, 12, 12]).into_array();
    let y = PrimitiveArray::from_iter([0i32, 2, 9]).into_array();
    let scope = DType::Struct(StructFields::new(["x", "y"].into(),
        vec![x.dtype().clone(), y.dtype().clone()]), NonNullable);
    let ratio = binary(NumericOperator::Div, col("x"), col("y"));
    let expr = and(gt(col("y"), lit(0i32)), gt(ratio, lit(1i32))).bind(&scope)?;
    let split = Expressions::default().split(Node::Struct, &scope, &expr, &|_| true)?;
    let columns = [x, y];
    let mut inputs = vec![];
    for part in &split.parts {
        let Child::Field(i) = part.child else { unreachable!() };
        inputs.push(Value::new(apply_bound_rebound(columns[i].clone(), &part.expr)?));
    }
    let recipe = Residual::new(split, vec![1; inputs.len()])?.conjunct(session);
    let rows = Rows::all(0..3);
    let result = run(&recipe, 0..3, &rows, &inputs)?;
    assert_eq!(result.downcast_ref::<Rows>(), Some(&Rows::all(1..2)));
    Ok(())
}

#[test]
fn guarded_leaf_is_evaluated_in_written_order() -> VortexResult<()> {
    let a = PrimitiveArray::from_iter([0i32, 2, 9]).into_array();
    let ratio = binary(NumericOperator::Div, lit(12i32), root());
    let expr = or(eq(root(), lit(0i32)), gt(ratio, lit(1i32))).bind(a.dtype())?;
    let split = Expressions::default().split(Node::Leaf, a.dtype(), &expr, &|_| true)?;
    let recipe = Residual::new(split, vec![])?.conjunct(session());
    let result = run(&recipe, 0..3, &Rows::all(0..3), &[Value::new(a)])?;
    assert_eq!(result.downcast_ref::<Rows>(), Some(&Rows::all(0..2)));
    Ok(())
}

#[test]
fn guarded_null_cast_in_shared_table() -> VortexResult<()> {
    let session = session();
    let values = PrimitiveArray::from_iter([7i32]).into_array();
    let codes = PrimitiveArray::from_option_iter([None, Some(0u32)]).into_array();
    let cast = vortex_expr::cast(root(), values.dtype().clone());
    let check = |expr| dictionary(&session, values.clone(), codes.clone(), expr, &Rows::all(100..102), 1, false);
    let result = check(case_when(is_null(root()), lit(42i32), cast.clone()))?;
    let a = result.downcast_ref::<ArrayRef>().unwrap();
    let mut ctx = ExecutionCtx::new(session.clone());
    assert_eq!(a.execute_scalar(0, &mut ctx)?, 42i32.into());
    assert_eq!(a.execute_scalar(1, &mut ctx)?, 7i32.into());
    assert!(check(cast).is_err());
    Ok(())
}


#[test]
fn list_plans_route_views_by_physical_index() -> VortexResult<()> {
    let arrays = [
        PrimitiveArray::from_iter([2u64, 0, 1]).into_array(),
        BoolArray::from_iter([false, false, true]).into_array(),
        BoolArray::from_iter([true, false, true]).into_array(),
        PrimitiveArray::from_iter([1u32, 3, 1]).into_array(),
    ];
    let plans = arrays.clone().map(|a| ColumnPlan::array(a.len() as u64, a.dtype().clone(),
        Cell::ready(a), |a| Ok(a.as_ref().clone())));
    let node = Node::list(&plans[0], Some(&plans[3]));
    let dtype = DType::List(plans[1].dtype().clone().into(), vortex_array::dtype::Nullability::Nullable);
    let project = |expr: Expression| -> VortexResult<Value> {
        let split = Expressions::default().split(node, &dtype, &expr.bind(&dtype)?, &|_| true)?;
        let inputs = split.parts.iter().map(|p| Value::new(arrays[match p.child {
            Child::Offsets => 0, Child::Elements => 1, Child::Validity => 2, Child::Sizes => 3,
            _ => unreachable!(),
        }].clone()))
            .collect::<Vec<_>>();
        let recipe = Residual::new(split, vec![1; inputs.len()])?.project(session());
        run(&recipe, 0..3, &Rows::all(0..3), &inputs)
    };
    let mut ctx = ExecutionCtx::new(session());
    let any = project(in_list(lit(true), root()))?;
    let len = project(list_length(root()))?;
    let any = any.downcast_ref::<ArrayRef>().unwrap();
    let len = len.downcast_ref::<ArrayRef>().unwrap();
    for (i, expected) in [Some(true), None, Some(false)].into_iter().enumerate() {
        assert_eq!(any.execute_scalar(i, &mut ctx)?.as_bool().value(), expected);
        assert_eq!(len.execute_scalar(i, &mut ctx)?.as_primitive().as_::<u64>(), expected.map(|_| 1));
    }
    Ok(())
}

#[test]
fn unsigned_code_bounds_only_widen_the_maximum() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(session());
    let codes = PrimitiveArray::from_iter((0..30000u16).rev()).into_array();
    WIDENED.set(0);
    let checked = checked_codes(codes.clone(), 30000, &mut ctx)?;
    assert_eq!(checked.addr(), codes.addr());
    assert!(checked_codes(codes, 29999, &mut ctx).is_err());
    assert!(checked_codes(PrimitiveArray::from_iter([1i16, -1, 0]).into_array(), 3, &mut ctx).is_err());
    assert!(WIDENED.take() <= 5);
    Ok(())
}
