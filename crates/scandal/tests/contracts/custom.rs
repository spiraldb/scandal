//! Functions supplied by a host can be bound in a scan without special handling by name.
use super::*;
use scandal::plan::{
    Arity, ChildName, ExecutionArgs, ScalarEmptyOptions, ScalarFnExecutionResult, ScalarFnExprExt,
    ScalarFnId, ScalarFnVTable,
};
use vortex_array::arrays::{DictArray, ScalarFnArray};
use vortex_array::arrays::{ListViewArray, RunEnd};
use vortex_array::dtype::PType;
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar_fn::ScalarFnVTableExt;
use vortex_array::validity::Validity;
use vortex_array::{AnyColumnar, ArrayRef, require_input};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_expr::pack;
use vortex_session::registry::CachedId;

mod aggregate;
mod strings;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct CheckedDivOpts {
    dividend: i64,
    gt_threshold: i64,
}

impl std::fmt::Display for CheckedDivOpts {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "dividend={},gt={}", self.dividend, self.gt_threshold)
    }
}

#[derive(Clone, Debug)]
struct DuckDbCheckedDiv;

impl ScalarFnVTable for DuckDbCheckedDiv {
    type Options = CheckedDivOpts;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("duckdb.checked_div_gt");
        *ID
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _child_idx: usize) -> ChildName {
        ChildName::from("denom")
    }

    fn return_dtype(&self, _options: &Self::Options, arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(DType::Bool(arg_dtypes[0].nullability()))
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Primitive(PType::I64, _)])
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        let len = args.row_count();
        let valid_mask = input.validity()?.execute_mask(len, ctx)?;
        let prim = input.execute::<PrimitiveArray>(ctx)?;
        let denom_slice = prim.as_slice::<i64>();

        let mut out_bits = BitBufferMut::with_capacity(len);
        let mut valid_bits = BitBufferMut::with_capacity(len);
        let mut any_null = false;

        for (idx, &denom) in denom_slice.iter().enumerate() {
            if !valid_mask.value(idx) {
                any_null = true;
                out_bits.append(false);
                valid_bits.append(false);
                continue;
            }
            let quot = options.dividend.checked_div(denom).ok_or_else(|| {
                vortex_err!("DuckDB Division by zero (dividend={})", options.dividend)
            })?;
            out_bits.append(quot > options.gt_threshold);
            valid_bits.append(true);
        }

        let validity = if any_null {
            Validity::from(valid_bits.freeze())
        } else if prim.dtype().is_nullable() {
            Validity::AllValid
        } else {
            Validity::NonNullable
        };
        Ok(BoolArray::new(out_bits.freeze(), validity).into_array())
    }

    fn execute_step(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        require_input!(args, 0 => AnyColumnar);
        self.execute(options, args, ctx)
            .map(ScalarFnExecutionResult::done)
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        true
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        false
    }
}

#[derive(Clone, Debug)]
struct CoalesceZeroEq;

impl ScalarFnVTable for CoalesceZeroEq {
    type Options = ScalarEmptyOptions;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("host.coalesce_zero_eq");
        *ID
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _child_idx: usize) -> ChildName {
        ChildName::from("input")
    }

    fn return_dtype(&self, _options: &Self::Options, _arg_dtypes: &[DType]) -> VortexResult<DType> {
        Ok(DType::Bool(Nullability::NonNullable))
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Primitive(PType::I64, _)])
    }

    fn execute(
        &self,
        _options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        let len = args.row_count();
        let valid_mask = input.validity()?.execute_mask(len, ctx)?;
        let prim = input.execute::<PrimitiveArray>(ctx)?;
        let vals = prim.as_slice::<i64>();
        let mut bits = BitBufferMut::with_capacity(len);
        for (i, &v) in vals.iter().enumerate() {
            let effective = if valid_mask.value(i) { v } else { 0 };
            bits.append(effective == 0);
        }
        Ok(BoolArray::new(bits.freeze(), Validity::NonNullable).into_array())
    }

    fn execute_step(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ScalarFnExecutionResult> {
        require_input!(args, 0 => AnyColumnar);
        self.execute(options, args, ctx)
            .map(ScalarFnExecutionResult::done)
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        false
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        true
    }
}

#[test]
fn duckdb_checked_div_rejected_from_dict_pushdown_and_safe_on_unreferenced_zero() -> VortexResult<()>
{
    // No row refers to the zero divisor. A null code and a null value both produce SQL NULL.
    let codes =
        PrimitiveArray::from_option_iter([Some(1u32), None, Some(2), Some(3), Some(2), Some(1)])
            .into_array();
    let values =
        PrimitiveArray::from_option_iter([Some(0i64), Some(10), Some(20), None]).into_array();
    let encoded = DictArray::try_new(codes.clone(), values.clone())?.into_array();
    let described = ColumnPlan::dict(ColumnPlan::resident(codes), ColumnPlan::resident(values))?;
    for column in [ColumnPlan::resident(encoded), Arc::new(described)] {
        let table = group(vec![column, ints(0..6)]);
        let project = Path::project(table.dtype(), vec![FieldOrdinal(1).into()])?;
        let checked = DuckDbCheckedDiv.new_expr(
            CheckedDivOpts {
                dividend: 100,
                gt_threshold: 7,
            },
            [col("a")],
        );
        let coalesce = CoalesceZeroEq.new_expr(ScalarEmptyOptions, [col("a")]);
        for (predicate, indices) in [(checked, [0i64, 5]), (coalesce, [1i64, 3])] {
            let (rows, _) = run(table.clone(), project.clone(), Some(predicate), Wanted::All);
            assert_eq!(rows, indices.map(|i| vec![Scalar::from(i)]));
        }
    }
    Ok(())
}

#[test]
fn grouped_lazy_dictionary_skips_unreferenced_divisor() -> VortexResult<()> {
    let codes = PrimitiveArray::from_iter([1u32, 2, 1, 2]);
    let dict = DictArray::try_new(codes.into_array(), checked_values()?)?;
    let plan = group(vec![ColumnPlan::resident(dict.into_array())]);
    let emit = Emit::grouped_aggregate(vec![col("a").bind(plan.dtype())?], vec![])?;
    let (rows, _) = run(plan, emit, None, Wanted::All);
    for value in [false, true] {
        assert!(rows.contains(&vec![Scalar::from(value)]));
    }
    Ok(())
}

fn checked_values() -> VortexResult<ArrayRef> {
    Ok(ScalarFnArray::try_new(
        DuckDbCheckedDiv.bind(CheckedDivOpts {
            dividend: 10,
            gt_threshold: 3,
        }),
        [PrimitiveArray::from_iter([0i64, 2, 5]).into_array()],
    )?
    .into_array())
}

#[test]
fn dropped_divisor_is_unreachable_in_keys_and_projections() -> VortexResult<()> {
    let codes = PrimitiveArray::from_iter([0u32, 1, 2, 1, 2]);
    let dict = DictArray::try_new(codes.into_array(), checked_values()?)?;
    let outer = DictArray::try_new(
        PrimitiveArray::from_iter([0u32, 3, 4, 1, 2]).into_array(),
        dict.clone().into_array(),
    )?;
    let plan = group(vec![
        ColumnPlan::resident(dict.into_array()),
        ints(0..5),
        ColumnPlan::resident(outer.into_array()),
    ]);
    let nested = pack([("k", col("a"))], Nullability::NonNullable);
    let keep = gt(col("b"), lit(0i64));
    for expr in [col("a"), nested.clone(), col("c")] {
        let emit = Emit::grouped_aggregate(vec![expr.bind(plan.dtype())?], vec![])?;
        let (rows, _) = run(plan.clone(), emit, Some(keep.clone()), Wanted::All);
        let keys = rows
            .into_iter()
            .map(|row| {
                if row[0].dtype().is_struct() {
                    row[0].as_struct().field("k").unwrap()
                } else {
                    row[0].clone()
                }
            })
            .collect::<Vec<_>>();
        for value in [false, true] {
            assert!(keys.contains(&Scalar::from(value)));
        }
    }
    let emit = Emit::Project(nested.bind(plan.dtype())?);
    let (rows, _) = run(plan, emit, Some(keep), Wanted::All);
    assert_eq!(
        rows,
        [true, false, true, false].map(|v| vec![Scalar::from(v)])
    );
    Ok(())
}

#[test]
fn projections_skip_unused_runs_and_list_elements() -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let runs = RunEnd::try_new_offset_length(
        PrimitiveArray::from_iter([1u32, 2, 3]).into_array(),
        checked_values()?,
        1,
        2,
        &mut ctx,
    )?;
    let lists = ListViewArray::try_new(
        checked_values()?,
        PrimitiveArray::from_iter([2u32, 1]).into_array(),
        PrimitiveArray::from_iter([1u32, 1]).into_array(),
        Validity::NonNullable,
        &mut ctx,
    )?;
    let plan = group(vec![
        ColumnPlan::resident(runs.into_array()),
        ColumnPlan::resident(lists.into_array()),
    ]);
    let emit = Emit::Project(
        pack([("r", col("a")), ("l", col("b"))], Nullability::NonNullable).bind(plan.dtype())?,
    );
    let (rows, _) = run(plan, emit, None, Wanted::All);
    assert_eq!(rows.len(), 2);
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row[0], Scalar::from(i == 0));
        assert_eq!(
            row[1].as_list().elements().unwrap(),
            vec![Scalar::from(i == 1)]
        );
    }
    Ok(())
}

#[test]
fn referenced_divisor_reports_the_expression_error() -> VortexResult<()> {
    let codes = PrimitiveArray::from_iter([1u32, 2, 0]);
    let dict = DictArray::try_new(codes.into_array(), checked_values()?)?;
    let plan = group(vec![ColumnPlan::resident(dict.into_array())]);
    let query = Query {
        rows: None,
        filter: None,
        ordered: true,
        wanted: Wanted::All,
        emit: Emit::Project(pack([("k", col("a"))], Nullability::NonNullable).bind(plan.dtype())?),
    };
    let setup = image::Setup {
        batch: 1,
        sources: image::one(b"test"),
        ..Default::default()
    };
    let error = image::scan(plan, query, &SESSION, setup, |_, _| unreachable!())
        .err()
        .expect("last row divides by zero");
    assert!(
        error
            .to_string()
            .contains("DuckDB Division by zero (dividend=10)"),
        "{error}"
    );
    Ok(())
}
