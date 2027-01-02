//! Arrow rounds decimal inputs once, directly to the requested float.
use arrow_schema::DataType;
use vortex_array::dtype::{DType, PType};
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_arrow::{ArrowSessionExt, ExecuteArrowExt};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_expr::{Expression, ScalarFnExprExt, cast};
use vortex_session::registry::CachedId;

#[derive(Clone)]
pub struct RoundedFloat;

impl RoundedFloat {
    /// Use the native cast when the integer and power of ten are both
    /// exactly representable, so only the final division or product rounds.
    pub fn cast(input: Expression, from: &DType, to: DType) -> Option<Expression> {
        let from = from.as_decimal_opt()?;
        let DType::Primitive(pt @ (PType::F32 | PType::F64), _) = to else {
            return None;
        };
        if pt == PType::F64
            && u32::from(from.precision()) <= f64::DIGITS
            && from.scale().unsigned_abs() <= 22
        {
            Some(cast(input, to))
        } else {
            Some(Self.new_expr(pt, [input]))
        }
    }

    pub(crate) fn endpoint(value: &Scalar, to: PType) -> Option<Scalar> {
        let scale = value.dtype().as_decimal_opt()?.scale();
        let n = value.as_decimal().decimal_value()?.as_i256();
        let text = format!("{n}e{}", -i16::from(scale));
        match to {
            PType::F32 => Some(text.parse::<f32>().ok()?.into()),
            PType::F64 => Some(text.parse::<f64>().ok()?.into()),
            _ => None,
        }
    }
}

impl ScalarFnVTable for RoundedFloat {
    type Options = PType;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.rounded_float");
        *ID
    }
    fn arity(&self, _: &PType) -> Arity {
        Arity::Exact(1)
    }
    fn child_name(&self, _: &PType, _: usize) -> ChildName {
        ChildName::from("decimal")
    }

    fn return_dtype(&self, to: &PType, args: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(
            matches!(args, [DType::Decimal(..)]) && matches!(to, PType::F32 | PType::F64),
            "expected a decimal to float cast"
        );
        Ok(DType::Primitive(*to, args[0].nullability()))
    }

    fn supports(&self, _: SupportsFn<'_>, to: &PType, args: &[DType]) -> bool {
        self.return_dtype(to, args).is_ok()
    }
    fn is_infallible(&self, _: &PType) -> bool {
        true
    }
    fn is_strict(&self, _: &PType) -> bool {
        true
    }

    fn execute(
        &self,
        to: &PType,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let input = args.get(0)?;
        let nullable = input.dtype().is_nullable();
        let array = input.execute_arrow(None, ctx)?;
        let target = if *to == PType::F32 {
            DataType::Float32
        } else {
            DataType::Float64
        };
        let result = arrow_cast::cast(array.as_ref(), &target).map_err(|e| vortex_err!("{e}"))?;
        ctx.session().arrow().from_arrow_array(result, nullable)
    }
}
