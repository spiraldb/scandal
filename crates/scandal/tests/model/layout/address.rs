//! The engine replaces any scalar function with id `vortex.row_idx` by each
//! row's physical address in the scan root. Splits must keep root addresses.

use scandal::plan::{
    Arity, ChildName, ExecutionArgs, Expression, ScalarEmptyOptions, ScalarFnExprExt, ScalarFnId,
    ScalarFnVTable,
};
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::kernel::SupportsFn;
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_bail};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

#[derive(Clone, Debug)]
struct RowAddress;

impl ScalarFnVTable for RowAddress {
    type Options = ScalarEmptyOptions;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("vortex.row_idx");
        *ID
    }

    fn serialize(&self, _: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(&self, _: &[u8], _: &VortexSession) -> VortexResult<Self::Options> {
        Ok(ScalarEmptyOptions)
    }

    fn arity(&self, _: &Self::Options) -> Arity {
        Arity::Exact(0)
    }

    fn child_name(&self, _: &Self::Options, _: usize) -> ChildName {
        ChildName::from("unused")
    }

    fn return_dtype(&self, _: &Self::Options, _: &[DType]) -> VortexResult<DType> {
        Ok(DType::Primitive(PType::U64, Nullability::NonNullable))
    }

    fn supports(&self, _: SupportsFn<'_>, _: &Self::Options, args: &[DType]) -> bool {
        args.is_empty()
    }

    /// Never reached: the engine substitutes the scan's own row addresses.
    fn execute(
        &self,
        _: &Self::Options,
        _: &dyn ExecutionArgs,
        _: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        vortex_bail!("row address evaluated outside a scan")
    }
}

pub(super) fn row_address() -> Expression {
    RowAddress.new_expr(ScalarEmptyOptions, [])
}
