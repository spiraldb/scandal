//! Required byte substrings supplied by the host. Use the page decoder's
//! LIKE kernel only when the literal needs no pattern interpretation.
use memchr::memmem::Finder;
use std::fmt;
use vortex_array::arrays::{BoolArray, VarBinViewArray};
use vortex_array::dtype::DType;
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_bail};
use vortex_expr::{Expression, ScalarFnExprExt, col, lit};
use vortex_functions::expr::like;
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(super) struct Literal(pub Vec<u8>);

impl fmt::Display for Literal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:x?}", self.0)
    }
}

impl Literal {
    pub fn predicate(&self, name: &str, dtype: &DType) -> Expression {
        let input = col(name.to_owned());
        if matches!(dtype, DType::Utf8(_))
            && let Ok(s) = std::str::from_utf8(&self.0)
            && !s.contains(['%', '_', '\\'])
        {
            return like(input, lit(format!("%{s}%")));
        }
        Contains.new_expr(self.clone(), [input])
    }
}

#[derive(Debug, Clone)]
struct Contains;
impl ScalarFnVTable for Contains {
    type Options = Literal;
    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.c.contains_bytes");
        *ID
    }
    fn serialize(&self, _: &Literal) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }
    fn deserialize(&self, _: &[u8], _: &VortexSession) -> VortexResult<Literal> {
        vortex_bail!("host-only byte predicate")
    }
    fn arity(&self, _: &Literal) -> Arity {
        Arity::Exact(1)
    }
    fn child_name(&self, _: &Literal, _: usize) -> ChildName {
        ChildName::from("input")
    }
    fn is_strict(&self, _: &Literal) -> bool {
        true
    }
    fn is_infallible(&self, _: &Literal) -> bool {
        true
    }
    fn return_dtype(&self, _: &Literal, args: &[DType]) -> VortexResult<DType> {
        match args {
            [DType::Binary(n) | DType::Utf8(n)] => Ok(DType::Bool(*n)),
            _ => vortex_bail!("contains requires binary or UTF-8 input"),
        }
    }
    fn supports(&self, _: SupportsFn<'_>, _: &Literal, args: &[DType]) -> bool {
        matches!(args, [DType::Binary(_) | DType::Utf8(_)])
    }
    fn execute(
        &self,
        needle: &Literal,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let array = args.get(0)?.execute::<VarBinViewArray>(ctx)?;
        let validity = array.validity()?;
        let views = array.resolved_views();
        let finder = Finder::new(&needle.0);
        let mut bits = BitBufferMut::with_capacity_in(array.len(), ctx.allocator().clone());
        for row in 0..array.len() {
            bits.append(finder.find(views.bytes(row)).is_some());
        }
        Ok(BoolArray::new(bits.freeze(), validity).into_array())
    }
}
