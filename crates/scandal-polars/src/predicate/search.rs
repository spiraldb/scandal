//! Fixed Polars regexes run on the scan workers with the same Rust regex
//! semantics as str.contains. Invalid patterns stay with the host.
use std::fmt;
use std::hash::{Hash, Hasher};

use memchr::memmem::Finder;
use regex::Regex;
use regex_syntax::hir::HirKind;
use vortex_array::arrays::{BoolArray, VarBinViewArray};
use vortex_array::dtype::DType;
use vortex_array::kernel::SupportsFn;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_ensure};
use vortex_expr::{Expression, ScalarFnExprExt};
use vortex_session::registry::CachedId;

pub(super) fn contains(input: Expression, pattern: &str) -> Option<Expression> {
    let regex = Regex::new(pattern).ok()?;
    // A literal directly in a concatenation is mandatory even when other
    // children contain alternatives or optional repetitions.
    let hir = regex_syntax::parse(pattern).ok()?;
    let required = match hir.kind() {
        HirKind::Concat(parts) => parts
            .iter()
            .filter_map(|part| match part.kind() {
                HirKind::Literal(bytes) => Some(&bytes.0),
                _ => None,
            })
            .max_by_key(|bytes| bytes.len())
            .map(|bytes| Finder::new(bytes).into_owned()),
        _ => None,
    };
    Some(Contains.new_expr(Pattern { regex, required }, [input]))
}

#[derive(Clone, Debug)]
struct Pattern {
    regex: Regex,
    required: Option<Finder<'static>>,
}

impl PartialEq for Pattern {
    fn eq(&self, other: &Self) -> bool {
        self.regex.as_str() == other.regex.as_str()
    }
}
impl Eq for Pattern {}
impl Hash for Pattern {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.regex.as_str().hash(state);
    }
}
impl fmt::Display for Pattern {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.regex.fmt(f)
    }
}

#[derive(Clone)]
struct Contains;

impl ScalarFnVTable for Contains {
    type Options = Pattern;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.polars.regex_contains");
        *ID
    }
    fn arity(&self, _: &Pattern) -> Arity {
        Arity::Exact(1)
    }
    fn child_name(&self, _: &Pattern, _: usize) -> ChildName {
        ChildName::from("string")
    }
    fn supports(&self, _: SupportsFn<'_>, _: &Pattern, args: &[DType]) -> bool {
        matches!(args, [DType::Utf8(_)])
    }
    fn return_dtype(&self, _: &Pattern, args: &[DType]) -> VortexResult<DType> {
        vortex_ensure!(matches!(args, [DType::Utf8(_)]), "expected a string");
        Ok(DType::Bool(args[0].nullability()))
    }
    fn is_infallible(&self, _: &Pattern) -> bool {
        true
    }
    fn execute(
        &self,
        pattern: &Pattern,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let values = args.get(0)?.execute::<VarBinViewArray>(ctx)?;
        let resolved = values.resolved_views();
        // Each worker gets its own matching scratch space.
        let regex = pattern.regex.clone();
        let mut bits = BitBufferMut::with_capacity_in(values.len(), ctx.allocator().clone());
        for row in 0..values.len() {
            let bytes = resolved.bytes(row);
            bits.append(
                pattern
                    .required
                    .as_ref()
                    .is_none_or(|needle| needle.find(bytes).is_some())
                    && std::str::from_utf8(bytes).is_ok_and(|s| regex.is_match(s)),
            );
        }
        Ok(BoolArray::new(bits.freeze(), values.validity()?).into_array())
    }
}
