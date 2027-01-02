//! Search a UTF-8 value for any of a fixed set of literal substrings.

use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::Arc;

use aho_corasick::AhoCorasick;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{
    BoolArray, Constant, ConstantArray, Dict, DictArray, VarBinView, VarBinViewArray,
};
use vortex_array::dtype::DType;
use vortex_array::kernel::SupportsFn;
use vortex_array::matcher::Matcher;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::BitBufferMut;
use vortex_error::{VortexResult, vortex_bail};
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;

// Stop as soon as a wrapper exposes an encoding we can search directly.
struct Searchable;

impl Matcher for Searchable {
    type Match<'a> = &'a ArrayRef;

    fn matches(array: &ArrayRef) -> bool {
        array.is::<Constant>() || array.is::<Dict>() || array.is::<VarBinView>()
    }

    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        Self::matches(array).then_some(array)
    }
}

#[derive(Clone, Debug)]
pub struct ContainsAnyOptions {
    needles: Arc<[String]>,
    matcher: AhoCorasick,
}

impl ContainsAnyOptions {
    pub fn try_new(needles: Vec<String>) -> Result<Self, aho_corasick::BuildError> {
        Ok(Self {
            matcher: AhoCorasick::new(&needles)?,
            needles: needles.into(),
        })
    }

    pub fn matches_empty(&self) -> bool {
        self.matcher.is_match(b"")
    }

    fn evaluate(&self, input: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let input = if Searchable::matches(&input) {
            input
        } else {
            input.execute_until::<Searchable>(ctx)?
        };
        if let Some(c) = input.as_opt::<Constant>() {
            let dtype = DType::Bool(input.dtype().nullability());
            let result = match c.scalar().as_utf8().value() {
                Some(s) => Scalar::bool(self.matcher.is_match(s.as_str()), dtype.nullability()),
                None => Scalar::null(dtype),
            };
            return Ok(ConstantArray::new(result, input.len()).into_array());
        }
        // For sparse codes, materialize the selected strings before searching.
        if let Some(dict) = input.as_opt::<Dict>()
            && dict.values().len() <= dict.codes().len()
        {
            let values = self.evaluate(dict.values().clone(), ctx)?;
            return Ok(DictArray::try_new(dict.codes().clone(), values)?.into_array());
        }

        let strings = input.execute::<VarBinViewArray>(ctx)?;
        let views = strings.resolved_views();
        let mut bits = BitBufferMut::with_capacity_in(strings.len(), ctx.allocator().clone());
        for row in 0..strings.len() {
            bits.append(self.matcher.is_match(views.bytes(row)));
        }
        Ok(BoolArray::new(bits.freeze(), strings.validity()?).into_array())
    }
}

impl PartialEq for ContainsAnyOptions {
    fn eq(&self, other: &Self) -> bool {
        self.needles == other.needles
    }
}

impl Eq for ContainsAnyOptions {}

impl Hash for ContainsAnyOptions {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.needles.hash(state);
    }
}

impl fmt::Display for ContainsAnyOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "contains_any({:?})", self.needles)
    }
}

#[derive(Clone, Debug)]
pub struct ContainsAny;

impl ScalarFnVTable for ContainsAny {
    type Options = ContainsAnyOptions;

    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("scandal.contains_any");
        *ID
    }

    fn serialize(&self, _options: &Self::Options) -> VortexResult<Option<Vec<u8>>> {
        Ok(None)
    }

    fn deserialize(
        &self,
        _metadata: &[u8],
        _session: &VortexSession,
    ) -> VortexResult<Self::Options> {
        vortex_bail!("ContainsAny is an in-memory function")
    }

    fn arity(&self, _options: &Self::Options) -> Arity {
        Arity::Exact(1)
    }

    fn child_name(&self, _options: &Self::Options, _index: usize) -> ChildName {
        ChildName::from("input")
    }

    fn is_strict(&self, _options: &Self::Options) -> bool {
        true
    }

    fn is_infallible(&self, _options: &Self::Options) -> bool {
        true
    }

    fn return_dtype(&self, _options: &Self::Options, args: &[DType]) -> VortexResult<DType> {
        match args {
            [DType::Utf8(n)] => Ok(DType::Bool(*n)),
            _ => vortex_bail!("ContainsAny requires a UTF-8 input"),
        }
    }

    fn supports(
        &self,
        _supports: SupportsFn<'_>,
        _options: &Self::Options,
        args: &[DType],
    ) -> bool {
        matches!(args, [DType::Utf8(_)])
    }

    fn execute(
        &self,
        options: &Self::Options,
        args: &dyn ExecutionArgs,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        options.evaluate(args.get(0)?, ctx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_array::arrays::PrimitiveArray;
    use vortex_error::vortex_err;

    #[test]
    fn sparse_dictionary_searches_only_selected_strings() -> VortexResult<()> {
        let session = VortexSession::empty();
        vortex_array::initialize(&session);
        let mut ctx = ExecutionCtx::new(session);
        let options = ContainsAnyOptions::try_new(vec!["foo".into(), "bar".into()])
            .map_err(|err| vortex_err!("matcher build failed: {err}"))?;
        let values = VarBinViewArray::from_iter_nullable_str([
            Some("unused foo"),
            None,
            Some("miss"),
            Some("unused bar"),
            Some("xxbar"),
            Some("unused"),
        ]);
        let codes = PrimitiveArray::from_option_iter([Some(4u32), None, Some(2), Some(1), Some(4)]);
        let dict = DictArray::try_new(codes.into_array(), values.into_array())?;
        let result = options.evaluate(dict.into_array(), &mut ctx)?;
        // A dictionary result would mean we searched every entry.
        assert!(result.is::<vortex_array::arrays::Bool>());
        let expected = [Some(true), None, Some(false), None, Some(true)];
        assert_eq!(result.len(), expected.len());
        for (row, value) in expected.into_iter().enumerate() {
            assert_eq!(
                result.execute_scalar(row, &mut ctx)?.as_bool().value(),
                value
            );
        }
        Ok(())
    }
}
