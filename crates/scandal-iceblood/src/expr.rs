use memchr::memmem::Finder;
use prost::Message;
use scandal_c::{
    encode_dtype, scandal_dynamic, scandal_dynamic_new, scandal_dynamic_set, scandal_session, take,
};
use std::fmt;
use std::ptr::{null, null_mut};
use vortex_array::arrays::{BoolArray, PrimitiveArray, VarBinViewArray};
use vortex_array::dtype::{DType, PType};
use vortex_array::kernel::SupportsFn;
use vortex_array::proto::expr::Expr;
use vortex_array::scalar::Scalar;
use vortex_array::scalar_fn::{Arity, ChildName, ExecutionArgs, ScalarFnId, ScalarFnVTable};
use vortex_array::session::SessionRegisterExt;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBufferMut, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_expr::proto::ExprSerializeProtoExt;
use vortex_expr::{
    Expression, ScalarFnExprExt, and, and_collect, col, eq, gt_eq, is_not_null, lit, lt_eq, not_eq,
    or_collect,
};
use vortex_functions::dynamic_expression::input_field_name;
use vortex_functions::expr::like;
use vortex_session::VortexSession;
use vortex_session::registry::CachedId;
use vortex_temporal::datetime::{Date, TimeUnit, Timestamp};

pub enum Filter {
    Expression(Vec<u8>),
    Nonempty(usize),
    Members(usize, Vec<Vec<u8>>),
    Contains(usize, Vec<u8>),
    Range(usize, i64, i64, Option<i64>),
    Cutoff(usize),
}

// One shared registry for all files in the host session.
#[unsafe(no_mangle)]
extern "C" fn ibq_register(session: &scandal_session) -> i32 {
    super::run(-1, || {
        vortex_layout::initialize(session);
        vortex_file::register_default_encodings(session);
        session.register_scalar_fn(Contains);
        Ok(0)
    })
}

pub fn filters(
    session: *const scandal_session,
    root: &DType,
    names: &[String],
    filters: &[Filter],
) -> VortexResult<(Vec<u8>, *mut scandal_dynamic)> {
    if filters.is_empty() {
        return Ok((Vec::new(), null_mut()));
    }
    // SAFETY: the adapter retains its session through request construction.
    let session = unsafe { session.as_ref() }.ok_or_else(|| vortex_err!("missing session"))?;
    let fields = root
        .as_struct_fields_opt()
        .ok_or_else(|| vortex_err!("expected a struct"))?;
    let mut terms = Vec::new();
    let mut cutoff = None;
    let column = |i: usize| -> VortexResult<_> {
        let name = names
            .get(i)
            .ok_or_else(|| vortex_err!("invalid column index {i}"))?;
        let dtype = fields
            .field(name)
            .ok_or_else(|| vortex_err!("missing column {name}"))?;
        Ok((col(name.clone()), dtype))
    };
    for filter in filters {
        terms.push(match filter {
            Filter::Expression(wire) => super::descriptor::predicate(wire, root)?,
            Filter::Nonempty(i) => {
                let (input, dtype) = column(*i)?;
                not_eq(input, text(&dtype, &[])?)
            }
            Filter::Range(i, lo, hi, excluded) => {
                let (input, dtype) = column(*i)?;
                range(input, &dtype, *lo, *hi, *excluded)?
            }
            Filter::Members(i, values) => {
                let (input, dtype) = column(*i)?;
                let tests = values
                    .iter()
                    .map(|value| Ok(eq(input.clone(), text(&dtype, value)?)))
                    .collect::<VortexResult<Vec<_>>>()?;
                or_collect(tests).unwrap_or_else(|| lit(false))
            }
            Filter::Contains(i, bytes) => {
                let (input, dtype) = column(*i)?;
                vortex_ensure!(
                    matches!(dtype, DType::Binary(_) | DType::Utf8(_)),
                    "expected binary or UTF-8"
                );
                Match::Contains.expression(input, &dtype, bytes)
            }
            Filter::Cutoff(i) => {
                let (input, dtype) = column(*i)?;
                vortex_ensure!(cutoff.is_none(), "only one order bound is supported");
                vortex_ensure!(
                    matches!(dtype, DType::Binary(_) | DType::Utf8(_)),
                    "expected binary or UTF-8"
                );
                cutoff = Some((input, encode_dtype(&dtype)?));
                continue;
            }
        });
    }

    let predicate = and_collect(terms);
    let Some((input, dtype)) = cutoff else {
        let expr = predicate.ok_or_else(|| vortex_err!("missing predicate"))?;
        return Ok((expr.serialize_proto()?.encode_to_vec(), null_mut()));
    };
    // The C decoder resolves dynamic references by slot in the request.
    let reference = Expr {
        id: "vortex.dynamic_expression".into(),
        metadata: Some(0_u32.to_le_bytes().to_vec()),
        children: vec![input.serialize_proto()?],
    };
    let expr = if let Some(predicate) = predicate {
        let mut combined = and(predicate, lit(true)).serialize_proto()?;
        combined.children[1] = reference;
        combined
    } else {
        reference
    };
    let mut err = null_mut();
    // SAFETY: the descriptor and session remain live through decoding.
    let dynamic = unsafe { scandal_dynamic_new(session, &dtype.as_slice().into(), 1, &mut err) };
    if dynamic.is_null() {
        // SAFETY: the failed call transfers ownership of its error.
        vortex_bail!(
            "creating order bound: {}",
            unsafe { take(err) }.to_string_lossy()
        );
    }
    Ok((expr.encode_to_vec(), dynamic))
}

pub(super) fn text(dtype: &DType, bytes: &[u8]) -> VortexResult<Expression> {
    match dtype {
        DType::Binary(_) => Ok(lit(ByteBuffer::copy_from(bytes))),
        DType::Utf8(_) => Ok(lit(std::str::from_utf8(bytes)
            .map_err(|e| vortex_err!("invalid UTF-8 bound: {e}"))?
            .to_owned())),
        _ => vortex_bail!("expected binary or UTF-8, got {dtype}"),
    }
}

pub fn update(
    dynamic: *mut scandal_dynamic,
    dtype: &DType,
    descending: bool,
    bytes: &[u8],
) -> VortexResult<()> {
    vortex_ensure!(!dynamic.is_null(), "missing order bound");
    let input = col(input_field_name(0));
    let bound = text(dtype, bytes)?;
    let body = if descending {
        gt_eq(input, bound)
    } else {
        lt_eq(input, bound)
    };
    let body = body.serialize_proto()?.encode_to_vec();
    let mut err = null_mut();
    // SAFETY: the adapter owns the source and the body lives through publication.
    if !unsafe { scandal_dynamic_set(dynamic, body.as_slice().into(), null(), 0, &mut err) } {
        // SAFETY: the failed call transfers ownership of its error.
        vortex_bail!(
            "publishing order bound: {}",
            unsafe { take(err) }.to_string_lossy()
        );
    }
    Ok(())
}

fn range(
    input: Expression,
    dtype: &DType,
    lo: i64,
    hi: i64,
    excluded: Option<i64>,
) -> VortexResult<Expression> {
    let (min, max, scale) = match dtype {
        DType::Bool(_) => (0, 1, 1),
        DType::Primitive(PType::U8, _) => (0, u8::MAX as i64, 1),
        DType::Primitive(PType::U16, _) => (0, u16::MAX as i64, 1),
        DType::Primitive(PType::U32, _) => (0, u32::MAX as i64, 1),
        DType::Extension(ext) if ext.metadata_opt::<Date>() == Some(&TimeUnit::Days) => {
            (i32::MIN as i64, i32::MAX as i64, 1)
        }
        DType::Primitive(PType::I8, _) => (i8::MIN as i64, i8::MAX as i64, 1),
        DType::Primitive(PType::I16, _) => (i16::MIN as i64, i16::MAX as i64, 1),
        DType::Primitive(PType::I32, _) => (i32::MIN as i64, i32::MAX as i64, 1),
        DType::Primitive(PType::I64, _) => (i64::MIN, i64::MAX, 1),
        DType::Extension(ext) if ext.is::<Timestamp>() => {
            let scale = match ext.metadata_opt::<Timestamp>().map(|ts| ts.unit) {
                Some(TimeUnit::Seconds) => 1_000_000,
                Some(TimeUnit::Milliseconds) => 1_000,
                Some(TimeUnit::Microseconds) => 1,
                _ => vortex_bail!("unsupported timestamp unit"),
            };
            (i64::MIN, i64::MAX, scale)
        }
        _ => vortex_bail!("unsupported range type {dtype}"),
    };
    // Round inward even before the epoch. Only exact ticks can be excluded.
    let lo = (lo.div_euclid(scale) + i64::from(lo % scale != 0)).max(min);
    let hi = hi.div_euclid(scale).min(max);
    let excluded = excluded.filter(|x| x % scale == 0).map(|x| x / scale);
    if lo > hi || (lo == hi && excluded == Some(lo)) {
        return Ok(lit(false));
    }
    let value = |x: i64| match dtype {
        DType::Bool(_) => Ok(lit(x != 0)),
        DType::Extension(ext) => Ok(lit(Scalar::extension_ref(
            ext.clone(),
            Scalar::from(x).cast(ext.storage_dtype())?,
        ))),
        _ => Scalar::from(x).cast(dtype).map(lit),
    };
    if lo == hi {
        return Ok(eq(input, value(lo)?));
    }
    let mut terms = Vec::new();
    if lo > min {
        terms.push(gt_eq(input.clone(), value(lo)?));
    }
    if hi < max {
        terms.push(lt_eq(input.clone(), value(hi)?));
    }
    if let Some(x) = excluded.filter(|x| (lo..=hi).contains(x)) {
        terms.push(not_eq(input.clone(), value(x)?));
    }
    Ok(and_collect(terms).unwrap_or_else(|| is_not_null(input)))
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(super) struct Literal(Vec<u8>, Match);

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
pub(super) enum Match {
    Contains,
    Starts,
    Ends,
    Position,
}

impl Match {
    pub(super) fn expression(self, input: Expression, dtype: &DType, bytes: &[u8]) -> Expression {
        if matches!(dtype, DType::Utf8(_))
            && let Ok(s) = std::str::from_utf8(bytes)
            && !s.contains(['%', '_', '\\'])
        {
            let pattern = match self {
                Self::Contains => format!("%{s}%"),
                Self::Starts => format!("{s}%"),
                Self::Ends => format!("%{s}"),
                Self::Position => return vortex_functions::expr::strpos(input, lit(s.to_owned())),
            };
            like(input, lit(pattern))
        } else {
            Contains.new_expr(Literal(bytes.to_vec(), self), [input])
        }
    }
}

impl fmt::Display for Literal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:x?}", self.0)
    }
}

#[derive(Debug, Clone)]
pub(super) struct Contains;
impl ScalarFnVTable for Contains {
    type Options = Literal;
    fn id(&self) -> ScalarFnId {
        static ID: CachedId = CachedId::new("iceblood.contains_bytes");
        *ID
    }
    fn serialize(&self, needle: &Literal) -> VortexResult<Option<Vec<u8>>> {
        let mut bytes = vec![needle.1 as u8];
        bytes.extend_from_slice(&needle.0);
        Ok(Some(bytes))
    }
    fn deserialize(&self, bytes: &[u8], _: &VortexSession) -> VortexResult<Literal> {
        let kind = match bytes.first() {
            Some(0) => Match::Contains,
            Some(1) => Match::Starts,
            Some(2) => Match::Ends,
            Some(3) => Match::Position,
            _ => vortex_bail!("invalid byte match"),
        };
        Ok(Literal(bytes[1..].to_vec(), kind))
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
    fn return_dtype(&self, needle: &Literal, args: &[DType]) -> VortexResult<DType> {
        match args {
            [DType::Binary(n) | DType::Utf8(n)] if needle.1 == Match::Position => {
                Ok(DType::Primitive(PType::I64, *n))
            }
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
        // Iceblood Text may be stored as Binary. Its character positions
        // count UTF-8 leading bytes and start at one, just like Vortex strpos.
        if needle.1 == Match::Position {
            let mut out = BufferMut::with_capacity_in(array.len(), ctx.allocator().clone());
            for row in 0..array.len() {
                let bytes = views.bytes(row);
                out.push(finder.find(bytes).map_or(0_i64, |end| {
                    1 + bytes[..end].iter().filter(|b| **b & 0xc0 != 0x80).count() as i64
                }));
            }
            return Ok(PrimitiveArray::new(out.freeze(), validity).into_array());
        }
        let mut bits = BitBufferMut::with_capacity_in(array.len(), ctx.allocator().clone());
        for row in 0..array.len() {
            let bytes = views.bytes(row);
            bits.append(match needle.1 {
                Match::Contains => finder.find(bytes).is_some(),
                Match::Starts => bytes.starts_with(&needle.0),
                Match::Ends => bytes.ends_with(&needle.0),
                Match::Position => unreachable!(),
            });
        }
        Ok(BoolArray::new(bits.freeze(), validity).into_array())
    }
}

#[cfg(test)]
mod tests {
    use super::range;
    use vortex_array::arrays::{BoolArray, StructArray};
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_error::VortexResult;
    use vortex_expr::{ArrayExprExt, col};

    #[test]
    fn boolean_ranges_match_host_integers_and_reject_nulls() -> VortexResult<()> {
        let session = scandal::session::new_scan_session();
        let mut ctx = session.create_execution_ctx();
        let flags = BoolArray::from_iter([Some(false), Some(true), None]).into_array();
        let input = StructArray::from_fields(&[("flag", flags.clone())])?.into_array();
        for (lo, hi) in [
            (i64::MIN, i64::MAX),
            (i64::MIN, 0),
            (1, i64::MAX),
            (i64::MIN, -1),
            (2, i64::MAX),
            (1, 0),
        ] {
            for excluded in [None, Some(0), Some(1), Some(i64::MAX)] {
                let predicate = range(col("flag"), flags.dtype(), lo, hi, excluded)?;
                let out = input
                    .clone()
                    .apply(&predicate)?
                    .execute::<BoolArray>(&mut ctx)?;
                let valid = out.validity()?.execute_mask(out.len(), &mut ctx)?;
                let bits = out.into_bit_buffer();
                for (i, value) in [Some(0), Some(1), None].into_iter().enumerate() {
                    let expected =
                        value.is_some_and(|v| (lo..=hi).contains(&v) && Some(v) != excluded);
                    assert_eq!(
                        valid.value(i) && bits.value(i),
                        expected,
                        "{value:?} in {lo}..={hi} excluding {excluded:?}"
                    );
                }
            }
        }
        Ok(())
    }
}
