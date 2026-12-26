//! Pure slot recipes. The frontier supplies the bound expression, input layout
//! and selection. Decoded inputs and projected outputs are Vortex ArrayRefs.
use std::ops::Range;

use scandal::compile::apply_bound_rebound;
use scandal::kernel::project::execute_projected_array;
use scandal_next_core::seam::{Buffer, Inputs, Kinds, Selection, Step, Value};
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::chunked::ChunkedArrayExt;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::struct_::StructArraySlotsExt;
use vortex_array::arrays::Struct;
use vortex_array::arrays::{BoolArray, Chunked, ChunkedArray, Dict, DictArray, PrimitiveArray};
use vortex_array::expr::BoundExpression as Expr;
use vortex_array::optimizer::ArrayOptimizer;
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray, match_each_integer_ptype};
use vortex_buffer::{Alignment, ByteBuffer};
use vortex_error::{VortexError, VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;
use vortex_session::VortexSession;

use crate::plan::Input;
use crate::selection::Rows;

pub type Recipe = Box<dyn Fn(Inputs<'_, Engine>) -> VortexResult<Step> + Send + Sync>;

mod emit;
pub(crate) use emit::{Measure,distinct,Groups,pack,partial,reduce,unnest};
mod residual;
pub use residual::Residual;
pub(crate) use residual::concatenate;
pub(crate) use residual::apply;
#[cfg(test)]
pub(crate) use residual::{Lookup, eval};
#[cfg(test)]
mod tests;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub struct Engine;

impl Kinds for Engine {
    type Scratch = scandal::kernel::group_by::GroupScratch;
    type Selection = Rows;
    type Error = VortexError;
    type Bytes = Bytes;

    fn retained(output: &Value, inputs: &[Option<&Value>], keep: &mut dyn FnMut(usize)) {
        let Some(pack) = output.downcast_ref::<ArrayRef>().and_then(|a| a.as_opt::<Struct>()) else { return };
        // Direct columns occupy one position. A dictionary and its codes
        // occupy two. Only inherit a field that is still the very same array.
        let mut fields = pack.fields().iter();
        for (i,input) in inputs.iter().enumerate() {
            let Some(a) = input.and_then(Value::downcast_ref::<ArrayRef>) else { continue };
            let Some(field) = fields.next() else { break };
            if ArrayRef::ptr_eq(a,field) { keep(i); }
        }
    }
}

#[derive(Clone)]
pub struct Bytes(pub ByteBuffer);

impl Bytes {
    /// The bytes as a recipe takes them. What a device claims of their alignment ends here: whether
    /// a span is the whole of a read or a slice of one depends on how reads were joined, and no
    /// reader may see that. A format that needs alignment asks the buffer for it.
    pub(crate) fn input(self) -> Input { Input::Bytes(self.0.aligned(Alignment::none())) }
}

impl Buffer for Bytes {
    fn len(&self) -> usize { self.0.len() }

    fn slice(&self, range: Range<usize>) -> Self { Self(self.0.slice_unaligned(range)) }

    fn concat(parts: &[Self]) -> Self {
        if let [one] = parts { return one.clone() }
        let mut out = Vec::with_capacity(parts.iter().map(Self::len).sum());
        for part in parts { out.extend_from_slice(&part.0) }
        Self(out.into())
    }
}

fn array(input: Option<&Value>) -> VortexResult<&ArrayRef> {
    input.and_then(Value::downcast_ref).ok_or_else(|| vortex_err!("expected decoded array"))
}

fn ready(a: ArrayRef) -> Step {
    let bytes = a.nbytes() as usize;
    Step::Ready(Value::new(a), bytes)
}

/// Work::Narrow. The decoded array is packed in the order of `from`.
pub fn narrow(session: VortexSession, from: Rows) -> Recipe {
    Box::new(move |input| {
        let [value] = input.values[..] else { return Err(vortex_err!("expected one column")) };
        let a = array(value)?;
        vortex_ensure!(a.len() as u64 == from.count(), "wrong decoded length");
        let rows = input.under.as_set();
        vortex_ensure!(rows.difference(from.as_set()).is_empty(), "narrow added rows");
        if rows.len() == from.count() { return Ok(ready(a.clone())) }
        let mask = from.as_set().subset_positional_mask(rows);
        Ok(ready(compact(a, mask, &mut ExecutionCtx::new(session.clone()))?))
    })
}

/// Release rejected rows without copying a shared dictionary into every batch.
pub(crate) fn compact(array: &ArrayRef, mask: Mask, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    if let Some(chunks) = array.as_opt::<Chunked>() && !mask.all_false() {
        let mut kept = vec![];
        for (i, range) in chunks.chunk_offset_values().windows(2).enumerate() {
            let part = mask.slice(range[0]..range[1]);
            if part.all_false() { continue }
            let chunk = chunks.chunk(i);
            kept.push(if part.all_true() { chunk.clone() } else { compact(chunk, part, ctx)? });
        }
        if kept.len() == 1 { return Ok(kept.pop().unwrap()) }
        return Ok(ChunkedArray::try_new(kept, array.dtype().clone())?.into_array());
    }
    // Push a filter through lazy slices before deciding whether the codes pay.
    let selected = array.filter(mask)?.optimize_ctx(ctx)?;
    if let Some(dict) = selected.as_opt::<Dict>() && dict.len() >= dict.values().len() {
        let codes = dict.codes().clone().execute::<Canonical>(ctx)?.into_array();
        return Ok(DictArray::try_new(codes, dict.values().clone())?.into_array());
    }
    Ok(selected.execute::<Canonical>(ctx)?.into_array())
}

/// An entry range keeps failures in its own coordinates. A failed vector
/// evaluation cannot identify the bad entry, so isolate it on the slow path.
struct Table {
    rows: Range<u64>,
    data: Data,
}

enum Data {
    Array(ArrayRef),
    Individual(Vec<VortexResult<Scalar>>),
}

/// Work::Eval on values. Supply the full values array or exactly the decoded
/// range. The key covers all entries of that range, independently of codes.
pub fn entries(session: VortexSession, expr: Expr) -> Recipe {
    Box::new(move |input| {
        let [value] = input.values[..] else { return Err(vortex_err!("expected one values array")) };
        let values = match value.and_then(Value::downcast_ref::<crate::plan::Value>) {
            Some(cell) => cell.downcast_ref::<crate::condition::Dictionary>()
                .ok_or_else(|| vortex_err!("expected dictionary"))?.array.as_ref(),
            None => array(value)?,
        };
        let rows = input.rows;
        vortex_ensure!(rows.start <= rows.end && *input.under == Rows::all(rows.clone()), "expected complete entry range");
        let slice = if values.len() as u64 == rows.end - rows.start {
            values.clone()
        } else {
            vortex_ensure!(rows.end <= values.len() as u64, "short values array");
            values.slice(rows.start as usize..rows.end as usize)?
        };
        let mut ctx = ExecutionCtx::new(session.clone());
        let result = apply_bound_rebound(slice.clone(), &expr)
            .and_then(|a| execute_projected_array(a, &mut ctx));
        let (data, weight) = match result {
            Ok(a) => {
                let bytes = a.nbytes() as usize;
                (Data::Array(a), bytes)
            }
            Err(_) => {
                let cells = (0..slice.len()).map(|i| {
                    let value = slice.execute_scalar(i, &mut ctx)?;
                    residual::eval(&expr, value, &mut ctx)
                }).collect::<Vec<_>>();
                let bytes = size_of_val(cells.as_slice());
                (Data::Individual(cells), bytes)
            }
        };
        Ok(Step::Ready(Value::new(Table { rows, data }), weight))
    })
}

#[cfg(test)]
thread_local! {
    static WIDENED: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn checked_codes(codes: ArrayRef, len: usize, ctx: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
    vortex_ensure!(codes.dtype().is_int(), "expected integer dictionary indices");
    let codes = codes.execute::<PrimitiveArray>(ctx)?;
    let in_range = match_each_integer_ptype!(codes.ptype(), |I| {
        let slice = codes.as_slice::<I>();
        // Reduce in the native code width. Only inspect validity if
        // an outlier could be the unused payload of a null code.
        I::MIN == 0 && (I::MAX as u64) < len as u64
            || (I::MIN == 0 || slice.iter().copied().min().is_none_or(|i| i128::from(i) >= 0))
                && slice.iter().copied().max().is_none_or(|i| {
                    #[cfg(test)]
                    WIDENED.set(WIDENED.get() + 1);
                    (i as u64) < len as u64
                })
            || slice.iter().zip(codes.validity()?.execute_mask(codes.len(), ctx)?.iter())
                .all(|(&i, ok)| !ok || (i as u64) < len as u64)
    });
    vortex_ensure!(in_range, "dictionary code outside {len} entries");
    Ok(codes.into_array())
}

/// Only the final filter collapses unknown to false. Null codes test the
/// original expression on a typed null, independently of any null entries.
pub(crate) fn gather_hits(codes: &ArrayRef, entries: &Mask, ctx: &mut ExecutionCtx,
                          null_passes: impl FnOnce(&mut ExecutionCtx) -> VortexResult<bool>) -> VortexResult<Mask> {
    let hits = scandal::kernel::eval_codes_mask(codes, entries, ctx)?;
    if codes.dtype().is_nullable() {
        let valid = codes.validity()?.execute_mask(codes.len(), ctx)?;
        if !valid.all_true() && null_passes(ctx)? { return Ok(hits | &!valid) }
    }
    Ok(hits)
}

/// A successful infallible range can also prove a condition before codes arrive.
pub(crate) fn entry_array(value: &Value) -> Option<&ArrayRef> {
    match &value.downcast_ref::<Table>()?.data {
        Data::Array(array) => Some(array),
        Data::Individual(_) => None,
    }
}
