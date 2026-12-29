//! Preserve encoded children and parent runs through selection and gathering.
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::runend::{RunEndArrayExt, RunEndArraySlotsExt};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{DictArray, Filter, PrimitiveArray, RunEnd, StructArray};
use vortex_array::matcher::Matcher;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBuffer, BitBufferMut, BufferAllocatorRef};
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::output::build_ends_array;
use super::output::wrap_in_run_end;

fn compact_run_ends<E: Copy + TryInto<usize>>(
    ends: &[E],
    bits: &BitBuffer,
    alloc: &BufferAllocatorRef,
) -> (ArrayRef, Mask) {
    let total_len = bits.len();
    let mut new_ends_u64: Vec<u64> = Vec::with_capacity(ends.len());
    let mut run_keep_bits = BitBufferMut::with_capacity_in(ends.len(), alloc.clone());
    let mut new_cum = 0_u64;
    let mut set_iter = bits.set_indices();
    let mut cur = set_iter.next();

    for &end_val in ends {
        let end = end_val.try_into().unwrap_or(total_len).min(total_len);
        let mut kept_in_run = 0_u64;
        while let Some(idx) = cur {
            if idx < end {
                kept_in_run += 1;
                cur = set_iter.next();
            } else {
                break;
            }
        }
        if kept_in_run > 0 {
            new_cum += kept_in_run;
            new_ends_u64.push(new_cum);
            run_keep_bits.append(true);
        } else {
            run_keep_bits.append(false);
        }
    }

    let new_ends_arr = build_ends_array(&new_ends_u64, new_cum, alloc);
    let run_keep_mask = Mask::from_buffer(run_keep_bits.freeze());
    (new_ends_arr, run_keep_mask)
}

pub(super) fn filter_virtual_row_preserving_run_end(
    virtual_row: ArrayRef,
    ends_arr: &ArrayRef,
    post_mask: &Mask,
    surv_len: usize,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<(ArrayRef, ArrayRef, Mask)> {
    let ends_prim = ends_arr.clone().execute::<PrimitiveArray>(exec_ctx)?;
    let (new_ends_arr, run_keep_mask) = match post_mask {
        Mask::Values(values) => {
            let bits = values.bit_buffer();
            vortex_array::match_each_integer_ptype!(ends_prim.ptype(), |E| {
                compact_run_ends(ends_prim.as_slice::<E>(), bits, exec_ctx.allocator())
            })
        }
        _ => {
            let bits = post_mask.to_bit_buffer();
            vortex_array::match_each_integer_ptype!(ends_prim.ptype(), |E| {
                compact_run_ends(ends_prim.as_slice::<E>(), &bits, exec_ctx.allocator())
            })
        }
    };

    let filtered = filter_node_preserving_run_end(
        virtual_row,
        ends_arr,
        &new_ends_arr,
        &run_keep_mask,
        post_mask,
        surv_len,
        exec_ctx,
    )?;
    Ok((filtered, new_ends_arr, run_keep_mask))
}

fn filter_node_preserving_run_end(
    arr: ArrayRef,
    orig_ends_arr: &ArrayRef,
    new_ends_arr: &ArrayRef,
    run_keep_mask: &Mask,
    post_mask: &Mask,
    surv_len: usize,
    exec_ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some(re) = arr.as_opt::<RunEnd>()
        && re.offset() == 0
        && ArrayRef::ptr_eq(re.ends(), orig_ends_arr)
        && re.values().len() == run_keep_mask.len()
    {
        let new_vals = if run_keep_mask.all_true() {
            re.values().clone()
        } else {
            materialize_filter_preserving_encodings(
                re.values().filter(run_keep_mask.clone())?,
                exec_ctx,
            )?
        };
        return Ok(wrap_in_run_end(new_ends_arr.clone(), new_vals, surv_len));
    }

    if let Some(st) = arr.as_opt::<vortex_array::arrays::Struct>() {
        let names = st.names().clone();
        let mut new_fields = Vec::with_capacity(st.struct_fields().nfields());
        for f in st.iter_unmasked_fields() {
            new_fields.push(filter_node_preserving_run_end(
                f.clone(),
                orig_ends_arr,
                new_ends_arr,
                run_keep_mask,
                post_mask,
                surv_len,
                exec_ctx,
            )?);
        }
        let new_validity = st.struct_validity().filter(post_mask)?;
        return Ok(StructArray::try_new(names, new_fields, surv_len, new_validity)?.into_array());
    }

    materialize_filter_preserving_encodings(arr.filter(post_mask.clone())?, exec_ctx)
}

struct NonFilterNonScalarFn;

impl Matcher for NonFilterNonScalarFn {
    type Match<'a> = &'a ArrayRef;

    #[inline]
    fn matches(array: &ArrayRef) -> bool {
        !array.is::<Filter>() && !array.is::<vortex_array::arrays::scalar_fn::AnyScalarFn>()
    }

    #[inline]
    fn try_match(array: &ArrayRef) -> Option<Self::Match<'_>> {
        Self::matches(array).then_some(array)
    }
}

pub(crate) fn materialize_filter_preserving_encodings(
    arr: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let arr = if !NonFilterNonScalarFn::matches(&arr) {
        arr.execute_until::<NonFilterNonScalarFn>(ctx)?
    } else {
        arr
    };
    if let Some(st) = arr.as_opt::<vortex_array::arrays::Struct>() {
        let any_lazy = st
            .iter_unmasked_fields()
            .any(|f| !NonFilterNonScalarFn::matches(f));
        if !any_lazy {
            return Ok(arr);
        }
        let names = st.names().clone();
        let len = arr.len();
        let validity = st.struct_validity();
        let mut fields = Vec::with_capacity(st.struct_fields().nfields());
        for f in st.iter_unmasked_fields() {
            fields.push(materialize_filter_preserving_encodings(f.clone(), ctx)?);
        }
        return Ok(StructArray::try_new(names, fields, len, validity)?.into_array());
    }
    Ok(arr)
}

/// Executes `source.take(indices)` and materializes temporary gather `Dict` wrappers into flat
/// columns while preserving `StructArray` field non-nullability (via `TakeReduce for Struct`) and
/// any genuine underlying `DictArray` columns.
pub(super) fn materialize_gather_take(
    source: &ArrayRef,
    indices: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some(src_st) = source.as_opt::<vortex_array::arrays::Struct>() {
        let taken_st = source.take(indices)?.execute::<StructArray>(ctx)?;
        let len = taken_st.len();
        let names = taken_st.names().clone();
        let validity = taken_st.struct_validity();
        let mut fields = Vec::with_capacity(src_st.struct_fields().nfields());
        for (orig_f, taken_f) in src_st
            .iter_unmasked_fields()
            .zip(taken_st.iter_unmasked_fields())
        {
            fields.push(materialize_taken_child(orig_f, taken_f.clone(), ctx)?);
        }
        return Ok(StructArray::try_new(names, fields, len, validity)?.into_array());
    }
    let taken = source.take(indices)?;
    materialize_taken_child(source, taken, ctx)
}

fn materialize_taken_child(
    orig: &ArrayRef,
    taken: ArrayRef,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if let Some(orig_st) = orig.as_opt::<vortex_array::arrays::Struct>() {
        let taken_st = taken.execute::<StructArray>(ctx)?;
        let len = taken_st.len();
        let names = taken_st.names().clone();
        let validity = taken_st.struct_validity();
        let mut fields = Vec::with_capacity(orig_st.struct_fields().nfields());
        for (of, tf) in orig_st
            .iter_unmasked_fields()
            .zip(taken_st.iter_unmasked_fields())
        {
            fields.push(materialize_taken_child(of, tf.clone(), ctx)?);
        }
        return Ok(StructArray::try_new(names, fields, len, validity)?.into_array());
    }
    if orig.is::<vortex_array::arrays::Dict>() {
        let stepped = materialize_filter_preserving_encodings(taken, ctx)?;
        if let Some(d) = stepped.as_opt::<vortex_array::arrays::Dict>() {
            let codes = d.codes().clone().execute::<Canonical>(ctx)?.into_array();
            return Ok(DictArray::try_new(codes, d.values().clone())?.into_array());
        }
        return Ok(stepped);
    }
    Ok(taken.execute::<Canonical>(ctx)?.into_array())
}
