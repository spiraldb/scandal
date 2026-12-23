use vortex_array::arrays::fixed_size_list::FixedSizeListArraySlotsExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ChunkedArray, FixedSizeListArray, StructArray};
use vortex_array::builders::builder_with_capacity_in;
use vortex_array::dtype::{DType, Nullability};
use vortex_array::memory::BufferAllocatorRef;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, Canonical, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_err};

use super::recipe::{MergeRecipe, Step};
use super::validity::assemble_struct_validity;
use super::{PayloadCombineMode, assemble_column};

fn flatten_single_canonical(
    dtype: &DType,
    chunks: &[ArrayRef],
    ctx: &mut ExecutionCtx,
) -> VortexResult<Option<ArrayRef>> {
    if chunks.is_empty() {
        return Ok(None);
    }
    if chunks.len() == 1 {
        return Ok(Some(chunks[0].clone()));
    }
    Ok(Some(
        ChunkedArray::try_new(chunks.to_vec(), dtype.clone())?
            .into_array()
            .execute::<Canonical>(ctx)?
            .into_array(),
    ))
}

pub(super) fn assemble_nested_struct(
    sf: &vortex_array::dtype::StructFields,
    nullable: bool,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    if recipe.compact_spans().is_none() {
        let dt = DType::Struct(
            sf.clone(),
            if nullable {
                Nullability::Nullable
            } else {
                Nullability::NonNullable
            },
        );
        return assemble_generic_via_builder(&dt, per_stream_chunks, recipe, out_len, ctx);
    }
    let num_streams = per_stream_chunks.len();
    let nfields = sf.nfields();
    let mut stream_structs: Vec<Option<StructArray>> = Vec::with_capacity(num_streams);
    let mut stream_valid: Vec<Option<BoolArray>> = Vec::with_capacity(num_streams);
    let dt = DType::Struct(
        sf.clone(),
        if nullable {
            Nullability::Nullable
        } else {
            Nullability::NonNullable
        },
    );

    for &chunks in per_stream_chunks {
        if let Some(arr) = flatten_single_canonical(&dt, chunks, ctx)? {
            let st = arr.execute::<StructArray>(ctx)?;
            if nullable {
                let m = st.as_ref().validity()?.execute_mask(st.len(), ctx)?;
                if m.all_true() {
                    stream_valid.push(None);
                } else {
                    stream_valid.push(Some(BoolArray::new(
                        m.to_bit_buffer(),
                        Validity::NonNullable,
                    )));
                }
            } else {
                stream_valid.push(None);
            }
            stream_structs.push(Some(st));
        } else {
            stream_structs.push(None);
            stream_valid.push(None);
        }
    }

    let mut built_fields = Vec::with_capacity(nfields);
    for f_idx in 0..nfields {
        let f_dt = sf
            .field_by_index(f_idx)
            .ok_or_else(|| vortex_err!("Struct field {f_idx} out of bounds"))?;
        let per_stream_field: Vec<Vec<ArrayRef>> = stream_structs
            .iter()
            .map(|opt| match opt {
                Some(st) => vec![st.unmasked_field(f_idx).clone()],
                None => Vec::new(),
            })
            .collect();
        let refs: Vec<&[ArrayRef]> = per_stream_field.iter().map(Vec::as_slice).collect();
        built_fields.push(assemble_column(&f_dt, &refs, recipe, out_len, mode, ctx)?);
    }

    let validity = assemble_struct_validity(&stream_valid, nullable, recipe, out_len);
    Ok(StructArray::try_new(sf.names().clone(), built_fields, out_len, validity)?.into_array())
}

pub(super) fn assemble_fixed_size_list(
    dtype: &DType,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let DType::FixedSizeList(elem_dt, list_size, nullability) = dtype else {
        return Err(vortex_err!("expected FixedSizeList DType"));
    };
    let list_size = *list_size;
    let nullable = matches!(nullability, Nullability::Nullable);
    let Some(spans) = recipe.compact_spans() else {
        return assemble_generic_via_builder(dtype, per_stream_chunks, recipe, out_len, ctx);
    };
    let num_streams = per_stream_chunks.len();
    let mut stream_elems: Vec<Vec<ArrayRef>> = Vec::with_capacity(num_streams);
    let mut stream_valid: Vec<Option<BoolArray>> = Vec::with_capacity(num_streams);

    for &chunks in per_stream_chunks {
        if let Some(arr) = flatten_single_canonical(dtype, chunks, ctx)? {
            let fsl = arr.execute::<FixedSizeListArray>(ctx)?;
            if nullable {
                let m = fsl.as_ref().validity()?.execute_mask(fsl.len(), ctx)?;
                if m.all_true() {
                    stream_valid.push(None);
                } else {
                    stream_valid.push(Some(BoolArray::new(
                        m.to_bit_buffer(),
                        Validity::NonNullable,
                    )));
                }
            } else {
                stream_valid.push(None);
            }
            stream_elems.push(vec![fsl.elements().clone()]);
        } else {
            stream_elems.push(Vec::new());
            stream_valid.push(None);
        }
    }

    let validity = assemble_struct_validity(&stream_valid, nullable, recipe, out_len);
    if list_size == 0 {
        let empty_elems = Canonical::try_empty(elem_dt)?.into_array();
        return Ok(FixedSizeListArray::try_new(empty_elems, 0, validity, out_len)?.into_array());
    }

    let mut elem_recipe = MergeRecipe::with_capacity(spans.len());
    for (s, len) in spans {
        let scaled = len
            .checked_mul(list_size)
            .ok_or_else(|| vortex_err!("FixedSizeList element span overflow"))?;
        elem_recipe.push_span(s, scaled);
    }
    let refs: Vec<&[ArrayRef]> = stream_elems.iter().map(Vec::as_slice).collect();
    let out_elems = assemble_column(
        elem_dt,
        &refs,
        &elem_recipe,
        out_len * (list_size as usize),
        mode,
        ctx,
    )?;
    Ok(FixedSizeListArray::try_new(out_elems, list_size, validity, out_len)?.into_array())
}

pub(super) fn assemble_generic_via_builder(
    dtype: &DType,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let num_streams = per_stream_chunks.len();
    let mut stream_arrays: Vec<Option<ArrayRef>> = Vec::with_capacity(num_streams);
    for &chunks in per_stream_chunks {
        stream_arrays.push(flatten_single_canonical(dtype, chunks, ctx)?);
    }
    let mut builder = builder_with_capacity_in(dtype, out_len, BufferAllocatorRef::static_ref());
    let mut cursors = vec![0usize; num_streams];

    recipe.try_visit(&mut cursors, |step| -> VortexResult<()> {
        match step {
            Step::Span { stream, start, len } => {
                if let Some(arr) = &stream_arrays[stream] {
                    if len > 0 {
                        arr.slice(start..start + len)?
                            .append_to_builder(&mut *builder, ctx)?;
                    }
                } else {
                    builder.append_nulls(len);
                }
            }
            Step::Combined(group) => {
                for (stream, row) in group.rows().rev() {
                    if let Some(arr) = &stream_arrays[stream] {
                        let scalar = arr.execute_scalar(row, ctx)?;
                        if !scalar.is_null() {
                            builder.append_scalar(&scalar)?;
                            return Ok(());
                        }
                    }
                }
                builder.append_null();
            }
        }
        Ok(())
    })?;
    Ok(builder.finish())
}
