//! Winning-row interleave and `CombineMode` folding across $K$ sorted runs (`Merge`).

use smallvec::SmallVec;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray, VarBinViewArray};
use vortex_array::builders::{ArrayBuilder, VarBinViewBuilder};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_mask::Mask;

use super::state::CombineMode;

/// Output row recipe produced by `LoserTree` over an overlapping key window.
#[derive(Clone, Debug)]
pub(crate) enum RowRecipe {
    /// Emit a single winning row `(stream_idx, ordinal_within_that_streams_winners)`.
    Single { stream_idx: usize, win_pos: usize },
    /// Fold equal-key winning rows ordered oldest `stream_idx` -> newest `stream_idx`.
    Combined {
        entries: SmallVec<[(usize, usize); 4]>,
    },
}

/// Zero-state assembler that gathers and folds per-stream winning columns into merged batches.
pub(crate) struct MergeBatchAssembler;

impl MergeBatchAssembler {
    /// Assembles a merged `StructArray` (or single-column `ArrayRef`) from per-stream winning-only
    /// column arrays according to `recipes` and `combine_mode`.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn assemble(
        field_names: Option<&FieldNames>,
        col_dtypes: &[DType],
        key_pos_in_proj: Option<usize>,
        stream_cols: &[Vec<Option<ArrayRef>>],
        stream_struct_valid: &[Option<BoolArray>],
        struct_nullable: bool,
        recipes: &[RowRecipe],
        combine_mode: CombineMode,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let out_len = recipes.len();
        let num_cols = col_dtypes.len();
        let mut built_cols = Vec::with_capacity(num_cols);

        for (col_i, dtype) in col_dtypes.iter().enumerate() {
            let is_key_col = key_pos_in_proj == Some(col_i);
            let mode = if is_key_col {
                CombineMode::LatestNonNull
            } else {
                combine_mode
            };
            let per_stream: Vec<Option<&ArrayRef>> = stream_cols
                .iter()
                .map(|cols| cols.get(col_i).and_then(Option::as_ref))
                .collect();
            built_cols.push(assemble_column(dtype, &per_stream, recipes, mode, ctx)?);
        }

        let Some(names) = field_names else {
            return built_cols
                .into_iter()
                .next()
                .ok_or_else(|| vortex_err!("Empty single-column Merge output"));
        };

        let validity = assemble_struct_validity(stream_struct_valid, struct_nullable, recipes);
        Ok(StructArray::try_new(names.clone(), built_cols, out_len, validity)?.into_array())
    }
}

fn assemble_struct_validity(
    stream_struct_valid: &[Option<BoolArray>],
    struct_nullable: bool,
    recipes: &[RowRecipe],
) -> Validity {
    if !struct_nullable {
        return Validity::NonNullable;
    }
    if stream_struct_valid.iter().all(Option::is_none) {
        return Validity::AllValid;
    }
    let mut bits = BitBufferMut::with_capacity(recipes.len());
    let mut any_null = false;
    for recipe in recipes {
        let valid = match recipe {
            RowRecipe::Single {
                stream_idx,
                win_pos,
            } => match stream_struct_valid
                .get(*stream_idx)
                .and_then(Option::as_ref)
            {
                Some(b) => b.to_bit_buffer().value(*win_pos),
                None => true,
            },
            RowRecipe::Combined { entries } => entries.iter().any(|&(s, p)| {
                match stream_struct_valid.get(s).and_then(Option::as_ref) {
                    Some(b) => b.to_bit_buffer().value(p),
                    None => true,
                }
            }),
        };
        if !valid {
            any_null = true;
        }
        bits.append(valid);
    }
    if !any_null {
        Validity::AllValid
    } else {
        Validity::from(bits.freeze())
    }
}

fn assemble_column(
    dtype: &DType,
    per_stream: &[Option<&ArrayRef>],
    recipes: &[RowRecipe],
    mode: CombineMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    match dtype {
        DType::Primitive(ptype, nullability) => {
            let nullable = matches!(nullability, Nullability::Nullable);
            match ptype {
                PType::I8 => {
                    assemble_prim::<i8>(per_stream, recipes, nullable, mode, ctx, |a, b| {
                        a.wrapping_add(b)
                    })
                }
                PType::I16 => {
                    assemble_prim::<i16>(per_stream, recipes, nullable, mode, ctx, |a, b| {
                        a.wrapping_add(b)
                    })
                }
                PType::I32 => {
                    assemble_prim::<i32>(per_stream, recipes, nullable, mode, ctx, |a, b| {
                        a.wrapping_add(b)
                    })
                }
                PType::I64 => {
                    assemble_prim::<i64>(per_stream, recipes, nullable, mode, ctx, |a, b| {
                        a.wrapping_add(b)
                    })
                }
                PType::U8 => {
                    assemble_prim::<u8>(per_stream, recipes, nullable, mode, ctx, |a, b| {
                        a.wrapping_add(b)
                    })
                }
                PType::U16 => {
                    assemble_prim::<u16>(per_stream, recipes, nullable, mode, ctx, |a, b| {
                        a.wrapping_add(b)
                    })
                }
                PType::U32 => {
                    assemble_prim::<u32>(per_stream, recipes, nullable, mode, ctx, |a, b| {
                        a.wrapping_add(b)
                    })
                }
                PType::U64 => {
                    assemble_prim::<u64>(per_stream, recipes, nullable, mode, ctx, |a, b| {
                        a.wrapping_add(b)
                    })
                }
                PType::F32 => {
                    assemble_prim::<f32>(per_stream, recipes, nullable, mode, ctx, |a, b| a + b)
                }
                PType::F64 => {
                    assemble_prim::<f64>(per_stream, recipes, nullable, mode, ctx, |a, b| a + b)
                }
                other => vortex_bail!("Unsupported Merge primitive PType {other}"),
            }
        }
        DType::Bool(nullability) => assemble_bool(
            per_stream,
            recipes,
            matches!(nullability, Nullability::Nullable),
            ctx,
        ),
        DType::Utf8(_) | DType::Binary(_) => assemble_varbin(dtype, per_stream, recipes, ctx),
        other => vortex_bail!("Unsupported Merge column DType {other}"),
    }
}

fn assemble_prim<T>(
    per_stream: &[Option<&ArrayRef>],
    recipes: &[RowRecipe],
    nullable: bool,
    mode: CombineMode,
    ctx: &mut ExecutionCtx,
    add_fn: fn(T, T) -> T,
) -> VortexResult<ArrayRef>
where
    T: vortex_array::dtype::NativePType + Copy + Default,
{
    let mut executed: Vec<Option<(PrimitiveArray, Mask)>> = Vec::with_capacity(per_stream.len());
    for opt in per_stream {
        if let Some(arr) = opt {
            let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;
            let prim = (*arr).clone().execute::<PrimitiveArray>(ctx)?;
            executed.push(Some((prim, mask)));
        } else {
            executed.push(None);
        }
    }

    let mut out = BufferMut::<T>::with_capacity(recipes.len());
    let mut bits = BitBufferMut::with_capacity(if nullable { recipes.len() } else { 0 });
    let mut any_null = false;

    let read_slot = |s: usize, p: usize| -> Option<T> {
        let (prim, mask) = executed.get(s)?.as_ref()?;
        if mask.value(p) {
            Some(prim.as_slice::<T>()[p])
        } else {
            None
        }
    };

    for recipe in recipes {
        let val_opt = match recipe {
            RowRecipe::Single {
                stream_idx,
                win_pos,
            } => read_slot(*stream_idx, *win_pos),
            RowRecipe::Combined { entries } => match mode {
                CombineMode::SumNumeric => {
                    let mut acc: Option<T> = None;
                    for &(s, p) in entries {
                        if let Some(v) = read_slot(s, p) {
                            acc = Some(match acc {
                                Some(cur) => add_fn(cur, v),
                                None => v,
                            });
                        }
                    }
                    acc
                }
                CombineMode::LatestNonNull => {
                    let mut chosen: Option<T> = None;
                    for &(s, p) in entries.iter().rev() {
                        if let Some(v) = read_slot(s, p) {
                            chosen = Some(v);
                            break;
                        }
                    }
                    chosen
                }
            },
        };

        match val_opt {
            Some(v) => {
                out.push(v);
                if nullable {
                    bits.append(true);
                }
            }
            None => {
                any_null = true;
                out.push(T::default());
                if nullable {
                    bits.append(false);
                }
            }
        }
    }

    let validity = if !nullable {
        Validity::NonNullable
    } else if !any_null {
        Validity::AllValid
    } else {
        Validity::from(bits.freeze())
    };
    Ok(PrimitiveArray::new(out.freeze(), validity).into_array())
}

fn assemble_bool(
    per_stream: &[Option<&ArrayRef>],
    recipes: &[RowRecipe],
    nullable: bool,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let mut executed: Vec<Option<(BoolArray, Mask)>> = Vec::with_capacity(per_stream.len());
    for opt in per_stream {
        if let Some(arr) = opt {
            let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;
            let b = (*arr).clone().execute::<BoolArray>(ctx)?;
            executed.push(Some((b, mask)));
        } else {
            executed.push(None);
        }
    }

    let mut vals = BitBufferMut::with_capacity(recipes.len());
    let mut valid_bits = BitBufferMut::with_capacity(if nullable { recipes.len() } else { 0 });
    let mut any_null = false;

    let read_slot = |s: usize, p: usize| -> Option<bool> {
        let (b, mask) = executed.get(s)?.as_ref()?;
        if mask.value(p) {
            Some(b.to_bit_buffer().value(p))
        } else {
            None
        }
    };

    for recipe in recipes {
        let chosen = match recipe {
            RowRecipe::Single {
                stream_idx,
                win_pos,
            } => read_slot(*stream_idx, *win_pos),
            RowRecipe::Combined { entries } => {
                let mut res = None;
                for &(s, p) in entries.iter().rev() {
                    if let Some(v) = read_slot(s, p) {
                        res = Some(v);
                        break;
                    }
                }
                res
            }
        };
        match chosen {
            Some(v) => {
                vals.append(v);
                if nullable {
                    valid_bits.append(true);
                }
            }
            None => {
                any_null = true;
                vals.append(false);
                if nullable {
                    valid_bits.append(false);
                }
            }
        }
    }

    let validity = if !nullable {
        Validity::NonNullable
    } else if !any_null {
        Validity::AllValid
    } else {
        Validity::from(valid_bits.freeze())
    };
    Ok(BoolArray::new(vals.freeze(), validity).into_array())
}

#[allow(deprecated)]
fn assemble_varbin(
    dtype: &DType,
    per_stream: &[Option<&ArrayRef>],
    recipes: &[RowRecipe],
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    let mut executed: Vec<Option<(VarBinViewArray, Mask)>> = Vec::with_capacity(per_stream.len());
    for opt in per_stream {
        if let Some(arr) = opt {
            let mask = arr.validity()?.execute_mask(arr.len(), ctx)?;
            let vbv = (*arr).clone().execute::<VarBinViewArray>(ctx)?;
            executed.push(Some((vbv, mask)));
        } else {
            executed.push(None);
        }
    }

    let mut builder = VarBinViewBuilder::with_capacity(dtype.clone(), recipes.len());
    for recipe in recipes {
        match recipe {
            RowRecipe::Single {
                stream_idx,
                win_pos,
            } => {
                if let Some((vbv, mask)) = executed.get(*stream_idx).and_then(Option::as_ref)
                    && mask.value(*win_pos)
                {
                    builder.append_value(vbv.bytes_at(*win_pos).as_slice());
                } else {
                    builder.append_null();
                }
            }
            RowRecipe::Combined { entries } => {
                let mut wrote = false;
                for &(s, p) in entries.iter().rev() {
                    if let Some((vbv, mask)) = executed.get(s).and_then(Option::as_ref)
                        && mask.value(p)
                    {
                        builder.append_value(vbv.bytes_at(p).as_slice());
                        wrote = true;
                        break;
                    }
                }
                if !wrote {
                    builder.append_null();
                }
            }
        }
    }
    Ok(builder.finish())
}
