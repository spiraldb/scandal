//! Winning-row interleave and `PayloadCombineMode` folding across $K$ sorted runs (`Merge`).

mod boolean;
mod nested;
mod numeric;
mod recipe;
mod validity;
mod varbin;

use vortex_array::arrays::extension::{Extension, ExtensionArrayExt};
use vortex_array::arrays::{BoolArray, ExtensionArray, NullArray, StructArray};
use vortex_array::dtype::{DType, FieldNames, Nullability, PType};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

use super::state::PayloadCombineMode;
use boolean::assemble_bool;
use nested::{assemble_fixed_size_list, assemble_generic_via_builder, assemble_nested_struct};
use numeric::{assemble_decimal, assemble_prim};
pub(crate) use recipe::MergeRecipe;
use validity::assemble_struct_validity;
use varbin::assemble_varbin;

/// Zero-state assembler that gathers and folds per-stream winning column chunks into merged batches.
pub(crate) struct MergeBatchAssembler;

impl MergeBatchAssembler {
    /// Assembles a merged `StructArray` (or single-column `ArrayRef`) directly from per-stream
    /// leaf column chunk lists (`stream_col_chunks[stream_idx][col_idx]`) according to `recipe`.
    #[expect(clippy::too_many_arguments)]
    pub(crate) fn assemble_from_chunks(
        field_names: Option<&FieldNames>,
        col_dtypes: &[DType],
        key_positions_in_proj: &[usize],
        stream_col_chunks: &[Vec<Vec<ArrayRef>>],
        stream_struct_valid: &[Option<BoolArray>],
        struct_nullable: bool,
        recipe: &MergeRecipe,
        payload_combine_mode: PayloadCombineMode,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<ArrayRef> {
        let out_len = recipe.out_len();
        let num_cols = col_dtypes.len();
        let mut built_cols = Vec::with_capacity(num_cols);

        for (col_i, dtype) in col_dtypes.iter().enumerate() {
            let is_key_col = key_positions_in_proj.contains(&col_i);
            let mode = if is_key_col {
                PayloadCombineMode::LatestNonNull
            } else {
                payload_combine_mode
            };
            let per_stream_chunks: Vec<&[ArrayRef]> = stream_col_chunks
                .iter()
                .map(|cols| cols.get(col_i).map_or(&[][..], Vec::as_slice))
                .collect();
            built_cols.push(assemble_column(
                dtype,
                &per_stream_chunks,
                recipe,
                out_len,
                mode,
                ctx,
            )?);
        }

        let Some(names) = field_names else {
            return built_cols
                .into_iter()
                .next()
                .ok_or_else(|| vortex_err!("Empty single-column Merge output"));
        };

        let validity =
            assemble_struct_validity(stream_struct_valid, struct_nullable, recipe, out_len);
        Ok(StructArray::try_new(names.clone(), built_cols, out_len, validity)?.into_array())
    }
}

fn assemble_column(
    dtype: &DType,
    per_stream_chunks: &[&[ArrayRef]],
    recipe: &MergeRecipe,
    out_len: usize,
    mode: PayloadCombineMode,
    ctx: &mut ExecutionCtx,
) -> VortexResult<ArrayRef> {
    match dtype {
        DType::Primitive(ptype, nullability) => {
            let nullable = matches!(nullability, Nullability::Nullable);

            macro_rules! primitive {
                ($ty:ty, $add:expr) => {
                    assemble_prim::<$ty>(
                        per_stream_chunks,
                        recipe,
                        out_len,
                        nullable,
                        mode,
                        ctx,
                        $add,
                    )
                };
            }
            match ptype {
                PType::I8 => primitive!(i8, i8::wrapping_add),
                PType::I16 => primitive!(i16, i16::wrapping_add),
                PType::I32 => primitive!(i32, i32::wrapping_add),
                PType::I64 => primitive!(i64, i64::wrapping_add),
                PType::U8 => primitive!(u8, u8::wrapping_add),
                PType::U16 => primitive!(u16, u16::wrapping_add),
                PType::U32 => primitive!(u32, u32::wrapping_add),
                PType::U64 => primitive!(u64, u64::wrapping_add),

                PType::F32 => primitive!(f32, |a, b| a + b),
                PType::F64 => primitive!(f64, |a, b| a + b),
                other => vortex_bail!("Unsupported Merge primitive PType {other}"),
            }
        }
        DType::Bool(nullability) => assemble_bool(
            per_stream_chunks,
            recipe,
            out_len,
            matches!(nullability, Nullability::Nullable),
            ctx,
        ),
        DType::Utf8(_) | DType::Binary(_) => {
            assemble_varbin(dtype, per_stream_chunks, recipe, out_len, ctx)
        }
        DType::Null => Ok(NullArray::new(out_len).into_array()),
        DType::Decimal(dec_dtype, nullability) => assemble_decimal(
            *dec_dtype,
            matches!(nullability, Nullability::Nullable),
            per_stream_chunks,
            recipe,
            out_len,
            mode,
            ctx,
        ),
        DType::Struct(sf, nullability) => assemble_nested_struct(
            sf,
            matches!(nullability, Nullability::Nullable),
            per_stream_chunks,
            recipe,
            out_len,
            mode,
            ctx,
        ),
        DType::FixedSizeList(..) => {
            assemble_fixed_size_list(dtype, per_stream_chunks, recipe, out_len, mode, ctx)
        }
        DType::Extension(ext_dtype) => {
            let mut storage_chunks: Vec<Vec<ArrayRef>> =
                Vec::with_capacity(per_stream_chunks.len());
            for &chunks in per_stream_chunks {
                let mut stream_storage = Vec::with_capacity(chunks.len());
                for chunk in chunks {
                    if let Some(ext) = chunk.as_opt::<Extension>() {
                        stream_storage.push(ext.storage_array().clone());
                    } else {
                        let ext = chunk.clone().execute::<ExtensionArray>(ctx)?;
                        stream_storage.push(ext.storage_array().clone());
                    }
                }
                storage_chunks.push(stream_storage);
            }
            let refs: Vec<&[ArrayRef]> = storage_chunks.iter().map(Vec::as_slice).collect();
            let storage = assemble_column(
                ext_dtype.storage_dtype(),
                &refs,
                recipe,
                out_len,
                PayloadCombineMode::LatestNonNull,
                ctx,
            )?;
            Ok(ExtensionArray::try_new(ext_dtype.clone(), storage)?.into_array())
        }
        other => assemble_generic_via_builder(other, per_stream_chunks, recipe, out_len, ctx),
    }
}
