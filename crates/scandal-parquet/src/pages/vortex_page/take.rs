//! Nullable-safe `TakeExecute` implementation for [`super::ParquetPage`].

use vortex_array::arrays::ConstantArray;
use vortex_array::arrays::dict::TakeExecute;
use vortex_array::dtype::PType;
use vortex_array::scalar::Scalar;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ArrayView, Canonical, ExecutionCtx, IntoArray};
use vortex_buffer::BitBuffer;
use vortex_error::VortexResult;
use vortex_mask::Mask;

use super::ParquetPage;
use super::decode::{self, PageSelection};

impl TakeExecute for ParquetPage {
    fn take(
        array: ArrayView<'_, Self>,
        indices: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<ArrayRef>> {
        let out_dtype = array
            .dtype()
            .union_nullability(indices.dtype().nullability());
        if indices.is_empty() {
            return Ok(Some(decode::empty_canonical(&out_dtype)));
        }

        let prim = indices.clone().execute::<Canonical>(ctx)?.into_primitive();
        let mask = prim.validity()?.execute_mask(prim.len(), ctx)?;
        let (valid_bits, out_validity): (Option<BitBuffer>, Validity) = match mask {
            Mask::AllFalse(len) => {
                return Ok(Some(
                    ConstantArray::new(Scalar::null(out_dtype), len).into_array(),
                ));
            }
            Mask::AllTrue(_) => (None, Validity::from(out_dtype.nullability())),
            Mask::Values(values) => {
                let bits = values.bit_buffer().clone();
                (Some(bits.clone()), Validity::from(bits))
            }
        };

        let mut idx_vec = Vec::with_capacity(prim.len());
        let ok = extract_indices(&prim, valid_bits.as_ref(), &mut idx_vec)?;
        if !ok {
            return Ok(None);
        }

        let data = array.data();
        decode::decode_page(
            data,
            &out_dtype,
            data.slice_offset,
            array.len(),
            PageSelection::Indices {
                indices: &idx_vec,
                valid: valid_bits.as_ref(),
            },
            out_validity,
            ctx.allocator(),
        )
        .map(Some)
    }
}

fn extract_indices(
    prim: &vortex_array::arrays::PrimitiveArray,
    valid: Option<&BitBuffer>,
    out: &mut Vec<usize>,
) -> VortexResult<bool> {
    macro_rules! push_indices {
        ($ty:ty, $conv:expr) => {{
            let slice = prim.as_slice::<$ty>();
            for (pos, &raw) in slice.iter().enumerate() {
                if valid.is_some_and(|v| !v.value(pos)) {
                    out.push(0);
                } else {
                    out.push($conv(raw)?);
                }
            }
        }};
    }
    match prim.ptype() {
        PType::U8 => push_indices!(u8, |v: u8| Ok::<usize, vortex_error::VortexError>(
            usize::from(v)
        )),
        PType::U16 => push_indices!(u16, |v: u16| Ok::<usize, vortex_error::VortexError>(
            usize::from(v)
        )),
        PType::U32 => push_indices!(u32, usize::try_from),
        PType::U64 => push_indices!(u64, usize::try_from),
        PType::I8 => push_indices!(i8, usize::try_from),
        PType::I16 => push_indices!(i16, usize::try_from),
        PType::I32 => push_indices!(i32, usize::try_from),
        PType::I64 => push_indices!(i64, usize::try_from),
        _ => return Ok(false),
    }
    Ok(true)
}
