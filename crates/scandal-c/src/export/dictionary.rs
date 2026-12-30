use super::Values;
use crate::{Handle, State};
use scandal::destination::Packed;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Dict, PrimitiveArray, VarBinViewArray};
use vortex_array::{ArrayRef, ExecutionCtx, match_each_integer_ptype};
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_bail, vortex_err};

fn checked_code<T: TryInto<u32>>(code: T) -> VortexResult<u32> {
    code.try_into()
        .map_err(|_| vortex_err!("invalid dictionary code"))
}

impl Values {
    pub(super) fn dictionary(
        array: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Self>> {
        let packed = Packed::dictionary(array, ctx)?;
        let unpacked = packed.is_some();
        let Some(dict) = packed.or_else(|| array.clone().try_downcast::<Dict>().ok()) else {
            return Ok(None);
        };
        let entries = dict.values().clone().execute::<VarBinViewArray>(ctx)?;
        if !entries.all_valid(ctx)? || entries.len() > u32::MAX as usize {
            // An unused null entry need not imply a null output row.
            return Ok(None);
        }
        let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
        if !codes.all_valid(ctx)? {
            vortex_bail!("null values unsupported")
        }
        let indices = if unpacked {
            // Packed checks bounds and allocates through the execution context.
            codes.into_buffer::<u32>()
        } else {
            let mut out = BufferMut::with_capacity_in(codes.len(), ctx.allocator().clone());
            match_each_integer_ptype!(codes.ptype(), |I| {
                for &code in codes.as_slice::<I>() {
                    let index = checked_code(code)?;
                    if index as usize >= entries.len() {
                        vortex_bail!("dictionary code out of bounds")
                    }
                    out.push(index);
                }
            });
            out.freeze()
        };
        let Self::Bytes(bytes, offsets) = Self::pack(entries, ctx)? else {
            unreachable!()
        };
        Ok(Some(Self::Dictionary(bytes, offsets, indices)))
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn scandal_request_dictionaries(h: &mut Handle) -> i32 {
    h.call(|h| {
        if !matches!(h.state, State::Opening(_)) {
            vortex_bail!("request dictionaries before binding")
        }
        h.dictionaries = true;
        Ok(0)
    })
}

/// # Safety
/// Outputs must point to writable, aligned, non-overlapping storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_codes(
    h: &mut Handle,
    i: usize,
    codes: *mut *const u32,
    entries: *mut usize,
) -> i32 {
    h.call(|h| {
        let Some(Values::Dictionary(_, offsets, indices)) = h.batch.get(i) else {
            vortex_bail!("expected dictionary column")
        };
        // SAFETY: the caller supplies both output locations. The batch owns the codes.
        unsafe {
            codes.write(indices.as_ptr());
            entries.write(offsets.len() - 1);
        }
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::Values;
    use vortex_array::arrays::{DictArray, PrimitiveArray, VarBinViewArray};
    use vortex_array::{IntoArray, VortexSessionExecute};

    #[test]
    fn sliced_codes_reconstruct_flat_binary_including_duplicate_entries() {
        let mut ctx = scandal::session::new_scan_session().create_execution_ctx();
        let entries = VarBinViewArray::from_iter_nullable_bin([
            Some(&b"outside inline storage"[..]),
            Some(b""),
            Some(b"\0\xff"),
            Some(b""),
        ]);
        let codes = PrimitiveArray::from_iter([2u16, 0, 3, 2, 1, 2, 0]);
        let input = codes.into_array();
        let entries = entries.into_array();
        for start in 0..input.len() {
            for end in start + 1..=input.len() {
                let slice = DictArray::try_new(input.slice(start..end).unwrap(), entries.clone())
                    .unwrap()
                    .into_array();
                let Some(Values::Dictionary(bytes, offsets, ids)) =
                    Values::dictionary(&slice, &mut ctx).unwrap()
                else {
                    panic!("lost dictionary")
                };
                let Values::Bytes(flat, ends) = Values::export(slice, &mut ctx).unwrap() else {
                    panic!()
                };
                assert_eq!(ids.len(), end - start);
                for (row, &id) in ids.iter().enumerate() {
                    let i = id as usize;
                    assert_eq!(
                        &bytes[offsets[i] as usize..offsets[i + 1] as usize],
                        &flat[ends[row] as usize..ends[row + 1] as usize]
                    );
                }
            }
        }
    }
}
