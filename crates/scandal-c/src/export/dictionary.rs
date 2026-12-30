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

/// # Safety
/// Supply aligned, non-overlapping buffers for `entries` readable IDs and
/// `n` writable IDs. Output may be uninitialized and must not alias the batch.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_translate_codes(
    h: &mut Handle,
    i: usize,
    start: usize,
    map: *const u32,
    entries: usize,
    out: *mut u32,
    n: usize,
) -> i32 {
    h.call(|h| {
        let Some(Values::Dictionary(_, offsets, indices)) = h.batch.get(i) else {
            vortex_bail!("expected dictionary column")
        };
        if entries != offsets.len() - 1 {
            vortex_bail!("dictionary size mismatch")
        }
        let Some(codes) = indices.get(start..).and_then(|tail| tail.get(..n)) else {
            vortex_bail!("dictionary row range out of bounds")
        };
        if map.is_null() || out.is_null() {
            vortex_bail!("null dictionary translation buffer")
        }
        // SAFETY: the caller supplies the map. Its length fits because the
        // batch already holds entries + 1 offsets of the same element size.
        let map = unsafe { std::slice::from_raw_parts(map, entries) };
        for (row, &code) in codes.iter().enumerate() {
            // SAFETY: row < n and the caller supplies writable storage.
            unsafe { out.add(row).write(map[code as usize]) };
        }
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::{Values, scandal_translate_codes};
    use crate::{Handle, scandal_error, scandal_open, scandal_release};
    use std::mem::MaybeUninit;
    use vortex_array::arrays::{DictArray, PrimitiveArray, VarBinViewArray};
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_buffer::buffer;

    fn dictionary_batch() -> Box<Handle> {
        let h = scandal_open(1000);
        assert!(!h.is_null());
        // SAFETY: take sole ownership of the freshly boxed handle.
        let mut h = unsafe { Box::from_raw(h) };
        h.batch.push(Values::Dictionary(
            buffer![1u8, 2, 3],
            buffer![0i32, 1, 2, 3],
            buffer![2u32, 1, 0, 1, 2],
        ));
        h
    }

    #[test]
    fn translated_slice_survives_batch_release() {
        let mut h = dictionary_batch();
        let map = [99, u32::MAX, 7];
        let mut out = MaybeUninit::<[u32; 3]>::uninit();
        // SAFETY: separate buffers hold three IDs each. Success initializes out.
        unsafe {
            let dst = out.as_mut_ptr().cast();
            assert_eq!(
                scandal_translate_codes(&mut h, 0, 5, map.as_ptr(), 3, dst, 0),
                0
            );
            assert_eq!(
                scandal_translate_codes(&mut h, 0, 1, map.as_ptr(), 3, dst, 3),
                0
            );
            scandal_release(&mut h);
            assert_eq!(
                scandal_translate_codes(&mut h, 0, 0, map.as_ptr(), 3, dst, 1),
                -1
            );
            assert_eq!(out.assume_init(), [u32::MAX, 99, u32::MAX]);
        }
    }

    #[test]
    fn invalid_translation_is_terminal_and_leaves_output_untouched() {
        let map = [5, 6, 7, 8];
        for (i, start, entries) in [
            (1, 0, 3),
            (0, 0, 2),
            (0, 0, 4),
            (0, 4, 3),
            (0, usize::MAX, 3),
        ] {
            let mut h = dictionary_batch();
            let mut out = [0; 2];
            // SAFETY: the map covers every declared size and out has two slots.
            unsafe {
                let dst = out.as_mut_ptr();
                assert_eq!(
                    scandal_translate_codes(&mut h, i, start, map.as_ptr(), entries, dst, 2),
                    -1
                );
                assert!(!scandal_error(&h).is_null());
                assert_eq!(
                    scandal_translate_codes(&mut h, 0, 0, map.as_ptr(), 3, dst, 2),
                    -1
                );
            }
            assert_eq!(out, [0, 0]);
        }
    }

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
