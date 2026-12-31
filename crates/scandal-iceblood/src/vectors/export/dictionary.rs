use super::Values;
use crate::vectors::Vectors;
use scandal_c::ffi::*;
use std::mem::MaybeUninit;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Dict, PrimitiveArray, VarBinViewArray};
use vortex_array::{ArrayRef, ExecutionCtx, match_each_integer_ptype};
use vortex_buffer::{Buffer, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

fn checked_code<T: TryInto<u32>>(code: T) -> VortexResult<u32> {
    code.try_into()
        .map_err(|_| vortex_err!("invalid dictionary code"))
}

pub(crate) struct Codes(pub(crate) Buffer<u32>);

impl Codes {
    fn translate(
        &self,
        start: usize,
        map: &[u32],
        out: &mut [MaybeUninit<u32>],
    ) -> VortexResult<()> {
        let Some(input) = self.0.get(start..).and_then(|tail| tail.get(..out.len())) else {
            vortex_bail!("dictionary row range out of bounds")
        };
        for (slot, &code) in out.iter_mut().zip(input) {
            slot.write(map[code as usize]);
        }
        Ok(())
    }
}

impl Values {
    pub(super) fn dictionary(
        array: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Self>> {
        let (entries, indices) = if let Some(dict) = array.as_opt::<Dict>() {
            let codes = dict.codes().clone().execute::<PrimitiveArray>(ctx)?;
            if !codes.all_valid(ctx)? {
                vortex_bail!("null values unsupported")
            }
            let mut out = BufferMut::with_capacity_in(codes.len(), ctx.allocator().clone());
            let entries = dict.values();
            match_each_integer_ptype!(codes.ptype(), |I| {
                for &code in codes.as_slice::<I>() {
                    let index = checked_code(code)?;
                    if index as usize >= entries.len() {
                        vortex_bail!("dictionary code out of bounds")
                    }
                    out.push(index);
                }
            });
            (entries.clone(), Codes(out.freeze()))
        } else {
            return Ok(None);
        };
        let entries = entries.execute::<VarBinViewArray>(ctx)?;
        if !entries.all_valid(ctx)? || entries.len() > u32::MAX as usize {
            // An unused null entry need not imply a null output row.
            return Ok(None);
        }
        let Self::Bytes(bytes, offsets) = Self::pack(entries, ctx)? else {
            unreachable!()
        };
        Ok(Some(Self::Dictionary(bytes, offsets, indices)))
    }
}

/// # Safety
/// codes may be null. Non-null outputs must point to writable, aligned, non-overlapping storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_iceblood_codes(
    h: *mut Vectors,
    i: usize,
    codes: *mut *const u32,
    entries: *mut usize,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: exclusive vectors and separate output storage per scandal_iceblood.h.
    unsafe {
        call(err, false, || {
            get_mut(h).column(i, |value| {
                let Values::Dictionary(_, offsets, indices) = value else {
                    vortex_bail!("expected dictionary column")
                };
                if entries.is_null() {
                    vortex_bail!("null dictionary size output")
                }
                let count = offsets.len() - 1;
                if !codes.is_null() {
                    let ids = &indices.0;
                    // SAFETY: the caller supplies writable storage. The batch owns ids.
                    codes.write(ids.as_ptr());
                }
                // SAFETY: the caller supplies writable storage for the count.
                entries.write(count);
                Ok(())
            })
        })
    }
}

/// # Safety
/// Supply aligned, non-overlapping buffers for `entries` readable IDs and
/// `n` writable IDs. Output may be uninitialized and must not alias the batch.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_iceblood_translate_codes(
    h: *mut Vectors,
    i: usize,
    start: usize,
    map: *const u32,
    entries: usize,
    out: *mut u32,
    n: usize,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: exclusive vectors and separate output storage per scandal_iceblood.h.
    unsafe {
        call(err, false, || {
            get_mut(h).column(i, |value| {
                let Values::Dictionary(_, offsets, indices) = value else {
                    vortex_bail!("expected dictionary column")
                };
                if entries != offsets.len() - 1 {
                    vortex_bail!("dictionary size mismatch")
                }
                if start > indices.0.len()
                    || n > indices.0.len() - start
                    || n > isize::MAX as usize / size_of::<u32>()
                {
                    vortex_bail!("dictionary row range out of bounds")
                }
                if (entries != 0 && map.is_null()) || (n != 0 && out.is_null()) {
                    vortex_bail!("null dictionary translation buffer")
                }
                // SAFETY: offsets bound the map length, n fits a slice, and the caller
                // supplies disjoint storage. The output need not be initialized.
                if n == 0 {
                    return Ok(());
                }
                let map = slice(map, entries);
                let out = std::slice::from_raw_parts_mut(out.cast::<MaybeUninit<u32>>(), n);
                indices.translate(start, map, out)?;
                Ok(())
            })
        })
    }
}

#[cfg(test)]
mod tests {
    use super::{Codes, Values, scandal_iceblood_translate_codes};
    use crate::vectors::{Vectors, owned, scandal_error_free, scandal_iceblood_release};
    use std::mem::MaybeUninit;
    use std::ptr::null_mut;
    use vortex_array::arrays::{DictArray, PrimitiveArray, VarBinViewArray};
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_buffer::buffer;

    fn dictionary_batch() -> *mut Vectors {
        owned(Vectors {
            failed: false,
            batch: vec![Values::Dictionary(
                buffer![1u8, 2, 3],
                buffer![0u64, 1, 2, 3],
                Codes(buffer![2u32, 1, 0, 1, 2]),
            )],
        })
    }

    #[test]
    fn translated_slice_survives_batch_release() {
        let h = dictionary_batch();
        let map = [99, u32::MAX, 7];
        let mut out = MaybeUninit::<[u32; 3]>::uninit();
        // SAFETY: separate buffers hold three IDs each. Success initializes out.
        unsafe {
            let dst = out.as_mut_ptr().cast();
            assert!(scandal_iceblood_translate_codes(
                h,
                0,
                5,
                map.as_ptr(),
                3,
                dst,
                0,
                null_mut()
            ));
            assert!(scandal_iceblood_translate_codes(
                h,
                0,
                1,
                map.as_ptr(),
                3,
                dst,
                3,
                null_mut()
            ));
            scandal_iceblood_release(h);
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
            let h = dictionary_batch();
            let mut out = [0; 2];
            // SAFETY: the map covers every declared size and out has two slots.
            unsafe {
                let dst = out.as_mut_ptr();
                let mut err = null_mut();
                assert!(!scandal_iceblood_translate_codes(
                    h,
                    i,
                    start,
                    map.as_ptr(),
                    entries,
                    dst,
                    2,
                    &mut err
                ));
                assert!(!err.is_null());
                scandal_error_free(err);
                assert!(!scandal_iceblood_translate_codes(
                    h,
                    0,
                    0,
                    map.as_ptr(),
                    3,
                    dst,
                    2,
                    null_mut()
                ));
                scandal_iceblood_release(h);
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
                let Some(Values::Dictionary(bytes, offsets, Codes(ids))) =
                    Values::dictionary(&slice, &mut ctx).unwrap()
                else {
                    panic!("lost dictionary")
                };
                let Values::Bytes(flat, ends) = Values::export(slice, true, &mut ctx).unwrap()
                else {
                    panic!()
                };
                assert_eq!(ids.len(), end - start);
                for (row, &id) in ids.iter().enumerate() {
                    let i = id as usize;
                    assert_eq!(
                        &bytes[usize::try_from(offsets[i]).unwrap()
                            ..usize::try_from(offsets[i + 1]).unwrap()],
                        &flat[usize::try_from(ends[row]).unwrap()
                            ..usize::try_from(ends[row + 1]).unwrap()]
                    );
                }
            }
        }
    }
}
