use super::Values;
use crate::{Handle, State};
use scandal::destination::{Packed, PackedData};
use std::mem::MaybeUninit;
use vortex_array::arrays::dict::DictArraySlotsExt;
use vortex_array::arrays::{Dict, PrimitiveArray, VarBinViewArray};
use vortex_array::memory::MemorySessionExt;
use vortex_array::{ArrayRef, ExecutionCtx, match_each_integer_ptype};
use vortex_buffer::{Buffer, BufferAllocatorRef, BufferMut};
use vortex_error::{VortexResult, vortex_bail, vortex_err};

fn checked_code<T: TryInto<u32>>(code: T) -> VortexResult<u32> {
    code.try_into()
        .map_err(|_| vortex_err!("invalid dictionary code"))
}

pub(crate) enum Codes {
    Packed(PackedData, usize),
    Plain(Buffer<u32>),
}

impl Codes {
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Packed(_, len) => *len,
            Self::Plain(ids) => ids.len(),
        }
    }

    fn materialize(
        &mut self,
        entries: usize,
        allocator: BufferAllocatorRef,
    ) -> VortexResult<&[u32]> {
        if let Self::Packed(data, len) = self {
            let mut out = BufferMut::with_capacity_in(*len, allocator);
            data.append(&mut out, |i| ((i as usize) < entries).then_some(i))?;
            *self = Self::Plain(out.freeze());
        }
        let Self::Plain(ids) = self else {
            unreachable!()
        };
        Ok(ids)
    }

    pub(crate) fn translate(
        &self,
        start: usize,
        map: &[u32],
        out: &mut [MaybeUninit<u32>],
    ) -> VortexResult<()> {
        match self {
            Self::Packed(data, _) => data.translate(start, map, out),
            Self::Plain(ids) => {
                let Some(input) = ids.get(start..).and_then(|tail| tail.get(..out.len())) else {
                    vortex_bail!("dictionary row range out of bounds")
                };
                for (slot, &code) in out.iter_mut().zip(input) {
                    slot.write(map[code as usize]);
                }
                Ok(())
            }
        }
    }
}

impl Values {
    pub(super) fn dictionary(
        array: &ArrayRef,
        ctx: &mut ExecutionCtx,
    ) -> VortexResult<Option<Self>> {
        let (entries, indices) = if let Some(packed) = array.as_opt::<Packed>()
            && let [Some(entries)] = array.slots()
        {
            (
                entries.clone(),
                Codes::Packed(packed.data().clone(), array.len()),
            )
        } else if let Some(dict) = array.as_opt::<Dict>() {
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
            (entries.clone(), Codes::Plain(out.freeze()))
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
/// codes may be null. Non-null outputs must point to writable, aligned, non-overlapping storage.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_codes(
    h: &mut Handle,
    i: usize,
    codes: *mut *const u32,
    entries: *mut usize,
) -> i32 {
    h.call(|h| {
        let Some(Values::Dictionary(_, offsets, indices)) = h.batch.get_mut(i) else {
            vortex_bail!("expected dictionary column")
        };
        if entries.is_null() {
            vortex_bail!("null dictionary size output")
        }
        let count = offsets.len() - 1;
        if !codes.is_null() {
            let ids = indices.materialize(count, h.session.allocator())?;
            // SAFETY: the caller supplies writable storage. The batch owns ids.
            unsafe { codes.write(ids.as_ptr()) };
        }
        // SAFETY: the caller supplies writable storage for the count.
        unsafe { entries.write(count) };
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
        if start > indices.len()
            || n > indices.len() - start
            || n > isize::MAX as usize / size_of::<u32>()
        {
            vortex_bail!("dictionary row range out of bounds")
        }
        if map.is_null() || out.is_null() {
            vortex_bail!("null dictionary translation buffer")
        }
        // SAFETY: offsets bound the map length, n fits a slice, and the caller
        // supplies disjoint storage. The output need not be initialized.
        let map = unsafe { std::slice::from_raw_parts(map, entries) };
        let out = unsafe { std::slice::from_raw_parts_mut(out.cast::<MaybeUninit<u32>>(), n) };
        indices.translate(start, map, out)?;
        Ok(0)
    })
}

#[cfg(test)]
mod tests {
    use super::{Codes, Values, scandal_translate_codes};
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
            Codes::Plain(buffer![2u32, 1, 0, 1, 2]),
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
                let Some(Values::Dictionary(bytes, offsets, Codes::Plain(ids))) =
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
