//! Fixed-width PLAIN words can be copied in runs when every row is present.
use super::PageValues;
use super::plain::Nulls;
use vortex_array::dtype::NativePType;
use vortex_buffer::filter::append_filtered;
use vortex_buffer::{BitBuffer, BufferMut};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

impl PageValues {
    pub(super) fn append_fixed<T: NativePType, const N: usize>(
        &self,
        mask: Option<&Mask>,
        nullable: Nulls<'_>,
        from_le: fn([u8; N]) -> T,
        out: &mut BufferMut<T>,
    ) -> VortexResult<()> {
        self.check_width(N)?;
        assert_eq!(size_of::<T>(), N);
        vortex_ensure!(
            mask.is_none_or(|m| m.len() == self.rows.len()),
            "Wrong Parquet page mask length"
        );
        let payload = &self.bytes;
        let slice_offset = self.rows.start;
        let slice_len = self.rows.len();
        if let Some((valid, out_valid)) = nullable {
            let (chunks, _) = payload.as_chunks::<N>();
            let start = valid.count_range(0, slice_offset);
            let present = valid.slice(slice_offset..slice_offset + slice_len);
            if let Some(mask) = mask {
                return super::dict_array::gather_selected(
                    &present,
                    &mask.to_bit_buffer(),
                    start,
                    out,
                    out_valid,
                    |i| Ok(from_le(chunks[i])),
                );
            }
            out_valid.append_buffer(&present);
            scatter_plain_chunks_into(&present, payload.as_ptr(), chunks, start, from_le, out);
            return Ok(());
        }

        let page_rows = self.validity.logical_len();
        vortex_ensure!(
            slice_offset
                .checked_add(slice_len)
                .is_some_and(|end| end <= page_rows),
            "PLAIN slice out of bounds"
        );

        #[cfg(target_endian = "little")]
        {
            debug_assert_eq!(std::mem::size_of::<T>(), N);
            let _ = from_le;
            let byte_start = slice_offset * N;
            match mask {
                None | Some(Mask::AllTrue(_)) => {
                    let base = out.len();
                    out.reserve(slice_len);
                    // SAFETY: `byte_start + slice_len * N <= payload.len()` and `out` has capacity for
                    // `slice_len` elements of size `N` on little-endian.
                    unsafe {
                        std::ptr::copy_nonoverlapping(
                            payload.as_ptr().add(byte_start),
                            out.spare_capacity_mut().as_mut_ptr().cast::<u8>(),
                            slice_len * N,
                        );
                        out.set_len(base + slice_len);
                    }
                    Ok(())
                }
                Some(Mask::AllFalse(_)) => Ok(()),
                Some(Mask::Values(values)) => {
                    // SAFETY: `byte_start <= payload.len()`.
                    let ptr = unsafe { payload.as_ptr().add(byte_start) };
                    if (ptr as usize).is_multiple_of(std::mem::align_of::<T>()) {
                        // SAFETY: `ptr` is aligned to `T` and covers `slice_len` initialized `T`s.
                        let span =
                            unsafe { std::slice::from_raw_parts(ptr.cast::<T>(), slice_len) };
                        append_filtered(span, values.selection(), out);
                    } else {
                        let selected = values.true_count();
                        out.reserve(selected);
                        let base = out.len();
                        let dst = out.spare_capacity_mut();
                        let mut idx = 0usize;
                        values.bit_buffer().for_each_set_index(|i| {
                            // SAFETY: `i < slice_len` and `idx < selected`.
                            let val = unsafe { ptr.add(i * N).cast::<T>().read_unaligned() };
                            dst[idx].write(val);
                            idx += 1;
                        });
                        // SAFETY: `idx == selected` elements were written.
                        unsafe { out.set_len(base + idx) };
                    }
                    Ok(())
                }
            }
        }

        #[cfg(not(target_endian = "little"))]
        {
            let (chunks, tail) = payload.as_chunks::<N>();
            vortex_ensure!(tail.is_empty(), "Unaligned PLAIN page tail bytes");
            match mask {
                None => {
                    for &chunk in &chunks[slice_offset..slice_offset + slice_len] {
                        out.push(from_le(chunk));
                    }
                }
                Some(mask) => {
                    for i in mask.to_bit_buffer().set_indices() {
                        out.push(from_le(chunks[slice_offset + i]));
                    }
                }
            }
            Ok(())
        }
    }
}
fn scatter_plain_chunks_into<T: NativePType, const N: usize>(
    valid: &BitBuffer,
    payload_ptr: *const u8,
    chunks: &[[u8; N]],
    mut p: usize,
    from_le: fn([u8; N]) -> T,
    out: &mut BufferMut<T>,
) {
    out.reserve(valid.len());
    let bit_chunks = valid.chunks();
    for word in bit_chunks.iter() {
        if word == 0 {
            out.push_n(T::default(), 64);
        } else if word == !0u64 {
            #[cfg(target_endian = "little")]
            {
                debug_assert_eq!(std::mem::size_of::<T>(), N);
                let base = out.len();
                // SAFETY: `p + 64 <= chunks.len()`, `out` has capacity for 64 elements.
                unsafe {
                    std::ptr::copy_nonoverlapping(
                        payload_ptr.add(p * N),
                        out.spare_capacity_mut().as_mut_ptr().cast::<u8>(),
                        64 * N,
                    );
                    out.set_len(base + 64);
                }
                p += 64;
            }
            #[cfg(not(target_endian = "little"))]
            {
                let _ = payload_ptr;
                let base = out.len();
                let dst = &mut out.spare_capacity_mut()[..64];
                for slot in dst.iter_mut() {
                    slot.write(from_le(chunks[p]));
                    p += 1;
                }
                // SAFETY: all 64 slots written.
                unsafe { out.set_len(base + 64) };
            }
        } else {
            let base = out.len();
            let dst = &mut out.spare_capacity_mut()[..64];
            let mut w = word;
            for slot in dst.iter_mut() {
                let is_v = (w & 1) != 0;
                slot.write(if is_v {
                    from_le(chunks[p])
                } else {
                    T::default()
                });
                p += usize::from(is_v);
                w >>= 1;
            }
            // SAFETY: all 64 slots written.
            unsafe { out.set_len(base + 64) };
        }
    }
    let rem_len = bit_chunks.remainder_len();
    if rem_len > 0 {
        let mut w = bit_chunks.remainder_bits();
        let base = out.len();
        let dst = &mut out.spare_capacity_mut()[..rem_len];
        for slot in dst.iter_mut() {
            let is_v = (w & 1) != 0;
            slot.write(if is_v {
                from_le(chunks[p])
            } else {
                T::default()
            });
            p += usize::from(is_v);
            w >>= 1;
        }
        // SAFETY: all `rem_len` slots written.
        unsafe { out.set_len(base + rem_len) };
    }
}
