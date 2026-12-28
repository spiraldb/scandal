//! Single-pass `PLAIN` fixed-width, narrow integer, FLBA decimal, and boolean append helpers for
//! [`super::decode::PageAccumulator`].

use bytes::Bytes;
use vortex_buffer::filter::append_filtered;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::pages::PlainDecoder;
use crate::pages::hybrid_codes::scatter_try_fn_into;

pub(super) fn visit_selected_rows(
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    mut visit: impl FnMut(usize) -> VortexResult<()>,
) -> VortexResult<()> {
    match mask {
        None => (slice_offset..slice_offset + slice_len).try_for_each(&mut visit),
        Some(mask) => mask
            .to_bit_buffer()
            .set_indices()
            .try_for_each(|i| visit(slice_offset + i)),
    }
}

pub(super) fn append_plain_fixed<T: Copy + 'static, const N: usize>(
    payload: &Bytes,
    page_rows: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    from_le: fn([u8; N]) -> T,
    out: &mut BufferMut<T>,
) -> VortexResult<()> {
    let expected = page_rows
        .checked_mul(N)
        .ok_or_else(|| vortex_err!("PLAIN page byte size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "PLAIN page byte size mismatch: expected {expected}, got {}",
        payload.len()
    );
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
                    let span = unsafe { std::slice::from_raw_parts(ptr.cast::<T>(), slice_len) };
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

#[expect(clippy::too_many_arguments)]
pub(super) fn append_plain_fixed_nullable<T: Copy + Default + 'static, const N: usize>(
    payload: &Bytes,
    present_count: usize,
    valid: &BitBuffer,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    from_le: fn([u8; N]) -> T,
    out: &mut BufferMut<T>,
    out_valid: &mut BitBufferMut,
) -> VortexResult<()> {
    let expected = present_count
        .checked_mul(N)
        .ok_or_else(|| vortex_err!("PLAIN nullable page byte size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "PLAIN nullable page byte size mismatch: expected {expected}, got {}",
        payload.len()
    );
    let (chunks, tail) = payload.as_chunks::<N>();
    vortex_ensure!(tail.is_empty(), "Unaligned PLAIN nullable page tail bytes");

    if mask.is_none() {
        let p_start = if slice_offset == 0 {
            0
        } else {
            valid.count_range(0, slice_offset)
        };
        let sub_valid = if slice_offset == 0 && slice_len == valid.len() {
            valid.clone()
        } else {
            valid.slice(slice_offset..slice_offset + slice_len)
        };
        out_valid.append_buffer(&sub_valid);
        scatter_plain_chunks_into(&sub_valid, payload.as_ptr(), chunks, p_start, from_le, out);
        return Ok(());
    }

    let mut prior = 0usize;
    let mut p = 0usize;
    visit_selected_rows(slice_offset, slice_len, mask, |row| {
        p += valid.count_range(prior, row);
        prior = row + 1;
        if valid.value(row) {
            out.push(from_le(chunks[p]));
            out_valid.append(true);
            p += 1;
        } else {
            out.push(T::default());
            out_valid.append(false);
        }
        Ok(())
    })
}

fn scatter_plain_chunks_into<T: Copy + Default + 'static, const N: usize>(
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

pub(super) fn append_plain_mapped<T: Copy + 'static, const N: usize>(
    payload: &Bytes,
    page_rows: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    convert: impl Fn([u8; N]) -> (T, bool),
    out: &mut BufferMut<T>,
) -> VortexResult<()> {
    let expected = page_rows
        .checked_mul(N)
        .ok_or_else(|| vortex_err!("PLAIN page byte size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "PLAIN page byte size mismatch: expected {expected}, got {}",
        payload.len()
    );
    let (chunks, tail) = payload.as_chunks::<N>();
    vortex_ensure!(tail.is_empty(), "Unaligned PLAIN page tail bytes");

    let selected = mask.map_or(slice_len, Mask::true_count);
    out.reserve(selected);
    match mask {
        None | Some(Mask::AllTrue(_)) => {
            let base = out.len();
            let dst = &mut out.spare_capacity_mut()[..slice_len];
            // Validate the round trip alongside the stores. One reduction
            // lets the compiler pack the narrow words without a branch per row.
            let mut fits = true;
            for (slot, &chunk) in dst
                .iter_mut()
                .zip(&chunks[slice_offset..slice_offset + slice_len])
            {
                let (value, valid) = convert(chunk);
                slot.write(value);
                fits &= valid;
            }
            vortex_ensure!(fits, "PLAIN integer exceeds logical range");
            // SAFETY: all `slice_len` slots written above.
            unsafe { out.set_len(base + slice_len) };
        }
        Some(Mask::AllFalse(_)) => {}
        Some(Mask::Values(values)) => {
            values.bit_buffer().try_for_each_set_index(|i| {
                let (value, valid) = convert(chunks[slice_offset + i]);
                vortex_ensure!(valid, "PLAIN integer exceeds logical range");
                out.push(value);
                Ok::<_, vortex_error::VortexError>(())
            })?;
        }
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
pub(super) fn append_plain_mapped_nullable<T: Copy + Default + 'static, const N: usize>(
    payload: &Bytes,
    present_count: usize,
    valid: &BitBuffer,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    convert: impl Fn([u8; N]) -> VortexResult<T>,
    out: &mut BufferMut<T>,
    out_valid: &mut BitBufferMut,
) -> VortexResult<()> {
    let expected = present_count
        .checked_mul(N)
        .ok_or_else(|| vortex_err!("PLAIN nullable page byte size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "PLAIN nullable page byte size mismatch: expected {expected}, got {}",
        payload.len()
    );
    let (chunks, tail) = payload.as_chunks::<N>();
    vortex_ensure!(tail.is_empty(), "Unaligned PLAIN nullable page tail bytes");

    if mask.is_none() {
        let p_start = if slice_offset == 0 {
            0
        } else {
            valid.count_range(0, slice_offset)
        };
        let sub_valid = if slice_offset == 0 && slice_len == valid.len() {
            valid.clone()
        } else {
            valid.slice(slice_offset..slice_offset + slice_len)
        };
        out_valid.append_buffer(&sub_valid);
        scatter_try_fn_into(&sub_valid, T::default(), out, p_start, |p| {
            convert(chunks[p])
        })?;
        return Ok(());
    }

    let mut prior = 0usize;
    let mut p = 0usize;
    visit_selected_rows(slice_offset, slice_len, mask, |row| {
        p += valid.count_range(prior, row);
        prior = row + 1;
        if valid.value(row) {
            out.push(convert(chunks[p])?);
            out_valid.append(true);
            p += 1;
        } else {
            out.push(T::default());
            out_valid.append(false);
        }
        Ok(())
    })
}

#[expect(clippy::too_many_arguments)]
pub(super) fn append_plain_flba_mapped<T: Copy + 'static>(
    payload: &Bytes,
    page_rows: usize,
    width: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    convert: impl Fn(&[u8]) -> VortexResult<T>,
    out: &mut BufferMut<T>,
) -> VortexResult<()> {
    let expected = page_rows
        .checked_mul(width)
        .ok_or_else(|| vortex_err!("FLBA PLAIN page size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "FLBA PLAIN page size mismatch: expected {expected}, got {}",
        payload.len()
    );
    let selected = mask.map_or(slice_len, Mask::true_count);
    out.reserve(selected);
    visit_selected_rows(slice_offset, slice_len, mask, |row| {
        let start = row * width;
        out.push(convert(&payload[start..start + width])?);
        Ok(())
    })
}

#[expect(clippy::too_many_arguments)]
pub(super) fn append_plain_flba_mapped_nullable<T: Copy + Default + 'static>(
    payload: &Bytes,
    present_count: usize,
    width: usize,
    valid: &BitBuffer,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    convert: impl Fn(&[u8]) -> VortexResult<T>,
    out: &mut BufferMut<T>,
    out_valid: &mut BitBufferMut,
) -> VortexResult<()> {
    let expected = present_count
        .checked_mul(width)
        .ok_or_else(|| vortex_err!("FLBA PLAIN nullable page size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "FLBA PLAIN nullable page size mismatch: expected {expected}, got {}",
        payload.len()
    );
    if mask.is_none() {
        let p_start = if slice_offset == 0 {
            0
        } else {
            valid.count_range(0, slice_offset)
        };
        let sub_valid = if slice_offset == 0 && slice_len == valid.len() {
            valid.clone()
        } else {
            valid.slice(slice_offset..slice_offset + slice_len)
        };
        out_valid.append_buffer(&sub_valid);
        scatter_try_fn_into(&sub_valid, T::default(), out, p_start, |p| {
            let start = p * width;
            convert(&payload[start..start + width])
        })?;
        return Ok(());
    }
    let mut prior = 0usize;
    let mut p = 0usize;
    visit_selected_rows(slice_offset, slice_len, mask, |row| {
        p += valid.count_range(prior, row);
        prior = row + 1;
        if valid.value(row) {
            let start = p * width;
            out.push(convert(&payload[start..start + width])?);
            out_valid.append(true);
            p += 1;
        } else {
            out.push(T::default());
            out_valid.append(false);
        }
        Ok(())
    })
}

pub(super) fn append_plain_bool(
    payload: &Bytes,
    page_rows: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    out: &mut BitBufferMut,
) -> VortexResult<()> {
    let expected = page_rows.div_ceil(8);
    vortex_ensure!(
        payload.len() >= expected,
        "PLAIN BOOLEAN page too short: expected >= {expected}, got {}",
        payload.len()
    );
    match mask {
        None | Some(Mask::AllTrue(_)) => {
            let bits = BitBuffer::new(ByteBuffer::from(payload.slice(..expected)), page_rows)
                .slice(slice_offset..slice_offset + slice_len);
            out.append_buffer(&bits);
        }
        Some(Mask::AllFalse(_)) => {}
        Some(Mask::Values(values)) => {
            let bytes = payload.as_ref();
            out.reserve(values.true_count());
            values.bit_buffer().for_each_set_index(|i| {
                let row = slice_offset + i;
                out.append(((bytes[row >> 3] >> (row & 7)) & 1) != 0);
            });
        }
    }
    Ok(())
}

#[expect(clippy::too_many_arguments)]
pub(super) fn append_plain_bool_nullable(
    payload: &Bytes,
    present_count: usize,
    valid: &BitBuffer,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    out: &mut BitBufferMut,
    out_valid: &mut BitBufferMut,
) -> VortexResult<()> {
    let expected = present_count.div_ceil(8);
    vortex_ensure!(
        payload.len() >= expected,
        "PLAIN nullable BOOLEAN page too short: expected >= {expected}, got {}",
        payload.len()
    );
    let bytes = payload.as_ref();

    if mask.is_none() {
        let mut p = if slice_offset == 0 {
            0
        } else {
            valid.count_range(0, slice_offset)
        };
        let sub_valid = if slice_offset == 0 && slice_len == valid.len() {
            valid.clone()
        } else {
            valid.slice(slice_offset..slice_offset + slice_len)
        };
        out_valid.append_buffer(&sub_valid);
        out.reserve(sub_valid.len());
        let src_bits = BitBuffer::new(ByteBuffer::from(payload.slice(..expected)), present_count);
        let bit_chunks = sub_valid.chunks();
        for word in bit_chunks.iter() {
            if word == 0 {
                out.append_n(false, 64);
            } else if word == !0u64 {
                out.append_buffer(&src_bits.slice(p..p + 64));
                p += 64;
            } else {
                let mut w = word;
                for _ in 0..64 {
                    if (w & 1) != 0 {
                        out.append(((bytes[p >> 3] >> (p & 7)) & 1) != 0);
                        p += 1;
                    } else {
                        out.append(false);
                    }
                    w >>= 1;
                }
            }
        }
        let rem_len = bit_chunks.remainder_len();
        if rem_len > 0 {
            let mut w = bit_chunks.remainder_bits();
            for _ in 0..rem_len {
                if (w & 1) != 0 {
                    out.append(((bytes[p >> 3] >> (p & 7)) & 1) != 0);
                    p += 1;
                } else {
                    out.append(false);
                }
                w >>= 1;
            }
        }
        return Ok(());
    }

    let mut prior = 0usize;
    let mut p = 0usize;
    visit_selected_rows(slice_offset, slice_len, mask, |row| {
        p += valid.count_range(prior, row);
        prior = row + 1;
        if valid.value(row) {
            out.append(((bytes[p >> 3] >> (p & 7)) & 1) != 0);
            out_valid.append(true);
            p += 1;
        } else {
            out.append(false);
            out_valid.append(false);
        }
        Ok(())
    })
}

#[inline]
pub(super) fn be_i128(bytes: &[u8]) -> VortexResult<i128> {
    Ok(PlainDecoder::be_twos_complement_to_i128(bytes))
}
