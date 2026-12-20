//! Element-level fused PLAIN page decoders for [`super::decode`].

use bytes::Bytes;
use vortex_array::arrays::VarBinViewArray;
use vortex_array::arrays::varbinview::BinaryView;
use vortex_array::dtype::DType;
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::{Alignment, Buffer, BufferAllocatorRef, BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use super::decode::{PageSelection, decode_be_i128};
use crate::pages::{PageValidity, PlainDecoder};

pub(super) fn decode_plain_le<T: Copy + 'static, const N: usize>(
    payload: &Bytes,
    page_rows: usize,
    slice_offset: usize,
    slice_len: usize,
    sel: PageSelection<'_>,
    allocator: &BufferAllocatorRef,
    from_le: fn([u8; N]) -> T,
) -> VortexResult<Buffer<T>> {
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

    match sel {
        PageSelection::All => {
            if cfg!(target_endian = "little") {
                let start_byte = slice_offset * N;
                let end_byte = (slice_offset + slice_len) * N;
                let sliced = payload.slice(start_byte..end_byte);
                let byte_buf = ByteBuffer::from(sliced);
                if byte_buf.is_aligned(Alignment::of::<T>()) {
                    return Ok(Buffer::<T>::from_byte_buffer(byte_buf));
                }
            }
            let mut out = allocator.with_capacity::<T>(slice_len);
            for &chunk in &chunks[slice_offset..slice_offset + slice_len] {
                out.push(from_le(chunk));
            }
            Ok(out.freeze())
        }
        PageSelection::Mask(mask) => {
            let count = mask.true_count();
            let mut out = allocator.with_capacity::<T>(count);
            let bits = mask.to_bit_buffer();
            for i in bits.set_indices() {
                out.push(from_le(chunks[slice_offset + i]));
            }
            Ok(out.freeze())
        }
        PageSelection::Indices(indices) => {
            let mut out = allocator.with_capacity::<T>(indices.len());
            for &i in indices {
                vortex_ensure!(
                    i < slice_len,
                    "Take index {i} out of bounds for ParquetPage length {slice_len}"
                );
                out.push(from_le(chunks[slice_offset + i]));
            }
            Ok(out.freeze())
        }
    }
}

pub(super) fn decode_plain_flba_i128(
    payload: &Bytes,
    page_rows: usize,
    width: usize,
    slice_offset: usize,
    slice_len: usize,
    sel: PageSelection<'_>,
    allocator: &BufferAllocatorRef,
) -> VortexResult<Buffer<i128>> {
    let expected = page_rows
        .checked_mul(width)
        .ok_or_else(|| vortex_err!("FLBA PLAIN page size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "FLBA PLAIN page size mismatch: expected {expected}, got {}",
        payload.len()
    );
    match sel {
        PageSelection::All => {
            let mut out = allocator.with_capacity::<i128>(slice_len);
            for row in slice_offset..slice_offset + slice_len {
                let start = row * width;
                out.push(decode_be_i128(&payload[start..start + width]));
            }
            Ok(out.freeze())
        }
        PageSelection::Mask(mask) => {
            let mut out = allocator.with_capacity::<i128>(mask.true_count());
            for i in mask.to_bit_buffer().set_indices() {
                let start = (slice_offset + i) * width;
                out.push(decode_be_i128(&payload[start..start + width]));
            }
            Ok(out.freeze())
        }
        PageSelection::Indices(indices) => {
            let mut out = allocator.with_capacity::<i128>(indices.len());
            for &i in indices {
                vortex_ensure!(
                    i < slice_len,
                    "Take index {i} out of bounds for ParquetPage length {slice_len}"
                );
                let start = (slice_offset + i) * width;
                out.push(decode_be_i128(&payload[start..start + width]));
            }
            Ok(out.freeze())
        }
    }
}

pub(super) fn decode_plain_byte_array(
    payload: &Bytes,
    page_rows: usize,
    dtype: &DType,
    slice_offset: usize,
    slice_len: usize,
    sel: PageSelection<'_>,
    validity: Validity,
) -> VortexResult<ArrayRef> {
    let is_utf8 = dtype.is_utf8();
    let mut views = match &sel {
        PageSelection::All => BufferMut::<BinaryView>::with_capacity(slice_len),
        PageSelection::Mask(mask) => BufferMut::<BinaryView>::with_capacity(mask.true_count()),
        PageSelection::Indices(indices) => BufferMut::<BinaryView>::with_capacity(indices.len()),
    };
    match sel {
        PageSelection::All if slice_offset == 0 && slice_len == page_rows => {
            PlainDecoder::append_plain_views_fused(
                payload,
                &PageValidity::NonNullable(page_rows),
                0,
                is_utf8,
                &mut views,
            )?;
        }
        PageSelection::All => {
            PlainDecoder::append_selected_views(
                payload,
                slice_offset..slice_offset + slice_len,
                0,
                is_utf8,
                &mut views,
            )?;
        }
        PageSelection::Mask(mask) => {
            let bits = mask.to_bit_buffer();
            PlainDecoder::append_selected_views(
                payload,
                bits.set_indices().map(|i| slice_offset + i),
                0,
                is_utf8,
                &mut views,
            )?;
        }
        PageSelection::Indices(indices) => {
            for &i in indices {
                vortex_ensure!(
                    i < slice_len,
                    "Take index {i} out of bounds for ParquetPage length {slice_len}"
                );
            }
            PlainDecoder::append_selected_views(
                payload,
                indices.iter().map(|&i| slice_offset + i),
                0,
                is_utf8,
                &mut views,
            )?;
        }
    }
    let backing = ByteBuffer::from(payload.clone());
    // SAFETY: `PlainDecoder::append_{plain,selected}_views*` validated offsets and UTF-8
    // against `payload`, which is retained in `backing`.
    Ok(unsafe {
        VarBinViewArray::new_unchecked(views.freeze(), [backing].into(), dtype.clone(), validity)
    }
    .into_array())
}
