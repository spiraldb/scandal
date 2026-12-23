//! Single-pass `PLAIN` fixed-width and FLBA `i128` append helpers for [`super::decode::PageAccumulator`].

use bytes::Bytes;
use vortex_buffer::{BitBuffer, BitBufferMut, BufferMut};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

use crate::pages::PlainDecoder;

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

    if mask.is_none() && slice_offset == 0 && slice_len == valid.len() {
        out_valid.append_buffer(valid);
        let mut p = 0usize;
        for is_v in valid.iter() {
            if is_v {
                out.push(from_le(chunks[p]));
                p += 1;
            } else {
                out.push(T::default());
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

pub(super) fn append_plain_flba_i128(
    payload: &Bytes,
    page_rows: usize,
    width: usize,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    out: &mut BufferMut<i128>,
) -> VortexResult<()> {
    let expected = page_rows
        .checked_mul(width)
        .ok_or_else(|| vortex_err!("FLBA PLAIN page size overflow"))?;
    vortex_ensure!(
        payload.len() == expected,
        "FLBA PLAIN page size mismatch: expected {expected}, got {}",
        payload.len()
    );
    visit_selected_rows(slice_offset, slice_len, mask, |row| {
        let start = row * width;
        out.push(PlainDecoder::be_twos_complement_to_i128(
            &payload[start..start + width],
        ));
        Ok(())
    })
}

#[expect(clippy::too_many_arguments)]
pub(super) fn append_plain_flba_i128_nullable(
    payload: &Bytes,
    present_count: usize,
    width: usize,
    valid: &BitBuffer,
    slice_offset: usize,
    slice_len: usize,
    mask: Option<&Mask>,
    out: &mut BufferMut<i128>,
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
    if mask.is_none() && slice_offset == 0 && slice_len == valid.len() {
        out_valid.append_buffer(valid);
        let mut p = 0usize;
        for is_v in valid.iter() {
            if is_v {
                let start = p * width;
                out.push(PlainDecoder::be_twos_complement_to_i128(
                    &payload[start..start + width],
                ));
                p += 1;
            } else {
                out.push(0);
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
            let start = p * width;
            out.push(PlainDecoder::be_twos_complement_to_i128(
                &payload[start..start + width],
            ));
            out_valid.append(true);
            p += 1;
        } else {
            out.push(0);
            out_valid.append(false);
        }
        Ok(())
    })
}
