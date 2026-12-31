//! Decode directly into the spare capacity of the page buffer.

use std::mem::MaybeUninit;
use std::ptr;
use vortex_buffer::BufferMut;

use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

mod tokens;
use tokens::{CONSUMED, TOKENS};

const WORD_MASK: [usize; 5] = [0, 0xFF, 0xFFFF, 0xFF_FFFF, 0xFFFF_FFFF];

/// Decompresses a raw Snappy block directly into `output`'s spare capacity without zero-filling.
///
/// Validates that the Snappy header's declared uncompressed length matches `expected_len` and
/// that every byte of `expected_len` is written before advancing `output.len()`.
pub fn decompress_into(
    input: &[u8],
    output: &mut BufferMut<u8>,
    expected_len: usize,
) -> VortexResult<()> {
    vortex_ensure!(!input.is_empty(), "Empty Snappy input");
    let (declared_len, header_len) = read_snappy_header(input)?;
    vortex_ensure!(
        declared_len == expected_len,
        "Snappy uncompressed length mismatch: header={declared_len}, expected={expected_len}"
    );
    let src = &input[header_len..];
    if declared_len == 0 {
        vortex_ensure!(
            src.is_empty(),
            "Trailing bytes in empty Snappy block ({} bytes)",
            src.len()
        );
        return Ok(());
    }

    let base_len = output.len();
    output.reserve(declared_len);
    let dst = &mut output.spare_capacity_mut()[..declared_len];
    decode_body(src, dst)?;

    // SAFETY: `decode_body` verified that every slot in `dst[..declared_len]` was initialized.
    unsafe {
        output.set_len(base_len + declared_len);
    }
    Ok(())
}

#[inline]
fn read_snappy_header(input: &[u8]) -> VortexResult<(usize, usize)> {
    let mut acc: u64 = 0;
    let mut shift: u32 = 0;
    for (idx, &byte) in input.iter().take(5).enumerate() {
        if idx == 4 && byte > 0x0F {
            vortex_bail!("Snappy uncompressed length exceeds u32::MAX");
        }
        acc |= u64::from(byte & 0x7F) << shift;
        if (byte & 0x80) == 0 {
            let len = usize::try_from(acc)
                .map_err(|_| vortex_err!("Snappy uncompressed length exceeds usize"))?;
            return Ok((len, idx + 1));
        }
        shift += 7;
    }
    vortex_bail!("Truncated or invalid Snappy uncompressed length header");
}

#[inline]
fn decode_body(src: &[u8], dst: &mut [MaybeUninit<u8>]) -> VortexResult<()> {
    let dst_len = dst.len();
    let dst_ptr = dst.as_mut_ptr().cast::<u8>();
    let mut s = 0usize;
    let mut d = 0usize;

    while s < src.len() {
        // The first tag consumes at most 61 bytes and produces at most 64.
        // Both moves have a full window and leave a tag for checked parsing.
        'wide: while d >= 64 && src.len() - s >= 65 + 61 && dst_len - d >= 128 {
            for _ in 0..2 {
                let tag = src[s];
                let consumed = usize::from(CONSUMED[usize::from(tag)]);
                let token = TOKENS[usize::from(tag)];
                let len = usize::from(token.produced);
                // SAFETY: The guard covers the tag and 64 following bytes.
                let literal = unsafe { src.as_ptr().add(s + 1) };
                // SAFETY: The four-byte trailer fits inside that same window.
                let trailer = unsafe { u32::from_le(literal.cast::<u32>().read_unaligned()) };
                let offset = ((trailer & token.trailer_mask) | u32::from(token.base)) as usize;
                if (offset < len) | (offset > d) {
                    if tag == 254 {
                        let start = s;
                        while src.len() - s >= 65 && dst_len - d >= 64 && src[s] & 3 == 2 {
                            let len = usize::from(src[s] >> 2) + 1;
                            let offset = usize::from(u16::from_le_bytes([src[s + 1], src[s + 2]]));
                            if (offset < len) | (offset > d) {
                                break;
                            }
                            // SAFETY: Both windows fit. The first len bytes come from
                            // initialized history, and the remaining slots may overlap.
                            unsafe {
                                let to = dst_ptr.add(d).cast::<MaybeUninit<u8>>();
                                ptr::copy(to.sub(offset), to, 64);
                            }
                            s += 3;
                            d += len;
                        }
                        if s != start {
                            continue 'wide;
                        }
                    }
                    // Extended literals and invalid offsets need checked parsing.
                    if offset == 0 || offset > d {
                        break 'wide;
                    }
                    s += consumed;
                    // SAFETY: The wide guard leaves at least len writable bytes
                    // and the offset points into initialized history.
                    unsafe { write_copy(dst_ptr, dst_len, d, offset, len) };
                    d += len;
                    continue;
                }
                // SAFETY: Both real and dummy offsets point within initialized history.
                let history = unsafe { dst_ptr.add(d - offset).cast_const() };
                let source = if token.trailer_mask == 0 {
                    literal
                } else {
                    history
                };
                // SAFETY: Both ranges fit because the history source starts before
                // d and the guards cover 64 bytes at d and after the input tag.
                // ptr::copy preserves initialization state even for overlapping
                // ranges. Only the first len bytes become part of decoded history.
                unsafe {
                    ptr::copy::<MaybeUninit<u8>>(source.cast(), dst_ptr.add(d).cast(), 64);
                }
                s += consumed;
                d += len;
            }
        }

        let tag = src[s];
        s += 1;

        if (tag & 0b11) == 0 {
            let mut len = usize::from(tag >> 2) + 1;
            if len <= 16 && s + 16 <= src.len() && d + 16 <= dst_len {
                // SAFETY: Both `src[s..s+16]` and `dst[d..d+16]` are in bounds and non-overlapping.
                // Bytes beyond `d + len` remain uninitialized until overwritten or truncated at `d`.
                unsafe {
                    ptr::copy_nonoverlapping(src.as_ptr().add(s), dst_ptr.add(d), 16);
                }
                s += len;
                d += len;
                continue;
            }
            if len >= 61 {
                let byte_count = len - 60;
                vortex_ensure!(
                    src.len() - s >= byte_count,
                    "Truncated Snappy literal length"
                );
                let raw_len = if src.len() - s >= 4 {
                    let word = u32::from_le_bytes([src[s], src[s + 1], src[s + 2], src[s + 3]]);
                    word as usize & WORD_MASK[byte_count]
                } else {
                    let mut acc = 0usize;
                    for i in 0..byte_count {
                        acc |= usize::from(src[s + i]) << (8 * i);
                    }
                    acc
                };
                len = raw_len
                    .checked_add(1)
                    .ok_or_else(|| vortex_err!("Snappy literal length overflow"))?;
                s += byte_count;
            }
            vortex_ensure!(
                src.len() - s >= len && dst_len - d >= len,
                "Snappy literal out of bounds (len={len}, src_rem={}, dst_rem={})",
                src.len() - s,
                dst_len - d
            );
            // SAFETY: Bounds verified above; `src` and `dst` are disjoint allocations.
            unsafe {
                ptr::copy_nonoverlapping(src.as_ptr().add(s), dst_ptr.add(d), len);
            }
            s += len;
            d += len;
        } else {
            let token = TOKENS[usize::from(tag)];
            let num_bytes = usize::from(CONSUMED[usize::from(tag)]) - 1;
            let len = usize::from(token.produced);
            let trailer = if s + 4 <= src.len() {
                let word = u32::from_le_bytes([src[s], src[s + 1], src[s + 2], src[s + 3]]);
                word as usize & WORD_MASK[num_bytes]
            } else {
                vortex_ensure!(
                    src.len() - s >= num_bytes,
                    "Truncated Snappy copy offset ({num_bytes} bytes)"
                );
                match num_bytes {
                    1 => usize::from(src[s]),
                    2 => usize::from(u16::from_le_bytes([src[s], src[s + 1]])),
                    4 => u32::from_le_bytes([src[s], src[s + 1], src[s + 2], src[s + 3]]) as usize,
                    _ => unreachable!(),
                }
            };
            s += num_bytes;

            let offset = usize::from(token.base) | trailer;
            vortex_ensure!(
                offset > 0 && offset <= d,
                "Invalid Snappy copy offset {offset} at position {d}"
            );
            let end = d
                .checked_add(len)
                .ok_or_else(|| vortex_err!("Snappy copy end overflow"))?;
            vortex_ensure!(
                end <= dst_len,
                "Snappy copy overflows output buffer (end={end}, dst_len={dst_len})"
            );

            // SAFETY: The offset and output extent were checked above.
            unsafe { write_copy(dst_ptr, dst_len, d, offset, len) };
            d = end;
        }
    }

    vortex_ensure!(
        d == dst_len,
        "Snappy output length mismatch: decoded {d}, expected {dst_len}"
    );
    Ok(())
}

/// # Safety
/// `dst_ptr` points to dst_len writable slots with the first d initialized.
/// The caller ensures 1 <= offset <= d and d + len <= dst_len.
#[inline(always)]
unsafe fn write_copy(dst_ptr: *mut u8, dst_len: usize, d: usize, offset: usize, len: usize) {
    let end = d + len;
    // Invariant: `dst[..d]` is strictly initialized. Every fast path below only reads
    // from strictly `< d` (or bytes initialized by an earlier iteration in this copy).
    if offset >= 8 && len <= 16 && d + 16 <= dst_len {
        // SAFETY: `offset >= 8` and `offset <= d` ensure `[d-offset .. d-offset+8]` lies
        // strictly in `[0..d)` (initialized). After the first 8-byte copy initializes
        // `[d..d+8)`, `[d-offset+8 .. d-offset+16]` lies strictly in `[0..d+8)` (initialized).
        unsafe {
            let dp = dst_ptr.add(d);
            let sp = dp.sub(offset);
            ptr::copy_nonoverlapping(sp, dp, 8);
            ptr::copy_nonoverlapping(sp.add(8), dp.add(8), 8);
        }
    } else if offset >= 16 && end + 16 <= dst_len {
        // SAFETY: `offset >= 16` means every 16-byte load reads strictly from `< cur`
        // (already initialized), and `end + 16 <= dst_len` keeps the final store in bounds.
        unsafe {
            let mut cur = d;
            let mut dp = dst_ptr.add(d);
            let mut sp = dp.sub(offset);
            while cur < end {
                ptr::copy_nonoverlapping(sp, dp, 16);
                sp = sp.add(16);
                dp = dp.add(16);
                cur += 16;
            }
        }
    } else if offset == 1 {
        // SAFETY: `d >= 1`, so `dst[d - 1]` is initialized; `d + len <= dst_len`.
        unsafe {
            let byte = *dst_ptr.add(d - 1);
            ptr::write_bytes(dst_ptr.add(d), byte, len);
        }
    } else if offset < 16 && end + 16 <= dst_len {
        // Grow the initialized repeating pattern from `offset` to `>= 16` bytes reading
        // strictly initialized bytes, then copy 16 bytes at a time.
        // SAFETY: Every iteration copies `step` bytes from `[d - offset .. d - offset + step]`
        // where `step <= cur - (d - offset)`, so source is strictly `< cur` (initialized).
        unsafe {
            let base = dst_ptr.add(d - offset);
            let mut cur = d;
            let mut span = offset;
            while span < 16 && cur < end {
                let copy_n = span.min(end - cur);
                ptr::copy_nonoverlapping(base, dst_ptr.add(cur), copy_n);
                cur += copy_n;
                span += copy_n;
            }
            let mut sp = dst_ptr.add(cur - span);
            let mut dp = dst_ptr.add(cur);
            while cur < end {
                ptr::copy_nonoverlapping(sp, dp, 16);
                sp = sp.add(16);
                dp = dp.add(16);
                cur += 16;
            }
        }
    } else {
        // Tail fallback: strictly byte-by-byte from initialized `< cur`.
        let mut cur = d;
        while cur < end {
            // SAFETY: offset is in 1..=d, so each read precedes
            // cur in initialized history and cur < end <= dst_len.
            unsafe {
                *dst_ptr.add(cur) = *dst_ptr.add(cur - offset);
            }
            cur += 1;
        }
    }
}

#[cfg(test)]
mod tests;
