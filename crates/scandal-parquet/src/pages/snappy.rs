//! Decode directly into the spare capacity of the page buffer.

#[cfg(target_arch = "x86_64")]
use std::arch::x86_64::{_mm_loadu_si128, _mm_shuffle_epi8, _mm_storeu_si128};
use std::hint::select_unpredictable;
use std::mem::MaybeUninit;
use std::ptr;
use vortex_buffer::BufferMut;

use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};

// Adapted from Google's Snappy 1.2.2 DecompressBranchless.
// Copyright 2011, Google Inc.
// All rights reserved.
//
// Redistribution and use in source and binary forms, with or without
// modification, are permitted provided that the following conditions are
// met:
//
//     * Redistributions of source code must retain the above copyright
// notice, this list of conditions and the following disclaimer.
//     * Redistributions in binary form must reproduce the above
// copyright notice, this list of conditions and the following disclaimer
// in the documentation and/or other materials provided with the
// distribution.
//     * Neither the name of Google Inc. nor the names of its
// contributors may be used to endorse or promote products derived from
// this software without specific prior written permission.
//
// THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
// "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
// LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
// A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
// OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
// SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
// LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
// DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
// THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
// (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
// OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

/// Decompresses a raw Snappy block directly into `output`'s spare capacity without zero-filling.
///
/// Validates that the Snappy header's declared uncompressed length matches `expected_len` and
/// that every byte of `expected_len` is written before advancing `output.len()`.
pub(crate) fn decompress_into(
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

// A literal has distance zero and a negative signed length, so the
// overlap check passes. Extended tags encode a copy at distance zero,
// which always falls through to the checked decoder.
#[derive(Clone, Copy)]
struct Tag {
    mask: u16,
    high: u8,
    len: i8,
}

const TAG: [Tag; 256] = {
    let mut entries = [Tag {
        mask: 0,
        high: 0,
        len: 1,
    }; 256];
    let mut t = 0u8;
    loop {
        let n = t >> 2;
        entries[t as usize] = match t & 3 {
            0 if n < 60 => Tag {
                mask: 0,
                high: 0,
                len: (n as i8 + 1) | i8::MIN,
            },
            1 => Tag {
                mask: 255,
                high: n >> 3,
                len: 4 + (n as i8 & 7),
            },
            2 => Tag {
                mask: 65535,
                high: 0,
                len: n as i8 + 1,
            },
            _ => entries[t as usize],
        };
        if t == u8::MAX {
            break;
        }
        t += 1;
    }
    entries
};

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn shuffle(out: *mut MaybeUninit<u8>, distance: usize) {
    const MASKS: [[[u8; 16]; 4]; 16] = {
        let mut masks = [[[0; 16]; 4]; 16];
        let mut n = 1u8;
        while n < 16 {
            let mut i = 0;
            while i < 64 {
                masks[n as usize][(i / 16) as usize][(i % 16) as usize] = 16 - n + i % n;
                i += 1;
            }
            n += 1;
        }
        masks
    };
    // SAFETY: caller guarantees the previous 16 bytes are decoded,
    // 64 writable bytes follow, and each mask is an initialized vector.
    unsafe {
        let seed = _mm_loadu_si128(out.sub(16).cast());
        for (i, mask) in MASKS[distance].iter().enumerate() {
            let v = _mm_shuffle_epi8(seed, _mm_loadu_si128(mask.as_ptr().cast()));
            _mm_storeu_si128(out.add(i * 16).cast(), v);
        }
    }
}

// SAFETY: the previous distance bytes are decoded, 1 <= distance < 16,
// and 64 writable bytes follow. VECTOR also requires AVX2 and 16 decoded bytes.
#[inline(always)]
unsafe fn repeat<const VECTOR: bool>(out: *mut MaybeUninit<u8>, distance: usize) {
    #[cfg(target_arch = "x86_64")]
    if VECTOR {
        // SAFETY: the caller provides a full initialized seed and AVX2.
        return unsafe { shuffle(out, distance) };
    }

    // SAFETY: each overlapping copy doubles the initialized pattern at
    // seed. Only its first span bytes need to be initialized before copying
    // 16 MaybeUninit slots. All writes end within the 64-byte window.
    unsafe {
        let seed = out.sub(distance);
        let mut span = distance;
        while span < 16 {
            ptr::copy(seed, seed.add(span), 16);
            span *= 2;
        }
        ptr::copy(seed, out, 16);
        // Read whole periods back. The first source starts at or after
        // seed (stride < 16 + distance), and every source ends before
        // the next unwritten byte because stride >= 16.
        let stride = 16usize.div_ceil(distance) * distance;
        for i in [16, 32, 48] {
            ptr::copy_nonoverlapping(out.add(i).sub(stride), out.add(i), 16);
        }
    }
}

fn decode_body(src: &[u8], dst: &mut [MaybeUninit<u8>]) -> VortexResult<()> {
    #[cfg(target_arch = "x86_64")]
    if is_x86_feature_detected!("avx2") {
        // SAFETY: the host supports AVX2, including SSSE3 shuffles.
        return unsafe { vector(src, dst) };
    }
    // SAFETY: the portable path requires no optional CPU features.
    unsafe { decode::<false>(src, dst) }
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn vector(src: &[u8], dst: &mut [MaybeUninit<u8>]) -> VortexResult<()> {
    // SAFETY: this function requires AVX2.
    unsafe { decode::<true>(src, dst) }
}

#[inline(always)]
// SAFETY: VECTOR requires AVX2 on x86-64.
unsafe fn decode<const VECTOR: bool>(src: &[u8], dst: &mut [MaybeUninit<u8>]) -> VortexResult<()> {
    let mut s = 0;
    let mut d = 0;
    while s < src.len() {
        let mut tag = usize::from(src[s]);
        let mut ip = src.as_ptr().wrapping_add(s + 1);
        let stop = src.as_ptr().wrapping_add(src.len().saturating_sub(64));
        let base = dst.as_mut_ptr();
        let end = dst.len().saturating_sub(63);
        // ip points just past the tag. Each tag emits at most 64 bytes here.
        // The speculative next tag can be 65 bytes past this one.
        while ip < stop && d < end {
            let kind = tag & 3;
            let literal = ip.wrapping_add(2 + (tag >> 2));
            let copy = ip.wrapping_add(1 + kind);
            let entry = TAG[tag];
            let len = (entry.len & 127) as usize;
            // SAFETY: both candidates and the trailer lie in the input
            // window above. Volatile keeps both loads ahead of selection.
            let (next, trailer) = unsafe {
                let a = usize::from(literal.sub(1).read_volatile());
                let b = usize::from(copy.sub(1).read_volatile());
                // Keep LLVM from narrowing the selection to a byte and
                // inserting a zero extension on the next tag's critical path.
                #[cfg(all(target_arch = "x86_64", not(miri)))]
                std::arch::asm!("/* {} */", in(reg) b, options(nostack, nomem, preserves_flags));
                let word = ip.cast::<u16>().read_unaligned();
                (select_unpredictable(kind == 0, a, b), u16::from_le(word))
            };
            let distance = usize::from(trailer & entry.mask) | (usize::from(entry.high) << 8);
            let Some(start) = d.checked_sub(distance) else {
                break;
            };
            let op = base.wrapping_add(d);
            let from = base.wrapping_add(start);
            if (distance as isize) < entry.len as isize {
                if distance == 0 {
                    break;
                }
                // SAFETY: d >= distance and 64 bytes fit. Each 16-byte
                // chunk reads only decoded bytes including earlier chunks.
                unsafe {
                    if distance >= 16 {
                        for i in [0, 16, 32, 48] {
                            ptr::copy_nonoverlapping(from.add(i), op.add(i), 16);
                        }
                    } else {
                        if VECTOR && d < 16 {
                            break;
                        }
                        // VECTOR guarantees AVX2 and the preceding 16 bytes are decoded.
                        repeat::<VECTOR>(op, distance);
                    }
                }
            } else {
                // SAFETY: input and output each have 64 bytes available.
                // A copy starts in the decoded prefix and distance >= len.
                // ptr::copy permits overlap and preserves initialization
                // of MaybeUninit padding. Only the first len bytes count.
                unsafe {
                    let from = select_unpredictable(kind == 0, ip.cast(), from);
                    ptr::copy(from, op, 64);
                }
            }
            ip = select_unpredictable(kind == 0, literal, copy);
            tag = next;
            d += len;
        }
        s = ip.addr() - src.as_ptr().addr();

        // Decode one extended tag, short pattern without a vector seed,
        // or tail tag exactly, then recheck the window.
        let kind = tag & 3;
        let n = tag >> 2;
        let width = match kind {
            0 => n.saturating_sub(59),
            3 => 4,
            _ => kind,
        };
        vortex_ensure!(src.len() - s >= width, "Truncated Snappy tag");
        let mut bytes = [0; 4];
        bytes[..width].copy_from_slice(&src[s..s + width]);
        s += width;
        let value = u32::from_le_bytes(bytes) as usize;
        if kind == 0 {
            let last = if width == 0 { n } else { value };
            vortex_ensure!(
                last < src.len() - s && last < dst.len() - d,
                "Invalid Snappy literal"
            );
            let len = last + 1;
            dst[d..d + len].write_copy_of_slice(&src[s..s + len]);
            s += len;
            d += len;
        } else {
            let (len, offset) = if kind == 1 {
                (4 + (n & 7), value | ((n >> 3) << 8))
            } else {
                (n + 1, value)
            };
            vortex_ensure!(
                offset != 0 && offset <= d && len <= dst.len() - d,
                "Invalid Snappy copy"
            );
            for i in d..d + len {
                dst[i] = dst[i - offset];
            }
            d += len;
        }
    }
    vortex_ensure!(d == dst.len(), "Snappy output length mismatch");
    Ok(())
}

#[cfg(test)]
mod tests;
