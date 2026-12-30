//! Each load group goes directly from packed bytes to lane sign bits.
use std::arch::x86_64::*;

use vortex_mask::Mask;

use super::Bits;
use crate::kernel::packed::Group;

impl Bits<'_> {
    #[target_feature(enable = "avx2,bmi2")]
    pub(super) unsafe fn vector_run(&mut self, bytes: &[u8], width: usize, count: usize) -> bool {
        let entries = self.entries;
        if width <= 8 {
            let mut table = [0u8; 32];
            match entries {
                Mask::Values(v) => {
                    for (out, word) in table
                        .as_chunks_mut::<8>()
                        .0
                        .iter_mut()
                        .zip(v.bit_buffer().chunks().iter_padded())
                    {
                        out.copy_from_slice(&word.to_le_bytes());
                    }
                }
                Mask::AllTrue(n) => {
                    for i in 0..(*n).min(256) {
                        table[i / 8] |= 1 << (i % 8);
                    }
                }
                Mask::AllFalse(_) => (),
            }
            // SAFETY: each load reads one half of the local table.
            let (lo, hi) = unsafe {
                (
                    _mm256_broadcastsi128_si256(_mm_loadu_si128(table.as_ptr().cast())),
                    _mm256_broadcastsi128_si256(_mm_loadu_si128(table[16..].as_ptr().cast())),
                )
            };
            let flags = _mm256_set1_epi64x(0x8040201008040201u64 as i64);
            let deposit = 0x0101010101010101u64 * ((1 << width) - 1);
            self.groups(bytes, width, count, |src, _| {
                let half = |p: *const u8| {
                    // SAFETY: groups provides eight readable bytes per load.
                    let unpack = |i: usize| {
                        _pdep_u64(
                            unsafe { p.add(i * width).cast::<u64>().read_unaligned() },
                            deposit,
                        ) as i64
                    };
                    let codes = _mm256_setr_epi64x(unpack(0), unpack(1), unpack(2), unpack(3));
                    let idx = _mm256_and_si256(_mm256_srli_epi16::<3>(codes), _mm256_set1_epi8(15));
                    let byte = _mm256_blendv_epi8(
                        _mm256_shuffle_epi8(lo, idx),
                        _mm256_shuffle_epi8(hi, idx),
                        codes,
                    );
                    let bit =
                        _mm256_shuffle_epi8(flags, _mm256_and_si256(codes, _mm256_set1_epi8(7)));
                    u64::from(_mm256_movemask_epi8(_mm256_cmpeq_epi8(
                        _mm256_and_si256(byte, bit),
                        bit,
                    )) as u32)
                };
                half(src) | (half(src.wrapping_add(4 * width)) << 32)
            });
            return true;
        }
        let decoder = Group::new(width);
        let len = entries.len().min(1 << width) as i32;
        let limit = _mm256_set1_epi32(len);
        let valid = |c| _mm256_cmpgt_epi32(limit, c);
        match (entries, self.exception) {
            (Mask::AllFalse(_), _) => self.groups(bytes, width, count, |_, _| 0),
            (Mask::AllTrue(_), _) => self.wide(bytes, width, count, &decoder, valid),
            (_, Some((index, hit))) => {
                let target = _mm256_set1_epi32(index.min(1 << width) as i32);
                self.wide(bytes, width, count, &decoder, |c| {
                    let eq = _mm256_cmpeq_epi32(c, target);
                    if hit {
                        eq
                    } else {
                        _mm256_andnot_si256(eq, valid(c))
                    }
                });
            }
            (Mask::Values(v), None) => {
                let bits = v.bit_buffer().as_view();
                let data = bits.inner();
                if data.len() < 4 {
                    return false;
                }
                let ptr = data.as_ptr().cast::<i32>();
                let shift = _mm256_set1_epi32(31);
                if bits.offset() == 0 && len == 1 << width {
                    self.wide(bytes, width, count, &decoder, |c| {
                        // SAFETY: every possible code addresses a complete bitmap word.
                        let word = unsafe { gather::<4>(ptr, _mm256_srli_epi32::<5>(c)) };
                        _mm256_sllv_epi32(word, _mm256_andnot_si256(c, shift))
                    });
                } else {
                    let end = _mm256_set1_epi32((data.len() - 4).min(i32::MAX as usize) as i32);
                    let offset = _mm256_set1_epi32(bits.offset() as i32);
                    self.wide(bytes, width, count, &decoder, |c| {
                        let bit = _mm256_add_epi32(c, offset);
                        let byte = _mm256_min_epu32(_mm256_srli_epi32::<3>(bit), end);
                        // SAFETY: clamp to the last complete four-byte window, including for invalid codes.
                        let word = unsafe { gather::<1>(ptr, byte) };
                        let pos = _mm256_sub_epi32(bit, _mm256_slli_epi32::<3>(byte));
                        _mm256_and_si256(
                            valid(c),
                            _mm256_sllv_epi32(word, _mm256_sub_epi32(shift, pos)),
                        )
                    });
                }
            }
        }
        true
    }

    #[target_feature(enable = "avx2,bmi2")]
    fn wide(
        &mut self,
        bytes: &[u8],
        width: usize,
        count: usize,
        decoder: &Group,
        probe: impl Fn(__m256i) -> __m256i,
    ) {
        // With fewer selected rows than groups, visiting just the occupied
        // groups saves at least one vector probe.
        let sparse = self.selection.true_count() < self.selection.len().div_ceil(8);
        self.groups(bytes, width, count, |src, rows| {
            let group = |i: usize| {
                // SAFETY: groups guarantees the decoder's full load window.
                let codes = unsafe { decoder.load(src.add(i * width)) };
                let mask = _mm256_movemask_ps(_mm256_castsi256_ps(probe(codes)));
                (mask as u64) << (i * 8)
            };
            let mut hits = 0;
            if sparse {
                let mut left = rows;
                while left != 0 {
                    let i = left.trailing_zeros() as usize / 8;
                    hits |= group(i);
                    left &= !(255 << (i * 8));
                }
            } else {
                for i in 0..8 {
                    hits |= group(i);
                }
            }
            hits
        });
    }

    #[target_feature(enable = "avx2,bmi2")]
    #[inline]
    fn groups(
        &mut self,
        bytes: &[u8],
        width: usize,
        count: usize,
        probe: impl Fn(*const u8, u64) -> u64,
    ) {
        let window = 7 * width + if width <= 8 { 8 } else { width.max(16) };
        self.append_words(
            count,
            |i, _, rows| {
                let rest = &bytes[i / 8 * width..];
                let mut tail;
                let ptr = if rest.len() >= window {
                    rest.as_ptr()
                } else {
                    // The last group can end in a partial byte.
                    tail = [0u8; 8 * 24];
                    tail[..rest.len()].copy_from_slice(rest);
                    tail.as_ptr()
                };
                probe(ptr, rows)
            },
            |hits, mask| _pext_u64(hits, mask),
        )
    }
}

// Independent loads avoid serializing a vector gather. Every lane must
// address four readable bytes at its scaled offset from the bitmap.
#[target_feature(enable = "avx2")]
#[inline]
unsafe fn gather<const SCALE: usize>(ptr: *const i32, indices: __m256i) -> __m256i {
    let mut pairs = [0u64; 4];
    // SAFETY: pairs holds one vector. The caller bounds each window.
    unsafe {
        _mm256_storeu_si256(pairs.as_mut_ptr().cast(), indices);
        let pair = |p: u64| {
            let low = ptr
                .byte_add((p & 0xffff_ffff) as usize * SCALE)
                .read_unaligned();
            let high = ptr.byte_add((p >> 32) as usize * SCALE).read_unaligned();
            (i64::from(high) << 32) | i64::from(low as u32)
        };
        _mm256_setr_epi64x(
            pair(pairs[0]),
            pair(pairs[1]),
            pair(pairs[2]),
            pair(pairs[3]),
        )
    }
}
