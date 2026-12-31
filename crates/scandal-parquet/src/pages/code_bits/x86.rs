//! Codes of at most eight bits index a 256-entry bitmap held in registers.
use std::arch::x86_64::*;

use super::Bits;

impl<const FULL: bool> Bits<'_, FULL> {
    #[target_feature(enable = "avx2,bmi2")]
    pub(super) unsafe fn vector_run(&mut self, bytes: &[u8], width: usize, count: usize) {
        let entries = self.entries;
        let mut table = [0u8; 32];
        for (out, word) in table
            .as_chunks_mut::<8>()
            .0
            .iter_mut()
            .zip(entries.chunks().iter_padded())
        {
            out.copy_from_slice(&word.to_le_bytes());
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
        let probe = |src: *const u8| {
            // SAFETY: the caller provides eight readable bytes per group.
            let unpack = |i: usize| {
                let group = unsafe { src.add(i * width).cast::<u64>().read_unaligned() };
                _pdep_u64(group, deposit) as i64
            };
            let codes = _mm256_setr_epi64x(unpack(0), unpack(1), unpack(2), unpack(3));
            let idx = _mm256_and_si256(_mm256_srli_epi16::<3>(codes), _mm256_set1_epi8(15));
            let byte = _mm256_blendv_epi8(
                _mm256_shuffle_epi8(lo, idx),
                _mm256_shuffle_epi8(hi, idx),
                codes,
            );
            let bit = _mm256_shuffle_epi8(flags, _mm256_and_si256(codes, _mm256_set1_epi8(7)));
            let hits = _mm256_cmpeq_epi8(_mm256_and_si256(byte, bit), bit);
            u64::from(_mm256_movemask_epi8(hits) as u32)
        };
        // Eight groups of eight codes make a word. The last load reads eight bytes.
        let window = 7 * width + 8;
        let hits = |start: usize, _| {
            let rest = &bytes[start / 8 * width..];
            let mut tail;
            let src = if rest.len() >= window {
                rest.as_ptr()
            } else {
                // The last group can end in a partial byte.
                tail = [0u8; 64];
                tail[..rest.len()].copy_from_slice(rest);
                tail.as_ptr()
            };
            probe(src) | (probe(src.wrapping_add(4 * width)) << 32)
        };
        self.append_words(count, hits, |hits, rows| _pext_u64(hits, rows));
    }
}
