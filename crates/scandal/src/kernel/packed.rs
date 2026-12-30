//! LSB-first groups shared by array decoding and fused dictionary probes.
use std::arch::x86_64::{
    __m256i, _mm_loadu_si128, _mm256_add_epi32, _mm256_and_si256, _mm256_broadcastsi128_si256,
    _mm256_max_epu32, _mm256_mullo_epi32, _mm256_set_m128i, _mm256_set1_epi32, _mm256_setr_epi32,
    _mm256_setzero_si256, _mm256_shuffle_epi8, _mm256_srli_epi32, _mm256_srlv_epi32,
    _mm256_storeu_si256, _mm256_sub_epi32,
};
use std::mem::MaybeUninit;

pub(crate) struct Group {
    high: usize,
    shuffle: __m256i,
    shifts: __m256i,
    mask: __m256i,
}

impl Group {
    #[target_feature(enable = "avx2")]
    pub(crate) fn new(width: usize) -> Self {
        let lanes = _mm256_setr_epi32(0, 1, 2, 3, 4, 5, 6, 7);
        let bits = _mm256_mullo_epi32(
            lanes,
            _mm256_set1_epi32(i32::try_from(width).unwrap_or_default()),
        );
        let shifts = _mm256_and_si256(bits, _mm256_set1_epi32(7));
        // For wider groups each lane shuffles from the nearest end of
        // the group. The two 16-byte loads overlap entirely inside it.
        let high = width.saturating_sub(16);
        let delta = i32::try_from(high).unwrap_or_default();
        let offsets = _mm256_sub_epi32(
            _mm256_srli_epi32::<3>(bits),
            _mm256_setr_epi32(0, 0, 0, 0, delta, delta, delta, delta),
        );
        // Each lane gathers four bytes starting at its code's first byte. A shuffle
        // index beyond 15 wraps only in bytes discarded by the final mask.
        let shuffle = _mm256_add_epi32(
            _mm256_mullo_epi32(offsets, _mm256_set1_epi32(0x01010101)),
            _mm256_set1_epi32(0x03020100),
        );
        let mask = _mm256_set1_epi32((1 << width) - 1);

        Self {
            high,
            shuffle,
            shifts,
            mask,
        }
    }

    /// Caller supplies max(16, width) readable bytes.
    #[inline]
    #[target_feature(enable = "avx2")]
    pub(crate) unsafe fn load(&self, src: *const u8) -> __m256i {
        let Self {
            high,
            shuffle,
            shifts,
            mask,
        } = *self;
        // SAFETY: the high window ends at max(16, width).
        unsafe {
            let lo = _mm_loadu_si128(src.cast());
            let bytes = if high == 0 {
                _mm256_broadcastsi128_si256(lo)
            } else {
                _mm256_set_m128i(_mm_loadu_si128(src.add(high).cast()), lo)
            };
            let words = _mm256_shuffle_epi8(bytes, shuffle);
            _mm256_and_si256(_mm256_srlv_epi32(words, shifts), mask)
        }
    }
}

/// Unpack consecutive groups of eight LSB-first codes and return the largest code.
///
/// # Safety
/// Requires AVX2. Width must be in 1..=24 and input must contain at least
/// max(16, groups.len() * width) bytes.
#[target_feature(enable = "avx2")]
pub unsafe fn unpack(input: &[u8], groups: &mut [[MaybeUninit<u32>; 8]], width: usize) -> u32 {
    debug_assert!((1..=24).contains(&width));
    debug_assert!(input.len() >= (groups.len() * width).max(16));
    let decoder = Group::new(width);
    let Group {
        shuffle,
        shifts,
        mask,
        ..
    } = decoder;
    let mut max = _mm256_setzero_si256();
    let last = input.len() - 16;
    let n = groups.len().min(last / width + 1);
    let (full, tail) = groups.split_at_mut(n);
    let mut src = input.as_ptr();
    for group in full {
        // SAFETY: full groups have a complete load window and eight output slots.
        unsafe {
            let codes = decoder.load(src);
            max = _mm256_max_epu32(max, codes);
            _mm256_storeu_si256(group.as_mut_ptr().cast(), codes);
            src = src.add(width);
        }
    }
    // The remaining narrow groups fit in the last readable window.
    for (i, group) in tail.iter_mut().enumerate() {
        let delta = i32::try_from((n + i) * width - last).unwrap_or_default();
        let indices = _mm256_add_epi32(shuffle, _mm256_set1_epi32(delta * 0x01010101));
        // SAFETY: last indexes the final 16 bytes and each store fills eight slots.
        unsafe {
            let bytes =
                _mm256_broadcastsi128_si256(_mm_loadu_si128(input.as_ptr().add(last).cast()));
            let words = _mm256_shuffle_epi8(bytes, indices);
            let codes = _mm256_and_si256(_mm256_srlv_epi32(words, shifts), mask);
            max = _mm256_max_epu32(max, codes);
            _mm256_storeu_si256(group.as_mut_ptr().cast(), codes);
        }
    }
    let mut maxima = [0u32; 8];
    // SAFETY: maxima holds one full vector.
    unsafe { _mm256_storeu_si256(maxima.as_mut_ptr().cast(), max) };
    maxima.into_iter().fold(0, u32::max)
}
