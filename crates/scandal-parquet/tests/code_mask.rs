#![cfg(test)]
//! A scalar writer and oracle independent of the hybrid unpackers.
use scandal::destination::{IndexSink, IndexStream};
use scandal_parquet::HybridRleDecoder;
use vortex_buffer::{BitBuffer, BufferAllocatorRef};
use vortex_error::VortexResult;
use vortex_mask::Mask;

// Decline the packed-run hook even on AVX2 hosts.
#[derive(Debug)]
struct Blocks;

impl IndexStream for Blocks {
    fn write(&self, page: &[u8], count: usize, sink: &mut dyn IndexSink) -> VortexResult<()> {
        HybridRleDecoder.write(page, count, &mut Forward(sink))
    }
}

struct Forward<'a>(&'a mut dyn IndexSink);
impl IndexSink for Forward<'_> {
    fn repeat(&mut self, index: u32, count: usize) -> VortexResult<()> {
        self.0.repeat(index, count)
    }
    fn indices(&mut self, indices: &[u32]) -> VortexResult<()> {
        self.0.indices(indices)
    }
    fn skip_unselected(&mut self, count: usize) -> bool {
        self.0.skip_unselected(count)
    }
}

const RATES: [usize; 5] = [0, 1, 500, 999, 1000];

fn mask(n: usize, rate: usize, seed: usize) -> Mask {
    let bits = BitBuffer::collect_bool(n + 5, |i| (i * 619 + seed) % 1000 < rate);
    Mask::from_buffer(bits.slice(5..))
}

fn page(width: u8, n: usize, mix: usize) -> VortexResult<(Vec<u8>, Vec<usize>)> {
    let mut bytes = vec![0xff, width];
    let mut codes = Vec::new();
    let width = usize::from(width);
    let domain = (1usize << width) - 1;
    let mut seed = n + width + mix;
    let mut next = || {
        seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
        if seed.is_multiple_of(13) {
            domain
        } else {
            ((seed >> 9) % 1001) & domain
        }
    };
    let mut runs = [1, 8, 16, 32, 64];
    let mut repeated = true;
    while codes.len() < n {
        let left = n - codes.len();
        if mix == 0 || (mix == 2 && repeated) {
            repeated = false;
            let len = left.min(if mix == 0 { 37 } else { runs[0] });
            runs.rotate_left(1);
            let code = next();
            if len == 64 {
                bytes.extend([128, 1]);
            } else {
                bytes.push(u8::try_from(len * 2)?);
            }
            bytes.extend(&code.to_le_bytes()[..width.div_ceil(8)]);
            codes.extend(std::iter::repeat_n(code, len));
        } else {
            repeated = true;
            let len = left.min(if mix == 1 { 496 } else { 8 });
            bytes.push(u8::try_from(len.div_ceil(8) * 2 + 1)?);
            let start = bytes.len();
            bytes.resize(start + (width * len).div_ceil(8), 0);
            for i in 0..len {
                let code = next();
                codes.push(code);
                for bit in 0..width {
                    if code & (1 << bit) != 0 {
                        let offset = i * width + bit;
                        bytes[start + offset / 8] |= 1 << (offset % 8);
                    }
                }
            }
        }
    }
    Ok((bytes, codes))
}

#[test]
fn differential_code_masks() -> VortexResult<()> {
    let alloc = BufferAllocatorRef::static_ref();
    for width in 0..=32 {
        let dict = (1usize << width).min(1000);
        for mix in 0..3 {
            for n in [0, 1, 63, 64, 65, 255, 256, 257, 1031] {
                let (bytes, codes) = page(width, n, mix)?;
                let decode = |page: &[u8], rows: &Mask, entries: &Mask| {
                    HybridRleDecoder.filter_codes(page, rows, entries, alloc)
                };
                if n > 0 && width > 0 {
                    assert!(
                        decode(
                            &bytes[1..bytes.len() - 1],
                            &Mask::AllFalse(n),
                            &Mask::AllTrue(dict)
                        )
                        .is_err()
                    );
                }
                for rate in RATES {
                    let entries = mask(dict, rate, n);
                    for fraction in RATES {
                        let rows = mask(n, fraction, usize::from(width));
                        let actual = decode(&bytes[1..], &rows, &entries)?;
                        assert_eq!(
                            actual,
                            Blocks.filter_codes(&bytes[1..], &rows, &entries, alloc)?
                        );
                        let expected = codes
                            .iter()
                            .zip(rows.iter())
                            .filter(|(_, selected)| *selected)
                            .map(|(&code, _)| code < dict && entries.value(code));
                        assert!(
                            actual.iter().eq(expected),
                            "{width} {mix} {n} {rate} {fraction}"
                        );
                        let spread = rows.intersect_by_rank(&Mask::from_buffer(actual));
                        assert!(
                            spread
                                .iter()
                                .eq(codes.iter().zip(rows.iter()).map(|(&code, valid)| valid
                                    && code < dict
                                    && entries.value(code)))
                        );
                    }
                }
            }
        }
    }
    for bytes in [&[][..], &[33], &[1, 0], &[1, 0x80], &[2, 2, 4], &[8, 2, 1]] {
        assert!(
            HybridRleDecoder
                .filter_codes(bytes, &Mask::AllTrue(2), &Mask::AllFalse(1), alloc)
                .is_err()
        );
    }
    Ok(())
}

#[test]
fn bitmap_loads_at_domain_edges() -> VortexResult<()> {
    let alloc = BufferAllocatorRef::static_ref();
    for width in [3, 7, 8, 9, 12, 17, 24] {
        let (bytes, codes) = page(width, 257, 1)?;
        let domain = 1usize << width;
        for n in [3, 29, 31, 32, 33, domain - 1, domain] {
            for offset in [0, 7] {
                let entries = Mask::from_buffer(
                    BitBuffer::collect_bool(n + offset, |i| i % 3 != 1).slice(offset..),
                );
                let rows = Mask::from_indices(codes.len(), [0, 1, 31, 63, 64, 65, 128, 191, 256]);
                let actual = HybridRleDecoder.filter_codes(&bytes[1..], &rows, &entries, alloc)?;
                assert!(
                    actual.iter().eq(codes
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| rows.value(*i))
                        .map(|(_, &code)| code < n && entries.value(code)))
                );
            }
        }
    }
    Ok(())
}
