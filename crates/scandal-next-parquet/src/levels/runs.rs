//! Keep RLE counts intact and unpack literals with parquet-rs in bounded batches.

use parquet::util::bit_util::BitPacking;
use scandal_parquet::pages::HybridRleDecoder;
use vortex_buffer::{collect_bool_word, read_u64_le};

use super::Result;

pub(super) struct Runs<'a> {
    bytes: &'a [u8],
    max: u16,
    width: usize,
    remaining: usize,
    legacy: bool,
    packed: usize,
    levels: [u16; 64],
    at: usize,
    word: u64,
    pub len: usize,
    repeated: bool,
}

impl<'a> Runs<'a> {
    pub fn new(bytes: &'a [u8], max: u16, count: usize, legacy: bool) -> Self {
        let width = max.checked_ilog2().map_or(0, |n| n as usize + 1);
        Self {
            bytes,
            max,
            width,
            legacy,
            remaining: count,
            packed: if legacy { count } else { 0 },
            levels: [0; 64],
            at: 0,
            word: 0,
            len: 0,
            repeated: true,
        }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        self.bytes.split_off(..n).ok_or("truncated level stream")
    }

    #[inline(always)]
    pub fn fill(&mut self) -> Result<()> {
        if self.len != 0 {
            return Ok(());
        }
        self.at = 0;
        if self.max == 0 {
            self.len = std::mem::take(&mut self.remaining);
            return Ok(());
        }
        if self.packed == 0 {
            let header = HybridRleDecoder::read_uleb_u32(&mut self.bytes)
                .filter(|&h| h >= 2)
                .ok_or("invalid level run header")? as usize;
            let n = header >> 1;
            if header & 1 == 0 {
                let bytes = self.take(self.width.div_ceil(8))?;
                let level = u16::from_le_bytes([bytes[0], bytes.get(1).copied().unwrap_or(0)]);
                if level > self.max || n > self.remaining {
                    return Err("invalid repeated level");
                }
                self.repeated = true;
                self.levels[0] = level;
                self.word = 0u64.wrapping_sub(u64::from(level != 0));
                self.len = n;
                self.remaining -= n;
                return Ok(());
            }
            if n > self.remaining.div_ceil(8) {
                // Writers can pad the last literal run to a full encoder
                // block. Only the page count is logical. Check the entire
                // physical run before dropping unused groups of eight.
                if n.checked_mul(self.width) != Some(self.bytes.len()) {
                    return Err("oversized packed run");
                }
                self.bytes = &self.bytes[..self.remaining.div_ceil(8) * self.width];
            }
            self.packed = (n * 8).min(self.remaining);
        }
        self.repeated = false;
        self.len = self.packed.min(64);
        self.packed -= self.len;
        self.remaining -= self.len;
        let n = if self.legacy {
            (self.len * self.width).div_ceil(8)
        } else {
            self.len.div_ceil(8) * self.width
        };
        if self.width == 1 {
            // High bits beyond this run are masked by the consumer.
            self.word = self
                .bytes
                .first_chunk()
                .map_or_else(|| read_u64_le(self.bytes), |b| u64::from_le_bytes(*b));
            self.take(n)?;
            return Ok(());
        }
        let bytes = self.take(n)?;
        self.unpack(bytes)
    }

    fn unpack(&mut self, bytes: &[u8]) -> Result<()> {
        for (block, out) in bytes
            .chunks(2 * self.width)
            .zip(self.levels.chunks_mut(u16::BATCH_SIZE))
        {
            let mut tail = [0; 32];
            let input = if block.len() == 2 * self.width {
                block
            } else {
                tail[..block.len()].copy_from_slice(block);
                &tail
            };
            u16::unpack_batch(input, out, self.width);
        }
        if self.levels[..self.len].iter().any(|&v| v > self.max) {
            return Err("invalid packed level");
        }
        self.word = collect_bool_word(self.len, |i| self.levels[i] != 0);
        Ok(())
    }

    /// Only the low active lanes are meaningful. Rotation preserves an
    /// all-ones repeat even after advancing more than a word.
    #[inline(always)]
    pub fn ge(&self, threshold: u16) -> u64 {
        if threshold == 1 {
            return self
                .word
                .rotate_right(u32::try_from(self.at % 64).unwrap_or_default());
        }
        if threshold == 0 {
            return u64::MAX;
        }
        if threshold > self.max {
            return 0;
        }
        if self.repeated {
            return 0u64.wrapping_sub(u64::from(self.levels[0] >= threshold));
        }
        collect_bool_word(self.len, |i| self.levels[self.at + i] >= threshold)
    }

    pub fn level(&self, i: usize) -> u16 {
        if self.width == 1 {
            ((self.ge(1) >> i) & 1) as u16
        } else if self.repeated {
            self.levels[0]
        } else {
            self.levels[self.at + i]
        }
    }

    pub fn advance(&mut self, n: usize) {
        self.len -= n;
        self.at += n;
    }

    pub(crate) fn finish(self) -> Result<()> {
        if self.bytes.is_empty() && self.remaining == 0 && self.len == 0 {
            Ok(())
        } else {
            Err("level length mismatch")
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    impl Runs<'_> {
        fn next(&mut self) -> Result<(u16, usize)> {
            self.fill()?;
            let n = if self.repeated { self.len } else { 1 };
            let level = self.level(0);
            self.advance(n);
            Ok((level, n))
        }
    }

    #[test]
    fn mixed_runs_and_final_padding() {
        let mut levels = Runs::new(&[6, 2, 3, 0b01_01_00_00, 0], 2, 7, false);
        assert_eq!(levels.next().unwrap(), (2, 3));
        levels.fill().unwrap();
        assert_eq!(levels.ge(1) & 15, 12);
        levels.advance(4);
        assert!(levels.finish().is_ok());
    }

    #[test]
    fn block_padding_is_only_allowed_at_the_end() {
        let mut levels = Runs::new(&[7, 5, 0, 0], 1, 3, false);
        levels.fill().unwrap();
        assert_eq!(levels.ge(1) & 7, 5);
        levels.advance(3);
        levels.finish().unwrap();
        for bad in [&[7, 5, 0][..], &[7, 5, 0, 0, 2, 1]] {
            assert!(Runs::new(bad, 1, 3, false).fill().is_err());
        }
    }

    #[test]
    fn invalid_or_truncated_run() {
        for bytes in [&[2, 3][..], &[0, 0], &[3, 0], &[0x80], &[6, 1]] {
            assert!(Runs::new(bytes, 2, 1, false).next().is_err());
        }
    }

    #[test]
    fn old_packed_and_missing_stream() {
        let mut levels = Runs::new(&[0b0000_0101], 1, 3, true);
        assert_eq!(levels.next().unwrap(), (1, 1));
        assert_eq!(levels.next().unwrap(), (0, 1));
        assert_eq!(levels.next().unwrap(), (1, 1));
        assert!(levels.finish().is_ok());
        assert_eq!(Runs::new(&[], 0, 73, false).next().unwrap(), (0, 73));
    }

    #[test]
    fn packed_across_all_widths() {
        for width in 1..=15 {
            let max = (1u16 << width) - 1;
            for len in 1usize..=129 {
                let mut bytes = vec![(2 * len.div_ceil(8) + 1) as u8];
                bytes.resize(1 + len.div_ceil(8) * width, 0);
                let levels: Vec<_> = (0..len)
                    .map(|i| (i as u16).wrapping_mul(3571) & max)
                    .collect();
                for (i, level) in levels.iter().enumerate() {
                    for bit in 0..width {
                        let pos = i * width + bit;
                        bytes[1 + pos / 8] |= ((level >> bit) as u8 & 1) << (pos % 8);
                    }
                }
                let mut runs = Runs::new(&bytes, max, len, false);
                let mut got = vec![];
                while got.len() < len {
                    let (v, n) = runs.next().unwrap();
                    got.extend(std::iter::repeat_n(v, n));
                }
                runs.finish().unwrap();
                assert_eq!(got, levels);
            }
        }
    }
}
