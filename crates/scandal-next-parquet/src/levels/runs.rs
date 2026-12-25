//! Runs of equal levels, without a page-sized unpack buffer.

type Result<T> = std::result::Result<T, &'static str>;

pub(crate) struct Runs<'a> {
    bytes: &'a [u8],
    max: u16,
    width: usize,
    remaining: usize,
    legacy: bool,
    packed: usize,
    word: u128,
    buffered: usize,
    repeat: u128,
}

impl<'a> Runs<'a> {
    pub(crate) fn new(bytes: &'a [u8], max: u16, count: usize, legacy: bool) -> Self {
        let width = max.checked_ilog2().map_or(0, |n| n as usize + 1);
        let repeat = if width == 0 { 0 } else { ((1u128 << (width*8)) - 1) / ((1 << width) - 1) };
        Self {
            bytes, max, width, legacy, remaining: count, packed: if legacy { count } else { 0 },
            word: 0, buffered: 0, repeat,
        }
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        self.bytes.split_off(..n).ok_or("truncated level stream")
    }

    fn header(&mut self) -> Result<usize> {
        let mut h = 0u64;
        for shift in (0..35).step_by(7) {
            let b = self.take(1)?[0];
            h |= u64::from(b & 127) << shift;
            if b < 128 {
                if h < 2 || h > u32::MAX as u64 { break; }
                return Ok(h as usize);
            }
        }
        Err("invalid level run header")
    }

    pub(crate) fn next(&mut self) -> Result<(u16,usize)> {
        if self.remaining == 0 { return Err("missing level"); }
        if self.max == 0 { return Ok((0, std::mem::take(&mut self.remaining))); }
        if self.buffered == 0 {
            if self.packed == 0 {
                let header = self.header()?;
                let n = header >> 1;
                if header & 1 == 0 {
                    let bytes = self.take(self.width.div_ceil(8))?;
                    let level = u16::from_le_bytes([bytes[0], bytes.get(1).copied().unwrap_or(0)]);
                    if level > self.max || n > self.remaining { return Err("invalid repeated level"); }
                    self.remaining -= n;
                    return Ok((level,n));
                }
                if n > self.remaining.div_ceil(8) { return Err("oversized packed run"); }
                self.packed = (n*8).min(self.remaining);
            }
            self.buffered = self.packed.min(8);
            self.packed -= self.buffered;
            let n = if self.legacy {
                (self.buffered*self.width).div_ceil(8)
            } else { self.width };
            let mut buf = [0;16];
            buf[..n].copy_from_slice(self.take(n)?);
            self.word = u128::from_le_bytes(buf);
        }
        // Repeat the low lane and find the first differing bit.
        let level = self.word & ((1 << self.width)-1);
        if level > self.max as u128 { return Err("invalid packed level"); }
        let equal = (self.word ^ (level*self.repeat)).trailing_zeros() as usize / self.width;
        let n = equal.min(self.buffered);
        self.word >>= n*self.width;
        self.buffered -= n;
        self.remaining -= n;
        Ok((level as u16,n))
    }

    pub(crate) fn finish(self) -> Result<()> {
        if self.bytes.is_empty() && self.remaining == 0 { Ok(()) } else { Err("level length mismatch") }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_runs_and_final_padding() {
        let mut levels = Runs::new(&[6,2, 3,0b01_01_00_00,0], 2, 7, false);
        assert_eq!(levels.next().unwrap(), (2,3));
        assert_eq!(levels.next().unwrap(), (0,2));
        assert_eq!(levels.next().unwrap(), (1,2));
        assert!(levels.finish().is_ok());
    }

    #[test]
    fn invalid_or_truncated_run() {
        for bytes in [&[2,3][..], &[0,0], &[3,0], &[0x80], &[6,1]] {
            assert!(Runs::new(bytes,2,1,false).next().is_err());
        }
    }

    #[test]
    fn old_packed_and_missing_stream() {
        let mut levels = Runs::new(&[0b0000_0101],1,3,true);
        assert_eq!(levels.next().unwrap(), (1,1));
        assert_eq!(levels.next().unwrap(), (0,1));
        assert_eq!(levels.next().unwrap(), (1,1));
        assert!(levels.finish().is_ok());
        assert_eq!(Runs::new(&[],0,73,false).next().unwrap(),(0,73));
    }

    #[test]
    fn packed_across_all_widths() {
        for width in 1..=15 {
            let max = (1u16 << width) - 1;
            for len in 1usize..=33 {
                let mut bytes = vec![(2*len.div_ceil(8)+1) as u8];
                bytes.resize(1 + len.div_ceil(8)*width,0);
                let levels: Vec<_> = (0..len).map(|i| (i as u16).wrapping_mul(3571) & max).collect();
                for (i,level) in levels.iter().enumerate() {
                    for bit in 0..width {
                        let pos = i*width+bit;
                        bytes[1+pos/8] |= ((level >> bit) as u8 & 1) << (pos%8);
                    }
                }
                let mut runs = Runs::new(&bytes,max,len,false);
                let mut got = vec![];
                while got.len() < len {
                    let (v,n) = runs.next().unwrap();
                    got.extend(std::iter::repeat_n(v,n));
                }
                runs.finish().unwrap();
                assert_eq!(got,levels);
            }
        }
    }
}
