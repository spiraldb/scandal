//! Bounded cursor for the Compact Protocol subset in a Parquet footer.
//! Unknown extensions can fall back to parquet-rs. Lengths never allocate
//! until their elements have been consumed.

pub(super) struct Compact<'a>(pub &'a [u8]);

pub(super) const TRUE: u8 = 1;
pub(super) const FALSE: u8 = 2;
pub(super) const I16: u8 = 4;
pub(super) const I32: u8 = 5;
pub(super) const I64: u8 = 6;
pub(super) const BINARY: u8 = 8;
pub(super) const LIST: u8 = 9;
pub(super) const STRUCT: u8 = 12;

impl<'a> Compact<'a> {
    fn byte(&mut self) -> Option<u8> {
        self.0.split_off_first().copied()
    }

    #[inline]
    fn unsigned(&mut self) -> Option<u64> {
        let mut value = 0;
        for shift in (0..64).step_by(7) {
            let byte = self.byte()?;
            if shift == 63 && byte > 1 {
                return None;
            }
            value |= u64::from(byte & 127) << shift;
            if byte < 128 {
                return Some(value);
            }
        }
        None
    }

    #[inline]
    fn skip_integer(&mut self) -> Option<()> {
        if *self.0.first()? < 128 {
            self.0 = &self.0[1..];
            return Some(());
        }
        if let Some(&bytes) = self.0.first_chunk::<8>() {
            // The first clear continuation bit marks the last byte.
            let ends = !u64::from_le_bytes(bytes) & 0x8080_8080_8080_8080;
            if ends != 0 {
                let len = ends.trailing_zeros() as usize / 8 + 1;
                self.0 = &self.0[len..];
                return Some(());
            }
        }
        self.unsigned().map(|_| ())
    }

    pub fn int(&mut self) -> Option<i64> {
        let n = self.unsigned()?;
        Some((n >> 1) as i64 ^ -((n & 1) as i64))
    }

    pub fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = u32::try_from(self.unsigned()?).ok()? as usize;
        self.0.split_off(..len)
    }

    #[inline]
    pub fn field(&mut self, prev: &mut i16) -> Option<Option<(i16, u8)>> {
        let header = self.byte()?;
        let id = if header >= 16 {
            prev.checked_add(i16::from(header >> 4))?
        } else {
            if header == 0 {
                return Some(None);
            }
            let id = self.int()?.try_into().ok()?;
            if id <= *prev {
                return None;
            }
            id
        };
        *prev = id;
        Some(Some((id, header & 15)))
    }

    fn list_header(&mut self) -> Option<(u8, usize)> {
        let byte = self.byte()?;
        let len = match byte >> 4 {
            15 => u32::try_from(self.unsigned()?).ok()? as usize,
            n => usize::from(n),
        };
        (len <= self.0.len()).then_some((byte & 15, len))
    }

    pub fn list(&mut self, kind: u8) -> Option<std::ops::Range<usize>> {
        let (ty, n) = self.list_header()?;
        (ty == kind).then_some(0..n)
    }

    #[inline]
    pub fn skip(&mut self, ty: u8) -> Option<()> {
        self.skip_nested(ty, 32)
    }

    #[inline(always)]
    fn skip_nested(&mut self, ty: u8, depth: usize) -> Option<()> {
        let next = depth.checked_sub(1)?;
        match ty {
            TRUE | FALSE => {}
            3 => {
                self.byte()?;
            }
            I16..=I64 => {
                self.skip_integer()?;
            }
            7 => {
                self.0.split_off(..8)?;
            }
            BINARY => {
                self.bytes()?;
            }
            LIST => return self.skip_list(next),
            STRUCT => return self.skip_struct(next),
            _ => return None,
        }
        Some(())
    }

    #[inline(never)]
    fn skip_list(&mut self, depth: usize) -> Option<()> {
        let (elem, n) = self.list_header()?;
        if elem == TRUE || elem == FALSE {
            self.0.split_off(..n)?;
        } else {
            for _ in 0..n {
                self.skip_nested(elem, depth)?;
            }
        }
        Some(())
    }

    #[inline(never)]
    fn skip_struct(&mut self, depth: usize) -> Option<()> {
        let mut id = 0;
        while let Some((_, ty)) = self.field(&mut id)? {
            self.skip_nested(ty, depth)?;
        }
        Some(())
    }
}

#[cfg(test)]
mod tests {
    use super::{BINARY, Compact, FALSE, I64, LIST, STRUCT, TRUE};

    #[test]
    fn integer_skip_matches_decode_at_word_and_overflow_boundaries() {
        for continued in 0..=10 {
            for last in [0, 1, 2, 127, 128, 255] {
                let mut bytes = [0xff; 12];
                bytes[continued] = last;
                bytes[continued + 1] = 0;
                for len in 0..=bytes.len() {
                    let mut decoded = Compact(&bytes[..len]);
                    let mut skipped = Compact(&bytes[..len]);
                    assert_eq!(skipped.skip(I64), decoded.unsigned().map(|_| ()));
                    assert_eq!(skipped.0, decoded.0);
                }
            }
        }
    }

    #[test]
    fn nested_skips_match_scalar_consumption_at_every_cut() {
        for (ty, payload) in [
            (3, &[42][..]),
            (I64, &[0x80, 0x80, 1]),
            (7, &[1, 2, 3, 4, 5, 6, 7, 8]),
            (BINARY, &[3, 0, 0xff, 1]),
            (BINARY, &[0xff, 0xff, 0xff, 0xff, 0x10]),
            (13, &[0]),
        ] {
            // A list of one struct with a boolean field followed by the value.
            let mut bytes = vec![0x10 | STRUCT, 0x10 | TRUE, 0x10 | ty];
            bytes.extend_from_slice(payload);
            bytes.extend_from_slice(&[0, 0x55]);
            for cut in 3..=bytes.len() {
                let mut scalar = Compact(&bytes[3..cut]);
                let expected = scalar.skip(ty).and_then(|()| scalar.byte().map(|_| ()));
                let mut nested = Compact(&bytes[..cut]);
                assert_eq!(nested.skip(LIST), expected);
                assert_eq!(nested.0, scalar.0);
            }
        }
    }

    #[test]
    fn last_depth_accepts_empty_and_boolean_lists_but_no_nested_value() {
        for (header, payload, accepted) in [
            (13, &[][..], true),
            (0x20 | FALSE, &[TRUE, FALSE], true),
            (0x10 | I64, &[0], false),
            (0x10 | STRUCT, &[0], false),
        ] {
            let mut bytes = vec![0x10 | LIST; 31];
            bytes.push(header);
            bytes.extend_from_slice(payload);
            let mut input = Compact(&bytes);
            assert_eq!(input.skip(LIST).is_some(), accepted);
            assert_eq!(input.0, if accepted { &[][..] } else { payload });
        }
    }
}
