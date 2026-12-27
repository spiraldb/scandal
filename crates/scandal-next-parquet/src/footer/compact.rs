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

    pub fn int(&mut self) -> Option<i64> {
        let n = self.unsigned()?;
        Some((n >> 1) as i64 ^ -((n & 1) as i64))
    }

    pub fn bytes(&mut self) -> Option<&'a [u8]> {
        let len = u32::try_from(self.unsigned()?).ok()? as usize;
        self.0.split_off(..len)
    }

    pub fn field(&mut self, prev: &mut i16) -> Option<Option<(i16, u8)>> {
        let header = self.byte()?;
        if header == 0 {
            return Some(None);
        }
        let delta = header >> 4;
        let id = if delta == 0 {
            self.int()?.try_into().ok()?
        } else {
            prev.checked_add(delta.into())?
        };
        if id <= *prev {
            return None;
        }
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

    pub fn skip(&mut self, ty: u8) -> Option<()> {
        self.skip_nested(ty, 32)
    }

    fn skip_nested(&mut self, ty: u8, depth: usize) -> Option<()> {
        let next = depth.checked_sub(1)?;
        match ty {
            TRUE | FALSE => {}
            3 => {
                self.byte()?;
            }
            I16..=I64 => {
                self.unsigned()?;
            }
            7 => {
                self.0.split_off(..8)?;
            }
            BINARY => {
                self.bytes()?;
            }
            LIST => {
                let (elem, n) = self.list_header()?;
                if elem == TRUE || elem == FALSE {
                    self.0.split_off(..n)?;
                } else {
                    for _ in 0..n {
                        self.skip_nested(elem, next)?
                    }
                }
            }
            STRUCT => {
                let mut id = 0;
                while let Some((_, ty)) = self.field(&mut id)? {
                    self.skip_nested(ty, next)?
                }
            }
            _ => return None,
        }
        Some(())
    }
}
