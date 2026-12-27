//! The tablet footer: a little-endian binary list of groups, then `u32 footer_len, u32 MAGIC`.

use vortex_error::{VortexResult, vortex_ensure};

pub const MAGIC: u32 = 0x5442_4C54;
pub const TRAILER: usize = 8;

#[derive(Clone, Copy, Debug, Default)]
pub struct Range64 {
    pub off: u64,
    pub len: u64,
}

impl Range64 {
    pub fn end(&self) -> u64 {
        self.off + self.len
    }
}

#[derive(Clone, Debug, Default)]
pub struct Group {
    pub rows: u64,
    pub id: Range64,
    pub id_min: i64,
    pub id_max: i64,
    pub dict: Range64,
    pub dict_len: u64,
    pub codes: Range64,
    pub codes_index: Range64,
    pub present: Range64,
    pub price: Range64,
    pub price_index: Range64,
    pub offsets: Range64,
    pub elements: Range64,
    pub element_count: u64,
    /// Zero length means no deletes.
    pub deletes: Range64,
}

pub struct Cursor<'a>(&'a [u8]);

impl<'a> Cursor<'a> {
    pub fn new(b: &'a [u8]) -> Self {
        Self(b)
    }
    pub fn u32(&mut self) -> VortexResult<u32> {
        Ok(u32::from_le_bytes(
            self.take(4)?
                .try_into()
                .unwrap_or_else(|_| unreachable!("fixed-width field")),
        ))
    }
    pub fn u64(&mut self) -> VortexResult<u64> {
        Ok(u64::from_le_bytes(
            self.take(8)?
                .try_into()
                .unwrap_or_else(|_| unreachable!("fixed-width field")),
        ))
    }
    pub fn i64(&mut self) -> VortexResult<i64> {
        Ok(self.u64()? as i64)
    }
    fn range(&mut self) -> VortexResult<Range64> {
        Ok(Range64 {
            off: self.u64()?,
            len: self.u64()?,
        })
    }
    fn take(&mut self, n: usize) -> VortexResult<&'a [u8]> {
        vortex_ensure!(self.0.len() >= n, "footer truncated");
        let (a, b) = self.0.split_at(n);
        self.0 = b;
        Ok(a)
    }
}

/// The footer length, from the last eight bytes.
pub fn footer_len(tail: &[u8]) -> VortexResult<u64> {
    let mut c = Cursor::new(tail);
    let len = c.u32()?;
    vortex_ensure!(c.u32()? == MAGIC, "bad magic");
    Ok(u64::from(len))
}

pub fn parse_footer(footer: &[u8]) -> VortexResult<Vec<Group>> {
    let mut c = Cursor::new(footer);
    let n = c.u32()?;
    (0..n)
        .map(|_| {
            Ok(Group {
                rows: c.u64()?,
                id: c.range()?,
                id_min: c.i64()?,
                id_max: c.i64()?,
                dict: c.range()?,
                dict_len: c.u64()?,
                codes: c.range()?,
                codes_index: c.range()?,
                present: c.range()?,
                price: c.range()?,
                price_index: c.range()?,
                offsets: c.range()?,
                elements: c.range()?,
                element_count: c.u64()?,
                deletes: c.range()?,
            })
        })
        .collect()
}
