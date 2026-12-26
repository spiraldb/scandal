use std::sync::Arc;

use vortex_error::{VortexResult, vortex_ensure, vortex_err};

use crate::{Bytes, File};

/// Local exclusive ends. Byte coordinates, when present, start at the range's start.
pub struct Ends {
    pub(crate) rows: Arc<[u64]>,
    spans: Option<(File, u64, Arc<[u64]>)>,
}

pub struct Part {
    pub index: usize,
    pub start: u64,
    pub rows: u64,
    pub bytes: Option<Bytes>,
}

impl Ends {
    pub fn new(rows: impl Into<Arc<[u64]>>) -> VortexResult<Self> {
        let rows = rows.into();
        vortex_ensure!(rows.first() != Some(&0) && rows.windows(2).all(|p| p[0] < p[1]),
            "expected increasing positive row ends");
        Ok(Self { rows, spans: None })
    }

    pub fn lengths(lengths: impl IntoIterator<Item = u64>) -> VortexResult<Self> {
        let mut end = 0u64;
        let mut rows = vec![];
        for n in lengths {
            end = end.checked_add(n).ok_or_else(|| vortex_err!("row end overflow"))?;
            rows.push(end);
        }
        Self::new(rows)
    }

    pub fn pairs(file: File, base: u64, pairs: impl IntoIterator<Item = (u64, u64)>) -> VortexResult<Self> {
        let (rows, bytes): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
        let mut ends = Self::new(rows)?;
        let mut start = base;
        for &offset in &bytes {
            let end = base.checked_add(offset).ok_or_else(|| vortex_err!("byte end overflow"))?;
            vortex_ensure!(end > start, "non-increasing byte ends");
            file.bytes(start..end)?;
            start = end;
        }
        ends.spans = Some((file, base, bytes.into()));
        Ok(ends)
    }

    pub fn stride(self, file: File, base: u64, width: u64) -> VortexResult<Self> {
        vortex_ensure!(width != 0 && self.spans.is_none(), "expected one positive stride");
        let pairs = self.rows.iter().map(|&row| {
            Ok((row, row.checked_mul(width).ok_or_else(|| vortex_err!("stride overflow"))?))
        }).collect::<VortexResult<Vec<_>>>()?;
        Self::pairs(file, base, pairs)
    }

    pub fn total(&self) -> u64 { self.rows.last().copied().unwrap_or(0) }

    pub(crate) fn part(&self, index: usize) -> VortexResult<Part> {
        let start = |ends: &[u64]| if index == 0 { 0 } else { ends[index - 1] };
        let bytes = self.spans.as_ref().map(|(file, base, ends)| {
            file.bytes(base + start(ends)..base + ends[index])
        }).transpose()?;
        let start = start(&self.rows);
        Ok(Part { index, start, rows: self.rows[index] - start, bytes })
    }
}
