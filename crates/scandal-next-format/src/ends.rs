use std::sync::Arc;

use vortex_array::{ExecutionCtx, dtype::DType};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::{Bytes, File, ZoneColumns, ZoneTable};

/// Local exclusive ends. Byte coordinates, when present, start at the range's start.
#[derive(Clone)]
pub struct Ends {
    pub(crate) rows: Arc<[u64]>,
    spans: Option<(File, u64, Arc<[u64]>)>,
}

/// One child of a concat. Both index and start are zero-based within this concat.
pub struct Part {
    pub index: usize,
    pub start: u64,
    pub rows: u64,
    /// Some for pairs and stride, None for row ends alone.
    pub bytes: Option<Bytes>,
}

impl Ends {
    pub fn new(rows: impl Into<Arc<[u64]>>) -> VortexResult<Self> {
        let rows = rows.into();
        vortex_ensure!(
            rows.first() != Some(&0) && rows.windows(2).all(|p| p[0] < p[1]),
            "expected increasing positive row ends. Use Ends::lengths for counts and omit empty parts"
        );
        Ok(Self { rows, spans: None })
    }

    pub fn lengths(lengths: impl IntoIterator<Item = u64>) -> VortexResult<Self> {
        let mut end = 0u64;
        let mut rows = vec![];
        for n in lengths {
            end = end.checked_add(n).ok_or_else(|| {
                vortex_err!("row end overflow. Check that local counts sum to at most u64::MAX")
            })?;
            rows.push(end);
        }
        Self::new(rows)
    }

    pub fn pairs(
        file: File,
        base: u64,
        pairs: impl IntoIterator<Item = (u64, u64)>,
    ) -> VortexResult<Self> {
        let (rows, bytes): (Vec<_>, Vec<_>) = pairs.into_iter().unzip();
        let mut ends = Self::new(rows)?;
        let mut start = base;
        for &offset in &bytes {
            let end = base.checked_add(offset).ok_or_else(|| {
                vortex_err!("byte end overflow. Use cumulative byte offsets relative to base")
            })?;
            vortex_ensure!(
                end > start,
                "non-increasing byte ends. Supply cumulative sizes relative to base"
            );
            file.bytes(start..end)?;
            start = end;
        }
        ends.spans = Some((file, base, bytes.into()));
        Ok(ends)
    }

    pub fn stride(self, file: File, base: u64, width: u64) -> VortexResult<Self> {
        vortex_ensure!(
            width != 0 && self.spans.is_none(),
            "expected one positive stride. Apply stride to row ends without byte ends"
        );
        let pairs = self
            .rows
            .iter()
            .map(|&row| {
                Ok((
                    row,
                    row.checked_mul(width).ok_or_else(|| {
                        vortex_err!("stride overflow. Check the width in bytes per row")
                    })?,
                ))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        Self::pairs(file, base, pairs)
    }

    /// One entry per end. Supply materialized statistics in the logical field's type.
    pub fn zones(&self, dtype: DType, columns: ZoneColumns) -> VortexResult<ZoneTable> {
        ZoneTable::try_new(
            dtype,
            Arc::clone(&self.rows),
            columns,
            &mut ExecutionCtx::new(VortexSession::empty()),
        )
    }

    pub fn total(&self) -> u64 {
        self.rows.last().copied().unwrap_or(0)
    }

    pub(crate) fn part(&self, index: usize) -> VortexResult<Part> {
        let start = |ends: &[u64]| if index == 0 { 0 } else { ends[index - 1] };
        let bytes = self
            .spans
            .as_ref()
            .map(|(file, base, ends)| file.bytes(base + start(ends)..base + ends[index]))
            .transpose()?;
        let start = start(&self.rows);
        Ok(Part {
            index,
            start,
            rows: self.rows[index] - start,
            bytes,
        })
    }
}
