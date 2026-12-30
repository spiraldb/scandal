//! Translate a selected row range directly into a caller's ID vector.
use super::super::IndexSink;
use super::PackedData;
use std::mem::MaybeUninit;
use std::ops::Range;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

impl PackedData {
    /// Decode only pages intersecting the requested range in selected-row order.
    /// On a decoding error the destination may be partially initialized.
    pub fn translate(
        &self,
        mut start: usize,
        map: &[u32],
        mut out: &mut [MaybeUninit<u32>],
    ) -> VortexResult<()> {
        vortex_ensure!(
            start <= self.len && out.len() <= self.len - start,
            "dictionary row range out of bounds"
        );
        for page in self.pages.iter() {
            if out.is_empty() {
                break;
            }
            let selection = &page.selection;
            let rows = selection.true_count();
            if start >= rows {
                start -= rows;
                continue;
            }
            let n = out.len().min(rows - start);
            let (dst, rest) = out.split_at_mut(n);
            let range = if start == 0 && n == rows {
                0..selection.len()
            } else {
                selection.rank(start)..selection.rank(start + n - 1) + 1
            };
            let mut sink = Translate {
                selection,
                range,
                row: 0,
                map,
                dst,
            };
            self.decoder
                .write(page.bytes.as_slice(), selection.len(), &mut sink)?;
            vortex_ensure!(
                sink.row == selection.len() && sink.dst.is_empty(),
                "wrong decoded page length"
            );
            start = 0;
            out = rest;
        }
        vortex_ensure!(out.is_empty(), "missing dictionary rows");
        Ok(())
    }
}

struct Translate<'a> {
    selection: &'a Mask,
    range: Range<usize>,
    row: usize,
    map: &'a [u32],
    dst: &'a mut [MaybeUninit<u32>],
}

impl Translate<'_> {
    fn advance(&mut self, count: usize) -> VortexResult<Range<usize>> {
        vortex_ensure!(
            count <= self.selection.len() - self.row,
            "too many dictionary indices"
        );
        let start = self.row.max(self.range.start);
        self.row += count;
        Ok(start..self.row.min(self.range.end))
    }
}

impl IndexSink for Translate<'_> {
    fn repeat(&mut self, index: u32, count: usize) -> VortexResult<()> {
        let range = self.advance(count)?;
        if range.is_empty() {
            return Ok(());
        }
        let n = self.selection.values().map_or(range.len(), |v| {
            v.bit_buffer().count_range(range.start, range.end)
        });
        if n != 0 {
            let id = self
                .map
                .get(index as usize)
                .ok_or_else(|| vortex_err!("dictionary code out of bounds"))?;
            let (dst, rest) = std::mem::take(&mut self.dst).split_at_mut(n);
            dst.fill(MaybeUninit::new(*id));
            self.dst = rest;
        }
        Ok(())
    }

    fn indices(&mut self, indices: &[u32]) -> VortexResult<()> {
        let base = self.row;
        let range = self.advance(indices.len())?;
        if range.is_empty() {
            return Ok(());
        }
        let input = &indices[range.start - base..range.end - base];
        let lookup = |code: u32| {
            self.map
                .get(code as usize)
                .copied()
                .ok_or_else(|| vortex_err!("dictionary code out of bounds"))
        };
        let dst = std::mem::take(&mut self.dst);
        let written = if let Some(mask) = self.selection.values() {
            let bits = mask.bit_buffer().as_view().slice(range);
            let mut n = 0;
            for (i, mut word) in bits.chunks().iter_padded().enumerate() {
                while word != 0 {
                    let row = i * u64::BITS as usize + word.trailing_zeros() as usize;
                    dst[n].write(lookup(input[row])?);
                    n += 1;
                    word &= word - 1;
                }
            }
            n
        } else {
            for (slot, &code) in dst[..input.len()].iter_mut().zip(input) {
                slot.write(lookup(code)?);
            }
            input.len()
        };
        self.dst = &mut dst[written..];
        Ok(())
    }
}
