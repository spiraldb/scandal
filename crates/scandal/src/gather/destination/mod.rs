//! Append decoded values in selection order. Each column owns its cursor.
//!
//! Optional direct writers avoid an intermediate array allocation and copy:
//! - [`Destination::new`] advances across source rows under a page-local [`Mask`] and appends
//!   selected values to `out` (`None` from conversion is an error, never a null; carry validity
//!   separately).
//! - For all-present dictionary code pages when `Run::projected()` is true, return
//!   [`Packed::encode`] with a `u32` `DType` and an [`IndexStream`] emitting exactly `count`
//!   indices (excluding padding) via [`IndexSink::repeat`] and [`IndexSink::indices`]; keep
//!   ordinary decode for missing codes or unsupported layouts.
use std::fmt::Debug;

use vortex_buffer::{BufferMut, ByteBuffer};
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

mod column;
pub(crate) use column::Column;
mod packed;
pub use packed::{Packed, PackedData};

#[cfg(test)]
mod tests;

/// An ordered stream of indices. The format supplies runs or unpacked
/// blocks. The destination decides the width, conversion and selection.
pub trait IndexSink {
    /// Advance past a block if none of its rows are needed.
    /// Returning false leaves the cursor unchanged.
    fn skip_unselected(&mut self, _count: usize) -> bool {
        false
    }

    fn repeat(&mut self, index: u32, count: usize) -> VortexResult<()>;
    fn indices(&mut self, indices: &[u32]) -> VortexResult<()>;
}

pub trait IndexStream: Debug + Send + Sync + 'static {
    fn write(&self, page: &[u8], count: usize, sink: &mut dyn IndexSink) -> VortexResult<()>;
}

#[derive(Clone, Debug)]
pub struct EncodedPage {
    pub bytes: ByteBuffer,
    pub selection: Mask,
}

/// Append selected rows of a page at the current end of a typed column.
/// The cursor counts source rows, independently of the output position.
pub struct Destination<'a, T> {
    out: &'a mut BufferMut<T>,
    selection: &'a Mask,
    row: usize,
}

impl<'a, T: Copy + 'static> Destination<'a, T> {
    pub fn new(out: &'a mut BufferMut<T>, selection: &'a Mask) -> Self {
        out.reserve(selection.true_count());
        Self {
            out,
            selection,
            row: 0,
        }
    }

    #[inline]
    pub fn append<U: Copy>(
        &mut self,
        input: &[U],
        convert: impl Fn(U) -> Option<T>,
    ) -> VortexResult<()> {
        vortex_ensure!(
            input.len() <= self.selection.len() - self.row,
            "too many input rows"
        );
        let start = self.row;
        self.row += input.len();
        let out = &mut *self.out;
        let len = out.len();
        let error = || vortex_err!("invalid selected value or dictionary index");
        let slots = out.spare_capacity_mut();
        // A block cannot write more than its input length. Near the end,
        // verify the actual bitmap count before trusting the remaining space.
        vortex_ensure!(
            slots.len() >= input.len()
                || slots.len() >= selected(self.selection, start, input.len()),
            "insufficient output space for selected rows"
        );
        let mut written = 0;
        let mut append = |value| -> VortexResult<()> {
            let converted = convert(value).ok_or_else(error)?;
            // SAFETY: the capacity check covers one write per selected row.
            unsafe { slots.get_unchecked_mut(written).write(converted) };
            written += 1;
            Ok(())
        };
        match self.selection {
            Mask::AllFalse(_) => (),
            Mask::AllTrue(_) => {
                let slots = &mut slots[..input.len()];
                for i in 0..input.len() {
                    slots[i].write(convert(input[i]).ok_or_else(error)?);
                }
                written = input.len();
            }
            Mask::Values(mask) => {
                let bits = mask.bit_buffer().as_view().slice(start..self.row);
                let mut full = 0;
                for (i, mut word) in bits.chunks().iter_padded().enumerate() {
                    if word == u64::MAX {
                        full += 64;
                        continue;
                    }
                    let first = i * 64;
                    if full != 0 {
                        input[first - full..first]
                            .iter()
                            .copied()
                            .try_for_each(&mut append)?;
                        full = 0;
                    }
                    while word != 0 {
                        let row = first + word.trailing_zeros() as usize;
                        // SAFETY: the sliced bitmap has input.len() bits and zero padding.
                        append(unsafe { *input.get_unchecked(row) })?;
                        word &= word - 1;
                    }
                }
                input[input.len() - full..]
                    .iter()
                    .copied()
                    .try_for_each(append)?;
            }
        }
        // SAFETY: only initialized slots are published, in selection order.
        unsafe { out.set_len(len + written) };
        Ok(())
    }

    pub fn indexed(
        self,
        lookup: impl Fn(u32) -> Option<T> + Copy,
        write: impl FnOnce(&mut dyn IndexSink) -> VortexResult<()>,
    ) -> VortexResult<()> {
        let expected = self.out.len() + self.selection.true_count();
        let mut indexed = Indexed { dest: self, lookup };
        write(&mut indexed)?;
        vortex_ensure!(
            indexed.dest.row == indexed.dest.selection.len() && indexed.dest.out.len() == expected,
            "wrong decoded page length"
        );
        Ok(())
    }
}

struct Indexed<'a, T, F> {
    dest: Destination<'a, T>,
    lookup: F,
}

impl<T: Copy + 'static, F: Fn(u32) -> Option<T> + Copy> IndexSink for Indexed<'_, T, F> {
    fn skip_unselected(&mut self, count: usize) -> bool {
        let dest = &mut self.dest;
        let skip =
            count <= dest.selection.len() - dest.row && !selects(dest.selection, dest.row, count);
        if skip {
            dest.row += count;
        }
        skip
    }

    fn repeat(&mut self, index: u32, count: usize) -> VortexResult<()> {
        let dest = &mut self.dest;
        vortex_ensure!(
            count <= dest.selection.len() - dest.row,
            "too many dictionary indices"
        );
        let n = selected(dest.selection, dest.row, count);
        dest.row += count;
        if n > 0 {
            let value = (self.lookup)(index)
                .ok_or_else(|| vortex_err!("dictionary index {index} out of bounds"))?;
            dest.out.push_n(value, n);
        }
        Ok(())
    }

    fn indices(&mut self, indices: &[u32]) -> VortexResult<()> {
        self.dest.append(indices, self.lookup)
    }
}

/// Whether any of the `count` rows from `row` is selected. Stops at the first.
#[inline]
pub fn selects(selection: &Mask, row: usize, count: usize) -> bool {
    match selection {
        Mask::AllTrue(_) => count != 0,
        Mask::AllFalse(_) => false,
        Mask::Values(v) => {
            let rows = v.bit_buffer().as_view().slice(row..row + count);
            rows.chunks().iter_padded().any(|word| word != 0)
        }
    }
}

/// The number of selected rows among the `count` rows from `row`.
#[inline]
pub fn selected(selection: &Mask, row: usize, count: usize) -> usize {
    match selection {
        Mask::AllTrue(_) => count,
        Mask::AllFalse(_) => 0,
        Mask::Values(v) => v.bit_buffer().count_range(row, row + count),
    }
}
