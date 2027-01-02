//! Append decoded values in selection order. Each column owns its cursor.
use vortex_buffer::BufferMut;
use vortex_error::{VortexResult, vortex_ensure, vortex_err};
use vortex_mask::Mask;

mod column;
pub(crate) use column::Column;

#[cfg(test)]
mod tests;

/// Append selected rows of a page at the current end of a typed column.
/// The cursor counts source rows, independently of the output position.
pub struct Destination<'a, T> {
    out: &'a mut BufferMut<T>,
    selection: &'a Mask,
    row: usize,
    end: usize,
}

impl<'a, T: Copy + 'static> Destination<'a, T> {
    pub fn new(out: &'a mut BufferMut<T>, selection: &'a Mask) -> Self {
        let count = selection.true_count();
        out.reserve(count);
        Self {
            end: out.len() + count,
            out,
            selection,
            row: 0,
        }
    }

    /// Advance past a block if none of its rows are selected.
    /// Returning false leaves the cursor unchanged.
    pub fn skip_unselected(&mut self, count: usize) -> bool {
        let skip =
            count <= self.selection.len() - self.row && !selects(self.selection, self.row, count);
        if skip {
            self.row += count;
        }
        skip
    }

    /// Append one value for each selected row of the next `count`.
    pub fn repeat(&mut self, count: usize, value: impl FnOnce() -> Option<T>) -> VortexResult<()> {
        vortex_ensure!(
            count <= self.selection.len() - self.row,
            "too many input rows"
        );
        let n = selected(self.selection, self.row, count);
        self.row += count;
        if n > 0 {
            let value =
                value().ok_or_else(|| vortex_err!("invalid selected value or dictionary index"))?;
            self.out.push_n(value, n);
        }
        Ok(())
    }

    /// Every source row must have been visited.
    pub fn finish(self) -> VortexResult<()> {
        vortex_ensure!(
            self.row == self.selection.len() && self.out.len() == self.end,
            "wrong decoded page length"
        );
        Ok(())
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
        self.row += input.len();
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

    #[inline]
    pub fn append_infallible<U: Copy>(
        &mut self,
        input: &[U],
        convert: impl Fn(U) -> T,
    ) -> VortexResult<()> {
        vortex_ensure!(
            input.len() <= self.selection.len() - self.row,
            "too many input rows"
        );
        let start = self.row;
        let out = &mut *self.out;
        let len = out.len();
        let slots = out.spare_capacity_mut();
        // A block cannot write more than its input length. Near the end,
        // verify the actual bitmap count before trusting the remaining space.
        vortex_ensure!(
            slots.len() >= input.len()
                || slots.len() >= selected(self.selection, start, input.len()),
            "insufficient output space for selected rows"
        );
        self.row += input.len();
        let mut written = 0;
        let mut append = |value| {
            // SAFETY: the capacity check covers one write per selected row.
            unsafe { slots.get_unchecked_mut(written).write(convert(value)) };
            written += 1;
        };
        match self.selection {
            Mask::AllFalse(_) => (),
            Mask::AllTrue(_) => {
                for (slot, &value) in slots[..input.len()].iter_mut().zip(input) {
                    slot.write(convert(value));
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
                        for &value in &input[first - full..first] {
                            append(value);
                        }
                        full = 0;
                    }
                    while word != 0 {
                        let row = first + word.trailing_zeros() as usize;
                        // SAFETY: the sliced bitmap has input.len() bits and zero padding.
                        append(unsafe { *input.get_unchecked(row) });
                        word &= word - 1;
                    }
                }
                for &value in &input[input.len() - full..] {
                    append(value);
                }
            }
        }
        // SAFETY: only initialized slots are published, in selection order.
        unsafe { out.set_len(len + written) };
        Ok(())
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
