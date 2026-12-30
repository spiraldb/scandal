//! Write dictionary predicates directly into the compacted output words.
use vortex_buffer::{
    BitBuffer, BufferAllocatorRef, BufferMut, collect_bool_word, splice_word_at_bit,
};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use super::{IndexSink, IndexStream, selected};
use crate::kernel::dict_filter::single_exception;

#[cfg(target_arch = "x86_64")]
mod x86;

pub(super) fn filter(
    stream: &(impl IndexStream + ?Sized),
    page: &[u8],
    selection: &Mask,
    entries: &Mask,
    alloc: &BufferAllocatorRef,
) -> VortexResult<BitBuffer> {
    let len = selection.true_count();
    let mut sink = Bits {
        selection,
        entries,
        exception: single_exception(entries, len),
        #[cfg(target_arch = "x86_64")]
        vector: is_x86_feature_detected!("avx2") && is_x86_feature_detected!("bmi2"),
        row: 0,
        written: 0,
        words: BufferMut::zeroed_in(len.div_ceil(64), alloc.clone()),
    };
    stream.write(page, selection.len(), &mut sink)?;
    vortex_ensure!(
        sink.row == selection.len() && sink.written == len,
        "wrong decoded page length"
    );
    let mut bytes = sink.words.into_byte_buffer();
    bytes.truncate(len.div_ceil(8));
    Ok(BitBuffer::new(bytes.freeze(), len))
}

struct Bits<'a> {
    selection: &'a Mask,
    entries: &'a Mask,
    exception: Option<(usize, bool)>,
    #[cfg(target_arch = "x86_64")]
    vector: bool,
    row: usize,
    written: usize,
    words: BufferMut<u64>,
}

impl IndexSink for Bits<'_> {
    fn skip_unselected(&mut self, count: usize) -> bool {
        if count <= self.selection.len() - self.row
            && selected(self.selection, self.row, count) == 0
        {
            self.row += count;
            return true;
        }
        false
    }

    fn repeat(&mut self, index: u32, count: usize) -> VortexResult<()> {
        vortex_ensure!(
            count <= self.selection.len() - self.row,
            "too many dictionary indices"
        );
        let n = selected(self.selection, self.row, count);
        self.row += count;
        let end = self.written + n;
        if n != 0 && (index as usize) < self.entries.len() && self.entries.value(index as usize) {
            let start = self.written / 64;
            let last = (end - 1) / 64;
            self.words[start] |= u64::MAX << (self.written % 64);
            self.words[start + 1..=last].fill(u64::MAX);
            self.words[last] &= u64::MAX >> (63 - (end - 1) % 64);
        }
        self.written = end;
        Ok(())
    }

    #[cfg(target_arch = "x86_64")]
    fn packed(&mut self, bytes: &[u8], width: usize, count: usize) -> VortexResult<bool> {
        if !self.vector || !(1..=24).contains(&width) {
            return Ok(false);
        }
        vortex_ensure!(
            count <= self.selection.len() - self.row
                && count
                    .checked_mul(width)
                    .is_some_and(|n| n.div_ceil(8) <= bytes.len()),
            "invalid packed block"
        );
        // SAFETY: features checked at page entry, run length checked above.
        Ok(unsafe { self.vector_run(bytes, width, count) })
    }

    fn indices(&mut self, indices: &[u32]) -> VortexResult<()> {
        vortex_ensure!(
            indices.len() <= self.selection.len() - self.row,
            "too many dictionary indices"
        );
        let entries = self.entries;
        let len = entries.len();
        match entries {
            Mask::AllFalse(_) => self.append_block(indices, |_| false),
            Mask::AllTrue(_) => self.append_block(indices, |i| i < len),
            Mask::Values(v) => match self.exception {
                Some((hit, true)) => self.append_block(indices, |i| i == hit),
                Some((miss, false)) => self.append_block(indices, |i| (i != miss) & (i < len)),
                None => {
                    let bits = v.bit_buffer();
                    self.append_block(indices, |i| i < len && bits.value(i))
                }
            },
        }
        Ok(())
    }
}

impl Bits<'_> {
    fn append_block(&mut self, indices: &[u32], lookup: impl Fn(usize) -> bool) {
        self.append_words(
            indices.len(),
            |start, n, _| {
                let block = &indices[start..start + n];
                let test = |i| {
                    // SAFETY: collect_bool_word visits 0..n.
                    lookup(unsafe { *block.get_unchecked(i) } as usize)
                };
                if n == 64 {
                    collect_bool_word(64, test)
                } else {
                    collect_bool_word(n, test)
                }
            },
            extract,
        )
    }
}

// Parallel bit compression (Hacker's Delight, section 7-4). In each
// stage move the bits with an odd number of remaining gaps to their left.
fn extract(mut hits: u64, mut rows: u64) -> u64 {
    hits &= rows;
    let mut gaps = !rows << 1;
    for shift in [1, 2, 4, 8, 16, 32] {
        let mut odd = gaps;
        for step in [1, 2, 4, 8, 16, 32] {
            odd ^= odd << step;
        }
        let moved = odd & rows;
        rows = (rows ^ moved) | (moved >> shift);
        let bits = hits & moved;
        hits = (hits ^ bits) | (bits >> shift);
        gaps &= !odd;
    }
    hits
}

impl Bits<'_> {
    #[inline(always)]
    fn append_words(
        &mut self,
        count: usize,
        hits: impl Fn(usize, usize, u64) -> u64,
        compact: impl Fn(u64, u64) -> u64,
    ) {
        let start = self.row;
        self.row += count;
        let words = &mut self.words[..];
        let mut written = self.written;
        match self.selection {
            Mask::AllFalse(_) => (),
            Mask::AllTrue(_) => {
                for i in (0..count).step_by(64) {
                    let n = (count - i).min(64);
                    let word = hits(i, n, u64::MAX) & (u64::MAX >> (64 - n));
                    splice_word_at_bit(words, written, word);
                    written += n;
                }
            }
            Mask::Values(v) => {
                let rows = v.bit_buffer().as_view().slice(start..self.row);
                for (i, mask) in rows.chunks().iter_padded().enumerate() {
                    if mask != 0 {
                        let word = hits(i * 64, (count - i * 64).min(64), mask);
                        splice_word_at_bit(words, written, compact(word, mask));
                        written += mask.count_ones() as usize;
                    }
                }
            }
        }
        self.written = written;
    }
}
