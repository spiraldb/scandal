//! Write dictionary predicates directly into the compacted output words.
use vortex_buffer::{
    BitBuffer, BitBufferView, BufferAllocatorRef, BufferMut, collect_bool_word, splice_word_at_bit,
};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use super::{IndexSink, IndexStream, selected};

#[cfg(target_arch = "x86_64")]
mod x86;

pub(super) fn filter(
    stream: &impl IndexStream,
    page: &[u8],
    selection: &Mask,
    entries: BitBufferView<'_>,
    alloc: &BufferAllocatorRef,
) -> VortexResult<BitBuffer> {
    if selection.all_true() {
        collect::<true>(stream, page, selection, entries, alloc)
    } else {
        collect::<false>(stream, page, selection, entries, alloc)
    }
}

fn collect<const FULL: bool>(
    stream: &impl IndexStream,
    page: &[u8],
    selection: &Mask,
    entries: BitBufferView<'_>,
    alloc: &BufferAllocatorRef,
) -> VortexResult<BitBuffer> {
    let len = selection.true_count();
    let mut sink = Bits::<FULL> {
        selection,
        entries,
        pending: 0,
        open: 0,
        #[cfg(target_arch = "x86_64")]
        padded: Vec::new(),
        #[cfg(target_arch = "x86_64")]
        vector: is_x86_feature_detected!("avx2") && is_x86_feature_detected!("bmi2"),
        row: 0,
        written: 0,
        words: BufferMut::zeroed_in(len.div_ceil(64), alloc.clone()),
    };
    stream.write_to(page, selection.len(), &mut sink)?;
    sink.flush();
    vortex_ensure!(
        sink.row == selection.len() && sink.written == len,
        "wrong decoded page length"
    );
    let mut bytes = sink.words.into_byte_buffer();
    bytes.truncate(len.div_ceil(8));
    Ok(BitBuffer::new(bytes.freeze(), len))
}

struct Bits<'a, const FULL: bool> {
    selection: &'a Mask,
    entries: BitBufferView<'a>,
    pending: u64,
    open: usize,
    #[cfg(target_arch = "x86_64")]
    padded: Vec<u8>,
    #[cfg(target_arch = "x86_64")]
    vector: bool,
    row: usize,
    written: usize,
    words: BufferMut<u64>,
}

impl<const FULL: bool> IndexSink for Bits<'_, FULL> {
    fn skip_unselected(&mut self, count: usize) -> bool {
        if !FULL
            && count <= self.selection.len() - self.row
            && selected(self.selection, self.row, count) == 0
        {
            self.row += count;
            return true;
        }
        false
    }

    #[inline(always)]
    fn repeat(&mut self, index: u32, count: usize) -> VortexResult<()> {
        vortex_ensure!(
            count <= self.selection.len() - self.row,
            "too many dictionary indices"
        );
        let n = if FULL {
            count
        } else {
            selected(self.selection, self.row, count)
        };
        self.row += count;
        let i = index as usize;
        let start = if FULL { self.row - count } else { self.written };
        self.written = start + n;
        // SAFETY: the index was checked against the logical domain.
        if i < self.entries.len() && unsafe { self.entries.value_unchecked(i) } && n != 0 {
            self.set_run(start, n);
        }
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
        self.append_block(indices, |i| i < entries.len() && entries.value(i));
        Ok(())
    }
}

impl<const FULL: bool> Bits<'_, FULL> {
    // Zero words are implicit. Hold the last nonempty word across short
    // runs, including arbitrarily many misses, until a later hit needs it.
    #[inline(always)]
    fn flush(&mut self) {
        if self.pending != 0 {
            self.words[self.open] |= self.pending;
            self.pending = 0;
        }
    }

    #[inline(always)]
    fn set_run(&mut self, start: usize, n: usize) {
        let word = start / 64;
        if word != self.open {
            self.flush();
            self.open = word;
        }
        let offset = start % 64;
        if n <= 64 - offset {
            self.pending |= (u64::MAX >> (64 - n)) << offset;
            return;
        }
        self.extend_run(word, offset, start + n);
    }

    fn extend_run(&mut self, word: usize, offset: usize, end: usize) {
        self.pending |= u64::MAX << offset;
        self.flush();
        self.open = end / 64;
        self.words[word + 1..self.open].fill(u64::MAX);
        self.pending = (1u64 << (end % 64)) - 1;
    }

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

impl<const FULL: bool> Bits<'_, FULL> {
    #[inline(always)]
    fn append_words(
        &mut self,
        count: usize,
        hits: impl Fn(usize, usize, u64) -> u64,
        compact: impl Fn(u64, u64) -> u64,
    ) {
        self.flush();
        let start = self.row;
        self.row += count;
        let words = &mut self.words[..];
        let mut written = self.written;
        if FULL {
            for i in (0..count).step_by(64) {
                let n = (count - i).min(64);
                let rows = u64::MAX >> (64 - n);
                let word = hits(i, n, rows) & rows;
                splice_word_at_bit(words, written, word);
                written += n;
            }
        } else if let Mask::Values(v) = self.selection {
            let rows = v.bit_buffer().as_view().slice(start..self.row);
            for (i, mask) in rows.chunks().iter_padded().enumerate() {
                if mask != 0 {
                    let word = hits(i * 64, (count - i * 64).min(64), mask);
                    splice_word_at_bit(words, written, compact(word, mask));
                    written += mask.count_ones() as usize;
                }
            }
        }
        self.written = written;
    }
}
