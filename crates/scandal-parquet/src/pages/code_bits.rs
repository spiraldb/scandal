//! Write dictionary predicates directly into the compacted output words.
use vortex_buffer::{
    BitBuffer, BitBufferView, BufferAllocatorRef, BufferMut, collect_bool_word, splice_word_at_bit,
};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use scandal::destination::{IndexSink, selected, selects};

use super::hybrid_codes::{CodeSink, HybridRleDecoder};

#[cfg(test)]
mod tests;
#[cfg(target_arch = "x86_64")]
mod x86;

#[cfg(test)]
thread_local! {
    /// Codes that the vector kernel looked up.
    static VECTOR: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

fn vector() -> bool {
    #[cfg(target_arch = "x86_64")]
    return is_x86_feature_detected!("avx2") && is_x86_feature_detected!("bmi2");
    #[cfg(not(target_arch = "x86_64"))]
    false
}

pub(super) fn filter(
    page: &[u8],
    selection: &Mask,
    entries: BitBufferView<'_>,
    alloc: &BufferAllocatorRef,
) -> VortexResult<BitBuffer> {
    if selection.all_true() {
        collect::<true>(page, selection, entries, vector(), alloc)
    } else {
        collect::<false>(page, selection, entries, vector(), alloc)
    }
}

fn collect<const FULL: bool>(
    page: &[u8],
    selection: &Mask,
    entries: BitBufferView<'_>,
    vector: bool,
    alloc: &BufferAllocatorRef,
) -> VortexResult<BitBuffer> {
    let len = selection.true_count();
    let mut sink = Bits::<FULL> {
        selection,
        entries,
        pending: 0,
        open: 0,
        vector,
        row: 0,
        written: 0,
        words: BufferMut::zeroed_in(len.div_ceil(64), alloc.clone()),
    };
    HybridRleDecoder::decode_stream(page, selection.len(), &mut sink)?;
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
    /// The processor has AVX2 and BMI2.
    vector: bool,
    row: usize,
    written: usize,
    words: BufferMut<u64>,
}

impl<const FULL: bool> IndexSink for Bits<'_, FULL> {
    fn skip_unselected(&mut self, count: usize) -> bool {
        let skip = !FULL
            && count <= self.selection.len() - self.row
            && !selects(self.selection, self.row, count);
        if skip {
            self.row += count;
        }
        skip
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

    fn indices(&mut self, indices: &[u32]) -> VortexResult<()> {
        vortex_ensure!(
            indices.len() <= self.selection.len() - self.row,
            "too many dictionary indices"
        );
        let entries = self.entries;
        let hits = |start: usize, n: usize| {
            let block = &indices[start..start + n];
            let test = |i| {
                // SAFETY: collect_bool_word visits 0..n.
                let code = unsafe { *block.get_unchecked(i) } as usize;
                code < entries.len() && entries.value(code)
            };
            if n == 64 {
                collect_bool_word(64, test)
            } else {
                collect_bool_word(n, test)
            }
        };
        self.append_words(indices.len(), hits, extract);
        Ok(())
    }
}

impl<const FULL: bool> CodeSink for Bits<'_, FULL> {
    #[cfg(target_arch = "x86_64")]
    fn packed(&mut self, bytes: &[u8], width: usize, count: usize) -> VortexResult<bool> {
        if !self.vector || !(1..=8).contains(&width) {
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
        unsafe { self.vector_run(bytes, width, count) };
        #[cfg(test)]
        VECTOR.set(VECTOR.get() + count);
        Ok(true)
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
        hits: impl Fn(usize, usize) -> u64,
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
                let word = hits(i, n) & rows;
                splice_word_at_bit(words, written, word);
                written += n;
            }
        } else if let Mask::Values(v) = self.selection {
            let rows = v.bit_buffer().as_view().slice(start..self.row);
            for (i, mask) in rows.chunks().iter_padded().enumerate() {
                if mask != 0 {
                    let word = hits(i * 64, (count - i * 64).min(64));
                    splice_word_at_bit(words, written, compact(word, mask));
                    written += mask.count_ones() as usize;
                }
            }
        }
        self.written = written;
    }
}
