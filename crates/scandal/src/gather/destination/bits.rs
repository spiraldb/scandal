//! Write dictionary predicates directly into the compacted output words.
use vortex_buffer::{
    BitBuffer, BufferAllocatorRef, BufferMut, collect_bool_words, pack_bools_into_words,
    splice_word_at_bit,
};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use super::{IndexSink, IndexStream, selected};
use crate::kernel::dict_filter::{expand_entries, single_exception};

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
        expanded: None,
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
    expanded: Option<Vec<bool>>,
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

    fn indices(&mut self, indices: &[u32]) -> VortexResult<()> {
        vortex_ensure!(
            indices.len() <= self.selection.len() - self.row,
            "too many dictionary indices"
        );
        let start = self.row;
        self.row += indices.len();
        let len = self.entries.len();
        let out = Output {
            words: &mut self.words,
            written: &mut self.written,
            selection: self.selection,
            start,
            indices,
        };
        match (self.entries, self.exception) {
            (Mask::AllFalse(_), _) => {
                self.written += selected(self.selection, start, indices.len())
            }
            (Mask::AllTrue(_), _) => out.append(|c| (c as usize) < len),
            (_, Some((hit, true))) => out.append(|c| c as usize == hit),
            (_, Some((miss, false))) => out.append(|c| (c as usize != miss) & ((c as usize) < len)),
            (Mask::Values(v), None) => {
                let bits = v.bit_buffer();
                // Bound expansion by one unpack block. Repeated runs need only a single probe.
                if len <= indices.len() && len <= self.selection.true_count() {
                    let hits = self.expanded.get_or_insert_with(|| expand_entries(bits));
                    out.append(|c| hits.get(c as usize).copied().unwrap_or(false));
                } else {
                    out.append(|c| (c as usize) < len && bits.value(c as usize));
                }
            }
        }
        Ok(())
    }
}

struct Output<'a> {
    words: &'a mut [u64],
    written: &'a mut usize,
    selection: &'a Mask,
    start: usize,
    indices: &'a [u32],
}

impl Output<'_> {
    fn append(self, lookup: impl Fn(u32) -> bool) {
        let Output {
            words,
            written,
            selection,
            start,
            indices,
        } = self;
        match selection {
            Mask::AllFalse(_) => (),
            Mask::AllTrue(_) => {
                let test = |i| {
                    // SAFETY: both collectors visit 0..indices.len().
                    lookup(unsafe { *indices.get_unchecked(i) })
                };
                if written.is_multiple_of(64) {
                    collect_bool_words(&mut words[*written / 64..], indices.len(), test);
                } else {
                    pack_bools_into_words(words, *written, indices.len(), test);
                }
                *written += indices.len();
            }
            Mask::Values(v) => {
                let rows = v.bit_buffer().as_view().slice(start..start + indices.len());
                for (block, mut word) in rows.chunks().iter_padded().enumerate() {
                    if word == 0 {
                        continue;
                    }
                    let n = word.count_ones() as usize;
                    let mut hits = 0;
                    let mut bit = 1;
                    while word != 0 {
                        let i = block * 64 + word.trailing_zeros() as usize;
                        hits |= u64::from(lookup(indices[i])) * bit;
                        bit <<= 1;
                        word &= word - 1;
                    }
                    splice_word_at_bit(words, *written, hits);
                    *written += n;
                }
            }
        }
    }
}
