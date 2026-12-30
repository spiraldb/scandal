//! Write dictionary predicates directly into the compacted output words.
use vortex_buffer::{BitBuffer, BufferAllocatorRef, BufferMut, pack_bools_into_words};
use vortex_error::{VortexResult, vortex_ensure};
use vortex_mask::Mask;

use super::{IndexSink, IndexStream, selected};

pub(super) fn filter(
    stream: &(impl IndexStream + ?Sized),
    page: &[u8],
    selection: &Mask,
    entries: &Mask,
    alloc: &BufferAllocatorRef,
) -> VortexResult<BitBuffer> {
    let len = selection.true_count();
    let run = |lookup| {
        let mut sink = Bits {
            selection,
            lookup,
            row: 0,
            written: 0,
            words: BufferMut::zeroed_in(len.div_ceil(64), alloc.clone()),
        };
        stream.write(page, selection.len(), &mut sink)?;
        vortex_ensure!(
            sink.row == selection.len() && sink.written == len,
            "wrong decoded page length"
        );
        Ok(BitBuffer::new(sink.words.freeze().into_byte_buffer(), len))
    };
    run(|code: u32| (code as usize) < entries.len() && entries.value(code as usize))
}

struct Bits<'a, F> {
    selection: &'a Mask,
    lookup: F,
    row: usize,
    written: usize,
    words: BufferMut<u64>,
}

impl<F: Fn(u32) -> bool> IndexSink for Bits<'_, F> {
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
        if n != 0 && (self.lookup)(index) {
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
        match self.selection {
            Mask::AllFalse(_) => (),
            Mask::AllTrue(_) => {
                pack_bools_into_words(&mut self.words, self.written, indices.len(), |i| {
                    (self.lookup)(indices[i])
                });
                self.written += indices.len();
            }
            Mask::Values(v) => {
                let rows = v.bit_buffer().as_view().slice(start..self.row);
                for i in rows.set_indices() {
                    self.words[self.written / 64] |=
                        u64::from((self.lookup)(indices[i])) << (self.written % 64);
                    self.written += 1;
                }
            }
        }
        Ok(())
    }
}
