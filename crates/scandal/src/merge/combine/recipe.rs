use vortex_array::arrays::BoolArray;
use vortex_array::arrays::bool::BoolArrayExt;

#[cfg(test)]
mod tests;

pub(super) enum Step<'a> {
    Span {
        stream: usize,
        start: usize,
        len: usize,
    },
    Combined(Contributors<'a>),
}

pub(super) struct Contributors<'a> {
    pending: std::slice::Iter<'a, (u32, u32)>,
    cursors: &'a mut [usize],
}

impl Contributors<'_> {
    pub(super) fn rows(&self) -> impl DoubleEndedIterator<Item = (usize, usize)> + '_ {
        self.pending
            .clone()
            .map(|&(stream, row)| (stream as usize, row as usize))
    }

    #[inline]
    fn advance(&mut self) -> impl Iterator<Item = (usize, usize)> + '_ {
        let cursors = &mut *self.cursors;
        self.pending.by_ref().map(move |&(stream, row)| {
            let (stream, row) = (stream as usize, row as usize);
            cursors[stream] = row + 1;
            (stream, row)
        })
    }

    /// A forward reduction can advance each stream as it reads the payload.
    #[inline]
    pub(super) fn reduce<T>(
        mut self,
        read: impl FnMut((usize, usize)) -> Option<T>,
        add: impl FnMut(T, T) -> T,
    ) -> Option<T> {
        self.advance().filter_map(read).reduce(add)
    }
}

impl Drop for Contributors<'_> {
    #[inline]
    fn drop(&mut self) {
        // Reverse lookups and short-circuiting predicates must still consume
        // every contributor in order. A completed reduction leaves none.
        self.advance().for_each(|_| {});
    }
}

const COMBINED_TAG: u64 = 1 << 63;
const MAX_SHORT_LEN: u32 = 0x00FF_FFFF;

/// Short spans use eight stream bits and 24 length bits. A wide span or
/// combined row promotes the whole recipe to tagged 64-bit operations.
#[derive(Clone, Debug, Default)]
pub(crate) struct MergeRecipe {
    span_ops: Vec<u32>,
    ops: Vec<u64>,
    combined_entries: Vec<(u32, u32)>,
    out_len: usize,
}

impl MergeRecipe {
    #[inline]
    pub(crate) fn with_capacity(cap: usize) -> Self {
        Self {
            span_ops: Vec::with_capacity(cap),
            ops: Vec::new(),
            combined_entries: Vec::new(),
            out_len: 0,
        }
    }

    #[inline]
    pub(crate) const fn out_len(&self) -> usize {
        self.out_len
    }

    #[inline]
    fn spill_to_u64(&mut self) {
        if self.ops.is_empty() && !self.span_ops.is_empty() {
            self.ops.reserve(self.span_ops.len() + 16);
            for &sop in &self.span_ops {
                let s = u64::from(sop >> 24);
                let l = u64::from(sop & MAX_SHORT_LEN);
                self.ops.push((s << 32) | l);
            }
            self.span_ops.clear();
        }
    }

    #[inline]
    pub(crate) fn push_span(&mut self, stream_idx: usize, len: u32) {
        if len == 0 {
            return;
        }
        self.out_len += len as usize;
        if self.ops.is_empty()
            && let Ok(s_u8) = u8::try_from(stream_idx)
            && len <= MAX_SHORT_LEN
        {
            let s_tag = u32::from(s_u8) << 24;
            if let Some(last) = self.span_ops.last_mut()
                && (*last & 0xFF00_0000) == s_tag
            {
                let prev_len = *last & MAX_SHORT_LEN;
                if prev_len + len <= MAX_SHORT_LEN {
                    *last = s_tag | (prev_len + len);
                    return;
                }
            }
            self.span_ops.push(s_tag | len);
            return;
        }
        self.spill_to_u64();
        let s_u64 = (u64::try_from(stream_idx).unwrap_or(0)) & 0x7FFF_FFFF;
        if let Some(last) = self.ops.last_mut()
            && (*last & COMBINED_TAG) == 0
            && ((*last >> 32) & 0x7FFF_FFFF) == s_u64
        {
            let prev_len = *last & 0xFFFF_FFFF;
            if let Some(merged_len) = u32::try_from(prev_len)
                .ok()
                .and_then(|p| p.checked_add(len))
            {
                *last = (s_u64 << 32) | u64::from(merged_len);
                return;
            }
        }
        self.ops.push((s_u64 << 32) | u64::from(len));
    }

    /// Record contributors before fetching payloads. A null struct sorts with
    /// a valid struct whose keys are all null, but its children cannot be folded
    /// into the valid struct. Keep the newest null if the whole group is null.
    pub(crate) fn push_group(
        &mut self,
        rows: impl Iterator<Item = (usize, usize)>,
        validity: &[Option<BoolArray>],
        counts: &mut [usize],
        indices: &mut [Vec<u64>],
        entries: &mut Vec<(u32, u32)>,
    ) {
        entries.clear();
        let mut fallback = None;
        for (stream, row) in rows {
            if validity[stream]
                .as_ref()
                .is_some_and(|bits| !bits.bit_buffer_view().value(row))
            {
                fallback = Some((stream, row));
                continue;
            }
            entries.push((
                u32::try_from(stream).unwrap_or(0),
                u32::try_from(counts[stream]).unwrap_or(0),
            ));
            counts[stream] += 1;
            indices[stream].push(row as u64);
        }
        match entries.as_slice() {
            [] => {
                if let Some((stream, row)) = fallback {
                    counts[stream] += 1;
                    indices[stream].push(row as u64);
                    self.push_span(stream, 1);
                }
            }
            [(stream, _)] => self.push_span(*stream as usize, 1),
            _ => self.push_combined(entries),
        }
    }

    #[inline]
    fn push_combined(&mut self, entries: &[(u32, u32)]) {
        if entries.is_empty() {
            return;
        }
        self.spill_to_u64();
        let offset = u64::try_from(self.combined_entries.len()).unwrap_or(0) & 0x7FFF_FFFF;
        let arity = u64::try_from(entries.len()).unwrap_or(0) & 0xFFFF_FFFF;
        self.combined_entries.extend_from_slice(entries);
        self.ops.push(COMBINED_TAG | (offset << 32) | arity);
        self.out_len += 1;
    }

    pub(super) fn compact_spans(&self) -> Option<impl ExactSizeIterator<Item = (usize, u32)> + '_> {
        self.ops.is_empty().then(|| {
            self.span_ops
                .iter()
                .map(|&word| ((word >> 24) as usize, word & MAX_SHORT_LEN))
        })
    }

    /// Dispatch once per column. The compact loop only emits spans so the
    /// inlined consumer can discard its entire combined-row branch.
    #[inline]
    pub(super) fn visit(&self, cursors: &mut [usize], mut emit: impl FnMut(Step<'_>)) {
        let Ok(()) = self.try_visit(cursors, |step| {
            emit(step);
            Ok::<_, std::convert::Infallible>(())
        });
    }

    #[inline]
    pub(super) fn try_visit<E>(
        &self,
        cursors: &mut [usize],
        mut emit: impl FnMut(Step<'_>) -> Result<(), E>,
    ) -> Result<(), E> {
        if let Some(spans) = self.compact_spans() {
            for (stream, len) in spans {
                emit(Step::span(cursors, stream, len as usize))?;
            }
            return Ok(());
        }
        for &op in &self.ops {
            let index = ((op & !COMBINED_TAG) >> 32) as usize;
            let len = (op & u64::from(u32::MAX)) as usize;
            if op & COMBINED_TAG == 0 {
                emit(Step::span(cursors, index, len))?;
            } else {
                emit(Step::Combined(Contributors {
                    pending: self.combined_entries[index..index + len].iter(),
                    cursors,
                }))?;
            }
        }
        Ok(())
    }
}

impl Step<'_> {
    #[inline]
    fn span(cursors: &mut [usize], stream: usize, len: usize) -> Self {
        let start = cursors[stream];
        cursors[stream] += len;
        Self::Span { stream, start, len }
    }
}
