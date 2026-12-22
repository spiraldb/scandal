//! Natural cuts from consecutive chunks and nested row domains.

use std::convert::Infallible;
use std::ops::Range;

use super::{ChunkSplits, Expansion};

impl ChunkSplits {
    /// Use only cumulative chunk sizes when no child has interior cuts.
    #[must_use]
    pub fn flat_chunks(span: Range<u64>, sizes: impl ExactSizeIterator<Item = u64>) -> Self {
        let Ok(cuts) = Self::collect_chunks(span, sizes, |_, _, _| Ok::<_, Infallible>(()));
        cuts
    }

    /// Visit consecutive chunks in parent coordinates. A child supplies only
    /// its interior cuts when available. Chunk ends are always exact.
    pub fn try_chunks<E>(
        span: Range<u64>,
        sizes: impl ExactSizeIterator<Item = u64>,
        mut child: impl FnMut(usize, Range<u64>) -> Result<Self, E>,
    ) -> Result<Self, E> {
        Self::collect_chunks(span, sizes, |cuts, index, span| {
            let nested = child(index, span.clone())?;
            let interior = |&p: &u64| p > span.start && p < span.end;
            cuts.boundaries
                .extend(nested.boundaries.into_iter().filter(interior));
            cuts.soft.extend(nested.soft.into_iter().filter(interior));
            Ok(())
        })
    }

    fn collect_chunks<E>(
        span: Range<u64>,
        sizes: impl ExactSizeIterator<Item = u64>,
        mut append_interior: impl FnMut(&mut Self, usize, Range<u64>) -> Result<(), E>,
    ) -> Result<Self, E> {
        if span.is_empty() {
            return Ok(Self::default());
        }
        let mut cuts = Self {
            boundaries: Vec::with_capacity(sizes.len().max(1)),
            soft: Vec::new(),
        };
        let mut start = span.start;
        for (index, rows) in sizes.enumerate() {
            if rows == 0 {
                continue;
            }
            let end = start.saturating_add(rows).min(span.end);
            // Each child's sorted interior cuts lie strictly between consecutive
            // chunk ends, so concatenation preserves order and uniqueness.
            append_interior(&mut cuts, index, start..end)?;
            cuts.boundaries.push(end);
            if end == span.end {
                return Ok(cuts);
            }
            start = end;
        }
        cuts.boundaries.push(span.end);
        Ok(cuts)
    }

    fn finish(mut self, end: u64) -> Self {
        if self.boundaries.last() != Some(&end) {
            self.boundaries.push(end);
        }
        self.boundaries.sort_unstable();
        self.boundaries.dedup();
        self.soft.sort_unstable();
        self.soft.dedup();
        self
    }
}

impl Expansion {
    /// Record the full list fanout even for a clipped span. Offset ends
    /// map directly to rows. Approximate element cuts can only add soft
    /// boundaries, and only low fanout justifies walking the element layout.
    pub fn try_list_splits<E>(
        &mut self,
        span: Range<u64>,
        rows: u64,
        elements: u64,
        offsets: ChunkSplits,
        element_splits: impl FnOnce() -> Result<ChunkSplits, E>,
    ) -> Result<ChunkSplits, E> {
        if span.is_empty() {
            return Ok(ChunkSplits::default());
        }
        let fanout = self.list(rows, elements);
        let mut cuts = ChunkSplits::default();
        let mut hard = Vec::new();
        for end in offsets.boundaries {
            if end > 0 && end < span.end - span.start {
                let mapped = span.start + end;
                cuts.boundaries.push(mapped);
                if offsets.soft.binary_search(&end).is_ok() {
                    cuts.soft.push(mapped);
                } else {
                    hard.push(mapped);
                }
            }
        }
        if Self::map_elements(rows, elements) {
            for end in element_splits()?.boundaries {
                let row = end / fanout;
                if row > 0 && row < span.end - span.start {
                    let mapped = span.start + row;
                    if hard.binary_search(&mapped).is_err() {
                        cuts.boundaries.push(mapped);
                        cuts.soft.push(mapped);
                    }
                }
            }
        }
        Ok(cuts.finish(span.end))
    }
}

#[cfg(test)]
mod tests {
    use super::{ChunkSplits, Expansion};

    #[test]
    fn clipped_children_match_row_by_row_cuts() -> Result<(), ()> {
        for start in [0, 7, u64::MAX - 12] {
            for width in 0..=12 {
                let end = start + width;
                let sizes = [0, 3, 4, 0, 5];
                let flat = ChunkSplits::flat_chunks(start..end, sizes.into_iter());
                let physical: Vec<_> = (1..=width)
                    .filter(|&p| p == width || [3, 7, 12].contains(&p))
                    .map(|p| start + p)
                    .collect();
                assert_eq!(flat.boundaries, physical);
                assert!(flat.soft.is_empty());
                let cuts = ChunkSplits::try_chunks(start..end, sizes.into_iter(), |_, span| {
                    let boundaries: Vec<_> = (span.start + 1..=span.end).collect();
                    Ok::<_, ()>(ChunkSplits {
                        soft: boundaries.iter().copied().filter(|p| p % 2 == 0).collect(),
                        boundaries,
                    })
                })?;
                let expected: Vec<_> = (1..=width).map(|p| start + p).collect();
                let soft: Vec<_> = expected
                    .iter()
                    .copied()
                    .filter(|&p| p % 2 == 0 && p != end && ![3, 7, 12].contains(&(p - start)))
                    .collect();
                assert_eq!(cuts.boundaries, expected);
                assert_eq!(cuts.soft, soft);
            }
        }
        Ok(())
    }

    #[test]
    fn list_cuts_match_parent_row_oracle() -> Result<(), ()> {
        let start = u64::MAX - 6;
        for width in 1..=6 {
            for elements in 0..=50 {
                for mask in 0..32 {
                    let offsets = ChunkSplits {
                        boundaries: (1..=7)
                            .filter(|&p| p >= 6 || mask & (1 << (p - 1)) != 0)
                            .collect(),
                        soft: (1..=5)
                            .filter(|&p| p % 2 == 0 && mask & (1 << (p - 1)) != 0)
                            .collect(),
                    };
                    let mut walked = false;
                    let cuts = Expansion::default().try_list_splits(
                        start..start + width,
                        6,
                        elements,
                        offsets,
                        || {
                            walked = true;
                            Ok::<_, ()>(ChunkSplits {
                                boundaries: (1..=elements)
                                    .filter(|&e| e % 3 == 0 || e == elements)
                                    .collect(),
                                soft: Vec::new(),
                            })
                        },
                    )?;
                    assert_eq!(walked, (1..=48).contains(&elements));
                    let mut expected = ChunkSplits::default();
                    for p in 1..=width {
                        let exact = mask & (1 << (p - 1)) != 0;
                        let approximate = elements <= 48
                            && (1..=elements).any(|e| {
                                (e % 3 == 0 || e == elements) && e / (elements / 6).max(1) == p
                            });
                        if p == width || exact || approximate {
                            expected.boundaries.push(start + p);
                            if p < width && (!exact || p % 2 == 0) {
                                expected.soft.push(start + p);
                            }
                        }
                    }
                    assert_eq!(cuts.boundaries, expected.boundaries);
                    assert_eq!(cuts.soft, expected.soft);
                }
            }
        }
        Ok(())
    }
}
