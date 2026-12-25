//! The reads of one object, keyed by their extent.

use std::collections::VecDeque;

use crate::shape::Span;

pub struct Extent {
    start: u64,
    end: u64,
    /// The last position whose batch may use the bytes: behind the watermark, nobody holds them.
    last: u64,
    /// Where the read is in the scope of that position.
    pub at: u16,
}

/// The reads that are in the air or whose bytes somebody may still use, by start.
#[derive(Default)]
pub struct Reads {
    /// The first two need no allocation: a small file has no more.
    few: [Option<Extent>; 2],
    live: VecDeque<Extent>,
}

impl Reads {
    /// A read that covers the span and is still held.
    pub fn covering(&self, span: Span, water: u64) -> Option<&Extent> {
        let covers = |extent: &&Extent| extent.start <= span.start && extent.end >= span.end && extent.last >= water;
        let few = self.few.iter().flatten().find(covers);
        few.or_else(|| {
            let after = self.live.partition_point(|extent| extent.start <= span.start);
            self.live.get(after.checked_sub(1)?).filter(covers)
        })
    }

    pub fn insert(&mut self, span: Span, last: u64, at: u16, water: u64) {
        let extent = Extent { start: span.start, end: span.end, last, at };
        if let Some(place) = self.few.iter_mut().find(|place| place.as_ref().is_none_or(|extent| extent.last < water)) {
            *place = Some(extent);
            return;
        }
        // Positions come nearly in the order of their bytes, so the dead are at the front.
        while self.live.front().is_some_and(|extent| extent.last < water) {
            self.live.pop_front();
        }
        let place = self.live.partition_point(|extent| extent.start < span.start);
        self.live.insert(place, extent);
    }
}
