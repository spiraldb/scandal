//! Immutable, advisory coverage as of one I/O turn. Share a snapshot across
//! frontier packets. A question touches only local scratch and the named files.
use std::cmp::Reverse;
use std::collections::HashMap;
use std::ops::Range;

use super::{Reads, Waiter, issue::joined};
use crate::Estimate;
use crate::seam::{Kinds, Source, Span};

pub struct Prices {
    pub at_ns: u64,
    pub link: Estimate,
    files: HashMap<Source, Coverage>,
}

#[derive(Default)]
struct Coverage {
    held: Vec<Range<u64>>,
    pending: Vec<Range<u64>>,
}

impl<K: Kinds, W: Waiter> Reads<K,W> {
    /// Copy boundaries only, without retaining any buffers or waiter addresses.
    /// Call on publication, never on behalf of each individual price query.
    pub fn snapshot(&mut self, at_ns: u64) -> Prices {
        self.drain_drops();
        self.trim_pending();
        let mut files = HashMap::new();
        for object in &self.objects {
            if object.map.is_empty() { continue; }
            let held = object.map.iter().map(|(&start, e)| start..e.end).collect();
            files.insert(object.source.clone(), Coverage { held, pending: vec![] });
        }
        for h in &self.holes {
            let source = &self.objects[h.object].source;
            files.entry(source.clone()).or_default().pending.push(h.bytes.clone());
        }
        Prices { at_ns, link: self.link(), files }
    }
}

impl Prices {
    /// Change in physical bytes if these spans join the next wave, before
    /// bank limits. Compare two sets on the same snapshot to price a removal.
    pub fn cost(&self, spans: &[Span]) -> i128 {
        // A lone span without pending neighbours cannot buy a gap.
        if let [span] = spans {
            let Some(file) = self.files.get(&span.source) else { return span.len().into() };
            if file.pending.is_empty() {
                let mut total = 0;
                file.uncovered(span.bytes.clone(), |r| total += i128::from(r.end - r.start));
                return total;
            }
        }
        let limit = self.link.gap_limit();
        let mut asks: Vec<_> = spans.iter().filter(|s| !s.is_empty()).collect();
        asks.sort_unstable_by_key(|s| &s.source);
        let empty = Coverage::default();
        let mut holes = vec![];
        let mut delta = 0;
        for group in asks.chunk_by(|a, b| a.source == b.source) {
            let file = self.files.get(&group[0].source).unwrap_or(&empty);
            holes.clear();
            for span in group {
                file.uncovered(span.bytes.clone(), |r| holes.push(r));
            }
            if holes.is_empty() { continue; }
            let added = holes.len();
            holes.extend_from_slice(&file.pending);
            delta -= file.bytes(&mut holes[added..], limit);
            delta += file.bytes(&mut holes, limit);
        }
        delta
    }
}

impl Coverage {
    fn uncovered(&self, mut r: Range<u64>, mut emit: impl FnMut(Range<u64>)) {
        if r.is_empty() { return; }
        let first = self.held.partition_point(|e| e.end <= r.start);
        for e in &self.held[first..] {
            if e.start >= r.end { break; }
            if r.start < e.start { emit(r.start..e.start); }
            r.start = e.end;
            if r.is_empty() { return; }
        }
        emit(r);
    }

    fn bytes(&self, holes: &mut [Range<u64>], limit: u64) -> i128 {
        holes.sort_unstable_by_key(|r| (r.start, Reverse(r.end)));
        let mut left = &holes[..];
        let mut bytes = 0;
        while !left.is_empty() {
            let (read, _, n) = joined(left.iter(), limit, |gap| {
                let i = self.held.partition_point(|e| e.end <= gap.start);
                self.held.get(i).is_some_and(|e| e.start < gap.end)
            });
            bytes += i128::from(read.end - read.start);
            left = &left[n..];
        }
        bytes
    }
}
