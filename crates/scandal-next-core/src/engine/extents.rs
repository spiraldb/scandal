//! A pin keeps its first index until release. Splitting a range always
//! leaves its left half in place. Only offset/index pairs move on insert.
use rustc_hash::FxHashMap;
use slab::Slab;
use std::sync::Arc;
use std::ops::Range;
use rustc_hash::FxHashSet;

#[derive(Clone,Default)]
pub(super) struct Paid(Arc<FxHashMap<Source,Arc<[Range<u64>]>>>);

impl Paid {
    pub fn overlaps(&self, ask:&Span, out:&mut Vec<Span>) {
        let Some(ranges) = self.0.get(&ask.source) else { return };
        let i = ranges.partition_point(|r| r.end <= ask.bytes.start);
        for r in &ranges[i..] {
            if r.start >= ask.bytes.end { break }
            out.push(Span::new(ask.source,r.clone()));
        }
    }
}
use smallvec::SmallVec;
use crate::seam::{Kinds,Source,Span};
use super::io::{Address,Extent,Status};

// Closing a leading region should cost only its own offsets. Reuse
// vacated space on prepend, and compact once half the vector is dead.
#[derive(Default)]
pub(super) struct Ranges {
    offsets: SmallVec<[(u64,usize);2]>,
    first: usize,
}

impl std::ops::Deref for Ranges {
    type Target = [(u64,usize)];
    fn deref(&self) -> &Self::Target { &self.offsets[self.first..] }
}

impl Ranges {
    pub fn insert(&mut self, index: usize, pair: (u64,usize)) {
        if index == 0 && self.first != 0 {
            self.first -= 1;
            self.offsets[self.first] = pair;
        } else if index == self.len() {
            self.offsets.push(pair);
        } else {
            self.offsets.insert(self.first+index,pair);
        }
    }

    fn remove(&mut self, index: usize) -> (u64,usize) {
        // When a peer closes out of order, move the shorter side.
        if index >= self.len()/2 { return self.offsets.remove(self.first+index); }
        let pair = self[index];
        self.offsets.copy_within(self.first..self.first+index,self.first+1);
        self.first += 1;
        if self.first >= self.len() {
            self.offsets.drain(..self.first);
            self.first = 0;
        }
        pair
    }
}

#[derive(Default)]
pub(super) struct Extents<K: Kinds> {
    pub by_source: FxHashMap<Source,Ranges>,
    pub entries: Slab<Extent<K>>,
    pub changed: FxHashSet<Source>,
    paid: Paid,
}

impl<K: Kinds> Extents<K> {
    pub fn new() -> Self { Self { by_source: FxHashMap::default(), entries: Slab::new(), changed:Default::default(), paid:Paid::default() } }

    #[inline]
    pub fn index_of(&self, (source,at): Address) -> usize {
        let v = &self.by_source[&source];
        let i = v.partition_point(|(a,_)| *a < at);
        debug_assert_eq!(v[i].0,at);
        v[i].1
    }

    pub fn get_mut(&mut self, key: &Address) -> &mut Extent<K> {
        let i = self.index_of(*key);
        &mut self.entries[i]
    }

    pub fn occupied(&self, source: Source, from: u64, to: u64) -> bool {
        let v = &self.by_source[&source];
        let i = v.partition_point(|(a,_)| *a < from);
        v.get(i).is_some_and(|(a,_)| *a < to)
    }

    pub fn remove(&mut self, (source,at): &Address) -> Extent<K> {
        self.changed.insert(*source);
        let v = self.by_source.get_mut(source).unwrap();
        let i = v.partition_point(|(a,_)| a < at);
        let (start,id) = v.remove(i);
        assert_eq!(start,*at);
        if v.is_empty() { self.by_source.remove(source); }
        self.entries.remove(id)
    }

    // Only membership changes affect a price. Splitting an extent or
    // landing its bytes leaves the paid union unchanged.
    pub fn publish(&mut self) -> Paid {
        for source in self.changed.drain() {
            let paid = Arc::make_mut(&mut self.paid.0);
            let Some(v) = self.by_source.get(&source) else {
                paid.remove(&source);
                continue
            };
            let mut ranges = Vec::<Range<u64>>::new();
            for &(start,id) in &v[..] {
                let e = &self.entries[id];
                // A pin for an offer pays nothing until issue or a real request.
                if e.users.is_empty() && matches!(e.status,Status::Missing(_)) { continue }
                let end = e.end;
                if let Some(r) = ranges.last_mut() && r.end == start { r.end = end; }
                else { ranges.push(start..end); }
            }
            paid.insert(source,ranges.into());
        }
        self.paid.clone()
    }

    #[cfg(test)]
    pub fn cover(&self) -> Vec<Span> {
        self.by_source.iter().flat_map(|(&source,v)| v.iter().map(move |(a,id)|
            Span::new(source,*a..self.entries[*id].end))).collect()
    }
}

impl<K: Kinds> std::ops::Index<&Address> for Extents<K> {
    type Output = Extent<K>;
    fn index(&self, key: &Address) -> &Extent<K> { &self.entries[self.index_of(*key)] }
}
