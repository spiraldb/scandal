//! A pin keeps its first index until release. Splitting a range always
//! leaves its left half in place. Only offset/index pairs move on insert.
use rustc_hash::FxHashMap;
use slab::Slab;
use std::sync::Arc;

#[derive(Clone,Default)]
pub(super) struct Paid(pub(super) Arc<FxHashMap<Source,Arc<Ranges>>>);

impl Paid {
    pub fn source(&mut self, source:Source) -> &mut Ranges {
        Arc::make_mut(Arc::make_mut(&mut self.0).entry(source).or_default())
    }

    pub fn overlaps(&self, ask:&Span, out:&mut Vec<Span>) {
        let Some(ranges) = self.0.get(&ask.source) else { return };
        let i = ranges.partition_point(|r| r.2 <= ask.bytes.start);
        for &(start,_,end,paid) in &ranges[i..] {
            if start >= ask.bytes.end { break }
            if paid { out.push(Span::new(ask.source,start..end)); }
        }
    }
}
use smallvec::SmallVec;
use crate::seam::{Kinds,Source,Span};
use super::io::{Address,Extent};

// Closing a leading region should cost only its own offsets. Reuse
// vacated space on prepend, and compact once half the vector is dead.
#[derive(Default)]
pub(super) struct Ranges {
    offsets: SmallVec<[(u64,usize,u64,bool);2]>,
    first: usize,
}

impl Clone for Ranges {
    fn clone(&self) -> Self {
        // The first writer after publication usually adds another pin.
        let mut offsets = SmallVec::with_capacity(self.len()+1);
        offsets.extend_from_slice(self);
        Self { offsets, first:0 }
    }
}

impl std::ops::Deref for Ranges {
    type Target = [(u64,usize,u64,bool)];
    fn deref(&self) -> &Self::Target { &self.offsets[self.first..] }
}

impl Ranges {
    pub fn split(&mut self, i:usize, at:u64, right:usize) {
        let end = std::mem::replace(&mut self.offsets[self.first+i-1].2,at);
        self.insert(i,(at,right,end,self[i-1].3));
    }

    // Unissued offers are absent from the price until a demand
    // claims them or the device accepts them.
    pub fn pay(&mut self, i:usize) {
        self.offsets[self.first+i].3 = true;
    }

    pub fn insert(&mut self, index: usize, pair: (u64,usize,u64,bool)) {
        if index == 0 && self.first != 0 {
            self.first -= 1;
            self.offsets[self.first] = pair;
        } else if index == self.len() {
            self.offsets.push(pair);
        } else {
            self.offsets.insert(self.first+index,pair);
        }
    }

    fn remove(&mut self, index: usize) -> (u64,usize,u64,bool) {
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
    pub by_source: Paid,
    pub entries: Slab<Extent<K>>,
}

impl<K: Kinds> Extents<K> {
    pub fn new() -> Self { Self { by_source: Paid::default(), entries: Slab::new() } }

    #[inline]
    pub fn index_of(&self, (source,at): Address) -> usize {
        let v = &self.by_source.0[&source];
        let i = v.partition_point(|(a,..)| *a < at);
        debug_assert_eq!(v[i].0,at);
        v[i].1
    }

    pub fn get_mut(&mut self, key: &Address) -> &mut Extent<K> {
        let i = self.index_of(*key);
        &mut self.entries[i]
    }

    pub fn occupied(&self, source: Source, from: u64, to: u64) -> bool {
        let v = &self.by_source.0[&source];
        let i = v.partition_point(|(a,..)| *a < from);
        v.get(i).is_some_and(|(a,..)| *a < to)
    }

    pub fn remove(&mut self, (source,at): &Address) -> Extent<K> {
        let sources = Arc::make_mut(&mut self.by_source.0);
        let v = Arc::make_mut(sources.get_mut(source).unwrap());
        let i = v.partition_point(|(a,..)| a < at);
        let (start,id,..) = v.remove(i);
        assert_eq!(start,*at);
        if v.is_empty() { sources.remove(source); }
        self.entries.remove(id)
    }

    // The planner sees immutable boundaries and never follows slab
    // indices. Only a change of membership or a split copies offsets.
    pub fn publish(&self) -> Paid { self.by_source.clone() }

    #[cfg(test)]
    pub fn cover(&self) -> Vec<Span> {
        self.by_source.0.iter().flat_map(|(&source,v)| v.iter().map(move |(a,id,..)|
            Span::new(source,*a..self.entries[*id].end))).collect()
    }
}

impl<K: Kinds> std::ops::Index<&Address> for Extents<K> {
    type Output = Extent<K>;
    fn index(&self, key: &Address) -> &Extent<K> { &self.entries[self.index_of(*key)] }
}
