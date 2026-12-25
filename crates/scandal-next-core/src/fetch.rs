//! One I/O worker owns the disjoint extents. Pass packets in and drain answers
//! out before calling scopes. No lookup or lock on a decoder's path.
mod flight;
mod issue;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Range;
use std::sync::Arc;

use crate::{Budget, Counted, Link, ScanId, Teller};
use crate::seam::{Buffer, Failure, Kinds, Read, Source};
pub use flight::Flight;
use flight::Returns;

/// A weak address. Cloning a waiter must never keep its scope alive.
pub trait Waiter: Clone + Send {
    fn live(&self) -> bool;
}

struct Request<W> {
    waiter: W,
    row: u64,
    bytes: Range<u64>,
    missing: usize,
}

struct Extent<B> {
    end: u64,
    data: Option<B>,
    // Request numbers remain pins after delivery. Failure removes the number
    // from requests, so a late sibling cannot complete it a second time.
    first: Option<usize>,
    users: Vec<usize>,
}

struct Object<B> {
    source: Source,
    map: BTreeMap<u64, Extent<B>>,
}

#[derive(Clone)]
struct Hole {
    object: usize,
    bytes: Range<u64>,
    id: usize,
}

type Answer<K, W> = (W, Result<<K as Kinds>::Bytes, Failure<K>>);

pub struct Reads<K: Kinds, W: Waiter> {
    returns: Arc<Returns>,
    numbers: HashMap<Source, usize>,
    objects: Vec<Object<K::Bytes>>,
    free: Vec<usize>,
    requests: Vec<Option<Request<W>>>,
    holes: Vec<Hole>,
    ready: VecDeque<Answer<K,W>>,
    link: Link,
    elapsed: u128,
    samples: u64,
    gaps: u64,
    resident: usize,
}

impl<K: Kinds, W: Waiter> Reads<K,W> {
    pub fn new(bank: Budget, scan: ScanId, link: Link) -> Self {
        Self {
            returns: Arc::new(Returns::new(bank, scan)),
            numbers: HashMap::new(), objects: vec![], free: vec![],
            requests: vec![], holes: vec![], ready: VecDeque::new(),
            link, elapsed: 0, samples: 0, gaps: 0, resident: 0,
        }
    }

    pub fn link(&self) -> Link { self.link }
    pub fn mean_ns(&self) -> u64 {
        if self.samples == 0 { self.link.latency_ns }
        else { (self.elapsed / self.samples as u128) as u64 }
    }
    pub fn gap_bytes(&self) -> u64 { self.gaps }
    pub fn refused(&self) -> bool { !self.holes.is_empty() }

    pub fn ready(&mut self) -> impl Iterator<Item=Answer<K,W>> + '_ {
        self.drain_drops();
        std::iter::from_fn(|| self.ready.pop_front()).filter(|(w,_)| w.live())
    }

    pub fn land(&mut self, flight: Flight, bytes: Result<K::Bytes,K::Error>, now_ns: u64) {
        let read = flight.finish(&self.returns);
        let ns = now_ns.saturating_sub(read.issued_ns);
        self.elapsed += ns as u128;
        self.samples += 1;
        let result = match bytes {
            Ok(b) if b.len() as u64 == read.span.len() => {
                self.link.observe(read.span.len(), ns);
                Ok(b)
            }
            Ok(_) => Err(Failure::Short(read.span.clone())),
            Err(e) => Err(Failure::Format(e)),
        };
        self.settle(read, result);
    }

    fn drain_drops(&mut self) {
        for read in self.returns.take() {
            let error = Failure::Dropped(read.span.clone());
            self.settle(read, Err(error));
        }
    }

    fn settle(&mut self, read: Read, result: Result<K::Bytes,Failure<K>>) {
        let size = read.span.len() as usize;
        if !matches!(result, Err(Failure::Dropped(_))) {
            let mut bank = self.returns.bank.lock().counted().unwrap();
            bank.account(self.returns.scan).landed(&mut vec![]);
            if result.is_err() { bank.give(size, &mut vec![]); }
        }
        let object = read.ticket as usize;
        let map = &mut self.objects[object].map;
        let at = read.span.bytes.start;
        match result {
            Err(e) => {
                let extent = map.remove(&at).unwrap();
                for id in extent.first.into_iter().chain(extent.users) {
                    if let Some(q) = self.requests[id].take() && q.waiter.live() {
                        self.ready.push_back((q.waiter, Err(e.clone())));
                    }
                }
            }
            Ok(data) => {
                self.resident += size;
                let extent = map.get_mut(&at).unwrap();
                extent.data = Some(data);
                let mut crossed = vec![];
                for &id in extent.first.iter().chain(&extent.users) {
                    if let Some(q) = self.requests[id].as_mut() {
                        q.missing -= 1;
                        if q.missing == 0 && q.waiter.live() {
                            if q.bytes.start >= at && q.bytes.end <= extent.end {
                                let lo = (q.bytes.start-at) as usize;
                                let hi = (q.bytes.end-at) as usize;
                                let slice = extent.data.as_ref().unwrap().slice(lo..hi);
                                self.ready.push_back((q.waiter.clone(), Ok(slice)));
                            } else {
                                crossed.push(id);
                            }
                        }
                    }
                }
                for id in crossed { self.complete(object, id); }
            }
        }
    }

    fn complete(&mut self, object: usize, id: usize) {
        let q = self.requests[id].as_ref().unwrap();
        if !q.waiter.live() { return; }
        let map = &self.objects[object].map;
        let r = &q.bytes;
        let (&start, _) = map.range(..=r.start).next_back().unwrap();
        let mut parts = map.range(start..r.end).map(|(&at, e)| {
            let lo = (r.start.max(at) - at) as usize;
            let hi = (r.end.min(e.end) - at) as usize;
            e.data.as_ref().unwrap().slice(lo..hi)
        });
        let first = parts.next().unwrap();
        let bytes = if let Some(second) = parts.next() {
            let mut all = vec![first, second];
            all.extend(parts);
            K::Bytes::concat(&all)
        } else { first };
        self.ready.push_back((q.waiter.clone(), Ok(bytes)));
    }

    /// Reclaim idle backings before borrowing. Also useful when other work
    /// needs credit. Flights stay indexed even if every user has left.
    pub fn evict(&mut self) -> usize {
        // Recycle indices only after all extent edges have been swept.
        self.free.clear();
        for (id, q) in self.requests.iter_mut().enumerate() {
            if q.as_ref().is_none_or(|r| !r.waiter.live()) {
                *q = None;
                self.free.push(id);
            }
        }
        self.ready.retain(|(w,_)| w.live());
        self.holes.retain(|h| self.requests[h.id].is_some());
        let mut freed = 0;
        for object in &mut self.objects {
            object.map.retain(|&start, e| {
                e.users.retain(|id| self.requests[*id].is_some());
                e.first = e.first.filter(|&id| self.requests[id].is_some());
                if e.data.is_some() && e.first.is_none() && e.users.is_empty() {
                    freed += (e.end-start) as usize;
                    return false;
                }
                true
            });
        }
        self.resident -= freed;
        if freed != 0 {
            self.returns.bank.lock().counted().unwrap().give(freed, &mut vec![]);
        }
        freed
    }
}

impl<K: Kinds, W: Waiter> Drop for Reads<K,W> {
    fn drop(&mut self) {
        self.returns.bank.lock().counted().unwrap().give(self.resident, &mut vec![]);
    }
}
