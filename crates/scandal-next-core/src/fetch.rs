//! One I/O worker owns the disjoint extents. Pass packets in and drain answers
//! out before calling scopes. No lookup or lock on a decoder's path.
mod flight;
mod issue;
mod prices;
pub use prices::Prices;
#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::ops::Range;
use std::sync::{Arc, atomic::{AtomicU32, Ordering::Relaxed}};
static NEXT: AtomicU32 = AtomicU32::new(0);

use crate::{Budget, Counted, Estimate, Link, ScanId, Teller};
use crate::seam::{Buffer, Failure, Kinds, Read, Source};

use flight::Returns;

/// A weak address. Cloning a waiter must never keep its scope alive.
pub trait Waiter: Clone + Send {
    fn live(&self) -> bool;
    fn sent(&mut self) {}
}

struct Request<W> {
    waiter: W,
    bytes: Range<u64>,
    missing: usize,
}

struct Extent<B> {
    ticket: u64,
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
    link: Arc<Link>,
    ticket: u64,
    gaps: u64,
    resident: usize,
}

impl<K: Kinds, W: Waiter> Reads<K,W> {
    pub fn new(bank: Budget, scan: ScanId, link: impl Into<Arc<Link>>) -> Self {
        Self {
            returns: Arc::new(Returns::new(bank, scan)),
            numbers: HashMap::new(), objects: vec![], free: vec![],
            requests: vec![], holes: vec![], ready: VecDeque::new(),
            link: link.into(), ticket: u64::from(NEXT.fetch_add(1, Relaxed)) << 40, gaps: 0, resident: 0,
        }
    }

    pub(crate) fn flights(&self) -> std::sync::Weak<dyn crate::seam::Guard> {
        Arc::downgrade(&self.returns) as std::sync::Weak<dyn crate::seam::Guard>
    }

    pub(crate) fn users(&self, read: &Read) -> impl Iterator<Item=&W> {
        let extent = &self.objects[self.numbers[&read.span.source]].map[&read.span.bytes.start];
        extent.first.iter().chain(&extent.users).filter_map(|&i| Some(&self.requests[i].as_ref()?.waiter))
    }

    pub fn link(&self) -> Estimate { self.link.estimate() }
    pub fn mean_ns(&self) -> u64 { self.link.mean_ns(1) }
    pub fn gap_bytes(&self) -> u64 { self.gaps }
    pub fn refused(&self) -> bool { !self.holes.is_empty() }

    pub fn ready(&mut self) -> impl Iterator<Item=Answer<K,W>> + '_ {
        self.drain_drops();
        std::iter::from_fn(|| self.ready.pop_front()).filter(|(w,_)| w.live())
    }

    pub fn land(&mut self, read: Read, bytes: Result<K::Bytes,K::Error>, now_ns: u64) {
        let object = self.numbers[&read.span.source];
        let extent = &self.objects[object].map[&read.span.bytes.start];
        assert_eq!(extent.ticket,read.ticket(),"foreign read");
        assert_eq!(extent.end,read.span.bytes.end);
        let result = match bytes {
            Ok(b) if b.len() as u64 == read.span.len() => {
                self.link.land(read.span.len(), read.issued_ns, now_ns);
                Ok(b)
            }
            Ok(_) => Err(Failure::Short(read.span.clone())),
            Err(e) => Err(Failure::Format(e)),
        };
        self.settle(object, read, result);
    }

    fn drain_drops(&mut self) {
        for read in self.returns.take() {
            let object = self.numbers[&read.span.source];
            let error = Failure::Dropped(read.span.clone());
            self.settle(object, read, Err(error));
        }
    }

    fn settle(&mut self, object: usize, read: Read, result: Result<K::Bytes,Failure<K>>) {
        let (span,_) = read.landed();
        let size = span.len() as usize;
        {
            let mut bank = self.returns.bank.lock().counted().unwrap();
            let ended = bank.ended(self.returns.scan);
            // A silent drop already returned both slot and memory.
            if !matches!(result, Err(Failure::Dropped(_))) {
                bank.account(self.returns.scan).landed(&mut vec![]);
                if ended || result.is_err() { bank.give(size, &mut vec![]); }
            }
            if ended {
                drop(bank);
                self.objects[object].map.remove(&span.bytes.start);
                return;
            }
        }
        let map = &mut self.objects[object].map;
        let at = span.bytes.start;
        match result {
            Err(e) => {
                let extent = map.remove(&at).unwrap();
                for id in extent.first.into_iter().chain(extent.users) {
                    if let Some(q) = self.requests[id].take() && q.waiter.live() {
                        self.ready.push_back((q.waiter, Err(e.clone())));
                    }
                }
                self.trim_pending();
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
                                q.waiter.sent();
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
        self.requests[id].as_mut().unwrap().waiter.sent();
    }

    // One place to retire demand, whether the last edge died with its
    // scope or another piece of the same request failed.
    fn trim_pending(&mut self) {
        if self.holes.is_empty() { return; }
        self.holes.retain(|h| self.requests[h.id].as_ref().is_some_and(|q| q.waiter.live()));
        if self.holes.is_empty() {
            self.returns.bank.lock().counted().unwrap().account(self.returns.scan).withdraw(&mut vec![]);
        }
    }

    /// Return a departed scope's interest in these extents. Never reclaim
    /// an in-flight backing or one still pinned by a different scope.
    pub fn release(&mut self, span: &crate::seam::Span) {
        let Some(&object) = self.numbers.get(&span.source) else { return };
        let map = &mut self.objects[object].map;
        let mut cursor = map.range(..=span.bytes.start).next_back().map_or(span.bytes.start,|(&s,_)| s);
        let mut freed = 0;
        while let Some((&at,e)) = map.range_mut(cursor..span.bytes.end).next() {
            cursor = e.end;
            if e.end <= span.bytes.start { continue; }
            // Walk the entire returned span in order. Only its last
            // extent can recycle the index. Other spans retire on their
            // own return, even if the same scope owned them both.
            let mut keep = |&id: &usize| {
                let Some(q) = &self.requests[id] else { return false };
                if q.bytes != span.bytes || q.waiter.live() { return true; }
                if cursor >= span.bytes.end && q.missing == 0 {
                    self.requests[id] = None;
                    self.free.push(id);
                }
                false
            };
            e.first = e.first.filter(&mut keep);
            e.users.retain(keep);
            if e.first.is_none() && e.users.is_empty() && e.data.is_some() {
                freed += (e.end-at) as usize;
                map.remove(&at);
            }
            if cursor >= span.bytes.end { break; }
        }
        if freed > 0 {
            self.resident -= freed;
            self.returns.bank.lock().counted().unwrap().give(freed,&mut vec![]);
        }
    }

    pub(crate) fn cancel(&mut self) {
        self.holes.clear();
        self.ready.clear();
        self.requests.clear();
        self.objects.clear();
        self.numbers.clear();
        self.free.clear();
        self.returns.bank.lock().counted().unwrap().give(std::mem::take(&mut self.resident),&mut vec![]);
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
        self.trim_pending();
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
            let mut bank = self.returns.bank.lock().counted().unwrap();
            bank.give(freed, &mut vec![]);
        }
        freed
    }
}

impl<K: Kinds, W: Waiter> Drop for Reads<K,W> {
    fn drop(&mut self) {
        let mut bank = self.returns.bank.lock().counted().unwrap();
        bank.account(self.returns.scan).withdraw(&mut vec![]);
        bank.give(self.resident, &mut vec![]);
    }
}
