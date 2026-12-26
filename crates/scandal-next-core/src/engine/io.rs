//! Disjoint pinned intervals. Intervals split at demand boundaries.
//! All slices of a flight share its one backing and reservation.
use std::collections::{BTreeMap,HashMap};
use std::sync::{Arc,OnceLock};
use smallvec::SmallVec;
use crate::Bank;
use crate::seam::{Buffer, Failure, File, Kinds, Read, Reply, Route, Source, Span};
use super::{Charge, Gate, Live, Position, State, lock};
use std::sync::atomic::Ordering::Relaxed;

type Address = (Source,u64);
type Parts<K> = SmallVec<[(Arc<Backing<K>>,u64);1]>;
type Bytes<K> = Result<<K as Kinds>::Bytes,Failure<K>>;

pub(super) struct Backing<K: Kinds> {
    span: Span,
    bytes: Bytes<K>,
    _charge: Option<Arc<Charge<K>>>,
}

impl<K: Kinds> Backing<K> {
    /// Combine refunds only when the last slice is actually leaving.
    pub fn refund(retired: Vec<Arc<Self>>) {
        let mut refund: Option<Charge<K>> = None;
        for backing in retired {
            if let Some(b) = Arc::into_inner(backing)
                && let Some(mut charge) = b._charge.and_then(Arc::into_inner) {
                if let Some(total) = &mut refund {
                    total.1 += std::mem::take(&mut charge.1);
                } else { refund = Some(charge); }
            }
        }
    }
}

pub(super) enum Edge<K: Kinds> {
    Hit(Span,K::Bytes, Option<Arc<Charge<K>>>),
    Device(Span, OnceLock<Parts<K>>),
}

impl<K: Kinds> Edge<K> {
    pub fn ready(&self) -> bool {
        match self {
            Self::Hit(..) => true,
            Self::Device(_, parts) => parts.get().is_some(),
        }
    }

    pub fn bytes(&self) -> Bytes<K> {
        let Self::Device(span, parts) = self else {
            let Self::Hit(_,bytes, _charge) = self else { unreachable!() };
            return Ok(bytes.clone());
        };
        let mut at = span.bytes.start;
        let mut pieces = SmallVec::<[_;1]>::new();
        for (part,limit) in parts.get().unwrap() {
            let bytes = part.bytes.as_ref().map_err(Clone::clone)?;
            let end = span.bytes.end.min(*limit);
            let start = part.span.bytes.start;
            pieces.push(if start == at && end == part.span.bytes.end { bytes.clone() }
                else { bytes.slice((at-start) as usize..(end-start) as usize) });
            at = end;
        }
        if pieces.len() == 1 { return Ok(pieces.pop().unwrap()); }
        Ok(K::Bytes::concat(&pieces))
    }
}

pub(super) enum Status<K: Kinds> {
    Missing(File),
    Flying(Position),
    Known(Arc<Backing<K>>),
}

pub(super) struct Extent<K: Kinds> {
    pub end: u64,
    pub users: SmallVec<[Position;1]>,
    holds: usize,
    binding: u64,
    pub status: Status<K>,
}

pub(super) type Pins = Vec<Span>;

pub(super) struct Io<K: Kinds> {
    pub spans: BTreeMap<Address,Extent<K>>,
    /// Physical reads still out, grouped by the lease that parked them.
    pub flying: BTreeMap<Position,usize>,
    pub owners: u64,
    pub failed_bytes: u64,
    binding: Vec<(u64,Pins)>,
    pub issued: u64,
}

impl<K: Kinds> Default for Io<K> {
    fn default() -> Self { Self { owners: 0, failed_bytes: 0, binding: vec![], spans: BTreeMap::new(), flying: BTreeMap::new(), issued: 0 } }
}

impl<K: Kinds> Io<K> {
    fn covering(&self, key: Address) -> Option<Address> {
        self.spans.range(..=key).next_back()
            .filter(|(k,e)| k.0 == key.0 && e.end > key.1).map(|(k,_)| *k)
    }

    fn split(&mut self, key: Address) {
        let Some(prev) = self.covering(key) else { return };
        if prev == key { return; }
        let e = self.spans.get_mut(&prev).unwrap();
        let status = match &e.status {
            Status::Missing(file) => Status::Missing(file.clone()),
            Status::Flying(park) => Status::Flying(*park),
            Status::Known(b) => Status::Known(b.clone()),
        };
        let right = Extent { end: e.end, users: e.users.clone(), holds: e.holds, binding: e.binding, status };
        e.end = key.1;
        self.spans.insert(key,right);
    }

    pub fn pin(&mut self, edge: &Edge<K>, files: &HashMap<Source,File>, pins: &mut Pins) {
        let Edge::Device(span,_) = edge else { return };
        self.split((span.source,span.bytes.start));
        self.split((span.source,span.bytes.end));
        let mut at = span.bytes.start;
        while at < span.bytes.end {
            let here = (span.source,at);
            if !self.spans.contains_key(&here) {
                let end = self.spans.range(here..).next().filter(|(k,_)| k.0 == span.source)
                    .map_or(span.bytes.end, |(k,_)| k.1.min(span.bytes.end));
                self.spans.insert(here,Extent { end, users: SmallVec::new(), holds: 0, binding: 0, status: Status::Missing(files[&span.source].clone()) });
            }
            let e = self.spans.get_mut(&here).unwrap();
            e.holds += 1;
            at = e.end;
        }
        pins.push(span.clone());
        self.resolve(edge);
    }

    pub fn resolve(&self, edge: &Edge<K>) -> bool {
        let Edge::Device(span,parts) = edge else { return true };
        if parts.get().is_some() { return true; }
        let mut found = Parts::new();
        let mut at = span.bytes.start;
        while at < span.bytes.end {
            // Binding splits both endpoints and retains every boundary.
            let e = &self.spans[&(span.source,at)];
            let Status::Known(backing) = &e.status else { return false };
            if let Some((last,end)) = found.last_mut() && Arc::ptr_eq(last,backing) {
                *end = e.end;
            } else { found.push((backing.clone(),e.end)); }
            at = e.end;
        }
        parts.get_or_init(|| found);
        true
    }

    // A concurrent lease can already have received Slots or More and
    // still be looking up resident spans. Lend immutable bytes through
    // those binds. A failure has no backing and dies with its last user.
    pub fn finish(&mut self, worker: usize, retired: &mut Vec<Arc<Backing<K>>>) {
        let bit = 1u64 << worker;
        self.owners &= !bit;
        // Each set of pins belongs to the leases out when it was released.
        // A later lease reusing the worker number cannot prolong that set.
        for (owners,_) in &mut self.binding { *owners &= !bit; }
        // Older sets are subsets of newer ones. Coalescing equal neighbours
        // bounds the number of masks by the number of active workers.
        self.binding.dedup_by(|new,old| {
            if new.0 != old.0 { return false; }
            if new.1.len() > old.1.len() { std::mem::swap(&mut old.1,&mut new.1); }
            old.1.append(&mut new.1);
            true
        });
        for (_,pins) in self.binding.extract_if(..,|(owners,_)| *owners == 0) {
            for span in pins {
                let mut at = span.bytes.start;
                while at < span.bytes.end {
                    let key = (span.source,at);
                    let e = self.spans.get_mut(&key).unwrap();
                    at = e.end;
                    e.binding -= 1;
                    if e.binding == 0 && e.holds == 0 {
                        let Status::Known(b) = self.spans.remove(&key).unwrap().status else { unreachable!() };
                        retired.push(b);
                    }
                }
            }
        }
    }

    // A success can lose its last holder on either side of landing.
    fn lend(&mut self, key: Address) {
        let e = self.spans.get_mut(&key).unwrap();
        e.binding += 1;
        if self.binding.last().is_none_or(|(mask,_)| *mask != self.owners) {
            self.binding.push((self.owners,vec![]));
        }
        self.binding.last_mut().unwrap().1.push(Span::new(key.0,key.1..e.end));
    }

    pub fn release(&mut self, pins: Pins, retired: &mut Vec<Arc<Backing<K>>>) {
        for span in pins {
            let mut at = span.bytes.start;
            while at < span.bytes.end {
                let key = (span.source,at);
                let e = self.spans.get_mut(&key).unwrap();
                e.holds -= 1;
                at = e.end;
                if e.holds != 0 { continue; }
                if self.owners != 0 && matches!(&e.status,Status::Known(b) if b.bytes.is_ok()) {
                    self.lend(key);
                    continue;
                }
                if e.binding == 0 && !matches!(e.status,Status::Flying(_)) {
                    match self.spans.remove(&key).unwrap().status {
                        Status::Known(b) => {
                            if b.bytes.is_err() { self.failed_bytes -= at-key.1; }
                            retired.push(b);
                        }
                        Status::Missing(_) => {},
                        Status::Flying(_) => unreachable!(),
                    }
                }
            }
        }
    }

    pub fn cover(&self) -> Vec<Span> {
        self.spans.iter().map(|(&(source,at),e)| Span::new(source,at..e.end)).collect()
    }

    fn settle(&mut self, backing: &Arc<Backing<K>>, users: &mut SmallVec<[Position;4]>) {
        let span = &backing.span;
        // A flight may have split into several extents since issue.
        // Count it once for its region, even if the last user has left.
        let Status::Flying(park) = self.spans[&(span.source,span.bytes.start)].status else { unreachable!() };
        let left = self.flying.get_mut(&park).unwrap();
        *left -= 1;
        if *left == 0 { self.flying.remove(&park); }
        let mut at = span.bytes.start;
        while at < span.bytes.end {
            let key = (span.source,at);
            let e = self.spans.get_mut(&key).unwrap();
            assert!(matches!(e.status,Status::Flying(_)));
            at = e.end;
            users.extend(e.users.drain(..));
            if e.holds == 0 && (self.owners == 0 || backing.bytes.is_err()) {
                self.spans.remove(&key);
                continue;
            }
            if backing.bytes.is_err() { self.failed_bytes += at-key.1; }
            e.status = Status::Known(backing.clone());
            if e.holds == 0 { self.lend(key); }
        }
    }
}

impl<K: Kinds,T: Send + 'static> Route<K> for Gate<K,T> {
    fn ask(self: Arc<Self>, now: Option<u64>) -> Vec<Read<K>> {
        let mut state = self.enter();
        let State::Live(live) = &mut *state else { return vec![] };
        let reads = now.map_or_else(Vec::new,|t| self.issue(live,t));
        self.exit(live,None);
        reads
    }

    fn land(self: Arc<Self>, replies: Vec<Reply<K>>, refill: bool) -> Vec<Read<K>> {
        let now = refill.then(|| replies.last().unwrap().now);
        let mut landed = Vec::with_capacity(replies.len());
        let mut state = self.enter();
        let mut refund = 0;
        let mut users = SmallVec::new();
        for reply in replies {
            let n = reply.span.len() as usize;
            let charge = if reply.result.is_ok() {
                self.config.link.land(n as u64,reply.issued,reply.now);
                Some(Arc::new(Charge(self.bank.clone(),n)))
            } else { refund += n; None };
            landed.push(Arc::new(Backing { span: reply.span, bytes: reply.result, _charge: charge }));
        }
        if let State::Live(live) = &mut *state {
            let flying = live.io.flying.len();
            for b in &landed { live.io.settle(b,&mut users); }
            if let Some(t) = now { live.rates.landed(t,flying-live.io.flying.len()); }
            users.sort_unstable();
            users.dedup();
            let before = live.ready.len();
            for pos in users { live.resume(pos); }
            self.wakes.fetch_add((live.ready.len()-before) as u64,Relaxed);
            self.exit(live,None);
        }
        // Register any newly eligible issuer before freeing capacity.
        // The device itself may consume that turn, with no worker wake.
        let count = {
            let mut bank = lock(&self.bank);
            bank.give(refund);
            bank.landed(landed.len())
        };
        drop(state);
        drop(landed);
        Bank::refill(&self.bank,count,now)
    }
}

impl<K: Kinds,T> Live<K,T> {
    pub fn park(&mut self, mut job: Box<super::Job<K,T>>) {
        let pos = job.pos();
        if job.enabled(&self.shared,&self.io) {
            self.ready.insert(pos,job);
        } else {
            job.watch(&mut self.io,&mut self.shared,true);
            let queue = if job.reads.is_empty() { &mut self.blocked } else { &mut self.parked };
            queue.insert(pos,job);
        }
    }

    fn remove_wait(&mut self,pos: Position) -> Option<Box<super::Job<K,T>>> {
        let mut job = self.parked.remove(&pos).or_else(|| self.blocked.remove(&pos))?;
        job.watch(&mut self.io,&mut self.shared,false);
        Some(job)
    }

    fn resume(&mut self,pos: Position) {
        if let Some(job) = self.parked.get(&pos).or_else(|| self.blocked.get(&pos))
            && job.enabled(&self.shared,&self.io) {
            let job = self.remove_wait(pos).unwrap();
            self.ready.insert(pos,job);
        }
    }

    pub fn refresh(&mut self, users: Vec<Position>) {
        for pos in users {
            if let Some(job) = self.remove_wait(pos) { self.park(job); }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::toy::{FILE, Toy};

    // Seed 1089. The old user closes during a peer's More, just before
    // the bytes arrive. That peer must see the same success on binding.
    #[test]
    fn landing_during_bind_survives_last_close() {
        let mut io = Io::<Toy>::default();
        let mut retired = vec![];
        let key = (FILE.source(),4);
        let span = Span::new(key.0,4..5);
        let backing = Arc::new(Backing { span: span.clone(), bytes: Ok(Arc::from([1])), _charge: None });
        io.spans.insert(key,Extent { end: 5, users: SmallVec::new(), holds: 1, binding: 0, status: Status::Flying((2,2)) });
        io.flying.insert((2,2),1);
        io.owners = 1;
        io.release(vec![span.clone()],&mut retired);
        io.settle(&backing,&mut SmallVec::new());
        let edge = Edge::Device(span,OnceLock::new());
        assert!(io.spans.contains_key(&key) && io.resolve(&edge));
        io.finish(0,&mut retired);
        assert!(io.spans.is_empty());
    }

    #[test]
    fn intermediate_lease_return_leaves_the_whole_pin_set_untouched() {
        let source = FILE.source();
        let mut io = Io::<Toy>::default();
        let mut retired = vec![];
        let span = Span::new(source,0..4);
        let bytes = Arc::new(Backing { span: span.clone(), bytes: Ok(Arc::from([0;4])), _charge: None });
        io.spans.insert((source,0),Extent { end: 4, users: SmallVec::new(), holds: 1, binding: 0, status: Status::Known(bytes) });
        io.owners = 0b11;
        io.release(vec![span],&mut retired);
        let before = io.spans[&(source,0)].binding;
        io.finish(0,&mut retired);
        assert_eq!(io.spans[&(source,0)].binding,before, "only the last borrower should edit the extent");

        // A new lease asks for a subrange before the last borrower returns.
        io.owners |= 1;
        let mut pins = vec![];
        io.pin(&Edge::Device(Span::new(source,1..3),OnceLock::new()),&HashMap::new(),&mut pins);
        io.release(pins,&mut retired);
        io.owners |= 0b100;
        let mut pins = vec![];
        io.pin(&Edge::Device(Span::new(source,1..3),OnceLock::new()),&HashMap::new(),&mut pins);
        io.release(pins,&mut retired);
        io.finish(2,&mut retired);
        assert_eq!(io.binding.len(),2, "equal borrower sets should share a mask");
        io.finish(1,&mut retired);
        assert_eq!(io.cover(),[Span::new(source,1..3)]);
        io.finish(0,&mut retired);
        assert!(io.spans.is_empty());
        assert_eq!(retired.len(),3);
    }
}
