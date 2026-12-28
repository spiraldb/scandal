//! Subscription, pulling and landing. Only a pull chooses a physical extent.
mod ahead;
mod live;
use crate::decode::scope::{self, Address, Args};
use crate::plan::{Object, Span};
use crate::seam::Bytes;
use parking_lot::Mutex;
use scandal_next_core::Link;
use scandal_next_core::work::{Ask, Charge, Memory, Slot};
use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::*};
use std::sync::{Arc, Weak};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

#[derive(Default)]
pub(crate) struct Traffic {
    /// Reads and bytes of the scan, for the host's metrics.
    pub issued: [AtomicU64; 3],
    pub flying: AtomicUsize,
    pub overlap: AtomicU64,
    pub withdrawn: AtomicU64,
    pub abandoned: AtomicU64,
    handling_ns: AtomicU64,
    pieces: AtomicU64,
}
impl Traffic {
    pub fn handled(&self, ns: u64, pieces: usize) {
        self.handling_ns.fetch_add(ns, Relaxed);
        self.pieces.fetch_add(pieces as u64, Relaxed);
    }

    // The measured flight cost is shared by its logical inputs.
    pub fn piece_ns(&self) -> f64 {
        self.handling_ns.load(Relaxed) as f64 / self.pieces.load(Relaxed).max(1) as f64
    }

    pub(crate) fn snapshot(&self) -> crate::scan::Stats {
        let [reads, bytes_read, bytes_bridged] = self.issued.each_ref().map(|n| n.load(Relaxed));
        crate::scan::Stats {
            reads,
            bytes_read,
            bytes_bridged,
            bytes_in_flight: self.flying.load(Relaxed),
            bytes_overlapping: self.overlap.load(Relaxed),
            needs_withdrawn: self.withdrawn.load(Relaxed),
            bytes_abandoned: self.abandoned.load(Relaxed),
            ..Default::default()
        }
    }
    pub(super) fn issue(&self, bytes: u64, bridged: u64) {
        if bridged > 0 {
            self.issued[2].fetch_add(bridged, Relaxed);
        }
        self.issued[1].fetch_add(bytes, Relaxed);
        self.issued[0].fetch_add(1, Relaxed);
    }
}

pub(crate) struct Reads<W> {
    pub memory: Arc<Memory>,
    pub wake: Arc<dyn Fn() + Send + Sync>,
    pub link: Arc<Link>,
    pub ask: Ask,
    pub traffic: Arc<Traffic>,
    pub count: AtomicUsize,
    pub bytes: AtomicU64,
    pub blocked: AtomicBool,
    ready: AtomicBool,
    deferred: AtomicBool,
    pub landed: AtomicU64,
    live: Arc<Mutex<live::Index>>,
    queue: Mutex<Queue<W>>,
}

struct Queue<W> {
    pending: BTreeMap<Address, (u64, Vec<Piece<W>>)>,
    order: BTreeSet<(u64, Address)>,
    ahead: ahead::Ahead<W>,
    subscriptions: Vec<Piece<W>>,
}
type Piece<W> = Weak<Slot<VortexResult<Bytes>, W>>;
type Instance<W> = (Address, Piece<W>);

impl<W> Queue<W> {
    fn push(&mut self, at: u64, key: Address, piece: Piece<W>) {
        let entry = self.pending.entry(key.clone()).or_insert_with(|| {
            self.order.insert((at, key.clone()));
            (at, vec![])
        });
        if at < entry.0 {
            self.order.remove(&(entry.0, key.clone()));
            self.order.insert((at, key));
            entry.0 = at;
        }
        entry.1.push(piece);
    }
    fn remove(&mut self, key: &Address) -> Vec<Piece<W>> {
        let (at, slots) = self.pending.remove(key).unwrap();
        self.order.remove(&(at, key.clone()));
        slots
    }
}

impl<W> Reads<W> {
    pub(crate) fn available(&self) -> usize {
        // Even when a request was refused credit, the last landing
        // must let the next real dependency reach the borrower.
        if self.deferred.load(Acquire) && self.traffic.flying.load(Acquire) == 0 {
            return self.count.load(Acquire).max(1);
        }
        if self.blocked.load(Acquire) {
            return 0;
        }
        self.count.load(Acquire).max(usize::from(self.ready.load(Acquire)))
    }

    pub fn new(
        memory: Arc<Memory>,
        wake: Arc<dyn Fn() + Send + Sync>,
        link: Arc<Link>,
        reader: Arc<dyn Fn() + Send + Sync>,
        traffic: Arc<Traffic>,
    ) -> Self {
        Self {
            memory,
            wake,
            link,
            traffic,
            ask: Ask::new(move || reader()),
            count: Default::default(),
            bytes: Default::default(),
            blocked: Default::default(),
            ready: Default::default(),
            deferred: Default::default(),
            landed: Default::default(),
            live: Arc::default(),
            queue: Mutex::new(Queue {
                pending: BTreeMap::new(),
                order: Default::default(),
                ahead: Default::default(),
                subscriptions: vec![],
            }),
        }
    }

    pub(crate) fn outstanding(&self) -> u64 {
        self.bytes.load(Relaxed) + self.traffic.flying.load(Relaxed) as u64
    }

    /// This pull shares a trip with the reads already under way. A host
    /// ceiling can be unbounded and says nothing about that overlap.
    pub fn pull_gap(&self) -> u64 {
        self.link.scatter_gap(self.link.flying().saturating_add(1))
    }

    pub fn scatter_gap(&self, growth: (u64, u64)) -> u64 {
        // A skipped gap also competes with the remaining payload and
        // its decode. Share only the spare space among pending keys.
        let pending = self.bytes.load(Relaxed) as usize;
        let (read, made) = growth;
        // Before the first decode, reserve the pending payload itself.
        let decoded = (pending as u128 * u128::from(made))
            .checked_div(u128::from(read))
            .and_then(|b| usize::try_from(b).ok())
            .unwrap_or(pending);
        let spare = self
            .memory
            .available()
            .saturating_sub(pending.saturating_add(decoded));
        let gap = spare / self.count.load(Relaxed).max(1);
        self.pull_gap().min(gap as u64)
    }

    pub fn retain(
        &self,
        mark: impl FnOnce(),
        mut keep: impl FnMut(&Slot<VortexResult<Bytes>, W>, bool) -> bool,
    ) {
        let mut queue = self.queue.lock();
        mark();
        for piece in queue.subscriptions.drain(..) {
            if let Some(slot) = piece.upgrade() {
                keep(&slot, true);
            }
        }
        let mut bytes = 0;
        queue.ahead.retain(&mut keep);
        self.deferred.store(queue.ahead.required(), Release);
        self.ready.store(queue.ahead.any(), Release);
        let queue = &mut *queue;
        queue.pending.retain(|key, (at, pieces)| {
            pieces.retain(|piece| piece.upgrade().is_some_and(|s| keep(&s, false)));
            bytes += pieces.len() as u64 * u64::from(key.span.len);
            if pieces.is_empty() {
                queue.order.remove(&(*at, key.clone()));
            }
            !pieces.is_empty()
        });
        self.traffic.withdrawn.fetch_add(
            (self.count.load(Acquire) - queue.pending.len()) as u64,
            Relaxed,
        );
        self.bytes.store(bytes, Release);
        self.count.store(queue.pending.len(), Release);
    }
}

/// Record refinements can have one argument per selected lane. Build
/// the index once per attempt, including after a second input wave.
pub(crate) fn indexed<W>(args: &Args<W>) -> impl Fn(&Address) -> Option<VortexResult<Bytes>> + '_ {
    let index: rustc_hash::FxHashMap<_, _> = args.iter().map(|(a, slot)| (a, slot)).collect();
    move |a| index.get(a)?.get().cloned()
}

pub(crate) fn bytes<W>(args: &Args<W>, span: &Address) -> Option<VortexResult<Bytes>> {
    args.iter().find(|(s, ..)| s == span)?.1.get().cloned()
}

/// One read under way. The host has it, and only it can settle it.
pub(crate) struct Flight<D: Driver> {
    scheduler: Weak<D>,
    records: Arc<Traffic>,
    pieces: Vec<Instance<D::User>>,
    credit: Charge,
    span: Span,
    start: u64,
}

impl<D: Driver> Flight<D> {
    #[cfg(test)]
    pub(crate) fn waiting(&self, needs: impl Fn(&D::User) -> bool) -> bool {
        self.pieces
            .iter()
            .filter_map(|(_, p)| p.upgrade())
            .any(|s| s.any_waiter(&needs))
    }

    pub fn span(&self) -> Span {
        self.span
    }
    pub fn object(&self) -> Option<&Object> {
        match &self.pieces.first()?.0.source {
            scope::Source::Named(name, _) => Some(name),
            _ => None,
        }
    }

    // Keep formation off the fitted link. It consumes a processor
    // even when another transfer covers the whole wait.
    pub fn sent(&mut self, at: u64) -> (Arc<Traffic>, u64, usize) {
        let began = std::mem::replace(&mut self.start, at);
        (
            self.records.clone(),
            at.saturating_sub(began),
            self.pieces.len(),
        )
    }

    pub fn land(self, now: u64, result: VortexResult<ByteBuffer>) {
        self.records
            .flying
            .fetch_sub(self.span.len as usize, Relaxed);
        // Of a scan that has ended nothing is left but the bytes.
        let Some(d) = self.scheduler.upgrade() else {
            self.records
                .abandoned
                .fetch_add(self.span.len.into(), Relaxed);
            return;
        };
        let Self {
            pieces,
            span,
            start,
            credit,
            ..
        } = self;
        let n = u64::from(span.len);
        let result = result.and_then(|b| {
            if b.len() as u64 == n {
                Ok(b)
            } else {
                Err(vortex_err!("read of {span:?} returned {} bytes", b.len()))
            }
        });
        let bytes = match result {
            Ok(b) => d.reads().paid(
                Address {
                    span,
                    ..pieces[0].0.clone()
                },
                b,
                credit,
            ),
            Err(e) => {
                // A transport failure follows the same path as a parse failure.
                // Each consumer knows whether it can proceed without this input.
                for (_, piece) in pieces {
                    if let Some(slot) = piece.upgrade() {
                        slot.land(Err(e.clone()), D::landed);
                    }
                }
                drop(credit);
                return d.settle();
            }
        };
        d.reads().link.land(n, start, now);
        d.reads().landed.fetch_add(1, Relaxed);
        // A closed shuffle has no unannounced user for a bridged gap.
        // Copy only when ordinary credit covers both allocations.
        let mut copies = d.reads().memory.empty();
        let pack = d.pack_ranges() && {
            let useful = pieces
                .iter()
                .map(|(a, _)| a.span.len as usize)
                .sum::<usize>();
            useful < bytes.0.len() && copies.extend(useful)
        };
        let share = 1. / pieces.len() as f64;
        let mut first = true;
        for (addr, piece) in pieces {
            let s = addr.span;
            let Some(slot) = piece.upgrade() else {
                continue;
            };
            if first {
                d.remember(span, &addr.source, &bytes.0);
                first = false;
            }
            let at = (s.offset - span.offset) as usize;
            let mut part = bytes.slice(at..at + s.len as usize);
            if pack {
                let copy = ByteBuffer::copy_from_aligned(part.0.as_slice(), part.0.alignment());
                part = d
                    .reads()
                    .paid(addr, copy, copies.split(s.len as usize).unwrap());
            }
            part.1 = share;
            slot.land(Ok(part), D::landed);
        }
        drop(copies);
        drop(bytes);
        d.settle()
    }

    /// The host let go of it. What it was to bring is wanted again.
    pub fn back(self) {
        self.records
            .flying
            .fetch_sub(self.span.len as usize, Relaxed);
        let Some(d) = self.scheduler.upgrade() else {
            return;
        };
        drop(self.credit);
        for (_, slot) in &self.pieces {
            if let Some(slot) = slot.upgrade() {
                slot.issued.store(0, Relaxed);
            }
        }
        d.add(false, self.pieces);
        d.settle()
    }
}

/// Delivery order and admission belong to the driver. A subscriber never has
/// to know the physical read or how many other inputs it covers.
pub(crate) trait Driver: Sized {
    type User;
    fn reads(&self) -> &Reads<Self::User>;
    fn landed(user: Self::User);
    fn more(&self) -> usize;
    fn visit(&self, _piece: &Piece<Self::User>) -> (u64, f64) { (0, 1.) }
    fn unopened(&self) -> usize { 0 }
    fn hint(_at: u64) -> Option<Self::User> { None }
    fn gap_limit(&self) -> impl Fn(&Address) -> u64;
    fn borrower(&self) -> impl Fn(&Self::User) -> bool;
    fn scattered(&self) -> bool;
    fn transfer_limit(&self) -> u64 {
        u64::MAX
    }
    fn pack_ranges(&self) -> bool {
        false
    }
    fn decode_room(&self) -> usize {
        self.reads().traffic.flying.load(Relaxed)
    }
    fn constrained(&self) -> bool {
        false
    }
    fn settled(&self) {}
    fn remember(&self, _span: Span, _source: &scope::Source, _bytes: &ByteBuffer) {}
    fn track(&self) -> bool {
        false
    }
    fn wanted(
        &self,
        _piece: &Piece<Self::User>,
        _cancelled: &mut Vec<scandal_next_core::work::Resume>,
    ) -> bool {
        true
    }

    fn add(&self, first: bool, args: impl IntoIterator<Item = Instance<Self::User>>) {
        let io = self.reads();
        let mut cancelled = vec![];
        let mut queue = io.queue.lock();
        let track = first && self.track();
        if track && queue.subscriptions.len() == queue.subscriptions.capacity() {
            queue
                .subscriptions
                .retain(|p| p.upgrade().is_some_and(|s| s.get().is_none()));
        }
        let mut added = 0;
        for (key, piece) in args {
            if !self.wanted(&piece, &mut cancelled) {
                continue;
            }
            if track {
                queue.subscriptions.push(piece.clone())
            }
            let (at, p) = self.visit(&piece);
            if first && p < 1. {
                queue.ahead.defer(at, p, (key, piece));
                io.deferred.store(true, Release);
            } else {
                added += u64::from(key.span.len);
                queue.push(at, key, piece);
            }
        }
        io.blocked.store(false, Release);
        if queue.ahead.any() {
            io.ready.store(true, Release);
        }
        io.bytes.fetch_add(added, AcqRel);
        io.count.store(queue.pending.len(), Release);
    }

    fn subscribe(&self, args: Args<Self::User>) {
        self.add(true, args.into_iter().map(|(addr, slot)| (addr, Arc::downgrade(&slot))));
        self.changed()
    }

    fn settle(&self) {
        self.reads().link.settle();
        self.settled();
        self.changed()
    }

    /// After anything that `more` looks at.
    fn changed(&self) {
        self.reads().ask.changed(|| self.more())
    }

    /// The host can start a read now, and has one more to come if it was told of several.
    fn next_read(self: &Arc<Self>, now: u64) -> Option<Flight<Self>> {
        loop {
            if self.more() != 0 {
                let flight = self.form(now);
                // Even a pull without a flight may drain dead requests,
                // reuse live bytes or block on the bank.
                self.settled();
                if flight.is_some() {
                    return flight;
                }
            }
            if self.reads().ask.arm(|| self.more()) == 0 {
                return None;
            }
        }
    }

    // Take the first visit, then extend its range in physical order.
    fn form(self: &Arc<Self>, now: u64) -> Option<Flight<Self>> {
        let mut cancelled = vec![];
        let gap = self.gap_limit();
        let mut queue = self.reads().queue.lock();
        // Others may have taken what was left, or the last flight.
        let pulls = self.more();
        if pulls == 0 {
            return None;
        }
        let io = self.reads();
        let flying = io.traffic.flying.load(Acquire) != 0;
        if queue.pending.is_empty() || !flying && queue.ahead.required() {
            let link = io.link.estimate();
            let room = !flying || (io.traffic.flying.load(Relaxed) as u64) < link.round_trip_bytes();
            io.ready.store(false, Release);
            if !room || !queue.ahead.required() && io.memory.available() == 0 {
                return None;
            }
            let (at, real, pieces) = queue.ahead.buy(link, now, flying, self.unopened())?;
            io.deferred.store(queue.ahead.required(), Release);
            io.ready.store(queue.ahead.any(), Release);
            for (key, piece) in pieces {
                if !real {
                    let Some(slot) = piece.upgrade() else { continue };
                    let mut makers = vec![];
                    slot.require(Self::hint(at).unwrap(), &mut makers, &(), Self::landed);
                    if makers.is_empty() {
                        continue;
                    }
                }
                if !self.wanted(&piece, &mut cancelled) {
                    continue;
                }
                if !real && self.track() {
                    queue.subscriptions.push(piece.clone());
                }
                io.bytes.fetch_add(u64::from(key.span.len), AcqRel);
                queue.push(at, key, piece);
            }
        }
        while queue
            .pending
            .first_key_value()
            .is_some_and(|(_, (_, v))| v.iter().all(|p| p.strong_count() == 0))
        {
            let (addr, (at, slots)) = queue.pending.pop_first().unwrap();
            queue.order.remove(&(at, addr.clone()));
            self.reads()
                .bytes
                .fetch_sub(slots.len() as u64 * u64::from(addr.span.len), AcqRel);
        }
        self.reads().count.store(queue.pending.len(), Release);
        let first = queue.pending.first_key_value()?.0;
        let mut seed = &queue.order.first()?.1;
        let urgent = self.borrower();
        let room = self.reads().memory.available();
        let mut required = false;
        if self.constrained() || self.reads().bytes.load(Acquire) >= room as u64 {
            if let Some((key, _)) = queue.pending.iter().find(|(_, (_, slots))| {
                slots
                    .iter()
                    .any(|p| p.upgrade().is_some_and(|s| s.any_waiter(&urgent)))
            }) {
                seed = key;
                required = true;
            } else if let Some((key, _)) = queue.pending.iter().find(|(k, (_, v))| {
                k.span.len as usize <= room && v.iter().any(|p| p.strong_count() != 0)
            }) {
                seed = key;
            }
        }
        // A landing can cover a need already queued. Check at the pull,
        // before borrowing, and never resume a waiter under either lock.
        let live = self.reads().live.lock();
        if let Some(bytes) = live.lend(seed) {
            let key = seed.clone();
            let slots = queue.remove(&key);
            self.reads()
                .bytes
                .fetch_sub(slots.len() as u64 * u64::from(key.span.len), AcqRel);
            self.reads().count.store(queue.pending.len(), Release);
            drop(live);
            drop(urgent);
            drop(queue);
            for slot in slots.into_iter().filter_map(|s| s.upgrade()) {
                slot.land(Ok(bytes.clone()), Self::landed);
            }
            return None;
        }
        let size = seed.span.len as usize;
        // Reserve the observed working set before bridging gaps.
        // A declared input stays indivisible at the head.
        let mut cap = u32::MAX as u64;
        // Split only to feed idle workers. Each additional request pays
        // its own latency, even when several requests can overlap.
        let io = self.reads();
        if pulls.saturating_add(io.link.flying()) > 1 {
            cap = cap.min(self.transfer_limit().max(size as u64));
        }
        if self.scattered() {
            let spare = room.saturating_sub(self.decode_room());
            cap = cap.min(spare.max(size) as u64);
        }
        let mut credit = match self.reads().memory.take(size, required, &self.reads().wake) {
            Ok(credit) => credit,
            Err(waiter) => {
                self.reads().blocked.store(required || size > room, Release);
                drop(live);
                drop(urgent);
                drop(queue);
                waiter.park();
                return None;
            }
        };
        self.reads().blocked.store(false, Release);
        drop(urgent);
        let physical = seed == first;
        let mut seed = seed.clone();
        let mut run = seed.span.offset..seed.span.offset + u64::from(seed.span.len);
        let mut pieces = vec![];
        let (mut bytes, mut bridged) = (0, 0);
        loop {
            let next = if physical {
                let Some(next) = queue.pending.first_entry() else {
                    break;
                };
                next
            } else {
                let Some((key, _)) = queue.pending.range(&seed..).next() else {
                    break;
                };
                let key = key.clone();
                let Entry::Occupied(next) = queue.pending.entry(key) else {
                    unreachable!()
                };
                next
            };
            let span = next.key().span;
            let (from, to) = (span.offset, span.offset + u64::from(span.len));
            let useful = next.get().1.iter().any(|p| p.strong_count() != 0);
            if useful
                && (next.key().source != seed.source
                    || to - run.start > cap
                    || from.saturating_sub(run.end) > gap(next.key())
                    || (!pieces.is_empty() && live.contains(next.key()))
                    || !credit.extend(to.saturating_sub(run.end) as usize))
            {
                break;
            }
            let (address, (at, slots)) = next.remove_entry();
            queue.order.remove(&(at, address.clone()));
            bytes += slots.len() as u64 * u64::from(span.len);
            if !useful {
                continue;
            }
            if !pieces.is_empty() && from < run.end {
                self.reads()
                    .traffic
                    .overlap
                    .fetch_add(to.min(run.end) - from, Relaxed);
            }
            bridged += from.saturating_sub(run.end);
            run.end = run.end.max(to);
            let mut slots = slots.into_iter();
            let first = slots.next().unwrap();
            pieces.extend(slots.map(|piece| (address.clone(), piece)));
            pieces.push((address, first));
        }

        // A visit can begin in the middle of a physical extent.
        while !physical && !pieces.is_empty() {
            let Some((key, (_, slots))) = queue.pending.range(..&seed).next_back() else {
                break;
            };
            let span = key.span;
            let end = span.offset + u64::from(span.len);
            if key.source != seed.source
                || end > run.end
                || run.end - span.offset > cap
                || run.start.saturating_sub(end) > gap(&seed)
                || slots.iter().all(|p| p.strong_count() == 0)
                || live.contains(key)
                || !credit.extend((run.start - span.offset) as usize)
            {
                break;
            }
            bridged += run.start.saturating_sub(end);
            run.start = span.offset;
            seed = key.clone();
            let slots = queue.remove(&seed);
            bytes += slots.len() as u64 * u64::from(span.len);
            pieces.extend(slots.into_iter().map(|piece| (seed.clone(), piece)));
        }
        drop(live);
        // Under way before it is no longer wanted.
        let len = run.end - run.start;
        self.reads().count.store(queue.pending.len(), Release);
        self.reads().bytes.fetch_sub(bytes, AcqRel);
        if pieces.is_empty() {
            drop(queue);
            return None;
        }
        for (_, slot) in &pieces {
            if let Some(slot) = slot.upgrade() {
                slot.issued.store(now.saturating_add(1), Relaxed);
            }
        }
        let link = io.link.estimate();
        let start = now.saturating_add(link.latency_ns);
        let start = if io.link.flying() == 0 { start } else { start.max(queue.ahead.due) };
        queue.ahead.due = start.saturating_add(link.cost_ns(len as f64, 0., 0, 0.) as u64);
        self.reads().link.issue();
        self.reads().traffic.issue(len, bridged);
        self.reads().traffic.flying.fetch_add(len as usize, Relaxed);
        let span = Span {
            object: seed.span.object,
            offset: run.start,
            len: len as u32,
        };
        Some(Flight {
            scheduler: Arc::downgrade(self),
            records: self.reads().traffic.clone(),
            pieces,
            credit,
            span,
            start: now,
        })
    }
}
