//! What is wanted stays as it was asked for until the host can start a read. Only then are
//! neighbours joined, across all the columns of the last stretch, and one read is formed.
use super::*;
use scandal_next_core::seam::Buffer;
use scandal_next_core::work::Resume;
use std::collections::{BTreeMap, btree_map::Entry};
use std::sync::Weak;

pub(super) type Args = Vec<(Address, Input<VortexResult<Bytes>, Op>)>;

#[derive(Default)]
pub(super) struct Wants {
    queue: Mutex<Queue>,
    pub bytes: AtomicU64,
    pub count: AtomicUsize,
}
#[derive(Default)]
struct Queue {
    pending: BTreeMap<Address, Vec<Piece>>,
    subscriptions: Vec<Piece>,
}
/// Neither the queue nor a reader keeps an input alive.
type Instance = (Address, Piece);
type Piece = Weak<Slot<VortexResult<Bytes>, Resume<Op>>>;

pub(super) fn fetch(
    d: &Scheduler,
    from: u64,
    after: &scandal_next_core::work::Await<'_, Op, Seat, ScanTypes>,
    wants: &mut Args,
    op: Option<Op>,
    i: usize,
    args: &Args,
) {
    if from >= d.until.load(Acquire) {
        return;
    }
    after.after(op, i, from, args, wants);
    // Rank may have passed while we joined an existing maker.
    let end = d.until.load(Acquire);
    if from >= end {
        for (_, slot) in args {
            slot.prune(end, true);
        }
    }
}

pub(super) fn bytes(args: &Args, span: &Address) -> Option<VortexResult<ByteBuffer>> {
    args.iter()
        .find(|(s, ..)| s == span)?
        .1
        .get()
        .map(|b| b.clone().map(|b| b.0))
}

/// One read under way. The host has it, and only it can settle it.
pub(crate) struct Flight {
    scheduler: Weak<Scheduler>,
    records: Arc<Records>,
    pieces: Vec<Instance>,
    credit: Charge,
    span: Span,
    start: u64,
}

// The physical backing owns the entire bill, including gaps. A slice
// retained by a parser or a host can outlive the scan that read it.
struct Paid {
    data: ByteBuffer,
    _credit: Charge,
}
impl AsRef<[u8]> for Paid {
    fn as_ref(&self) -> &[u8] {
        self.data.as_slice()
    }
}

impl Flight {
    pub fn span(&self) -> Span {
        self.span
    }
    pub fn object(&self) -> Option<&Object> {
        match &self.pieces.first()?.0.source {
            scope::Source::Named(name) => Some(name),
            _ => None,
        }
    }

    pub fn land(self, now: u64, result: VortexResult<ByteBuffer>, keep: impl FnOnce(&ByteBuffer)) {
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
            Ok(b) => {
                let alignment = b.alignment();
                let paid = Paid {
                    _credit: credit,
                    data: b,
                };
                Bytes(ByteBuffer::from_bytes_aligned(
                    bytes::Bytes::from_owner(paid),
                    alignment,
                ))
            }
            Err(e) => {
                // A transport failure follows the same path as a parse failure.
                // Each consumer knows whether it can proceed without this input.
                for (_, piece) in pieces {
                    if let Some(slot) = piece.upgrade() {
                        slot.land(Err(e.clone()), Resume::landed);
                    }
                }
                return d.settle();
            }
        };
        keep(&bytes.0);
        d.link.land(n, start, now);
        d.landed.fetch_add(1, Relaxed);
        for (addr, piece) in pieces {
            let s = addr.span;
            let Some(slot) = piece.upgrade() else {
                continue;
            };
            let at = (s.offset - span.offset) as usize;
            slot.land(Ok(bytes.slice(at..at + s.len as usize)), Resume::landed);
        }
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
        d.add(false, self.pieces.into_iter());
        d.settle()
    }
}

impl Scheduler {
    fn add(&self, first: bool, args: impl Iterator<Item = Instance>) {
        let mut queue = self.wants.queue.lock();
        let end = self.until.load(Acquire);
        let track = first && self.prefix && end == u64::MAX;
        if track && queue.subscriptions.len() == queue.subscriptions.capacity() {
            queue
                .subscriptions
                .retain(|p| p.upgrade().is_some_and(|s| s.get().is_none()));
        }
        let mut added = 0;
        for (key, piece) in args {
            if end != u64::MAX && !piece.upgrade().is_some_and(|s| s.prune(end, false)) {
                continue;
            }
            if track {
                queue.subscriptions.push(piece.clone())
            }
            added += u64::from(key.span.len);
            queue.pending.entry(key).or_default().push(piece);
        }
        self.blocked.store(false, Release);
        self.wants.bytes.fetch_add(added, AcqRel);
        self.wants.count.store(queue.pending.len(), Release);
    }

    pub(super) fn cut(&self, end: u64) {
        let mut queue = self.wants.queue.lock();
        self.until.store(end, Release);
        for piece in queue.subscriptions.drain(..) {
            if let Some(slot) = piece.upgrade() {
                slot.prune(end, true);
            }
        }
        let mut bytes = 0;
        queue.pending.retain(|key, pieces| {
            pieces.retain(|piece| piece.upgrade().is_some_and(|s| s.prune(end, false)));
            bytes += pieces.len() as u64 * u64::from(key.span.len);
            !pieces.is_empty()
        });
        self.records.withdrawn.fetch_add(
            (self.wants.count.load(Acquire) - queue.pending.len()) as u64,
            Relaxed,
        );
        self.wants.bytes.store(bytes, Release);
        self.wants.count.store(queue.pending.len(), Release);
    }

    pub(super) fn offer(&self, args: Args) {
        // Joining an existing maker can make its read urgent. Recheck
        // once after the whole turn. New wants already do this in add.
        if args.is_empty() {
            if self.wants.count.load(Acquire) > 0 {
                self.promoted()
            }
            return;
        }
        if let Some((addr, ..)) = args
            .iter()
            .find(|(s, ..)| matches!(s.source, scope::Source::Missing(_)))
        {
            self.scan.fail(Failure::Format(vortex_err!(
                "object {} is listed by no node",
                addr.span.object
            )));
            return;
        }
        self.add(
            true,
            args.into_iter()
                .map(|(addr, slot)| (addr, Arc::downgrade(&slot))),
        );
        self.changed()
    }

    fn settle(&self) {
        self.link.settle();
        // A landing can admit queued work even if no slot completes a turn.
        if !self.front.is_empty() && self.need() > self.wants.count.load(Acquire) {
            self.scan.nudge()
        }
        self.changed()
    }

    // An invitation only. Only the pull can price a physical read.
    pub(super) fn more(&self) -> usize {
        let count = self.wants.count.load(Acquire);
        if count == 0 || self.blocked.load(Acquire) || self.scan.ended() {
            return 0;
        }
        // With an exact selection and no remaining way to drop rows,
        // every queued read is demand. Waiting for samples before filling
        // the link costs an extra round trip even for a single request.
        if self.program.query.rows.is_some()
            && self.program.query.conditions.is_empty()
            && !self.speculative
        {
            let flying = self.link.flying();
            if flying != 0 && self.records.flying.load(Relaxed) >= self.memory.available() {
                return 0;
            }
            return count.min(self.reads.saturating_sub(flying));
        }
        count.min(self.need())
    }

    /// After anything that `more` looks at.
    pub(super) fn changed(&self) {
        self.ask.changed(|| self.more())
    }

    /// The host can start a read now, and has one more to come if it was told of several.
    pub(super) fn next_read(self: &Arc<Self>, now: u64) -> Option<Flight> {
        loop {
            let flight = self.form(now);
            if flight.is_some() {
                return flight;
            }
            if self.ask.arm(|| self.more()) == 0 {
                return None;
            }
        }
    }

    pub(super) fn gap(&self) -> u64 {
        self.link
            .gap()
            .max((self.movement.load(Relaxed) as f64 * self.link.drain() as f64 / 1e9) as u64)
    }

    // 6. Only a pull takes spans, in object and offset order, discarding those past the limit.
    fn form(self: &Arc<Self>, now: u64) -> Option<Flight> {
        if self.more() == 0 {
            return None;
        }
        // A scattered request can name many individual records. Price
        // the missing bytes against a request at the host's read depth.
        let scatter = self.program.query.rows.is_some();
        let gap = if scatter {
            // Same credit rule as the direct driver. One copy in flight
            // and one decoded. Only the spare bytes can pay for gaps.
            let pending = self.wants.bytes.load(Relaxed) as usize;
            let spare = self.memory.available().saturating_sub(pending.saturating_mul(2));
            let per_gap = spare / self.wants.count.load(Relaxed).max(1);
            self.link.scatter_gap(self.reads).min(per_gap as u64)
        } else {
            self.gap()
        };
        let mut queue = self.wants.queue.lock();
        // Others may have taken what was left, or the last flight.
        if self.more() == 0 {
            return None;
        }
        // With room for the queue, preserve physical order. Under
        // pressure look through it for a dependency of the first delivery.
        while queue
            .pending
            .first_key_value()
            .is_some_and(|(_, v)| v.iter().all(|p| p.strong_count() == 0))
        {
            let (addr, slots) = queue.pending.pop_first().unwrap();
            self.wants
                .bytes
                .fetch_sub(slots.len() as u64 * u64::from(addr.span.len), AcqRel);
        }
        self.wants.count.store(queue.pending.len(), Release);
        let first = queue.pending.first_key_value()?.0;
        let mut seed = first;
        let path = self.history.lock();
        let room = self.memory.available();
        let mut required = false;
        if self.heap() || self.wants.bytes.load(Acquire) >= room as u64 {
            if let Some((key, _)) = queue.pending.iter().find(|(_, slots)| {
                slots.iter().any(|p| {
                    p.upgrade().is_some_and(|s| {
                        s.any_waiter(|u| {
                            u.waiting()
                                .is_some_and(|&(op, i)| self.urgent(&path, op, i))
                        })
                    })
                })
            }) {
                seed = key;
                required = true;
            } else if let Some((key, _)) = queue.pending.iter().find(|(k, v)| {
                k.span.len as usize <= room && v.iter().any(|p| p.strong_count() != 0)
            }) {
                seed = key;
            }
        }
        let size = seed.span.len as usize;
        // Keep room to decode what is flying. Never split a declared input.
        let cap = if scatter {
            let spare = room.saturating_sub(self.records.flying.load(Relaxed));
            (spare / 2).max(size).min(u32::MAX as usize) as u64
        } else {
            u32::MAX as u64
        };
        let Some(mut credit) = self.memory.take(size, required, &self.wake, || {
            self.blocked.store(true, Release)
        }) else {
            // Another scan spent what we saw between selection and issue.
            // Re-select under pressure before sleeping on an ordinary miss.
            if !required && size <= room {
                self.blocked.store(false, Release)
            }
            return None;
        };
        drop(path);
        let physical = seed == first;
        let seed = seed.clone();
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
            let useful = next.get().iter().any(|p| p.strong_count() != 0);
            if useful
                && (next.key().source != seed.source
                    || to - run.start > cap
                    || from.saturating_sub(run.end) > if scatter { gap } else { gap.min(span.len.into()) }
                    || !credit.extend(to.saturating_sub(run.end) as usize))
            {
                break;
            }
            let (address, slots) = next.remove_entry();
            bytes += slots.len() as u64 * u64::from(span.len);
            if !useful {
                continue;
            }
            if !pieces.is_empty() && from < run.end {
                self.records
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

        // Under way before it is no longer wanted.
        let len = run.end - run.start;
        self.wants.count.store(queue.pending.len(), Release);
        self.wants.bytes.fetch_sub(bytes, AcqRel);
        if pieces.is_empty() {
            return None;
        }
        self.link.issue();
        self.records.issue(len, bridged);
        self.records.flying.fetch_add(len as usize, Relaxed);
        let span = Span {
            object: seed.span.object,
            offset: run.start,
            len: len as u32,
        };
        Some(Flight {
            scheduler: Arc::downgrade(self),
            records: self.records.clone(),
            pieces,
            credit,
            span,
            start: now,
        })
    }
}
