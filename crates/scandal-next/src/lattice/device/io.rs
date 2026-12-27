//! What is wanted stays as it was asked for until the host can start a read. Only then are
//! neighbours joined, across all the columns of the last stretch, and one read is formed.
use super::*;
use scandal_next_core::seam::Buffer;
use std::collections::BTreeMap;
use std::sync::Weak;
use scandal_next_core::cursor::Resume;

pub(super) type Args = Vec<(Address, Input<Bytes>)>;

#[derive(Default)]
pub(super) struct Wants { queue:Mutex<Queue>, pub bytes:AtomicU64, pub count:AtomicUsize }
#[derive(Default)]
struct Queue {
    pending:BTreeMap<Address,Vec<Piece>>,
    subscriptions:Vec<Piece>,
}
/// Neither the queue nor a reader keeps an input alive.
type Instance = (Address,Piece);
type Piece = Weak<Slot<Bytes,Resume>>;

pub(super) fn fetch(d:&Device,from:u64,after:&scandal_next_core::cursor::Await<'_,Op,Seat,Engine>, wants:&mut Args, op:Option<Op>, i:usize, args:&Args) {
    if from>=d.until.load(Acquire) { return }
    after.after(op,i,from,args,wants);
    // Rank may have passed while we joined an existing maker.
    let end = d.until.load(Acquire);
    if from>=end { for (_,slot) in args { slot.prune(end,true); } }
}

pub(super) fn bytes(args:&Args, span:&Address) -> Option<ByteBuffer> {
    args.iter().find(|(s,..)| s==span)?.1.get().map(|b|b.0.clone())
}

/// One read under way. The host has it, and only it can settle it.
pub(crate) struct Flight { device:Weak<Device>, pieces:Vec<Instance>, span:Span, start:u64 }

impl Flight {
    pub fn span(&self) -> Span { self.span }
    pub fn object(&self) -> Option<&Object> {
        match &self.pieces.first()?.0.source {
            scope::Source::Named(name) => Some(name),
            _ => None,
        }
    }

    pub fn land(self,now:u64,result:VortexResult<ByteBuffer>) {
        // Of a scan that has ended nothing is left but the bytes.
        let Some(d) = self.device.upgrade() else { return };
        let Self { pieces,span,start,.. } = self;
        let n = u64::from(span.len);
        let result = result.and_then(|b| if b.len() as u64==n { Ok(b) } else { Err(vortex_err!("read of {span:?} returned {} bytes",b.len())) });
        let bytes = match result { Ok(b) => Bytes(b), Err(e) => {
            let end = d.until.load(Acquire);
            if pieces.iter().any(|(_,p)|p.upgrade().is_some_and(|slot|slot.required(end))) {
                d.scan.fail(Failure::Format(e));
            }
            return d.settle()
        } };
        d.link.land(n,start,now);
        d.landed.fetch_add(1,Relaxed);
        for (addr,piece) in pieces {
            let s = addr.span;
            let Some(slot) = piece.upgrade() else { continue };
            let at = (s.offset-span.offset) as usize;
            slot.land(bytes.slice(at..at+s.len as usize),Resume::landed);
        }
        d.settle()
    }

    /// The host let go of it. What it was to bring is wanted again.
    pub fn back(self) {
        let Some(d) = self.device.upgrade() else { return };
        d.add(false,self.pieces.into_iter());
        d.settle()
    }
}

impl Device {
    fn add(&self,first:bool,args:impl Iterator<Item=Instance>) {
        let mut queue = self.wants.queue.lock();
        let end = self.until.load(Acquire);
        let track = first && self.prefix && end==u64::MAX;
        if track && queue.subscriptions.len()==queue.subscriptions.capacity() {
            queue.subscriptions.retain(|p|p.upgrade().is_some_and(|s|s.get().is_none()));
        }
        let mut added = 0;
        for (key,piece) in args {
            if end!=u64::MAX && !piece.upgrade().is_some_and(|s|s.prune(end,false)) { continue }
            if track { queue.subscriptions.push(piece.clone()) }
            added += u64::from(key.span.len);
            queue.pending.entry(key).or_default().push(piece);
        }
        self.wants.bytes.fetch_add(added,AcqRel);
        self.wants.count.store(queue.pending.len(),Release);
    }

    pub(super) fn cut(&self,end:u64) {
        let mut queue = self.wants.queue.lock();
        self.until.store(end,Release);
        for piece in queue.subscriptions.drain(..) {
            if let Some(slot) = piece.upgrade() { slot.prune(end,true); }
        }
        let mut bytes = 0;
        queue.pending.retain(|key,pieces| {
            pieces.retain(|piece|piece.upgrade().is_some_and(|s|s.prune(end,false)));
            bytes += pieces.len() as u64*u64::from(key.span.len);
            !pieces.is_empty()
        });
        self.wants.bytes.store(bytes,Release);
        self.wants.count.store(queue.pending.len(),Release);
    }

    pub(super) fn offer(&self,args:Args) {
        if args.is_empty() { return }
        if let Some((addr,..)) = args.iter().find(|(s,..)|matches!(s.source,scope::Source::Missing(_))) {
            self.scan.fail(Failure::Format(vortex_err!("object {} is listed by no node",addr.span.object)));
            return
        }
        self.add(true,args.into_iter().map(|(addr,slot)|(addr,Arc::downgrade(&slot))));
        self.changed()
    }

    fn settle(&self) {
        self.link.settle();
        // A landing can admit queued work even if no slot completes a turn.
        if !self.front.is_empty() && self.need()>self.wants.count.load(Acquire) { self.scan.nudge() }
        self.changed()
    }

    // Each queued span already has its stretch's grant. Do not join or remove any here.
    pub(super) fn more(&self) -> usize {
        let count = self.wants.count.load(Acquire);
        if count==0 || self.scan.ended() { return 0 }
        count.min(self.need())
    }

    /// After anything that `more` looks at.
    pub(super) fn changed(&self) { self.ask.changed(|| self.more()) }

    /// The host can start a read now, and has one more to come if it was told of several.
    pub(super) fn next_read(self:&Arc<Self>,now:u64) -> Option<Flight> {
        loop {
            let flight = self.form(now);
            if flight.is_some() { return flight }
            if self.ask.arm(|| self.more())==0 { return None }
        }
    }

    // 6. Only a pull takes spans, in object and offset order, discarding those past the limit.
    fn form(self:&Arc<Self>,now:u64) -> Option<Flight> {
        if self.more()==0 { return None }
        // 8. Never pay more gap bytes than the fragment, or than a setup or one turn buys.
        let gap = self.link.gap().max((self.movement.load(Relaxed) as f64 * self.link.drain() as f64 / 1e9) as u64);
        let mut queue = self.wants.queue.lock();
        // Others may have taken what was left, or the last flight.
        if self.more()==0 { return None }
        // 7. Reach through the funded run up to the span length limit.
        let (mut taken,mut bytes,mut pieces) = (None::<Range<u64>>,0,vec![]);
        let mut object = 0;
        let mut source = None;
        let mut bridged = 0;
        while let Some(next) = queue.pending.first_entry() {
            let span = next.key().span;
            let (from,to) = (span.offset,span.offset+u64::from(span.len));
            let useful = next.get().iter().any(|p|p.strong_count()!=0);
            if useful && let Some(run) = &taken && (source.as_ref()!=Some(&next.key().source) || to-run.start>u32::MAX as u64
                || from.saturating_sub(run.end)>gap.min(span.len.into())) { break }
            let (address,slots) = next.remove_entry();
            bytes += slots.len() as u64*u64::from(span.len);
            if !useful { continue }
            if taken.is_none() {
                object = span.object;
                source = Some(address.source.clone());
            }
            let run = taken.get_or_insert(from..to);
            bridged += from.saturating_sub(run.end);
            run.end = run.end.max(to);
            let mut slots = slots.into_iter();
            let first = slots.next().unwrap();
            pieces.extend(slots.map(|piece|(address.clone(),piece)));
            pieces.push((address,first));
        }

        let flight = taken.map(|run| {
            // Under way before it is no longer wanted, so that nobody sees it nowhere.
            let len = run.end-run.start;
            self.link.issue();
            self.records.issue(len,bridged);
            Flight { device:Arc::downgrade(self),pieces,span:Span { object,offset:run.start,len:len as u32 },start:now }
        });
        self.wants.count.store(queue.pending.len(),Release);
        self.wants.bytes.fetch_sub(bytes,AcqRel);
        flight
    }
}
