//! What is wanted stays as it was asked for until the host can start a read. Only then are
//! neighbours joined, across all the columns of the last stretch, and one read is formed.
use super::*;
use scandal_next_core::seam::Buffer;
use std::collections::BTreeMap;
use std::sync::Weak;

pub(super) type Args = Vec<(Span, Input<Bytes>)>;

pub(super) type Pending = Vec<(Span,Input<Bytes>,u64)>;

#[derive(Default)]
pub(super) struct Wants { queue:Mutex<Queue>, pub bytes:AtomicU64, pub count:AtomicUsize }
type Queue = BTreeMap<(Span,Option<Arc<Object>>),Vec<Piece>>;
/// The stretch that wants it, where it lands and the first byte of the page.
type Piece = (u64,Input<Bytes>,u64);

pub(super) fn fetch(after:&scandal_next_core::cursor::Await<'_,Op,Bytes>, wants:&mut Pending, op:Option<Op>, i:usize, args:&Args) {
    let inputs:Vec<_> = args.iter().map(|(_,cell)| cell.clone()).collect();
    let start = wants.len();
    after(op,i,&inputs,&mut |j| wants.push((args[j].0,args[j].1.clone(),0)));
    let page = &mut wants[start..];
    if let Some(first) = page.iter().map(|(s,..)|s.offset).min() {
        for (_,_,at) in page { *at = first }
    }
}

pub(super) fn bytes(args:&Args, span:Span) -> Option<ByteBuffer> {
    args.iter().find(|(s,..)| *s==span)?.1.value.get().map(|b|b.0.clone())
}

/// One read under way. The host has it, and only it can settle it.
pub(crate) struct Flight { device:Weak<Device>, pieces:Vec<(Span,Piece)>, span:Span, pub object:Option<Arc<Object>>, start:u64 }

impl Flight {
    pub fn span(&self) -> Span { self.span }

    pub fn land(self,now:u64,result:VortexResult<ByteBuffer>) {
        // Of a scan that has ended nothing is left but the bytes.
        let Some(d) = self.device.upgrade() else { return };
        let Self { pieces,span,start,.. } = self;
        let n = u64::from(span.len);
        let result = result.and_then(|b| if b.len() as u64==n { Ok(b) } else { Err(vortex_err!("read of {span:?} returned {} bytes",b.len())) });
        let bytes = match result { Ok(b) => Bytes(b), Err(e) => { d.scan.fail(Failure::Format(e)); return d.settle(start) } };
        d.clock.fetch_max(now,Relaxed);
        d.link.land(n,start,start,now);
        d.landed.fetch_add(1,Relaxed);
        for (s,(_,slot,_)) in pieces {
            let at = (s.offset-span.offset) as usize;
            slot.land(bytes.slice(at..at+s.len as usize),|resume| resume());
        }
        d.settle(start)
    }

    /// The host let go of it. What it was to bring is wanted again.
    pub fn back(self) {
        let Some(d) = self.device.upgrade() else { return };
        d.wants.add(self.pieces,|_|self.object.clone());
        d.settle(self.start)
    }
}

impl Wants {
    fn add(&self,args:Vec<(Span,Piece)>,name:impl Fn(u32)->Option<Arc<Object>>) {
        let mut queue = self.queue.lock();
        self.bytes.fetch_add(args.iter().map(|(s,_)|u64::from(s.len)).sum(),AcqRel);
        for (span,piece) in args { queue.entry((span,name(span.object))).or_default().push(piece) }
        self.count.store(queue.len(),Release);
    }
}

impl Device {
    pub(super) fn offer(&self,g:usize,names:&Sources,args:Pending) {
        if args.is_empty() { return }
        if names.0.is_some() && let Some((span,..)) = args.iter().find(|(s,..)|names.object(s.object).is_none()) {
            self.scan.fail(Failure::Format(vortex_err!("object {} is listed by no node",span.object)));
            return
        }
        let base = self.groups[g].2;
        self.wants.add(args.into_iter().map(|(s,slot,first)|(s,(base,slot,first))).collect(),|i|names.object(i).cloned());
        self.changed()
    }

    fn settle(&self,start:u64) {
        self.link.settle(start);
        self.flying.fetch_sub(1,AcqRel);
        self.changed()
    }

    // 7. Bytes the link can move before ready work drains, or for one setup.
    pub(super) fn reach(&self) -> u64 {
        let Some((setup,each)) = self.link.price() else { return u64::MAX };
        let ready = self.scan.stock() as f64 * self.cover().0 as f64 / self.workers as f64;
        (ready.max(self.link.mean_ns() as f64).mul_add(self.link.drain() as f64 / 1e9,0.).max(setup/each)) as u64
    }

    // Each queued span already has its stretch's grant. Do not join or remove any here.
    pub(super) fn more(&self) -> usize {
        let count = self.wants.count.load(Acquire);
        if count==0 || self.scan.ended() { return 0 }
        count.min(self.need(self.wait()))
    }

    /// After anything that `more` looks at.
    pub(super) fn changed(&self) { self.ask.changed(|| self.more()) }

    /// The host can start a read now, and has one more to come if it was told of several.
    pub(super) fn next_read(self:&Arc<Self>,now:u64) -> Option<Flight> {
        loop {
            let (dead,flight) = self.form(now);
            // Whoever waited for them has nothing left to do with them.
            for slot in dead { slot.land(Bytes(ByteBuffer::empty()),|resume| resume()) }
            if flight.is_some() { self.ask.used(); return flight }
            if self.ask.told(|| self.more())==0 { return None }
        }
    }

    /// The first place that is wanted, with its neighbours, and what a met limit made useless.
    fn form(self:&Arc<Self>,now:u64) -> (Vec<Input<Bytes>>,Option<Flight>) {
        let mut dead = vec![];
        if self.more()==0 { return (dead,None) }
        // 8. Never pay more gap bytes than the fragment, or than a setup or one turn buys.
        let gap = self.link.gap().max((self.movement.load(Relaxed) as f64 * self.link.drain() as f64 / 1e9) as u64);
        let until = self.until.load(Acquire);
        let mut queue = self.wants.queue.lock();
        // Others may have taken what was left, or the last flight.
        if self.more()==0 { return (dead,None) }
        let reach = self.reach();
        let (mut taken,mut bytes,mut pieces) = (None::<Range<u64>>,0,vec![]);
        let mut object = 0;
        let mut name = None;
        let mut bridged = 0;
        while let Some(next) = queue.first_entry() {
            let span = next.key().0;
            let (from,to) = (span.offset,span.offset+u64::from(span.len));
            let useful = next.get().iter().any(|(base,..)|*base<until);
            if useful && let Some(run) = &taken && (span.object!=object || name!=next.key().1 || to-run.start>u32::MAX as u64
                || to-run.start>reach && !next.get().iter().any(|(_,_,first)|(run.start..from).contains(first))
                || from.saturating_sub(run.end)>gap.min(span.len.into())) { break }
            let ((_,source),slots) = next.remove_entry();
            bytes += slots.len() as u64*u64::from(span.len);
            if !useful { dead.extend(slots.into_iter().map(|(_,slot,_)|slot)); continue }
            object = span.object;
            name = source;
            let run = taken.get_or_insert(from..to);
            bridged += from.saturating_sub(run.end);
            run.end = run.end.max(to);
            pieces.extend(slots.into_iter().map(|piece|(span,piece)));
        }

        let flight = taken.map(|run| {
            // Under way before it is no longer wanted, so that nobody sees it nowhere.
            let len = run.end-run.start;
            self.flying.fetch_add(1,AcqRel);
            self.link.issue(1,now);
            self.records.issue(len,bridged);
            Flight { object:name,device:Arc::downgrade(self),pieces,span:Span { object,offset:run.start,len:len as u32 },start:now }
        });
        self.wants.count.store(queue.len(),Release);
        self.wants.bytes.fetch_sub(bytes,AcqRel);
        (dead,flight)
    }
}
