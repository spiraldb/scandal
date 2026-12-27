//! What is wanted stays as it was asked for until the host can start a read. Only then are
//! neighbours joined, across all the columns of the last stretch, and one read is formed.
use super::*;
use scandal_next_core::seam::Buffer;
use std::collections::BTreeMap;
use std::sync::Weak;

pub(super) type Args = Vec<(Span, Input<Bytes>)>;

/// Every want by place. The bytes and the offers can be read without the lock.
#[derive(Default)]
pub(super) struct Wants { queue:Mutex<Queue>, pub bytes:AtomicU64, pub offers:AtomicUsize }
/// The pieces, and the largest page or piece among those that came since it was last empty.
type Queue = (BTreeMap<(Span,Option<Arc<Object>>),Vec<Piece>>,u64);
/// The first row of the group that wants it, and where it lands.
type Piece = (u64,Input<Bytes>);

pub(super) fn fetch(after:&scandal_next_core::cursor::Await<'_,Op,Bytes>, wants:&mut (Args,u64), op:Option<Op>, i:usize, args:&Args) {
    let inputs:Vec<_> = args.iter().map(|(_,cell)| cell.clone()).collect();
    let start = wants.0.len();
    after(op,i,&inputs,&mut |j| wants.0.push(args[j].clone()));
    let page = &wants.0[start..];
    if page.len()>1 {
        let first = page.iter().map(|(s,_)|s.offset).min().unwrap();
        let end = page.iter().map(|(s,_)|s.offset+s.len as u64).max().unwrap();
        let size:u64 = page.iter().map(|(s,_)|s.len as u64).sum();
        // Include alignment between fragments, never a remote dictionary.
        wants.1 = wants.1.max((end-first).min(size.next_power_of_two()));
    }
}

pub(super) fn bytes(args:&Args, span:Span) -> Option<ByteBuffer> {
    args.iter().find(|(s,_)| *s==span)?.1.value.get().map(|b|b.0.clone())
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
        let bytes = match result { Ok(b) => Bytes(b), Err(e) => { d.scan.fail(Failure::Format(e)); return d.settle(n) } };
        d.link.land(n,start,start,now);
        for (s,(_,slot)) in pieces {
            let at = (s.offset-span.offset) as usize;
            slot.land(bytes.slice(at..at+s.len as usize),|resume| resume());
        }
        d.settle(n)
    }

    /// The host let go of it. What it was to bring is wanted again.
    pub fn back(self) {
        let Some(d) = self.device.upgrade() else { return };
        d.wants.add(self.pieces,0,|_|self.object.clone());
        d.settle(u64::from(self.span.len))
    }
}

impl Wants {
    fn add(&self,args:Vec<(Span,Piece)>,page:u64,name:impl Fn(u32)->Option<Arc<Object>>) {
        let mut queue = self.queue.lock();
        self.bytes.fetch_add(args.iter().map(|(s,_)|u64::from(s.len)).sum(),AcqRel);
        self.offers.fetch_add(1,AcqRel);
        queue.1 = args.iter().map(|(s,_)|u64::from(s.len)).max().unwrap_or(0).max(page).max(queue.1);
        for (span,piece) in args { queue.0.entry((span,name(span.object))).or_default().push(piece) }
    }
}

impl Device {
    pub(super) fn offer(&self,g:usize,names:&Sources,(args,page):(Args,u64)) {
        if args.is_empty() { return }
        if names.0.is_some() && let Some((span,_)) = args.iter().find(|(s,_)|names.object(s.object).is_none()) {
            self.scan.fail(Failure::Format(vortex_err!("object {} is listed by no node",span.object)));
            return
        }
        let base = self.groups[g].2;
        self.stuck.store(false,Release);
        self.wants.add(args.into_iter().map(|(s,slot)|(s,(base,slot))).collect(),page,|i|names.object(i).cloned());
        self.changed()
    }

    fn settle(&self,n:u64) {
        self.outstanding.fetch_sub(n,AcqRel);
        self.flying.fetch_sub(1,AcqRel);
        self.changed()
    }

    /// Bytes that one read may bring. All the bytes are spread over the reads that can run
    /// together, but a round trip or an indivisible page is worth one read.
    fn share(&self,page:u64,trip:u64) -> u64 {
        let flight = self.wants.bytes.load(Acquire)+self.outstanding.load(Acquire);
        flight.max(trip).div_ceil(self.reads as u64).max(page).min(u32::MAX.into())
    }

    /// How many more reads are worth having now. Nothing is joined or promised for it.
    pub(super) fn more(&self) -> usize {
        let bytes = self.wants.bytes.load(Acquire);
        let flights = self.flying.load(Acquire);
        if bytes==0 || flights>=self.reads || self.scan.ended() { return 0 }
        let idle = !self.scan.available();
        let (wanted,io,can_plan) = self.marks(bytes,flights,idle);
        // Keep the neighbours of an offer together while a flight covers the next planning
        // turn. A worker that had nothing else to do says so.
        let refill = can_plan && flights>0 && wanted.below_low();
        let stuck = self.stuck.load(Acquire);
        if !stuck && (refill || !idle && !io.below_low()) { return 0 }
        let pieces = bytes.div_ceil(self.share(1,self.link.estimate().round_trip_bytes()).max(1));
        let short = io.low_ns.saturating_sub(io.cover_ns).div_ceil(io.gap_ns.max(1)).max(1);
        (self.reads-flights).min(pieces.min(short).try_into().unwrap_or(usize::MAX))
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
        let trip = self.link.estimate().round_trip_bytes();
        let until = self.until.load(Acquire);
        let mut queue = self.wants.queue.lock();
        // Others may have taken what was left, or the last flight.
        if self.scan.ended() || self.flying.load(Acquire)>=self.reads { return (dead,None) }
        let share = self.share(queue.1,trip);
        let (mut taken,mut bytes,mut pieces) = (None::<Range<u64>>,0,vec![]);
        let mut object = 0;
        let mut name = None;
        let mut bridged = 0;
        while let Some(next) = queue.0.first_entry() {
            let span = next.key().0;
            let (from,to) = (span.offset,span.offset+u64::from(span.len));
            let useful = next.get().iter().any(|(base,_)|*base<until);
            if useful && let Some(run) = &taken && (span.object!=object || name!=next.key().1 || to.max(run.end)-run.start>share
                || from.saturating_sub(run.end)>=trip.min(span.len.into()).max(1)) { break }
            let ((_,source),slots) = next.remove_entry();
            bytes += slots.len() as u64*u64::from(span.len);
            if !useful { dead.extend(slots.into_iter().map(|(_,slot)|slot)); continue }
            object = span.object;
            name = source;
            let run = taken.get_or_insert(from..to);
            bridged += from.saturating_sub(run.end);
            run.end = run.end.max(to);
            pieces.extend(slots.into_iter().map(|piece|(span,piece)));
        }
        if queue.0.is_empty() { queue.1 = 0 }
        self.wants.offers.store(usize::from(!queue.0.is_empty()),Release);
        let flight = taken.map(|run| {
            // Under way before it is no longer wanted, so that nobody sees it nowhere.
            let len = run.end-run.start;
            self.flying.fetch_add(1,AcqRel);
            self.outstanding.fetch_add(len,AcqRel);
            self.records.issue(len,bridged);
            Flight { object:name,device:Arc::downgrade(self),pieces,span:Span { object,offset:run.start,len:len as u32 },start:now }
        });
        self.wants.bytes.fetch_sub(bytes,AcqRel);
        (dead,flight)
    }
}
