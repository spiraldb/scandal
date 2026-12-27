//! One worker sorts the complete offers, including all the columns of
//! the last stretch, before it spends the next free device slots.
use super::*;
use scandal_next_core::seam::Name;

pub(super) type Args = Vec<(Span, Input<Bytes>)>;
// First byte of the page that needs this fragment. Giving a consumer
// only half of its inputs does not make it runnable.
type Pending = Vec<(Span,Input<Bytes>,u64)>;
pub(super) type Wants = SegQueue<Pending>;

pub(super) fn fetch(after:&scandal_next_core::cursor::Await<'_,Op,Bytes>, wants:&mut Pending, op:Option<Op>, i:usize, args:&Args) {
    let inputs:Vec<_> = args.iter().map(|(_,cell)| cell.clone()).collect();
    let start = wants.len();
    after(op,i,&inputs,&mut |j| wants.push((args[j].0,args[j].1.clone(),0)));
    let page = &mut wants[start..];
    if let Some(first) = page.iter().map(|(s,..)|s.offset).min() {
        for (_,_,at) in page { *at = first; }
    }
}

pub(super) fn bytes(args:&Args, span:Span) -> Option<ByteBuffer> {
    args.iter().find(|(s,_)| *s==span)?.1.value.get().map(|b|b.0.clone())
}

pub(super) fn offer(queue:&Wants,args:Pending) {
    if !args.is_empty() { queue.push(args) }
}

impl Device {
    /// How far a read may reach before its first page would be late.
    pub(super) fn reach(&self) -> u64 {
        let rate = self.link.drain() as f64 / 1e9;
        let ready = self.scan.stock() as f64 * self.cover().0 as f64 / self.workers as f64;
        // Small early reads understate the drain of a long transfer.
        // Contiguous wanted bytes worth less than another setup can
        // travel together. This never buys an unrequested gap.
        let Some((setup,each)) = self.link.price() else { return u64::MAX };
        ((ready.max(self.link.mean_ns() as f64)*rate).max(setup/each)) as u64
    }

    pub(super) fn issue(&self,now:u64,wait:u64,movement:u64) -> bool {
        let slots = self.capacity;
        let Self { wait_slot:parked,wants,flying,link,busy,scan,records,notify,.. } = self;
        if parked.load(Acquire) || flying.load(Acquire)>=slots || busy.swap(true,AcqRel) { return false }
        let free = self.need(wait);
        if free==0 { busy.store(false,Release); return false }
        let mut all:Pending = (0..wants.len()).filter_map(|_|wants.pop()).flatten().collect();
        all.sort_unstable_by_key(|p| p.0);
        // Even a cached read takes a turn. The first page need not wait
        // longer for its neighbours than the work already waiting to run.
        let rate = link.drain() as f64 / 1e9;
        let gap = link.gap().max((movement as f64 * rate) as u64);
        let share = self.reach();
        let mut jobs:Vec<(Name<'_>,Range<u64>,Vec<Input<Bytes>>)> = vec![];
        let mut rest = vec![];
        for (span,slot,first_byte) in all {
            let object = &self.objects[span.object as usize];
            let name = Name { object:&object.name,revision:&object.revision };
            let end = span.offset+u64::from(span.len);
            if let Some((prev,bytes,pieces)) = jobs.last_mut()
                && *prev==name
                && (end-bytes.start<=share || (bytes.start..span.offset).contains(&first_byte))
                && span.offset.saturating_sub(bytes.end)<=gap.min(u64::from(span.len)) {
                bytes.end = end.max(bytes.end);
                pieces.push(slot);
            } else if jobs.len()<free {
                jobs.push((name,span.offset..end,vec![slot]));
            } else { rest.push((span,slot,first_byte)); }
        }
        let landed = self.landed.clone();
        let (active,notify) = (flying.clone(),notify.clone());
        let count = jobs.len();
        let refused = Bank::issue_cursors(&self.budget,scan,jobs,now,link.clone(),&self.wake,parked,|n,bytes| {
            flying.fetch_add(n,AcqRel);
            records.issue(n,bytes)
        },move |_| {
            landed.fetch_add(1,Relaxed);
            active.fetch_sub(1,AcqRel);
            notify();
        });
        let sent = refused.len()<count;
        for (name,_,pieces) in refused {
            let object = self.objects.iter().position(|o|o.name==name.object && o.revision==name.revision).unwrap() as u32;
            for piece in pieces {
                let offset = piece.rows.start;
                let span = Span { object,offset,len:(piece.rows.end-offset) as u32 };
                rest.push((span,piece,offset));
            }
        }
        offer(wants,rest);
        busy.store(false,Release);
        sent
    }
}
