//! One worker sorts the complete offers, including all the columns of
//! the last stretch, before it spends the next free device slots.
use super::*;
use scandal_next_core::seam::Name;

pub(super) type Args = Vec<(Span, Input<Bytes>)>;
/// What is wanted, by the first row that asked, and its bytes.
pub(super) type Wants = (Mutex<Vec<(u64,Vec<(Span,Input<Bytes>,u64)>)>>,AtomicU64);

pub(super) fn fetch(after:&scandal_next_core::cursor::Await<'_,Op,Bytes>, wants:&mut Vec<(Span,Input<Bytes>,u64)>, op:Option<Op>, i:usize, args:&Args) {
    let inputs:Vec<_> = args.iter().map(|(_,cell)| cell.clone()).collect();
    let start = wants.len();
    after(op,i,&inputs,&mut |j| wants.push((args[j].0,args[j].1.clone(),0)));
    let page = &mut wants[start..];
    if page.len()>1 {
        let first = page.iter().map(|(s,..)|s.offset).min().unwrap();
        for (_,_,at) in page { *at = first; }
    } else if let Some((s,_,at)) = page.first_mut() { *at = s.offset; }
}

pub(super) fn bytes(args:&Args, span:Span) -> Option<ByteBuffer> {
    args.iter().find(|(s,_)| *s==span)?.1.value.get().map(|b|b.0.clone())
}

pub(super) fn offer(queue:&Wants,at:u64,args:Vec<(Span,Input<Bytes>,u64)>) {
    if args.is_empty() { return }
    queue.1.fetch_add(args.iter().map(|(s,..)|u64::from(s.len)).sum(),Relaxed);
    queue.0.lock().push((at,args));
}

impl Device {
    pub(super) fn issue(&self,now:u64,more:usize,movement:u64) -> bool {
        let slots = self.capacity;
        let Self { wait_slot:parked,wants,flying,link,busy,outstanding,scan,records,notify,.. } = self;
        if parked.load(Acquire) || flying.load(Acquire)>=slots || busy.swap(true,AcqRel) { return false }
        let free = slots.saturating_sub(flying.load(Acquire)).min(more);
        let mut first = u64::MAX;
        let mut all:Vec<_> = std::mem::take(&mut *wants.0.lock()).into_iter()
            .flat_map(|(at,args)| { first = first.min(at); args }).collect();
        all.sort_unstable_by_key(|p| p.0);
        let volume:u64 = all.iter().map(|(s,..)|u64::from(s.len)).sum();
        // Even a cached read takes a turn. The first page need not wait
        // longer for its neighbours than the work already waiting to run.
        let rate = link.drain() as f64 / 1e9;
        let gap = link.gap().max((movement as f64 * rate) as u64);
        let ready = self.scan.stock() as f64 * self.cover().0 as f64 / self.workers as f64;
        let share = if rate==0. { u64::MAX } else { (ready.max(link.mean_ns() as f64)*rate) as u64 };
        let mut jobs:Vec<(Name<'_>,Range<u64>,Vec<Input<Bytes>>)> = vec![];
        let mut rest = vec![];
        for (span,slot,first_byte) in all {
            let object = &self.objects[span.object as usize];
            let name = Name { object:&object.name,revision:&object.revision };
            let end = span.offset+u64::from(span.len);
            if let Some((prev,bytes,pieces)) = jobs.last_mut()
                && *prev==name && (first_byte==bytes.start || end-bytes.start <= share) && span.offset.saturating_sub(bytes.end)<=gap.min(span.len as u64) {
                bytes.end = end.max(bytes.end);
                pieces.push(slot);
            } else if jobs.len()<free {
                jobs.push((name,span.offset..end,vec![slot]));
            } else { rest.push((span,slot,first_byte)); }
        }
        let landed = self.landed.clone();
        let (active,notify) = (flying.clone(),notify.clone());
        let count = jobs.len();
        let balance = outstanding.clone();
        let refused = Bank::issue_cursors(&self.budget,scan,jobs,now,link.clone(),&self.wake,parked,|n,bytes| {
            outstanding.fetch_add(bytes,AcqRel);
            flying.fetch_add(n,AcqRel);
            records.issue(n,bytes)
        },move |n| {
            balance.fetch_sub(n,AcqRel);
            landed.fetch_add(1,Relaxed);
            active.fetch_sub(1,AcqRel);
            notify();
        });
        let sent = refused.len()<count;
        for (name,_,pieces) in refused {
            let object = self.objects.iter().position(|o|o.name==name.object && o.revision==name.revision).unwrap() as u32;
            rest.extend(pieces.into_iter().map(|p|(Span { object,offset:p.rows.start,len:(p.rows.end-p.rows.start) as u32 },p.clone(),p.rows.start)));
        }
        wants.1.fetch_sub(volume,Relaxed);
        offer(wants,first,rest);
        busy.store(false,Release);
        sent
    }
}
