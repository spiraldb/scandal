//! One worker sorts the complete offers, including all the columns of
//! the last stretch, before it spends the next free device slots.
use super::*;
use scandal_next_core::seam::Name;

pub(super) type Args = Vec<(Span, Input<Bytes>)>;
/// What an offer lacks, the size of its page, and the objects that its spans number.
pub(super) type Wants = (SegQueue<(Args,u64,Sources)>,AtomicU64);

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

pub(super) fn offer(queue:&Wants,names:&Sources,(args,page):(Args,u64)) {
    if args.is_empty() { return }
    let mut names = names.clone();
    if names.0.is_none() { for (s,_) in &args {
        // What nobody lists goes by its number.
        names.add([(s.object,Object { name:s.object.to_le_bytes().to_vec(),revision:vec![] })]) }
    }
    queue.1.fetch_add(args.iter().map(|(s,_)|u64::from(s.len)).sum(),Relaxed);
    queue.0.push((args,page,names));
}

impl Device {
    /// One ready piece per consumer, one wave being read and one queued
    /// for refill. A smaller target never revokes reads.
    pub(super) fn slots(&self) -> usize {
        self.readers.as_ref().map_or(self.capacity, |depth|
            self.capacity.min(self.workers.saturating_add(depth.load(Relaxed).saturating_mul(2))))
    }

    pub(super) fn issue(&self,now:u64) -> bool {
        let slots = self.slots();
        let Self { wait_slot:parked,wants,flying,link,busy,outstanding,scan,records,notify,.. } = self;
        if parked.load(Acquire) || wants.0.is_empty() || flying.load(Acquire)>=slots || busy.swap(true,AcqRel) { return false }
        let free = slots.saturating_sub(flying.load(Acquire));
        let mut page = 0;
        let mut names:Vec<Sources> = vec![];
        let mut all:Vec<_> = (0..wants.0.len()).map_while(|_|wants.0.pop()).flat_map(|(args,n,listed)| {
            page = page.max(n);
            let i = names.iter().position(|l|l.same(&listed)).unwrap_or(names.len());
            if i==names.len() { names.push(listed) }
            args.into_iter().map(move |(s,slot)|(i,s,slot))
        }).collect();
        all.sort_unstable_by_key(|p| (p.1,p.0));
        let volume:u64 = all.iter().map(|(_,s,_)|u64::from(s.len)).sum();
        let trip = link.estimate().round_trip_bytes();
        // An indivisible page also sets a lower bound on a slot.
        let biggest = all.iter().map(|(_,s,_)|u64::from(s.len)).max().unwrap_or(0);
        let flight = volume + outstanding.load(Acquire);
        // Spread the bytes over the readers that can run together.
        // Queued replacements and ready CPU work add no transfer lanes.
        let lanes = self.readers.as_ref().map_or(slots, |n| n.load(Relaxed).clamp(1, slots));
        let share = flight.max(trip).div_ceil(lanes as u64).max(biggest).max(page);
        let mut jobs:Vec<(Name<'_>,Range<u64>,Vec<Input<Bytes>>)> = vec![];
        // Only the prefix accepted by the bank counts toward physical work.
        let mut bridged = Vec::new();
        let mut rest:Vec<Args> = vec![vec![];names.len()];
        for (i,span,slot) in all {
            let Some(object) = names[i].object(span.object) else {
                scan.fail(Failure::Format(vortex_err!("object {} is listed by no node",span.object)));
                busy.store(false,Release);
                return true
            };
            let name = Name { object:&object.name,revision:&object.revision };
            let end = span.offset+u64::from(span.len);
            let count = jobs.len();
            if let Some((prev,bytes,pieces)) = jobs.last_mut()
                && *prev==name && end-bytes.start <= share && span.offset.saturating_sub(bytes.end)<trip.min(span.len as u64).max(1) {
                if span.offset > bytes.end {
                    bridged.resize(count,0u64);
                    bridged[count-1] += span.offset-bytes.end;
                }
                bytes.end = end.max(bytes.end);
                pieces.push(slot);
            } else if jobs.len()<free {
                jobs.push((name,span.offset..end,vec![slot]));
            } else { rest[i].push((span,slot)); }
        }
        let (active,notify) = (flying.clone(),notify.clone());
        let count = jobs.len();
        let balance = outstanding.clone();
        let refused = Bank::issue_cursors(&self.budget,scan,jobs,now,link.clone(),&self.wake,parked,|n,bytes| {
            outstanding.fetch_add(bytes,AcqRel);
            flying.fetch_add(n,AcqRel);
            records.issue(n,bytes,bridged.iter().take(n).sum())
        },move |n| {
            balance.fetch_sub(n,AcqRel);
            active.fetch_sub(1,AcqRel);
            notify();
        });
        let sent = refused.len()<count;
        for (name,_,pieces) in refused {
            let (i,object) = names.iter().enumerate().find_map(|(i,l)|Some((i,l.number(name)?))).unwrap();
            rest[i].extend(pieces.into_iter().map(|p|(Span { object,offset:p.rows.start,len:(p.rows.end-p.rows.start) as u32 },p)));
        }
        wants.1.fetch_sub(volume,Relaxed);
        for (names,rest) in names.iter().zip(rest) { offer(wants,names,(rest,page)) }
        busy.store(false,Release);
        sent
    }
}
