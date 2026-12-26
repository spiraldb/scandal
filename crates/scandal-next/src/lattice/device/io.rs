//! One worker sorts the complete offers, including all the columns of
//! the last stretch, before it spends the next free device slots.
use super::*;
use scandal_next_core::seam::Name;
use scandal_next_core::Link;
use std::sync::atomic::AtomicBool;

pub(super) type Args = Vec<(Span, Input<Bytes>)>;
pub(super) type Wants = (SegQueue<(Args,u64)>,AtomicU64);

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

pub(super) fn bytes(args:&Args, span:Span) -> ByteBuffer {
    args.iter().find(|(s,_)| *s==span).expect("undeclared span").1.value.get().unwrap().0.clone()
}

pub(super) fn offer(queue:&Wants,(args,page):(Args,u64)) {
    if args.is_empty() { return }
    queue.1.fetch_add(args.iter().map(|(s,_)|u64::from(s.len)).sum(),Relaxed);
    queue.0.push((args,page));
}

pub(super) fn issuer(config:Config, scan:Arc<Scan>, wants:Arc<Wants>, counts:Arc<[AtomicU64;2]>,
    link:Arc<Link>, flying:Arc<AtomicUsize>, parked:Arc<AtomicBool>,wake:Arc<dyn Fn()+Send+Sync>) -> impl Fn(u64,usize)->bool {
    let bank = config.bank.unwrap();
    let busy = AtomicBool::new(false);
    let outstanding = Arc::new(AtomicU64::new(0));
    move |now,slots| {
        if parked.load(Acquire) || wants.0.is_empty() || flying.load(Acquire)>=slots || busy.swap(true,AcqRel) { return false }
        let free = slots.saturating_sub(flying.load(Acquire));
        let mut page = 0;
        let mut all:Args = (0..wants.0.len()).map_while(|_|wants.0.pop())
            .flat_map(|(args,n)| { page = page.max(n); args }).collect();
        all.sort_unstable_by_key(|p| p.0);
        let volume:u64 = all.iter().map(|(s,_)|u64::from(s.len)).sum();
        let trip = link.estimate().round_trip_bytes();
        // An indivisible page also sets a lower bound on a slot.
        let biggest = all.iter().map(|(s,_)|u64::from(s.len)).max().unwrap_or(0);
        let flight = volume + outstanding.load(Acquire);
        // Spread the bytes over the readers that can run together.
        // Queued replacements and ready CPU work add no transfer lanes.
        let lanes = bank.readers.as_ref().map_or(slots, |n| n.load(Relaxed).clamp(1, slots));
        let share = flight.max(trip).div_ceil(lanes as u64).max(biggest).max(page);
        let mut jobs:Vec<(Name<'_>,Range<u64>,Vec<Input<Bytes>>)> = vec![];
        let mut rest = vec![];
        for (span,slot) in all {
            let object = &config.objects[span.object as usize];
            let name = Name { object:&object.name,revision:&object.revision };
            let end = span.offset+u64::from(span.len);
            if let Some((prev,bytes,pieces)) = jobs.last_mut()
                && *prev==name && end-bytes.start <= share && span.offset.saturating_sub(bytes.end)<trip.min(span.len as u64).max(1) {
                bytes.end = end.max(bytes.end);
                pieces.push(slot);
            } else if jobs.len()<free {
                jobs.push((name,span.offset..end,vec![slot]));
            } else { rest.push((span,slot)); }
        }
        let (active,notify,scan) = (flying.clone(),config.notify.clone(),scan.clone());
        let count = jobs.len();
        let balance = outstanding.clone();
        let refused = Bank::issue_cursors(bank.budget(),jobs,now,link.clone(),&wake,&parked,|n,bytes| {
            outstanding.fetch_add(bytes,AcqRel);
            flying.fetch_add(n,AcqRel);
            counts[1].fetch_add(bytes,Relaxed);
            counts[0].fetch_add(n as u64,Relaxed)
        },move |n,success| {
            balance.fetch_sub(n,AcqRel);
            active.fetch_sub(1,AcqRel);
            if let Err(e) = success { scan.fail(e) }
            notify();
        });
        let sent = refused.len()<count;
        for (name,_,pieces) in refused {
            let object = config.objects.iter().position(|o|o.name==name.object && o.revision==name.revision).unwrap() as u32;
            rest.extend(pieces.into_iter().map(|p|(Span { object,offset:p.rows.start,len:(p.rows.end-p.rows.start) as u32 },p)));
        }
        wants.1.fetch_sub(volume,Relaxed);
        offer(&wants,(rest,page));
        busy.store(false,Release);
        sent
    }
}
