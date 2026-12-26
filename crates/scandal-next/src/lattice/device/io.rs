//! One worker sorts the complete offers, including all the columns of
//! the last stretch, before it spends the next free device slots.
use super::*;
use scandal_next_core::seam::Name;
use scandal_next_core::Link;
use std::sync::atomic::AtomicBool;

pub(super) type Args = Vec<(Span, Input<Bytes>)>;
pub(super) type Wants = (SegQueue<Args>,AtomicU64);

pub(super) fn fetch(after:&scandal_next_core::cursor::Await<'_,Op,Bytes>, wants:&mut Args, op:Op, i:usize, args:&Args) {
    let inputs:Vec<_> = args.iter().map(|(_,cell)| cell.clone()).collect();
    after(op,i,&inputs,&mut |j| wants.push(args[j].clone()));
}

pub(super) fn bytes(args:&Args, span:Span) -> ByteBuffer {
    args.iter().find(|(s,_)| *s==span).expect("undeclared span").1.value.get().unwrap().0.clone()
}

pub(super) fn offer(queue:&Wants,args:Args) {
    if args.is_empty() { return }
    queue.1.fetch_add(args.iter().map(|(s,_)|u64::from(s.len)).sum(),Relaxed);
    queue.0.push(args);
}

pub(super) fn issuer(config:Config, scan:Arc<Scan>, wants:Arc<Wants>, counts:Arc<[AtomicU64;2]>,
    link:Arc<Link>, flying:Arc<AtomicUsize>, slots:usize, parked:Arc<AtomicBool>,wake:Arc<dyn Fn()+Send+Sync>) -> impl Fn(u64)->bool {
    let bank = config.bank.unwrap();
    let busy = AtomicBool::new(false);
    move |now| {
        if parked.load(Acquire) || wants.0.is_empty() || flying.load(Acquire)>=slots || busy.swap(true,AcqRel) { return false }
        let free = slots-flying.load(Acquire);
        let mut all:Args = (0..wants.0.len()).map_while(|_|wants.0.pop()).flatten().collect();
        all.sort_unstable_by_key(|p| p.0);
        let volume:u64 = all.iter().map(|(s,_)|u64::from(s.len)).sum();
        let trip = link.estimate().round_trip_bytes();
        let share = volume.max(trip).div_ceil(slots as u64);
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
        let granted = {
            let bank = bank.budget().lock().unwrap();
            let mut n = bank.take_slots(jobs.len());
            if n==0 && !jobs.is_empty() {
                parked.store(true,Release);
                bank.on_release(&wake);
                n = bank.take_slots(jobs.len());
                if n>0 { parked.store(false,Release) }
            }
            n
        };
        for (name,_,pieces) in jobs.drain(granted..) {
            let object = config.objects.iter().position(|o|o.name==name.object && o.revision==name.revision).unwrap() as u32;
            rest.extend(pieces.into_iter().map(|p|(Span { object,offset:p.rows.start,len:(p.rows.end-p.rows.start) as u32 },p)));
        }
        wants.1.fetch_sub(volume,Relaxed);
        offer(&wants,rest);
        let n = jobs.len();
        flying.fetch_add(n,AcqRel);
        busy.store(false,Release);
        if n==0 { return false }
        let first = counts[0].fetch_add(n as u64,Relaxed);
        counts[1].fetch_add(jobs.iter().map(|(_,r,_)|r.end-r.start).sum(),Relaxed);
        let (active,notify,scan) = (flying.clone(),config.notify.clone(),scan.clone());
        Bank::issue_cursors(bank.budget(),jobs,now,first,link.clone(),move |success| {
            active.fetch_sub(1,AcqRel);
            if let Err(e) = success { scan.fail(e) }
            notify();
        });
        true
    }
}
