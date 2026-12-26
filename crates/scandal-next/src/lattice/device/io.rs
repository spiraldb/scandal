//! The queue contains only first subscribers. One issuing worker drains a
//! snapshot across every column, including unrelated tests and projections.
use super::*;
use scandal_next_core::seam::Name;
use scandal_next_core::{Estimate, Link};
use std::sync::atomic::AtomicBool;

pub(super) type Wants = SegQueue<Args>;
pub(super) type Args = Vec<(Span, Input<Bytes>)>;

pub(super) fn fetch(after: &scandal_next_core::cursor::Await<'_,Op,Bytes>, wants: &mut Args, op: Op, i: usize, args: &Args) {
    let inputs: Vec<_> = args.iter().map(|(_, cell)| cell.clone()).collect();
    after(op, i, &inputs, &mut |j| wants.push(args[j].clone()));
}

pub(super) fn bytes(args: &Args, span: Span) -> ByteBuffer {
    let (_, slot) = args.iter().find(|(s,_)| *s == span).expect("undeclared span");
    slot.value.get().unwrap().0.clone()
}

pub(super) fn issuer(config: Config, scan: Arc<Scan>, wants: Arc<Wants>, counts:Arc<[AtomicU64;2]>)
    -> impl Fn(u64, bool) -> bool {
    let bank = config.bank.expect("cursor requires a device");
    let budget = bank.budget().clone();
    let slots = budget.lock().unwrap().cursor_slots();
    let busy = AtomicBool::new(false);
    let flying = Arc::new(AtomicUsize::new(0));
    let ticket = AtomicU64::new(0);
    let link = Arc::new(Link::new(Estimate {
        latency_ns: config.link.latency_ns, bytes_per_s: config.link.bytes_per_s,
    }));
    move |now, idle| {
        let free = slots - flying.load(Acquire);
        if free == 0 || wants.is_empty() || (!idle && wants.len() < free)
            || busy.swap(true, AcqRel) { return false }
        let free = slots - flying.load(Acquire);
        let mut all: Args = (0..wants.len()).map_while(|_| wants.pop()).flatten().collect();
        all.sort_unstable_by_key(|p| p.0);
        let trip = link.estimate().round_trip_bytes();
        let mut jobs: Vec<(Name<'_>,Range<u64>,Vec<Input<Bytes>>)> = vec![];
        for (span, slot) in all {
            let object = &config.objects[span.object as usize];
            let name = Name { object: &object.name, revision: &object.revision };
            let end = span.offset + u64::from(span.len);
            if let Some((prev, bytes, pieces)) = jobs.last_mut() {
                let gap = span.offset.saturating_sub(bytes.end);
                if *prev == name && (gap == 0 || (gap < trip &&
                    gap.saturating_mul(slots as u64) < u64::from(span.len).min(bytes.end-bytes.start))) {
                    bytes.end = end.max(bytes.end);
                    pieces.push(slot);
                    continue
                }
            }
            if jobs.len() < free {
                jobs.push((name, span.offset..end, vec![slot]));
            } else {
                wants.push(vec![(span,slot)]);
            }
        }
        let n = jobs.len();
        flying.fetch_add(n, AcqRel);
        busy.store(false, Release);
        if n == 0 { return false }
        counts[0].fetch_add(n as u64,Relaxed);
        counts[1].fetch_add(jobs.iter().map(|(_,r,_)| r.end-r.start).sum(), Relaxed);
        let first = ticket.fetch_add(n as u64, Relaxed);
        let (active, notify, scan, queue) = (flying.clone(), config.notify.clone(), scan.clone(), wants.clone());
        Bank::issue_cursors(&budget, jobs, now, first, link.clone(), move |success| {
            active.fetch_sub(1, AcqRel);
            if let Err(e) = success { scan.fail(e) }
            if !queue.is_empty() { notify() }
        });
        true
    }
}
