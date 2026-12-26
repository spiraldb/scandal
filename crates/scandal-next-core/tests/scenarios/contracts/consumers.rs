//! Run workers only on permits. The device may keep returning reads even
//! when every worker sleeps and the consumer has stopped taking output.
use super::*;
use scandal_next_core::{Config,Scan,Turned,Worker};
use std::task::Poll;
use std::sync::Barrier;

#[derive(PartialEq,Eq,Clone,Copy)]
enum Host { Slow, Keep, Abandon, Pollers, Fifty }
pub(super) fn slow(w: &Walk) { drive(w,Host::Slow); }
pub(super) fn keep(w: &Walk) { drive(w,Host::Keep); }
pub(super) fn abandon(w: &Walk) { drive(w,Host::Abandon); }
pub(super) fn pollers(w: &Walk) { drive(w,Host::Pollers); }
pub(super) fn fifty(w: &Walk) { drive(w,Host::Fifty); }

fn drive(seed: &Walk, host: Host) {
    let mut case = seed.0.stream();
    // Keep a second flight behind the third result. Concurrent pollers
    // also report results in an order independent of handoff order.
    if host == Host::Abandon {
        case.workers = case.workers.max(2);
        case.slots = case.slots.max(2);
        case.memory = case.workers + case.memory % 9;
    }
    if matches!(host,Host::Abandon | Host::Pollers) { case.ordered = false; }
    let packet = host == Host::Slow && case.private();
    let no_reads = packet && case.pace % 4 == 1;
    if packet { case.ordered = true; }
    if no_reads {
        for block in &mut case.blocks { block.slots[0].spans.clear(); }
    }
    let walk = Walk(Arc::new(case),seed.1.clone());
    let Walk(c,t) = &walk;
    let (bank,device) = crate::device::bank(c.memory,c.slots);
    let open = || Scan::open(&walk,bank.clone(),Config {
        workers:c.workers, ordered:c.ordered, move_ns:100_000,
        batch_ns: if packet { 125_000 } else { 1_000_000 },..Config::default()
    }).with_grain(4);
    let cold: Vec<_> = (0..if host == Host::Fifty { 49 } else { 0 }).map(|_| open()).collect();
    let scan = open();
    let mut disk = host::Disk::new(&walk,true);
    let mut workers: Vec<_> = (0..c.workers).map(Worker::new).collect();
    let mut runnable = u64::MAX >> (64-c.workers);
    let mut taken = 0;
    let mut now = 0;
    let mut paused = false;
    let mut waiting = None;
    let region_bytes = if no_reads { 8 } else { 9 };
    for _ in 0..128*c.n {
        disk.refill(device.take());
        runnable |= scan.take_wakes();
        {
            let b = bank.lock().unwrap();
            let mut l = t.lock().unwrap();
            l.credit(c,&disk.air,&b,false,false);
            if b.drawn() > c.memory + region_bytes*c.workers { l.bad("more than one excess region per worker"); }
            let explored = l.begun.iter().filter(|&&(a,b)| b == a+1).count();
            // Flights admitted before the first output may still land.
            // Detect new visits after a full wave waits for the host.
            if l.published(c) >= taken+c.workers {
                if explored > *waiting.get_or_insert(explored) { l.bad("explored beyond waiting output"); }
            }
        }
        if runnable != 0 {
            let id = runnable.trailing_zeros() as usize;
            match scan.turn(&mut workers[id],&||now) {
                Turned::Did => {}
                _ => runnable &= !(1<<id),
            }
            continue;
        }
        if host == Host::Abandon && taken == 3 { break; }
        let output = scan.take_host_wake();
        if !disk.air.is_empty() && !(host == Host::Abandon && output) {
            let (read,result) = disk.land();
            read.complete(result,now);
            continue;
        }
        if scan.ended() {
            t.lock().unwrap().complete(c);
            if !scan.released() { t.lock().unwrap().bad("still held"); }
            break;
        }
        if !output { t.lock().unwrap().bad("missing host wake"); break; }
        if host == Host::Keep && taken == 3 && !paused {
            paused = true;
            let begun = t.lock().unwrap().begun.len();
            for w in &mut workers {
                if !matches!(scan.turn(w,&||now),Turned::Idle) { t.lock().unwrap().bad("busy while paused"); }
            }
            if t.lock().unwrap().begun.len() != begun { t.lock().unwrap().bad("explored while paused"); }
        }
        waiting = None;
        now += 10_000_000;
        let mut items = vec![];
        if host == Host::Pollers {
            let gate = Barrier::new(4);
            thread::scope(|s| {
                let polls: Vec<_> = (0..4).map(|_| s.spawn(|| {
                    gate.wait();
                    scan.next(now)
                })).collect();
                for p in polls {
                    if let Poll::Ready(Some(item)) = p.join().unwrap() { items.push(item); }
                }
            });
        } else if let Poll::Ready(Some(item)) = scan.next(now) { items.push(item); }
        if items.is_empty() { t.lock().unwrap().bad("no progress"); break; }
        for item in items {
            t.lock().unwrap().take(c,item);
            taken += 1;
        }
    }
    if host == Host::Abandon {
        if taken != 3 || disk.air.is_empty() { t.lock().unwrap().bad("missed drop with reads out"); }
    } else if !scan.ended() { t.lock().unwrap().bad("turn bound"); }
    if cold.iter().any(|s| s.transfers()!=0 || s.recipes()!=0 || s.take_wakes()!=0) {
        t.lock().unwrap().bad("cold scan ran");
    }
    drop((scan,cold));
    disk.refill(device.take());
    while !disk.air.is_empty() {
        let (read,result) = disk.land();
        read.complete(result,now);
    }
    let b = bank.lock().unwrap();
    b.audit().unwrap();
    t.lock().unwrap().credit(c,&disk.air,&b,false,true);
}
