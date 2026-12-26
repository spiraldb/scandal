//! A read belongs to the device until the host chooses a packet to land.
//! Only a retained wake permit entitles a sleeping worker to another turn.
use super::*;
use scandal_next_core::{Config, Scan, Turned, Worker};
use scandal_next_core::seam::{ step::Stepped};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::task::Poll;
use std::thread;
use std::sync::Barrier;

pub(super) struct Disk<'a> {
    pub walk: &'a Walk,
    pub air: Vec<(Read,u8)>,
    rng: Rng,
    threaded: bool,
}

impl Disk<'_> {
    pub(super) fn refill(&mut self, reads: Vec<Read>) {
        if !reads.is_empty() {
            let sent = catch_unwind(AssertUnwindSafe(|| self.receive(reads)));
            if let Err(e) = sent && !self.walk.1.lock().unwrap().panic { std::panic::resume_unwind(e); }
        }
    }

    fn receive(&mut self, reads: Vec<Read>) {
        // The bank transfers ownership at commit. Loom races commit with end.
        let Walk(c,t) = self.walk;
        let mut l = t.lock().unwrap();

        let panic = l.inject(c,Trouble::Submit);
        let last = reads.len().saturating_sub(1);
        for (i,read) in reads.into_iter().enumerate() {
            let n = read.name();
            if n.source()!=read.span().source || n.object!=b"file" { l.bad("wrong object"); }
            let v = n.revision[0];
            l.submit(c,self.threaded,v,&read);
            if panic && i == last { l.land(self.threaded,v,&read,Some(Error::Dropped(read.span().clone()))); }
            else { self.air.push((read,v)); }
        }
        drop(l);
        if panic { unwind(); }
    }
}

impl<'a> Disk<'a> {
    pub(super) fn new(walk: &'a Walk, threaded: bool) -> Self {
        Self { walk,threaded,air:vec![],rng:Rng(walk.0.pace) }
    }

    pub(super) fn land(&mut self) -> (Taken,Result<Bytes,u32>) {
        self.landing(|read,result| (read,result))
    }

    fn landing<T>(&mut self, deliver: impl FnOnce(Taken,Result<Bytes,u32>) -> T) -> T {
        let Walk(c,t) = self.walk;
        let mut l = t.lock().unwrap();
        let active = self.air.len().min(c.slots);
        let mut i = self.rng.pick(active);
        if c.pace%3 == 1 && active>1 { i = i.max(1); }
        let (read,v) = self.air.remove(i);
        let r = read.span().bytes.clone();
        let error = if l.inject(c,Trouble::Error) { Some(Error::Code(2)) }
            else if l.inject(c,Trouble::Short) { Some(Error::Short(read.span().clone())) }
            else { None };
        l.land(self.threaded,v,&read,error.clone());
        // It lands when it is taken. If reads had a price, a scan might bridge a gap
        // whose bytes another region asks for later.
        let read = read.take(u64::MAX);
        match error {
            Some(Error::Code(n)) => deliver(read,Err(n)),
            Some(_) => deliver(read,Ok(Bytes::default())),
            None => {
                let bytes: Arc<[u8]> = r.clone().map(|x| byte(v as u32,x)).collect();
                l.buffers.push((Arc::downgrade(&bytes),v,r));
                deliver(read,Ok(bytes.into()))
            }
        }
    }
}

pub(super) fn scan(walk: &Walk) { drive(walk,false); }
pub(super) fn parallel(walk: &Walk) { drive(walk,true); }

fn drive(walk: &Walk, race: bool) {
    let Walk(c,t) = walk;
    let (bank,device) = crate::device::bank(c.memory,c.slots);
    // A clock that hardly moves lets a lease take its whole packet.
    let batch_ns = if c.private() { 125_000 << (c.pace%4) } else { 1_000_000 };
    let scan = Scan::open(walk,bank.clone(),Config { workers:c.workers,ordered:c.ordered,batch_ns,..Config::default() })
        .with_grain(u64::from(c.private())*(1+c.pace%3));
    let mut disk = Disk::new(walk,true);
    let show = t.lock().unwrap().show;
    let mut workers: Vec<_> = (0..c.workers).map(Worker::new).collect();
    let mut done = vec![false;c.workers];
    let mut runnable = u64::MAX >> (64-c.workers);
    let mut clock = 0;
    let mut end = false;
    let cancel = || {
        scan.cancel(Fault::Format(1));
        let mut l = t.lock().unwrap();
        l.cancelled = true;
        if l.show { eprintln!("cancel returned"); }
    };
    for step in 0..(512+128*c.n as usize)*c.workers {
        // Rejecting a submission can itself refill a slot. Account for
        // every such flight before sampling the bank.
        loop {
            let reads = device.take();
            if reads.is_empty() { break; }
            disk.refill(reads);
        }
        runnable |= scan.take_wakes();
        let idle = runnable == 0;
        let stop = {
            let mut l = t.lock().unwrap();
            !scan.ended() && !l.cancelled && (l.inject(c,Trouble::Cancel) || l.withdraw)
        };
        if stop && (!race || idle) { cancel(); continue; }
        if !stop && (idle || step % (1+c.pace as usize%13) == 0) {
            match scan.next(clock) {
                Poll::Ready(Some(item)) => {
                    t.lock().unwrap().take(c,item);
                    continue;
                }
                Poll::Ready(None) => end = true,
                Poll::Pending => {}
            }
        }
        if !idle {
            let b = bank.lock().unwrap();
            // A queued error has no live buffer. Its draw settles on the
            // next I/O turn, so sample once the device owns all slots again.
            if b.taken() == disk.air.len() {
                t.lock().unwrap().credit(c,&disk.air,&b,false,false);
            }
        }
        if idle {
            let mut l = t.lock().unwrap();
            if scan.ended() { disk.air.clear(); }
            let b = bank.lock().unwrap();
            b.audit().unwrap();
            l.credit(c,&disk.air,&b,true,end);
            if end {
                if !done.iter().all(|x| *x) { l.bad("sleeping at end"); }
                if !scan.released() { l.bad("still held"); }
                l.complete(c);
                return;
            }
            if disk.air.is_empty() {
                l.bad("no progress");
                if scan.ended() || l.cancelled { return; }
                l.withdraw = true;
                continue;
            }
            if c.trouble == Trouble::Stall {
                l.stalled(c);
                drop(b);
                drop(l);
                cancel();
                continue;
            }
        }
        let land = !stop && !disk.air.is_empty()
            && (idle || c.trouble != Trouble::Stall && disk.rng.pick(9)==1);
        clock += if land { 1000 } else { 1 };
        if land && (idle || !race) {
            let n = 1 + disk.rng.pick(disk.air.len());
            Taken::complete_all((0..n).map(|_| disk.land()),clock);
            continue;
        }

        // Each id owns its worker and keeps Idle registered until selected.
        // Between rounds there is no worker in the core, so the ledger can
        // sample even a transient imbalance without racing an allocation.
        let id = runnable.trailing_zeros() as usize;
        let pair = race && runnable.count_ones()>1;
        let count = 1 + usize::from(pair);
        let barrier = Barrier::new(count+1);
        let turn = |w: &mut Worker| {
            if race { barrier.wait(); }
            catch_unwind(AssertUnwindSafe(|| scan.turn(w,&|| clock)))
        };
        let mut turns = vec![];
        if !race { turns.push((id,turn(&mut workers[id]))); }
        else {
            let (first,rest) = workers[id..].split_first_mut().unwrap();
            thread::scope(|scope| {
                let a = scope.spawn(|| turn(first));
                let b = pair.then(|| {
                    let j = 63-runnable.leading_zeros() as usize;
                    (j,scope.spawn(move || turn(&mut rest[j-id-1])))
                });
                barrier.wait();
                if stop { cancel(); }
                if land {
                    // Record and deliver together. An ask between those
                    // operations could join a flight already retired by
                    // the oracle (872316101).
                    disk.landing(|read,bytes| read.complete(bytes,clock));
                }
                turns.push((id,a.join().unwrap()));
                if let Some((j,b)) = b { turns.push((j,b.join().unwrap())); }
            });
        }
        for (i,result) in turns {
            if show {
                let action = match &result {
                    Ok(Turned::Did) => "worked",
                    Ok(Turned::Idle) => "idle",
                    Ok(Turned::Done) => "done",
                    Err(_) => "unwound",
                };
                eprintln!("step {step} worker {i} {action}");
            }
            match result {
                Ok(Turned::Did) => continue,
                Ok(Turned::Idle) => {},
                Ok(Turned::Done) => done[i] = true,
                Err(_) => {
                    let mut l = t.lock().unwrap();
                    if !l.panic { l.bad("core panic"); return; }
                    l.bad("escaped panic");
                    continue;
                }
            }
            runnable &= !(1<<i);
        }
    }
    t.lock().unwrap().bad("turn bound");
}

pub(super) fn reference(walk: &Walk) {
    stepped(walk);
    let mut l = walk.1.lock().unwrap();
    if l.buffers.iter().any(|b| b.0.strong_count()>0) || l.values.iter().any(|v| v.0.strong_count()>0) {
        l.bad("still held");
    }
}

fn stepped(walk: &Walk) {
    let Walk(c,t) = walk;
    let mut s = Stepped::start(walk,||t.lock().unwrap().epoch()).with_window(c.workers);
    if !c.ordered { s = s.by_rank(c.workers); }
    let mut disk = Disk::new(walk,false);
    for _ in 0..512+128*c.n {
        let mut reads = vec![];
        let result = catch_unwind(AssertUnwindSafe(|| s.turn(&mut reads)));
        let mut l = t.lock().unwrap();
        let busy = match result {
            Ok(Ok(busy)) => busy,
            Ok(Err(e)) => { l.bad(e.rule); return; }
            Err(_) => {
                if l.panic { l.bad("escaped panic"); } else { l.bad("core panic"); }
                return;
            }
        };
        // Compare the two views before submit can reject the read.
        // Stepped consumes the drop only on the following turn.
        l.held(c,s.held());
        drop(l);
        let submitted = !reads.is_empty();
        if submitted { disk.refill(reads); }
        let mut l = t.lock().unwrap();
        while !l.stop && let Some(item) = s.next() { l.take(c,item); }
        if s.done() || l.stop {
            l.complete(c);
            if s.done() && s.held() != Default::default() { l.bad("still held"); }
            return;
        }
        if l.inject(c,Trouble::Cancel) { return; }
        if busy || submitted { continue; }
        if disk.air.is_empty() { l.bad("no progress"); return; }
        if c.trouble == Trouble::Stall {
            l.stalled(c);
            return;
        }
        drop(l);
        let (read,bytes) = disk.land();
        read.complete(bytes, t.lock().unwrap().epoch());
    }
    t.lock().unwrap().bad("turn bound");
}
