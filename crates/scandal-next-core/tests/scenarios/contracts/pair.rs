//! Two healthy scans on one bank. The host finishes one before it takes any
//! output of the other, as a merge, a union or the build side of a join does.
use super::*;
use scandal_next_core::{Bank, Config, Scan, SleepKey, Turned, Worker};
use std::task::Poll;

type Table<'a> = Scan<Test,&'a Walk>;

struct Side<'s,'w> {
    walk: &'w Walk,
    scan: &'s Table<'w>,
    workers: Vec<Worker>,
    // Registered until selected, as the host's contract asks.
    asleep: Vec<Option<SleepKey<'s>>>,
    runnable: u64,
    air: Vec<(Read,u8)>,
}

impl<'s,'w> Side<'s,'w> {
    fn new(walk: &'w Walk, scan: &'s Table<'w>) -> Self {
        let n = walk.0.workers;
        Self { walk,scan,workers: (0..n).map(Worker::new).collect(),asleep: (0..n).map(|_| None).collect(),runnable: u64::MAX >> (64-n),air: vec![] }
    }

    /// Drive every worker that may run. True if anything moved.
    fn turns(&mut self) -> bool {
        let mut moved = false;
        loop {
            self.runnable |= self.scan.events().take_wakes();
            if self.runnable == 0 { return moved; }
            let id = self.runnable.trailing_zeros() as usize;
            self.asleep[id] = None;
            match self.scan.turn(&mut self.workers[id],&||0) {
                Turned::Did => { moved = true; continue; }
                Turned::Reads(reads) => {
                    moved = true;
                    for r in reads { let v = r.name().revision[0]; self.air.push((r,v)); }
                    continue;
                }
                Turned::Idle(key) => self.asleep[id] = Some(key),
                Turned::Done => {}
            }
            self.runnable &= !(1<<id);
        }
    }
}

fn open<'a>(walk: &'a Walk, bank: &scandal_next_core::Budget) -> Table<'a> {
    let c = &walk.0;
    Scan::open(walk,bank.clone(),Config { workers: c.workers,ordered: c.ordered,..Config::default() })
}

/// Batches of the preferred scan, or what stopped it. A pull host drives the
/// other scan only at the start, then not before the first one has ended.
fn run(first: &Walk, second: &Walk, pull: bool, memory: usize, slots: usize, rng: &mut Rng) -> Result<(),&'static str> {
    let bank = Arc::new(Mutex::new(Bank::new(memory,slots)));
    let scans = [open(second,&bank),open(first,&bank)];
    let mut sides = [Side::new(second,&scans[0]),Side::new(first,&scans[1])];
    for round in 0..200_000 {
        let mut moved = false;
        let want = usize::from(!sides[1].scan.ended());
        let driven = if pull && round > 0 { want..want+1 } else { 0..2 };
        for s in &mut sides[driven.clone()] { moved |= s.turns(); }
        match sides[want].scan.next() {
            Poll::Ready(Some(item)) => {
                let s = &sides[want];
                s.walk.1.lock().unwrap().take(&s.walk.0,item);
                if s.walk.1.lock().unwrap().stop { return Ok(()); }
                continue;
            }
            Poll::Ready(None) if want == 0 => return Ok(()),
            Poll::Ready(None) => continue,
            Poll::Pending => {}
        }
        if moved { continue; }
        let all: Vec<_> = (0..2).flat_map(|i| (0..sides[i].air.len()).map(move |j| (i,j))).collect();
        if all.is_empty() {
            // Nothing flies and no permit is out. Does polling everybody help?
            for s in &mut sides[driven.clone()] { s.runnable = u64::MAX >> (64-s.workers.len()); }
            let polled = sides[driven].iter_mut().fold(false,|m,s| s.turns() | m);
            if !sides[1].scan.ended() { return Err(if polled { "lost wake" } else { "device idle, every worker refused" }); }
            continue;
        }
        let (i,j) = all[rng.pick(all.len())];
        let (read,v) = sides[i].air.remove(j);
        let bytes: Arc<[u8]> = read.span().bytes.clone().map(|x| byte(v as u32,x)).collect();
        read.complete(Ok(bytes.into()),1);
    }
    Err("turn bound")
}

fn sweep(pull: bool) {
    let mut found = BTreeMap::<_,Vec<(u64,usize)>>::new();
    let mut n = 0;
    for seed in seeds(1024) {
        let mut rng = Rng(seed);
        let mut walk = || {
            let tape: Vec<_> = (0..16384).map(|_| rng.pick(256) as u8).collect();
            let mut case = Draws(&tape,vec![]).case();
            if case.trouble == Trouble::Stall { return None; }
            case.trouble = Trouble::None;
            Some(Walk(Arc::new(case),Trace::default()))
        };
        let (Some(a),Some(b)) = (walk(),walk()) else { continue };
        n += 1;
        let slots = env::var("PAIR_SLOTS").map_or(a.0.slots,|s| s.parse().unwrap());
        if let Err(e) = run(&a,&b,pull,a.0.memory,slots,&mut rng) { found.entry(e).or_default().push((seed,slots)); }
        for w in [&a,&b] {
            for &e in &w.1.lock().unwrap().errors { found.entry(e).or_default().push((seed,slots)); }
        }
    }
    let counts: Vec<_> = found.iter().map(|(e,s)| (e,s.len(),(1..5).map(|k| s.iter().filter(|x| x.1==k).count()).collect::<Vec<_>>(),&s[..s.len().min(4)])).collect();
    assert!(found.is_empty(),"of {n} healthy pairs (failure, count, by slots 1 to 4, seeds): {counts:?}");
}

#[test]
fn a_scan_whose_output_waits_does_not_stop_its_peer() { sweep(false); }

#[test]
fn a_scan_that_is_not_driven_does_not_stop_its_peer() { sweep(true); }
