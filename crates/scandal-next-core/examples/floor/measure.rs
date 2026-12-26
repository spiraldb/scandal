//! Host side only. Count device CPU and all thread-local cleanup.
use std::sync::{Arc, Barrier, Mutex, OnceLock, mpsc};
use std::thread::{self, Thread};
use std::time::Instant;

use std::task::Poll;
use scandal_next_core::{Bank, Config, Scan, Turned, Worker, lock_count as locks};
use scandal_next_core::seam::{Read, Taken};
use scandal_next_core::stage::Role;

use super::{allocations, on_core, FOREIGN};
use super::shape::Plan;
use super::declare::{Floor, Table, Zeroes};

#[derive(Default)]
pub struct Stats {
    pub ns: u64,
    pub locks: u64,
    pub alloc: u64,
    pub foreign: u64,
    pub transfers: u64,
    pub migrations: u64,
    pub packets: u64,
    pub reads: u64,
    pub bytes: u64,
    pub recipes: u64,
    moves: u64,
    into_io: u64,
    batches: u64,
    sum: u64,
    ranges: Vec<(u32,u64,u64)>,
}

impl Stats {
    fn measure(f: impl FnOnce(&mut Self)) -> Self {
        let (time, n, a, other) = (on_core(), locks(), allocations(), FOREIGN.get());
        let mut s = Self::default();
        f(&mut s);
        s.foreign = FOREIGN.get()-other;
        s.alloc = allocations()-a;
        s.locks = locks()-n;
        s.ns = on_core()-time;
        s
    }

    fn add(&mut self, s: Self) {
        self.ranges.extend(s.ranges);
        self.ns += s.ns;
        self.locks += s.locks;
        self.alloc += s.alloc;
        self.foreign += s.foreign;
        self.packets += s.packets;
        self.reads += s.reads;
        self.bytes += s.bytes;
        self.moves += s.moves;
        self.into_io += s.into_io;
        self.batches += s.batches;
        self.sum = self.sum.wrapping_add(s.sum);
    }
}

struct Host {
    scan: Scan<Floor, Table>,
    threads: Vec<OnceLock<Thread>>,
    start: Option<Instant>,
}

type Packet = Vec<Read<Floor>>;

impl Host {
    fn now(&self) -> u64 { self.start.map_or(0, |s| s.elapsed().as_nanos() as u64) }

    fn wake(&self) {
        let mut mask = self.scan.take_wakes();
        while mask != 0 {
            self.threads[mask.trailing_zeros() as usize].get().unwrap().unpark();
            mask &= mask-1;
        }
    }

    fn land(&self, packet: Packet, rx: &mpsc::Receiver<Packet>, stats: &mut Stats) {
        // Settle together whatever the device already has, never wait
        // for a partner. Count packets at handover, before combining.
        let wave = std::iter::once(packet).chain(rx.try_iter()).take(self.threads.len());
        let reads = wave.inspect(|p| {
            stats.packets += 1;
            stats.reads += p.len() as u64;
        }).flatten();
        Taken::complete_all(reads.map(|r| {
            assert_eq!(r.name().source(), r.span().source);
            let n = r.span().len();
            stats.bytes += n;
            if cfg!(feature="counts") {
                let object = u32::from_le_bytes(r.name().object.try_into().unwrap());
                stats.ranges.push((object,r.span().bytes.start,r.span().bytes.end));
            }
            (r.take(self.now()), Ok(Zeroes(n as usize)))
        }), self.now());
        self.wake();
    }

    fn work(&self, id: usize, stats: &mut Stats) {
        let mut w = Worker::new(id);
        loop {
            let previous = w.role();
            let state = self.scan.turn(&mut w, &|| self.now());
            if previous.is_some() && previous != w.role() {
                stats.moves += 1;
                stats.into_io += u64::from(w.role() == Some(Role::Io));
            }
            if let Poll::Ready(items) = self.scan.drain(self.now()) {
                for b in items {
                    let b = b.unwrap();
                    stats.sum = stats.sum.wrapping_add(*b.value.downcast_ref::<u64>().unwrap());
                    stats.batches += 1;
                }
            }
            self.wake();
            match state {
                Turned::Did => {}
                Turned::Idle => thread::park(),
                Turned::Done => break,
            }
        }
    }
}

pub fn run(plan: Arc<Plan>, n: u64, workers: usize, device: bool, sum: u64) -> Stats {
    let (reads, bytes) = plan.expected_reads(n);
    let (tx,rx) = mpsc::channel();
    let stop = tx.clone();
    let bank = Arc::new(Mutex::new(Bank::new(usize::MAX,usize::MAX,move |p| tx.send(p).unwrap())));
    let cfg = Config { workers, batch_ns: plan.work(), ..Config::default() };
    let mut scan = Scan::open(Table(plan.clone(), n), bank.clone(), cfg)
        .with_grain(plan.shape.rows());
    if !device { scan = scan.with_image(bytes as usize,|s| Some(Zeroes(s.len() as usize))); }
    let host = &Host { scan, threads: (0..workers).map(|_| OnceLock::new()).collect(),
        start: (!cfg!(feature="counts")).then(Instant::now) };
    let gate = &Barrier::new(workers + usize::from(device));
    let mut stats = Stats::default();
    thread::scope(|scope| {
        let mut threads = vec![];
        let reader = device.then(|| scope.spawn(move || {
            gate.wait();
            Stats::measure(|s| while let Ok(p) = rx.recv() {
                if p.is_empty() { break; }
                host.land(p, &rx, s);
            })
        }));
        for id in 0..workers {
            threads.push(scope.spawn(move || {
                host.threads[id].set(thread::current()).unwrap();
                gate.wait();
                Stats::measure(|s| host.work(id, s))
            }));
        }
        for t in threads { stats.add(t.join().unwrap()); }
        if let Some(reader) = reader {
            stop.send(vec![]).unwrap();
            stats.add(reader.join().unwrap());
        }
    });
    if device {
        eprintln!("{:?} {workers} moves {} into_io {} price_ns {}",plan.shape,stats.moves,stats.into_io,host.scan.move_ns());
    }
    stats.transfers = host.scan.transfers();
    stats.migrations = host.scan.migrations();
    stats.recipes = host.scan.recipes();
    let expected = plan.pieces.len() as u64 * n + n.div_ceil(8) * (plan.cells.len()/2) as u64;
    assert_eq!(stats.recipes, expected);
    assert_eq!((stats.batches, stats.sum), (n, sum));
    assert_eq!(stats.bytes, if device { bytes } else { 0 });
    if device {
        assert!(stats.reads > 0 && stats.reads <= reads);
        if cfg!(feature="counts") {
            let mut expected = vec![];
            for (pieces,count) in [(&plan.pieces,n),(&plan.cells,n.div_ceil(8))] {
                for pos in 0..count {
                    for b in pieces.iter().filter_map(|p| p.bytes) {
                        let s = plan.shape.span(pos,b);
                        expected.push((s.object,s.start,s.end));
                    }
                }
            }
            assert_eq!(coverage(std::mem::take(&mut stats.ranges)),coverage(expected));
        }
    } else { assert_eq!(stats.reads,0); }
    let b = bank.lock().unwrap();
    assert_eq!((b.drawn(), b.taken()), (0,0));
    stats
}

// Exact disjoint coverage permits joining adjacent physical requests.
fn coverage(mut spans: Vec<(u32,u64,u64)>) -> Vec<(u32,u64,u64)> {
    spans.sort_unstable();
    let mut result: Vec<(u32,u64,u64)> = vec![];
    for (file,start,end) in spans {
        if let Some((f,_,last)) = result.last_mut() && *f == file {
            assert!(*last <= start);
            if *last == start { *last = end; continue; }
        }
        result.push((file,start,end));
    }
    result
}
