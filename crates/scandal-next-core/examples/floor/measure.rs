use std::sync::{Arc, Barrier, Mutex, OnceLock, mpsc};
use std::thread::{self, Thread};
use std::time::Instant;

use scandal_next_core::{Bank, Config, Device, Read, Scan, Turned, Worker, lock_count};
use scandal_next_core::stage::{Marks, Role, View};
use std::hint::black_box;
use super::{shape::Plan, allocations, declare, on_core};

#[derive(Default)]
pub struct Stats {
    pub core: u64,
    pub locks: u64,
    pub wakes: u64,
    pub allocs: u64,
    pub moves: u64,
    pub submits: u64,
    reads: u64,
    bytes: u64,
    batches: u64,
    sum: u64,
}

impl Stats {
    fn measure(f: impl FnOnce(&mut Stats)) -> Self {
        let mut stats = Self::default();
        let (before, locks, alloc) = (on_core(), lock_count(), allocations());
        f(&mut stats);
        stats.allocs = allocations()-alloc;
        stats.locks = lock_count()-locks;
        stats.core = on_core()-before;
        stats
    }

    fn add(&mut self, s: Self) {
        self.core += s.core;
        self.locks += s.locks;
        self.wakes += s.wakes;
        self.allocs += s.allocs;
        self.moves += s.moves;
        self.submits += s.submits;
        self.reads += s.reads;
        self.bytes += s.bytes;
        self.batches += s.batches;
        self.sum = self.sum.wrapping_add(s.sum);
    }
}

struct Host {
    scan: Scan,
    threads: Vec<OnceLock<Thread>>,
    start: Instant,
    // Synthetic immutable data, shared by equal length. Values in this
    // workload are fingerprints of the spans, independent of the contents.
    data: Vec<Arc<[u8]>>,
}

impl Host {
    fn now(&self) -> u64 { self.start.elapsed().as_nanos() as u64 }

    fn land(&self, packet: Vec<Read>) {
        let bytes = packet.into_iter().map(|r| {
            let data = self.data.iter().find(|b| b.len() as u64 == r.span().len()).unwrap();
            (r,Ok(data.clone()))
        }).collect();
        self.scan.land_packet(bytes, self.now());
    }

    fn wake(&self, stats: &mut Stats) {
        let mut mask = self.scan.take_wakes();
        stats.wakes += mask.count_ones() as u64;
        while mask != 0 {
            self.threads[mask.trailing_zeros() as usize].get().unwrap().unpark();
            mask &= mask-1;
        }
    }

    fn run(&self, id: usize, tx: Option<mpsc::Sender<Vec<Read>>>, stats: &mut Stats) {
        let mut disk = Disk { host: self, tx, counts: Stats::default() };
        let mut worker = Worker::new(id);
        let mut last = None;
        loop {
            let state = self.scan.turn(&mut worker, self.now(), &mut disk);
            if state == Turned::Did {
                if last.is_some() && last != worker.role() { stats.moves += 1; }
                last = worker.role();
            }
            while let Some(batch) = self.scan.next() {
                let b = batch.unwrap();
                stats.sum = stats.sum.wrapping_add(*b.value.downcast_ref::<u64>().unwrap());
                stats.batches += 1;
            }
            self.wake(stats);
            match state {
                Turned::Done => break,
                Turned::Did => (),
                Turned::Idle(key) => while key.waiting() { thread::park(); },
            }
        }
        stats.add(disk.counts);
    }
}

struct Disk<'a> {
    host: &'a Host,
    tx: Option<mpsc::Sender<Vec<Read>>>,
    counts: Stats,
}

impl Device for Disk<'_> {
    fn submit(&mut self, reads: Vec<Read>) {
        self.counts.submits += 1;
        self.counts.reads += reads.len() as u64;
        self.counts.bytes += reads.iter().map(|r| r.span().len()).sum::<u64>();
        if let Some(tx) = &self.tx { tx.send(reads).unwrap(); }
        else { self.host.land(reads); }
    }
}

// This host does no setup on a move. Price one successful role decision.
pub fn move_price(workers: usize) -> u64 {
    let marks = Marks::new(0, workers, 1_000_000 / workers as u64, 0, 0);
    let view = View { io: Some(marks), ..View::default() };
    let start = on_core();
    for _ in 0..100_000 { black_box(black_box(view).next(Some(Role::Cpu))); }
    (on_core()-start).div_ceil(100_000)
}

pub fn scan(plan: Arc<Plan>, n: u64, workers: usize, device: bool, sum: u64, move_ns: u64) -> Stats {
    let mut sizes: Vec<_> = plan.pieces.iter().chain(&plan.cells).filter_map(|p| p.bytes)
        .map(|b| plan.shape.span(0,b)).map(|s| (s.end-s.start) as usize).collect();
    sizes.sort();
    sizes.dedup();
    let config = Config { workers, move_ns, batch_ns: plan.work(), ..Config::default() };
    let bank = Arc::new(Mutex::new(Bank::new(usize::MAX,usize::MAX)));
    let host = &Host {
        scan: Scan::configured(declare::tree(plan.clone(),0,n),bank.clone(),None,true,config),
        threads: (0..workers).map(|_| OnceLock::new()).collect(),
        start: Instant::now(),
        data: sizes.into_iter().map(|size| vec![0;size].into()).collect(),
    };
    let gate = &Barrier::new(workers + usize::from(device));
    let mut stats = Stats::default();
    thread::scope(|scope| {
        let (tx,rx) = mpsc::channel();
        let mut handles = vec![];
        if device {
            handles.push(scope.spawn(move || {
                gate.wait();
                Stats::measure(|s| while let Ok(packet) = rx.recv() {
                    host.land(packet);
                    host.wake(s);
                })
            }));
        }
        for id in 0..workers {
            let tx = device.then(|| tx.clone());
            handles.push(scope.spawn(move || {
                host.threads[id].set(thread::current()).unwrap();
                gate.wait();
                Stats::measure(|s| host.run(id,tx,s))
            }));
        }
        drop(tx);
        for handle in handles { stats.add(handle.join().unwrap()); }
    });
    assert_eq!((stats.reads,stats.bytes), plan.expected_reads(n));
    assert_eq!((stats.batches, stats.sum), (n, sum));
    assert_eq!(bank.lock().unwrap().drawn(),0);
    stats
}
