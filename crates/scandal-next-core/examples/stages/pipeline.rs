use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::{Barrier, Mutex, OnceLock, mpsc};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::thread::{self, Thread};
use std::time::{Instant, Duration};

use scandal_next_core::{Bank, ScanId, Teller, Who};
use scandal_next_core::event::EventCount;
use scandal_next_core::stage::{Marks, Stage, View};

use super::{Case, Mode, Role::{self, *}, ROLES, burn};
use super::measure::{Change::*, Log};

const MOVE_US: u64 = 10;
type Request = (Instant, Vec<usize>);

struct Scan {
    c: Case,
    id: ScanId,
    index: usize,
    q: [Stage<usize>; 5],
    tx: mpsc::Sender<Request>,
    flight: AtomicU64,
    open: AtomicBool,
    blocked: AtomicBool,
    done: AtomicBool,
    sleep: [EventCount; 4],
    threads: Vec<OnceLock<Thread>>,
}

impl Scan {
    fn group(&self, r: Role) -> usize {
        if self.c.mode != Mode::Fixed { return 0 }
        self.c.split.iter().position(|&range| range == self.c.split[r as usize]).unwrap()
    }

    fn choose(&self, id: usize, current: Option<Role>, exact: bool) -> Option<Role> {
        let c = self.c;
        if c.mode == Mode::Fixed {
            let can = |r: &Role| {
                let (a,b) = c.split[*r as usize];
                (a..b).contains(&id) && (*r != Explore || self.open.load(Acquire))
                    && (*r != Io || !self.blocked.load(Acquire))
                    && !self.q[*r as usize].is_empty()
            };
            return current.filter(can).or_else(|| [Io, Landing, Cpu, Explore].into_iter().find(can));
        }
        let view = self.view(exact);
        if c.mode == Mode::Look && current == Some(Cpu) {
            if view.io.is_some_and(Marks::below_low) { return Some(Io); }
            if view.explore.is_some_and(|m| m.cover_ns == 0) && self.q[1].sample().finished <= self.q[2].sample().pushed {
                return Some(Explore);
            }
        }
        view.next(current).run
    }

    fn view(&self, exact: bool) -> View {
        let c = self.c;
        let samples = self.q.each_ref().map(Stage::sample);
        let stock = |i: usize| if exact { self.q[i].len() as u64 } else { samples[i].stock() };
        let [e, i, l, cpu, out] = std::array::from_fn(stock);
        let w = c.workers;
        let gap = samples[3].gap_ns(w);
        let marks = |n| Marks::new(n, w, gap, 0, MOVE_US * 1000);
        let flying = samples[1].finished.saturating_sub(samples[2].pushed);
        let ready = if matches!(c.mode, Mode::Flight | Mode::Look) { 0 } else { l + cpu };
        let io = Marks::new(flying + ready, w, gap, self.flight.load(Relaxed), MOVE_US * 1000);
        View {
            explore: (e > 0 && self.open.load(Acquire)).then(|| marks(i)),
            io: (i > 0 && !self.blocked.load(Acquire)).then_some(io),
            landing: (l > 0).then(|| marks(cpu)),
            cpu: (cpu > 0).then(|| Marks::new(out, w, samples[4].gap_ns(1), 0, MOVE_US * 1000)),
            deliverable: out > 0,
        }
    }

    fn signal(&self, role: Role, log: &mut Log) {
        let sleep = &self.sleep[self.group(role)];
        if !sleep.has_workers() { return }
        if self.c.mode != Mode::Fixed && !self.view(false).next(None).wake_worker { return }
        if let Some(id) = sleep.notify() {
            self.threads[id].get().unwrap().unpark();
            log.wakes += 1;
        }
    }

    fn worker(&self, id: usize, bank: &Mutex<Bank>, log: &mut Log) {
        let group = if self.c.mode == Mode::Fixed {
            self.c.split.iter().position(|&(a,b)| (a..b).contains(&id)).unwrap()
        } else { 0 };
        let mut current = None;
        let mut last = None;
        while !self.done.load(Acquire) {
            let Some(role) = self.choose(id, current, false) else {
                let key = self.sleep[group].register(id);
                current = None;
                if !self.done.load(Acquire) && self.choose(id, None, true).is_none() {
                    log.mark(Park);
                    while key.waiting() { thread::park(); }
                    log.mark(Resume);
                }
                continue;
            };
            let r = role as usize;
            let Some(packet) = self.q[r].pop(id) else { current = None; continue };
            if role == Io {
                let rejected = {
                    let mut b = bank.lock().unwrap();
                    let refused = b.account(self.id).fly(0, 0, false, Who(self.index as u64)).is_err();
                    if refused { self.blocked.store(true, Release); }
                    refused
                };
                if rejected {
                    self.q[r].push(id, packet);
                    current = None;
                    self.signal(Io, log);
                    continue;
                }
            }
            if last.is_some() && last != Some(role) {
                log.moves += 1;
                burn(MOVE_US);
            }
            current = Some(role);
            last = current;
            log.mark(Take(role));
            if self.c.mode != Mode::Fixed { self.signal(role, log); }
            let start = Instant::now();
            burn(self.c.cost[r]);
            self.q[r].finish(id, start.elapsed().as_nanos() as u64);
            log.mark(Give(role));
            if role == Cpu && packet[0] == 0 && self.c.resident() > 0 {
                self.open.store(true, Release);
                self.signal(Explore, log);
            }
            if role == Io {
                self.tx.send((Instant::now(), packet)).unwrap();
            } else {
                self.q[r+1].push(id, packet);
                if role == Cpu {
                    if self.sleep[0].notify_host() {
                        self.threads[self.c.workers].get().unwrap().unpark();
                        log.wakes += 1;
                    }
                } else {
                    self.signal(ROLES[r+1], log);
                }
            }
        }
    }

    fn host(&self, log: &mut Log) {
        let id = self.c.workers;
        let mut seen = vec![false; self.c.packets];
        for _ in 0..self.c.packets {
            let packet = loop {
                if let Some(p) = self.q[4].pop(id) { break p }
                let key = self.sleep[0].register_host();
                if let Some(p) = self.q[4].pop(id) { break p }
                while key.waiting() { thread::park(); }
            };
            assert!(!std::mem::replace(&mut seen[packet[0]], true));
            let start = Instant::now();
            burn(self.c.host);
            self.q[4].finish(id, start.elapsed().as_nanos() as u64);
            if self.c.mode != Mode::Fixed { self.signal(Cpu, log); }
        }
        log.finish = Some(Instant::now());
        self.done.store(true, Release);
        for event in &self.sleep {
            let (mask, _) = event.notify_all();
            for i in 0..id {
                if mask & (1 << i) != 0 {
                    self.threads[i].get().unwrap().unpark();
                    log.wakes += 1;
                }
            }
        }
    }

    fn device(&self, rx: mpsc::Receiver<Request>, scans: &[Scan], bank: &Mutex<Bank>, log: &mut Log) {
        let mut pending: BinaryHeap<Reverse<(Instant, Instant, Vec<usize>)>> = BinaryHeap::new();
        let mut wake = Vec::new();
        let mut left = self.c.packets - self.c.resident();
        let mut sum = 0;
        while left > 0 {
            let next = if let Some(Reverse((due, ..))) = pending.peek() {
                rx.recv_timeout(due.saturating_duration_since(Instant::now())).ok()
            } else { Some(rx.recv().unwrap()) };
            if let Some((start, packet)) = next {
                let cold = self.c.name == "pair" && self.index == 1 && packet[0] >= self.c.packets/2;
                let latency = if cold { 30_000 } else { self.c.latency };
                pending.push(Reverse((start + Duration::from_micros(latency), start, packet)));
                continue;
            }
            let Reverse((_, start, packet)) = pending.pop().unwrap();
            left -= 1;
            sum += start.elapsed().as_nanos() as u64;
            // Keep the host latency for one worker wave. These reads carry no bytes.
            let landed = self.c.packets - self.c.resident() - left;
            if landed >= self.c.workers {
                self.flight.store(sum / landed as u64, Relaxed);
            }
            log.mark(Arrive);
            self.q[2].push(self.c.workers, packet);
            {
                let mut b = bank.lock().unwrap();
                b.account(self.id).landed(&mut wake);
                for &Who(i) in &wake { scans[i as usize].blocked.store(false, Release); }
            }
            for Who(i) in wake.drain(..) { scans[i as usize].signal(Io, log); }
            self.signal(Landing, log);
        }
    }
}

pub fn run(c: Case) -> (Instant, Vec<Vec<Log>>) {
    let mut bank = Bank::new(0, c.slots);
    let (scans, receivers): (Vec<_>, Vec<_>) = (0..if c.name == "pair" { 2 } else { 1 }).map(|index| {
        let (tx, rx) = mpsc::channel();
        let q = std::array::from_fn(|_| Stage::new(c.workers + 1));
        for i in 0..c.packets {
            q[if i < c.resident() { 3 } else { 0 }].push(c.workers, vec![i]);
        }
        (Scan {
            c, index, id: bank.open(), q, tx, flight: AtomicU64::new(c.estimate_us.saturating_mul(1000)),
            open: (c.resident() == 0).into(), blocked: false.into(), done: false.into(), sleep: Default::default(),
            threads: (0..=c.workers).map(|_| OnceLock::new()).collect(),
        }, rx)
    }).unzip();
    let bank = &Mutex::new(bank);
    let gate = &Barrier::new(1 + scans.len() * (c.workers + 2));
    let all = &scans[..];
    let result = thread::scope(|scope| {
        let mut handles = Vec::new();
        for (s, rx) in scans.iter().zip(receivers) {
            let mut scan = Vec::new();
            for i in 0..=c.workers {
                scan.push(scope.spawn(move || {
                    s.threads[i].set(thread::current()).unwrap();
                    gate.wait();
                    Log::record(|l| if i == c.workers { s.host(l) } else { s.worker(i, bank, l) })
                }));
            }
            scan.push(scope.spawn(move || {
                gate.wait();
                Log::record(|l| s.device(rx, all, bank, l))
            }));
            handles.push(scan);
        }
        let start = Instant::now();
        gate.wait();
        (start, handles.into_iter().map(|scan| scan.into_iter().map(|h| h.join().unwrap()).collect()).collect())
    });
    assert_eq!(bank.lock().unwrap().taken(), 0);
    result
}
