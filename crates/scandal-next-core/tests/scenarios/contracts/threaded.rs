//! The judge drives worker handles one turn at a time and owns all flights.
use super::*;
use scandal_next_core::{Bank, Budget, Config, Estimate, Lack, Link, Scan, Teller, Turned, Who, Worker};
use scandal_next_core::seam::Device;
use std::task::Poll;
use std::sync::atomic::{AtomicU64,Ordering::Relaxed};

struct Threaded {
    scan: Scan<Test,Script>,
    bank: Budget,
    link: Arc<Link>,
    clock: AtomicU64,
    remaining: AtomicU64,
}

impl Core for Threaded {
    type Worker = Worker;
    fn worker(id: usize) -> Worker { Worker::new(id) }
    fn start(frontier: Script,c: host::Config) -> Self {
        let bank = Arc::new(Mutex::new(Bank::new(c.memory,c.flights)));
        let link = Arc::new(Link::new(Estimate { latency_ns: c.link.0*1000,bytes_per_s: c.link.1*1_000_000 }));
        let config = Config { workers: c.workers,link: link.clone(),..Config::default() };
        let scan = Scan::open(frontier,bank.clone(),config);
        Self { scan,bank,link,clock: 0.into(),remaining: c.limit.unwrap_or(u64::MAX).into() }
    }

    fn turn(&self,worker: &mut Worker,dev: &mut impl Device) -> bool {
        if self.done() { return false; }
        matches!(self.scan.turn(worker,&|| self.clock.load(Relaxed),dev),Turned::Did)
    }

    fn land(&self,read: Read,bytes: Result<Arc<[u8]>,u32>,elapsed: u64) {
        let at = self.clock.fetch_add(elapsed,Relaxed)+elapsed;
        self.scan.land(read,bytes,at);
    }

    fn next(&self) -> Option<Result<Batch<Test>,Fault<Test>>> {
        if self.remaining.load(Relaxed)==0 { return None; }
        let Poll::Ready(Some(item)) = self.scan.next() else { return None };
        if let Ok(batch) = &item {
            let _ = self.remaining.try_update(Relaxed,Relaxed,|left| Some(left.saturating_sub(batch.rows.count())));
        }
        Some(item)
    }

    fn done(&self) -> bool { self.remaining.load(Relaxed)==0 || self.scan.ended() }
    fn released(&self) -> bool {
        let bank = self.bank.lock().unwrap();
        self.scan.released() && bank.drawn()==0 && bank.taken()==0
    }
    fn memory(&self) -> usize { self.bank.lock().unwrap().drawn() }
    fn grant(&self,bytes: usize) { self.bank.lock().unwrap().set_memory(bytes,&mut vec![]); }
    fn wakes(&self) -> usize { self.scan.landing_wakes() as usize }
    fn prices(&self,_:u64) -> (u64,u64) {
        let estimate = self.link.estimate();
        (estimate.round_trip_bytes(),estimate.bytes_per_s)
    }
}

#[test]
fn threaded_scan() {
    threaded::<Threaded>();
}

#[test]
fn scan_contracts() {
    for seed in seeds(128) {
        for trial in Trial::all(seed) { judge::<Threaded>(trial, seed); }
    }
}

#[test]
fn generated_scan() { generated::<Threaded>(); }

#[test]
fn returned_slots_belong_to_the_oldest_waiting_scans() {
    let mut bank = Bank::new(0, 2);
    let [a, b, c, d] = std::array::from_fn(|_| bank.open());
    let mut wake = Vec::new();
    let fly = |bank: &mut Bank, scan, who| bank.account(scan).fly(0, 0, false, Who(who));
    assert_eq!(fly(&mut bank, a, 0), Ok(0));
    assert_eq!(fly(&mut bank, a, 0), Ok(0));
    for (scan, who) in [(b, 1), (c, 2), (b, 3), (d, 4)] {
        assert_eq!(fly(&mut bank, scan, who), Err(Lack::Slot));
    }
    bank.account(a).landed(&mut wake);
    assert_eq!(wake, [Who(1), Who(3)]);
    assert_eq!(fly(&mut bank, a, 0), Err(Lack::Slot));
    bank.account(a).landed(&mut wake);
    assert_eq!(wake.pop(), Some(Who(2)));
    assert_eq!(fly(&mut bank, c, 2), Ok(0));
    assert_eq!(fly(&mut bank, d, 4), Err(Lack::Slot));
    bank.account(b).end(&mut wake);
    assert_eq!(wake.pop(), Some(Who(4)));
    assert_eq!(fly(&mut bank, d, 4), Ok(0));
    bank.account(c).landed(&mut wake);
    assert_eq!(wake.pop(), Some(Who(0)));
    bank.account(d).landed(&mut wake);
    assert_eq!(bank.taken(), 0);
    bank.audit().unwrap();
}

#[test]
fn ending_a_scan_does_not_give_its_flight_to_a_peer() {
    for (memory, slots, shortage) in [(8, 2, Lack::Memory), (16, 1, Lack::Slot)] {
        let mut bank = Bank::new(memory, slots);
        let (first, peer) = (bank.open(), bank.open());
        let mut wake = vec![];
        assert_eq!(bank.account(first).fly(8, 0, false, Who(0)), Ok(8));
        let request = |bank: &mut Bank| bank.account(peer).fly(8, 0, false, Who(1));
        assert_eq!(request(&mut bank), Err(shortage));
        bank.account(first).end(&mut wake);
        assert_eq!(request(&mut bank), Err(shortage));
        assert!(wake.is_empty());
        bank.account(first).landed(&mut wake);
        bank.give(8, &mut wake);
        assert_eq!(wake, [Who(1)]);
        assert_eq!(request(&mut bank), Ok(8));
        bank.account(peer).landed(&mut wake);
        bank.give(8, &mut wake);
        assert_eq!((bank.drawn(), bank.taken()), (0, 0));
        bank.audit().unwrap();
    }
}
