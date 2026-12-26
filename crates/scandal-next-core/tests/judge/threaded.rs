//! The judge drives worker handles one turn at a time and owns all flights.
use super::*;
use scandal_next_core::{Bank, Budget, Config, Estimate, Link, Scan, Turned, Worker};
use scandal_next_core::seam::Device;
use std::task::Poll;
use std::sync::atomic::{AtomicU64,Ordering::Relaxed};

pub(super) struct Threaded {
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
        self.scan.ended() && bank.drawn()==0 && bank.taken()==0
    }
    fn memory(&self) -> usize { self.bank.lock().unwrap().drawn() }
    fn grant(&self,bytes: usize) { self.bank.lock().unwrap().set_memory(bytes,&mut vec![]); }
    fn wakes(&self) -> usize { self.scan.landing_wakes() as usize }
    fn prices(&self,_:u64) -> (u64,u64) {
        let estimate = self.link.estimate();
        (estimate.round_trip_bytes(),estimate.bytes_per_s)
    }
}
