//! Host for both reader and toy frontiers. Drive only on retained permits.
use std::sync::{Arc, Mutex, Barrier, OnceLock};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::thread::{self, Thread};
use std::task::Poll;
use std::time::Duration;
use scandal_next_core::{Scan, Bank, Config, Worker, Turned};
use scandal_next_core::seam::{Kinds, Frontier, Read, Name, Source, Span, Device, Batch, Failure};

#[derive(Default)]
struct DeviceQueue(Vec<(Read,Vec<u8>,Vec<u8>)>);
impl Device for DeviceQueue {
    fn submit<'n>(&mut self, reads: Vec<Read>, name: &'n dyn Fn(Source) -> Option<Name<'n>>) {
        for r in reads {
            assert_eq!(name(r.span.source).unwrap().source(),r.span.source);
            let n = name(r.span.source).unwrap();
            self.0.push((r,n.object.to_vec(),n.revision.to_vec()));
        }
    }
}

#[allow(dead_code)]
pub fn run<K: Kinds,F: Frontier<K>>(f: &F, workers: usize,
    fetch: impl Fn(Name<'_>, &Span) -> Result<K::Bytes,K::Error> + Sync,
) -> (Vec<Result<Batch<K>,Failure<K>>>,u64,u64) {
    let bank = Arc::new(Mutex::new(Bank::new(usize::MAX,128)));
    let scan = Scan::open(f,bank.clone(),Config { workers,..Config::default() });
    let result = drive(scan,workers,true,fetch);
    assert_eq!(bank.lock().unwrap().drawn(),0);
    result
}

pub fn drive<K: Kinds,F: Frontier<K>>(scan: Scan<K,F>, workers: usize, device: bool,
    fetch: impl Fn(Name<'_>, &Span) -> Result<K::Bytes,K::Error> + Sync,
) -> (Vec<Result<Batch<K>,Failure<K>>>,u64,u64) {
    let bytes = AtomicU64::new(0);
    let start = Barrier::new(workers+1);
    let threads: Vec<OnceLock<Thread>> = (0..workers).map(|_| OnceLock::new()).collect();
    let host = thread::current();
    let wake = || {
        let mut mask = scan.events().take_wakes();
        while mask != 0 {
            threads[mask.trailing_zeros() as usize].get().unwrap().unpark();
            mask &= mask-1;
        }
        if scan.events().take_host_wake() { host.unpark(); }
    };
    let mut out = vec![];
    let land = |(read,object,revision): (Read,Vec<u8>,Vec<u8>)| {
        bytes.fetch_add(read.span.len(),Relaxed);
        let answer = fetch(Name { object: &object, revision: &revision },&read.span);
        scan.land(read,answer,1);
        wake();
    };
    thread::scope(|s| {
        let (tx,rx) = std::sync::mpsc::channel();
        let send = device.then_some(tx);
        let land = &land;
        if device { s.spawn(move || { for request in rx { land(request); } }); }
        for (i,t) in threads.iter().enumerate() {
            let scan = &scan;
            let start = &start;
            let send = send.clone();
            s.spawn(move || {
                let mut w = Worker::new(i);
                let mut dev = DeviceQueue::default();
                let mut seed = 51+i;
                t.set(thread::current()).unwrap();
                start.wait();
                loop {
                    let result = scan.turn(&mut w,&|| 0,&mut dev);
                    wake();
                    if !dev.0.is_empty() {
                        while !dev.0.is_empty() {
                            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                            let request = dev.0.swap_remove(seed%dev.0.len());
                            if let Some(tx) = &send { tx.send(request).unwrap(); }
                            else { land(request); }
                        }
                        wake();
                    }
                    match result {
                        Turned::Done => break,
                        Turned::Did => {}
                        Turned::Idle(key) => if key.waiting() { thread::park_timeout(Duration::from_secs(2)); }
                    }
                }
            });
        }
        start.wait();
        for _ in 0..100_000 {
            let key = scan.events().register_host();
            match scan.next() {
                Poll::Ready(Some(item)) => out.push(item),
                Poll::Ready(None) => return,
                Poll::Pending => if key.waiting() { thread::park_timeout(Duration::from_millis(10)); }
            }
            wake();
        }
        scan.cancel(Failure::Lost(0..1));
        wake();
        panic!("scan stalled");
    });
    let recipes = scan.recipes();
    drop(scan);
    (out,bytes.load(Relaxed),recipes)
}
