//! Host for both reader and toy frontiers. Drive only on retained permits.
use std::sync::{Arc, Mutex, Barrier, OnceLock};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::thread::{self, Thread};
use std::task::Poll;
use std::time::Duration;
use scandal_next_core::{Scan, Bank, Config, Worker, Turned};
use scandal_next_core::seam::{Kinds, Frontier, Read, Name, Span, Batch, Failure};

#[allow(dead_code)]
pub fn run<K: Kinds,F: Frontier<K>>(f: &F, workers: usize,
    fetch: impl Fn(Name<'_>, &Span) -> Result<K::Bytes,K::Error> + Sync,
) -> (Vec<Result<Batch<K>,Failure<K>>>,u64,u64) {
    run_order(f,workers,true,fetch)
}

pub fn run_order<K: Kinds,F: Frontier<K>>(f: &F, workers: usize, shuffled: bool,
    fetch: impl Fn(Name<'_>, &Span) -> Result<K::Bytes,K::Error> + Sync,
) -> (Vec<Result<Batch<K>,Failure<K>>>,u64,u64) {
    let bank = Arc::new(Mutex::new(Bank::new(usize::MAX,128)));
    let scan = Scan::open(f,bank.clone(),Config { workers,..Config::default() });
    let result = drive(scan,workers,shuffled,fetch);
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
    let land = |read: Read<K>| {
        bytes.fetch_add(read.span().len(),Relaxed);
        let answer = fetch(read.name(),read.span());
        // This memory driver issues at zero. A positive landing time would
        // train a fictitious link and change the planner relative to Serial.
        read.complete(answer,0);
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
                let mut seed = 51+i;
                t.set(thread::current()).unwrap();
                start.wait();
                loop {
                    let result = scan.turn(&mut w,&|| 0);
                    wake();
                    if let Turned::Reads(mut dev) = result {
                        while !dev.is_empty() {
                            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                            let request = if device { dev.swap_remove(seed%dev.len()) } else { dev.remove(0) };
                            if let Some(tx) = &send { tx.send(request).unwrap(); }
                            else { land(request); }
                        }
                        wake();
                        continue;
                    }
                    match result {
                        Turned::Reads(_) => unreachable!(),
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
