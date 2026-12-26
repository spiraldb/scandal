//! Host for both reader and toy frontiers. Drive only on retained permits.
use std::sync::{Arc, Mutex, Barrier, OnceLock};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc;
use std::thread::{self, Thread};
use std::task::Poll;
use std::time::Duration;
use scandal_next_core::{Scan, Bank, Budget, Config, Worker, Turned};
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
    drive(workers,shuffled,usize::MAX,128,
        |bank| Scan::open(f,bank,Config { workers,..Config::default() }),fetch)
}

pub fn drive<K: Kinds,F: Frontier<K>>(workers: usize, device: bool, memory: usize, slots: usize,
    open: impl FnOnce(Budget<K>) -> Scan<K,F>,
    fetch: impl Fn(Name<'_>, &Span) -> Result<K::Bytes,K::Error> + Sync,
) -> (Vec<Result<Batch<K>,Failure<K>>>,u64,u64) {
    let (tx,rx) = mpsc::channel();
    let stop = tx.clone();
    let bank = Arc::new(Mutex::new(Bank::new(memory,slots,move |packet| {
        let _ = tx.send(packet);
    })));
    let scan = open(bank.clone());
    let bytes = AtomicU64::new(0);
    let start = Barrier::new(workers+1);
    let threads: Vec<OnceLock<Thread>> = (0..workers).map(|_| OnceLock::new()).collect();
    let host = thread::current();
    let wake = || {
        let mut mask = scan.take_wakes();
        while mask != 0 {
            threads[mask.trailing_zeros() as usize].get().unwrap().unpark();
            mask &= mask-1;
        }
        if scan.take_host_wake() { host.unpark(); }
    };
    let mut out = vec![];
    let land = |read: Read<K>| {
        bytes.fetch_add(read.span().len(),Relaxed);
        let answer = fetch(read.name(),read.span());
        // This memory driver issues at zero. A positive landing time would
        // train a fictitious link and change the planner relative to Serial.
        read.take(0).complete(answer,0);
        wake();
    };
    let (inline,remote) = if device { (None,Some(rx)) } else { (Some(Mutex::new(rx)),None) };
    thread::scope(|s| {
        let land = &land;
        if let Some(rx) = remote {
            s.spawn(move || {
                let mut seed = 51usize;
                for mut packet in rx {
                    if packet.is_empty() { break; }
                    while !packet.is_empty() {
                        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                        land(packet.swap_remove(seed%packet.len()));
                    }
                }
            });
        }
        let inline = &inline;
        for (i,t) in threads.iter().enumerate() {
            let scan = &scan;
            let start = &start;
            s.spawn(move || {
                let mut w = Worker::new(i);
                t.set(thread::current()).unwrap();
                start.wait();
                loop {
                    let result = scan.turn(&mut w,&|| 0);
                    wake();
                    if let Some(queue) = inline {
                        loop {
                            let Ok(packet) = queue.lock().unwrap().try_recv() else { break };
                            for read in packet { land(read); }
                        }
                    }
                    match result {
                        Turned::Done => break,
                        Turned::Did => {}
                        Turned::Idle => thread::park(),
                    }
                }
            });
        }
        start.wait();
        for _ in 0..100_000 {
            match scan.next(1) {
                Poll::Ready(Some(item)) => out.push(item),
                Poll::Ready(None) => { wake(); let _ = stop.send(vec![]); return; }
                Poll::Pending => thread::park_timeout(Duration::from_millis(10)),
            }
            wake();
        }
        scan.cancel(Failure::Lost(0..1));
        wake();
        let _ = stop.send(vec![]);
        panic!("scan stalled");
    });
    let recipes = scan.recipes();
    drop(scan);
    assert_eq!(bank.lock().unwrap().drawn(),0);
    (out,bytes.load(Relaxed),recipes)
}
