//! The lock, measured with the real transitions: one scan, one owner behind a mutex.
//!
//! `lock <modes> <repeats> <shapes> <workers> <packets in µs> <traces>` prints one line per scan.
//! Modes are `raw` (the same private work with an atomic cursor and nothing shared), `local`, `io`
//! and `herd`. See docs/next/rounds/core.md for how it is built and run.

mod sample;
mod shape;
mod shell;

use std::env;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Barrier, Mutex, OnceLock};
use std::thread;
use std::time::Instant;

use scandal_next_core::{Bank, Config, Owner};

use shape::Shape;
use shell::{Mode, Shared, Stats};

fn raw(shape: Shape, n: u64, workers: usize) -> (u64, Vec<Stats>) {
    let (next, gate) = (AtomicU64::new(0), Barrier::new(workers));
    let times = thread::scope(|scope| {
        let threads = (0..workers).map(|_| {
            scope.spawn(|| {
                gate.wait();
                let begin = Instant::now();
                loop {
                    let pos = next.fetch_add(1, Relaxed);
                    if pos >= n {
                        return (begin, Instant::now());
                    }
                    shape.direct(pos);
                }
            })
        });
        let threads: Vec<_> = threads.collect();
        threads.into_iter().map(|thread| thread.join().unwrap()).collect::<Vec<_>>()
    });
    let begin = times.iter().map(|time| time.0).min().unwrap();
    let end = times.iter().map(|time| time.1).max().unwrap();
    ((end - begin).as_nanos() as u64, Vec::new())
}

fn scan(shape: Shape, n: u64, workers: usize, mode: Mode, packet: u64, trace: bool) -> (u64, Vec<Stats>) {
    // Small jobs fill a packet by the hundred, so the window is as wide as the packets of all workers.
    let cheapest = shape.stages().iter().copied().min().unwrap_or(1).max(1);
    let ahead = (512).max(workers * (packet / cheapest) as usize * 2);
    let config = Config { ahead, packet, join: 1 << 20, keep: 64, ..Config::default() };
    let mut bank = Bank::new(1 << 44, 64);
    let scan = bank.open();
    let root = (0..n).map(|pos| shape.root(pos)).collect();
    let shared = Shared {
        owner: Mutex::new(Owner::new(config, root)),
        bank: Mutex::new(bank),
        scan,
        reads: Mutex::new(Vec::new()),
        done: AtomicBool::new(false),
        threads: OnceLock::new(),
    };
    let gate = Barrier::new(workers + 2);
    let (shared, gate) = (&shared, &gate);
    let (wall, stats) = thread::scope(|scope| {
        let work = |index: usize| {
            scope.spawn(move || {
                gate.wait();
                let begin = Instant::now();
                let stats = shared.worker(index as u64, shape, mode, trace);
                (begin, Instant::now(), stats)
            })
        };
        let workers: Vec<_> = (0..workers).map(work).collect();
        let device = scope.spawn(move || {
            gate.wait();
            shared.device(mode, trace)
        });
        let threads = workers.iter().map(|worker| worker.thread().clone()).chain([device.thread().clone()]);
        shared.threads.set(threads.collect()).expect("set once");
        gate.wait();
        let done: Vec<_> = workers.into_iter().map(|worker| worker.join().unwrap()).collect();
        shared.done.store(true, Relaxed);
        device.thread().unpark();
        let begin = done.iter().map(|it| it.0).min().unwrap();
        let end = done.iter().map(|it| it.1).max().unwrap();
        let mut stats: Vec<Stats> = done.into_iter().map(|it| it.2).collect();
        stats.push(device.join().unwrap());
        ((end - begin).as_nanos() as u64, stats)
    });
    let sum = |field: fn(&Stats) -> u64| stats.iter().map(field).sum::<u64>();
    assert_eq!(sum(|s| s.outputs), n, "every batch comes out once");
    assert_eq!(sum(|s| s.rows), n * shape.rows());
    let bytes = sum(|s| s.bytes);
    assert!(bytes >= shape.expected_bytes(n) && (shape == Shape::Dict || bytes == shape.expected_bytes(n)), "{bytes} bytes read");
    let owner = shared.owner.lock().unwrap();
    owner.audit().expect("audit at the end");
    let bank = shared.bank.lock().unwrap();
    assert_eq!((bank.drawn(), bank.taken()), (0, 0), "charges and slots are back");
    (wall, stats)
}

fn main() {
    let args: Vec<String> = env::args().collect();
    shape::DRY.store(env::var_os("LOCK_DRY").is_some(), Relaxed);
    let sample = env::var("LOCK_SAMPLE").ok();
    if sample.is_some() {
        sample::start();
    }
    let modes: Vec<&str> = args[1].split(',').collect();
    let repeats: usize = args[2].parse().unwrap();
    let packets: Vec<u64> = args[5].split(',').map(|us| us.parse::<u64>().unwrap() * 1_000).collect();
    let traces: usize = args[6].parse().unwrap();
    let mut runs: Vec<(&str, u64)> = Vec::new();
    for mode in &modes {
        runs.extend(if *mode == "raw" { vec![(*mode, 0)] } else { packets.iter().map(|packet| (*mode, *packet)).collect() });
    }
    println!("shape,w,mode,packet,rep,trace,n,ns,sections,held,p50,p99,wait,idle,dwait99,packets,tasks,reports,reads,bytes,wakes,parks,in_report,in_step,in_arrive,in_issue,in_output");
    for shape in [Shape::Large, Shape::Small, Shape::Dict, Shape::Files, Shape::More] {
        if !args[3].contains(&format!("{shape:?}")) {
            continue;
        }
        for workers in args[4].split(',').map(|w| w.parse::<usize>().unwrap()) {
            let scale = if shape == Shape::Files { 4 } else { 12 };
            let n = shape.batches() * (workers as u64 / 2).clamp(1, scale);
            let n = env::var("LOCK_N").ok().and_then(|n| n.parse().ok()).unwrap_or(n);
            for rep in 0..repeats + traces {
                for at in 0..runs.len() {
                    let (name, packet) = runs[(at + rep) % runs.len()];
                    let trace = rep < traces;
                    let (wall, stats) = match name {
                        "raw" if trace => continue,
                        "raw" => raw(shape, n, workers),
                        "local" => scan(shape, n, workers, Mode::Local, packet, trace),
                        "io" => scan(shape, n, workers, Mode::Io, packet, trace),
                        "herd" => scan(shape, n, workers, Mode::Herd, packet, trace),
                        other => panic!("unknown mode {other}"),
                    };
                    let sum = |field: fn(&Stats) -> u64| stats.iter().map(field).sum::<u64>();
                    let mut held: Vec<u64> = stats.iter().flat_map(|s| &s.held).copied().collect();
                    held.sort_unstable();
                    let quantile = |list: &[u64], pct: usize| list.get(list.len() * pct / 100).copied().unwrap_or(0);
                    let wait: u64 = stats.iter().filter(|s| !s.device).flat_map(|s| &s.wait).sum();
                    let mut device: Vec<u64> = stats.iter().filter(|s| s.device).flat_map(|s| &s.wait).copied().collect();
                    device.sort_unstable();
                    println!(
                        "{shape:?},{workers},{name},{},{rep},{trace},{n},{wall},{},{},{},{},{wait},{},{},{},{},{},{},{},{},{},{},{},{},{},{}",
                        packet / 1_000,
                        sum(|s| s.sections),
                        held.iter().sum::<u64>(),
                        quantile(&held, 50),
                        quantile(&held, 99),
                        sum(|s| s.idle),
                        quantile(&device, 99),
                        sum(|s| s.packets),
                        sum(|s| s.tasks),
                        sum(|s| s.reports),
                        sum(|s| s.reads),
                        sum(|s| s.bytes),
                        sum(|s| s.wakes),
                        sum(|s| s.parks),
                        sum(|s| s.in_report),
                        sum(|s| s.in_step),
                        sum(|s| s.in_arrive),
                        sum(|s| s.in_arrive_step),
                        sum(|s| s.in_output),
                    );
                }
            }
        }
    }
    if let Some(path) = sample {
        sample::dump(&path);
    }
}
