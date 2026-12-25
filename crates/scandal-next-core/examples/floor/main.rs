//! The floor of docs/next/queues.md: what a scan keeps of its private work when every read and
//! every piece of work has a key, behind rings of packets, with roles fixed by hand and no policy.
//!
//! `floor <variants> <repeats> <shapes> <workers> [packets]` prints one line per scan. A variant is
//! `raw` (the private work alone, positions from an atomic cursor) or `<keys>-<bytes>-<roles>`:
//! keys are `block` (the keyed results of a region in one block), `each` (a block for each key) or
//! `bare` (no keys); bytes are `local` (resident: whoever issues a read lands it) or `io` (a device
//! thread lands them); roles are `keep` (a worker runs what it makes) or `split` (workers for the
//! frontier, for I/O and for the rest, `FLOOR_ROLES=frontier,io`). Packets are counted in items; 0
//! means a millisecond of work. `floor micro <threads>` prints what single transitions cost. With
//! `FLOOR_SEARCH` an input in the asker's own scope is searched for by key, not found by its declaration.

mod bare;
mod block;
mod micro;
mod pipe;
mod reads;
mod shape;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::env;
use std::fs;
use std::sync::Barrier;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed, Ordering::SeqCst};
use std::thread;
use std::time::Instant;

use pipe::{Engine, Pipe, Role, Stats};
use shape::{Plan, Shape};

thread_local! {
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

/// Counts the allocations of each thread.
struct Counting;

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        unsafe { System.alloc(layout) }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        unsafe { System.dealloc(at, layout) }
    }

    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        unsafe { System.realloc(at, layout, size) }
    }
}

#[global_allocator]
static GLOBAL: Counting = Counting;

fn allocations() -> u64 {
    ALLOCATIONS.with(Cell::get)
}

/// Nanoseconds this thread has been on a core.
fn on_core() -> u64 {
    let stat = fs::read_to_string("/proc/thread-self/schedstat").expect("schedstat");
    stat.split(' ').next().and_then(|ns| ns.parse().ok()).expect("nanoseconds on a core")
}

/// Wall time and time on cores of the control.
fn raw(plan: &Plan, n: u64, workers: usize) -> (u64, u64) {
    let (next, gate) = (AtomicU64::new(0), Barrier::new(workers));
    let times: Vec<(Instant, Instant, u64)> = thread::scope(|scope| {
        let threads: Vec<_> = (0..workers).map(|_| scope.spawn(|| {
            gate.wait();
            let (begin, before) = (Instant::now(), on_core());
            loop {
                let pos = next.fetch_add(1, Relaxed);
                if pos >= n {
                    return (begin, Instant::now(), on_core() - before);
                }
                plan.direct(pos);
            }
        })).collect();
        threads.into_iter().map(|thread| thread.join().unwrap()).collect()
    });
    let begin = times.iter().map(|time| time.0).min().unwrap();
    ((times.iter().map(|time| time.1).max().unwrap() - begin).as_nanos() as u64, times.iter().map(|time| time.2).sum())
}

/// Who does what: everything, or `frontier` workers at the frontier, `io` at I/O and the rest at work.
#[derive(Clone, Copy)]
struct Roles {
    keep: bool,
    frontier: usize,
    io: usize,
}

/// Wall time, time on cores of the workers and the device, counts, and the sum of the batches' values.
fn scan<E: Engine>(engine: &E, plan: &Plan, n: u64, workers: usize, roles: Roles, local: bool, packet: usize) -> (u64, u64, Stats, u64) {
    // The window: two packets for each worker, or `FLOOR_AHEAD` packets for each.
    let each = env::var("FLOOR_AHEAD").ok().and_then(|packets| packets.parse().ok()).unwrap_or(2);
    let ahead = 512.max(workers * packet * each) as u64;
    let pipe = Pipe::new(engine, n, ahead, packet, local);
    let gate = Barrier::new(workers + 1);
    let (pipe, gate) = (&pipe, &gate);
    let (wall, core, stats) = thread::scope(|scope| {
        let device = scope.spawn(move || {
            pipe.run_device();
            (allocations(), on_core())
        });
        pipe.device.set(device.thread().clone()).expect("set once");
        let work = |index: usize| {
            let role = match index {
                _ if roles.keep => Role::Keep,
                at if at < roles.frontier => Role::Frontier,
                at if at < roles.frontier + roles.io => Role::Io,
                _ => Role::Cpu,
            };
            scope.spawn(move || {
                gate.wait();
                let (begin, before, core) = (Instant::now(), allocations(), on_core());
                let mut stats = pipe.worker(role);
                let (end, core) = (Instant::now(), on_core() - core);
                stats.allocs = allocations() - before;
                (begin, end, stats, core)
            })
        };
        let threads: Vec<_> = (0..workers).map(work).collect();
        gate.wait();
        let done: Vec<_> = threads.into_iter().map(|thread| thread.join().unwrap()).collect();
        pipe.done.store(true, SeqCst);
        device.thread().unpark();
        let (allocs, core) = device.join().unwrap();
        let mut sum = Stats { allocs, ..Stats::default() };
        let core = core + done.iter().map(|it| it.3).sum::<u64>();
        for (_, _, stats, _) in &done {
            let fields: [(&mut u64, u64); 9] = [
                (&mut sum.slots, stats.slots),
                (&mut sum.asks, stats.asks),
                (&mut sum.locks, stats.locks),
                (&mut sum.wakes, stats.wakes),
                (&mut sum.allocs, stats.allocs),
                (&mut sum.parks, stats.parks),
                (&mut sum.reads, stats.reads),
                (&mut sum.bytes, stats.bytes),
                (&mut sum.packets, stats.packets),
            ];
            fields.into_iter().for_each(|(into, add)| *into += add);
        }
        let begin = done.iter().map(|it| it.0).min().unwrap();
        ((done.iter().map(|it| it.1).max().unwrap() - begin).as_nanos() as u64, core, sum)
    });
    let output = pipe.output.lock().unwrap();
    assert_eq!(output.count, n, "every batch comes out once");
    assert_eq!((stats.reads, stats.bytes), plan.expected_reads(n), "reads and bytes");
    (wall, core, stats, output.sum)
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let search = env::var_os("FLOOR_SEARCH").is_some();
    if args[1] == "micro" {
        shape::DRY.store(true, Relaxed);
        return micro::run(&args[2].split(',').map(|count| count.parse().unwrap()).collect::<Vec<usize>>(), search);
    }
    shape::DRY.store(env::var_os("FLOOR_DRY").is_some(), Relaxed);
    eprintln!("{} steps of work in a microsecond", shape::calibrate());
    let repeats: usize = args[2].parse().unwrap();
    let packets: Vec<usize> = args.get(5).map_or(vec![0], |list| list.split(',').map(|packet| packet.parse().unwrap()).collect());
    let mut runs: Vec<(&str, usize)> = Vec::new();
    for variant in args[1].split(',') {
        runs.extend(if variant == "raw" { vec![(variant, 0)] } else { packets.iter().map(|packet| (variant, *packet)).collect() });
    }
    println!("shape,w,variant,packet,rep,n,ns,core,slots,asks,locks,wakes,allocs,parks,reads,bytes,packets");
    for shape in [Shape::Large, Shape::Small, Shape::Dict, Shape::More, Shape::Wide, Shape::Files, Shape::Whole] {
        if !args[3].split(',').any(|name| name == format!("{shape:?}")) {
            continue;
        }
        for workers in args[4].split(',').map(|w| w.parse::<usize>().unwrap()) {
            let scale = if shape.files() { 4 } else { 12 };
            let n = shape.batches() * (workers as u64 / 2).clamp(1, scale);
            let n = env::var("FLOOR_N").ok().and_then(|n| n.parse().ok()).unwrap_or(n);
            let expected = shape.plan();
            let sum = (0..n).fold(0u64, |sum, pos| sum.wrapping_add(expected.expect(pos)));
            for rep in 0..repeats {
                for at in 0..runs.len() {
                    let (variant, packet) = runs[(at + rep) % runs.len()];
                    let plan = shape.plan();
                    let items = if packet == 0 { (1_000_000 / plan.work()).max(1) as usize } else { packet };
                    let (wall, core, stats) = if variant == "raw" {
                        let (wall, core) = raw(&plan, n, workers);
                        (wall, core, Stats::default())
                    } else {
                        let parts: Vec<&str> = variant.split('-').collect();
                        let local = match parts[1] {
                            "local" => true,
                            "io" => false,
                            other => panic!("unknown bytes {other}"),
                        };
                        let mut roles = Roles { keep: parts[2] == "keep" || workers < 3, frontier: ((workers as f64 * plan.explore()).round() as usize).clamp(1, workers), io: (workers / 16).max(1) };
                        if let Ok(given) = env::var("FLOOR_ROLES") {
                            let given: Vec<usize> = given.split(',').map(|count| count.parse().unwrap()).collect();
                            (roles.frontier, roles.io) = (given[0], given[1]);
                        }
                        match parts[0] {
                            "bare" => {
                                let (wall, core, stats, _) = scan(&bare::Bare { plan: shape.plan() }, &plan, n, workers, roles, local, items);
                                (wall, core, stats)
                            }
                            keys @ ("block" | "each") => {
                                let engine = block::Keyed::new(shape.plan(), keys == "each", search, n);
                                let (wall, core, stats, got) = scan(&engine, &plan, n, workers, roles, local, items);
                                assert_eq!(got, sum, "the values of the batches");
                                (wall, core, stats)
                            }
                            other => panic!("unknown keys {other}"),
                        }
                    };
                    let Stats { slots, asks, locks, wakes, allocs, parks, reads, bytes, packets } = stats;
                    println!("{shape:?},{workers},{variant},{items},{rep},{n},{wall},{core},{slots},{asks},{locks},{wakes},{allocs},{parks},{reads},{bytes},{packets}");
                }
            }
        }
    }
}
