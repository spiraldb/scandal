//! Standalone packet producers and one I/O owner. Counts first, then thread CPU.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::ops::Range;
use std::thread;
use std::sync::mpsc::sync_channel;
use scandal_next_core::{Bank, Link, lock_count, fetch::{Reads, Waiter}, seam::*};
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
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

// Linux CLOCK_THREAD_CPUTIME_ID includes the last partial scheduler tick.
fn on_core() -> u64 {
    if cfg!(feature="counts") { return 0; }
    unsafe extern "C" { fn clock_gettime(clock: i32, time: *mut [i64;2]) -> i32; }
    let mut t = [0;2];
    // SAFETY: on Linux x86_64 timespec is two consecutive i64 fields.
    assert_eq!(unsafe { clock_gettime(3, &mut t) }, 0);
    (t[0]*1_000_000_000+t[1]) as u64
}


#[derive(Clone, Debug, Eq, Hash, PartialEq, Copy)]
struct Test;
impl Kinds for Test {
    type Bytes = Data;
    type Selection = Test;
    type Error = u8;
}
impl Selection for Test {
    fn all(_: Range<u64>) -> Self { unreachable!() }
    fn count(&self) -> u64 { unreachable!() }
    fn first(&self, _: u64) -> Self { unreachable!() }
    fn clip(&self, _: &Range<u64>) -> Self { unreachable!() }
    fn meets(&self, _: &Range<u64>) -> bool { unreachable!() }
    fn and(&self, _: &Self) -> Self { unreachable!() }
}

#[derive(Clone, Copy)]
struct Data(u64);
impl Buffer for Data {
    fn len(&self) -> usize { 8 }
    fn slice(&self, r: Range<usize>) -> Self { assert_eq!(r, 0..8); *self }
    fn concat(_: &[Self]) -> Self { unreachable!() }
}
#[derive(Clone)]
struct User(u64);
impl Waiter for User {
    fn live(&self) -> bool { true }
}

fn measure(f: impl FnOnce()) -> [u64;3] {
    let before = (allocations(), lock_count(), on_core());
    f();
    [allocations()-before.0, lock_count()-before.1, on_core()-before.2]
}

fn run(w: usize, n: usize, objects: usize) {
    let sources = (0..objects).map(|i| Source::new(&i.to_le_bytes(), &[0])).collect::<Vec<_>>();
    let ordinals: HashMap<_,_> = sources.iter().copied().zip(0..objects).collect();
    let mut bank = Bank::new(usize::MAX, 16);
    let id = bank.open();
    let mut t = Reads::<Test,User>::new(Arc::new(Mutex::new(bank)), id, Link::default());
    let mut sum = [0;3];
    let packets = n/16;
    let mut core = 0;
    let runs = packets.div_ceil(16);
    let make = |p: usize| std::array::from_fn::<_, 16, _>(|j| {
        let i = 16*p+j;
        let at = (i/objects) as u64 * 16;
        (Span::new(sources[i%objects], at..at+8), User(i as u64))
    });
    thread::scope(|scope| {
        let mut handles = vec![];
        let mut lanes = vec![];
        for j in 0..w-1 {
            let (tx, rx) = sync_channel(2);
            lanes.push(rx);
            let build = &make;
            handles.push(scope.spawn(move || measure(|| {
                for run in (j..runs).step_by(w-1) {
                    let packets = (run*16..packets.min(run*16+16)).map(build).collect::<Vec<_>>();
                    tx.send(packets).unwrap();
                }
            })));
        }
        sum = measure(|| {
            for run in 0..runs {
                let incoming = if w == 1 {
                    (run*16..packets.min(run*16+16)).map(make).collect()
                } else {
                    lanes[run % (w-1)].recv().unwrap()
                };
                let start = on_core();
                for packet in incoming {
                    let flights = t.issue(packet, |_| false, 1);
                    assert_eq!(flights.len(), 16);
                    for f in flights {
                        let object = ordinals[&f.span.source];
                        let at = f.span.bytes.start/16 * objects as u64 + object as u64;
                        t.land(f, Ok(Data(at)), 2);
                    }
                    assert_eq!(t.ready().map(|(u, r)| assert_eq!(r.unwrap().0, u.0)).count(), 16);
                }
                core += on_core()-start;
            }
        });
        #[cfg(feature = "counts")]
        {
            let mut prices = None;
            let publication = measure(|| prices = Some(t.snapshot(2)));
            let prices = prices.unwrap();
            let query = measure(|| {
                for source in &sources {
                    let span = Span::new(*source, 4..12);
                    assert_eq!(prices.cost(&[span]), 4);
                }
            });
            println!("snapshot requests={n} alloc={} locks={} quotes={} alloc={} locks={}",
                     publication[0], publication[1], objects, query[0], query[1]);
            assert_eq!(query, [0;3]);
        }
        let teardown = measure(|| drop(t));
        core += teardown[2];
        for (total, extra) in sum.iter_mut().zip(teardown) { *total += extra; }
        for h in handles {
            for (s, x) in sum.iter_mut().zip(h.join().unwrap()) { *s += x; }
        }
    });
    let [a,l,c] = sum.map(|x| x as f64/n as f64);
    let io = core as f64/n as f64;
    println!("workers={w} requests={n} objects={objects} alloc={a:.3} core_locks={l:.3} cpu_ns={c:.1} fetch_ns={io:.1}");
    assert!(a <= 3.0 && l <= 3.0);
}

fn main() {
    for _ in 0..if cfg!(feature="counts") { 1 } else { 5 } {
        for n in [10_000, 100_000] {
            for w in [1,32] { run(w,n,1000); }
        }
    }
}
