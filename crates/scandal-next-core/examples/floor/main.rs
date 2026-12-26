//! floor WORKERS REPEATS [BATCHES]. Alternate private work, resident and device.
mod bare;
mod declare;
mod measure;
mod shape;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::env;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use bare::raw;
use shape::Shape;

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
    unsafe extern "C" { fn clock_gettime(clock: i32, time: *mut [i64;2]) -> i32; }
    let mut t = [0;2];
    // SAFETY: on Linux x86_64 timespec is two consecutive i64 fields.
    assert_eq!(unsafe { clock_gettime(3, &mut t) }, 0);
    (t[0]*1_000_000_000+t[1]) as u64
}


fn main() {
    let args: Vec<_> = env::args().collect();
    let workers = args[1].parse().unwrap();
    let reps = args[2].parse().unwrap();
    let counts = cfg!(feature="counts");
    let move_ns = measure::move_price(workers);
    eprintln!("workers {workers} decision {move_ns} ns");
    shape::DRY.store(counts, Relaxed);
    if !counts { eprintln!("steps/us {}",shape::calibrate()); }
    println!("shape,w,rep,mode,n,core,locks,wakes,allocs,moves,submits");
    for shape in [Shape::Large,Shape::Small,Shape::Dict,Shape::More,Shape::Wide,Shape::Files,Shape::Whole] {
        let plan = Arc::new(shape.plan());
        let n = args.get(3).map_or(shape.batches()*4, |n| n.parse().unwrap());
        let sum = (0..n).map(|pos| plan.expect(pos)).fold(0u64,u64::wrapping_add);
        for rep in 0..reps {
            for i in 0..3 {
                let mode = ["raw","resident","device"][(rep+i)%3];
                if mode == "raw" {
                    if !counts { println!("{shape:?},{workers},{rep},raw,{n},{},0,0,0,0,0",raw(&plan,n,workers)); }
                } else {
                    let s = measure::scan(plan.clone(),n,workers,mode=="device",sum,move_ns);
                    println!("{shape:?},{workers},{rep},{mode},{n},{},{},{},{},{},{}",s.core,s.locks,s.wakes,s.allocs,s.moves,s.submits);
                }
            }
        }
    }
}
