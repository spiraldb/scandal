//! cargo +ohm run -p scandal-next-core --example floor --release -- WORKERS REPS [BATCHES]
//! Three rotating arms with the same calibration and work graph. Wide also
//! runs a direct device control after each rotation. FLOOR_WIDE selects it alone
//! together with its paired raw, resident and device arms.
mod measure;
#[allow(dead_code)] mod shape;
mod bare;
mod declare;

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::env;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use bare::raw;
use shape::Shape;

thread_local! {
    static FOREIGN: Cell<u64> = const { Cell::new(0) };
    static ALLOCATIONS: Cell<u64> = const { Cell::new(0) };
}

/// Counts the allocations of each thread.
struct Counting;

// Only in the dry run, prefix each allocation with the allocating
// thread's TLS address. Layout::extend preserves alignment of the payload.
fn prefixed(layout: Layout) -> Option<(Layout,usize)> {
    Layout::new::<usize>().extend(layout).ok()
}

unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        if !cfg!(feature="counts") { return unsafe { System.alloc(layout) }; }
        let Some((full,offset)) = prefixed(layout) else { return std::ptr::null_mut() };
        let p = unsafe { System.alloc(full) };
        if p.is_null() { return p; }
        // SAFETY: the prefix is aligned and the payload fits in full.
        unsafe {
            p.cast::<usize>().write(ALLOCATIONS.with(|v| v.as_ptr() as usize));
            p.add(offset)
        }
    }

    unsafe fn dealloc(&self, at: *mut u8, layout: Layout) {
        if !cfg!(feature="counts") { return unsafe { System.dealloc(at,layout) }; }
        let (full,offset) = prefixed(layout).unwrap();
        // SAFETY: alloc returned exactly this offset into the full allocation.
        unsafe {
            let p = at.sub(offset);
            if p.cast::<usize>().read()!=ALLOCATIONS.with(|v| v.as_ptr() as usize) {
                FOREIGN.set(FOREIGN.get()+1);
            }
            System.dealloc(p,full);
        }
    }

    unsafe fn realloc(&self, at: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let _ = ALLOCATIONS.try_with(|count| count.set(count.get() + 1));
        if !cfg!(feature="counts") { return unsafe { System.realloc(at,layout,size) }; }
        ALLOCATIONS.set(ALLOCATIONS.get()-1);
        // SAFETY: global realloc preserves alignment and the common prefix.
        unsafe {
            let p = self.alloc(Layout::from_size_align_unchecked(size,layout.align()));
            if !p.is_null() {
                std::ptr::copy_nonoverlapping(at,p,size.min(layout.size()));
                self.dealloc(at,layout);
            }
            p
        }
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


fn main() {
    let args: Vec<_> = env::args().collect();
    let workers = args[1].parse().unwrap();
    let reps = args[2].parse().unwrap();
    shape::DRY.store(cfg!(feature="counts"), Relaxed);
    if !cfg!(feature="counts") { eprintln!("steps/us {}", shape::calibrate()); }
    println!("shape,w,rep,mode,n,ns,locks,alloc,foreign,transfers,migrations,packets,reads,bytes,recipes");
    for shape in [Shape::Large, Shape::Small, Shape::Dict, Shape::Wide, Shape::Files] {
        if env::var_os("FLOOR_WIDE").is_some() && shape != Shape::Wide { continue; }
        let plan = Arc::new(shape.plan());
        let n = args.get(3).map_or(shape.batches()*4, |v| v.parse().unwrap());
        let sum = (0..n).map(|pos| plan.expect(pos)).fold(0u64,u64::wrapping_add);
        for rep in 0..reps {
            for i in 0..3 {
                let mode = ["raw","resident","device"][(rep+i)%3];
                if mode == "raw" {
                    if !cfg!(feature="counts") {
                        println!("{shape:?},{workers},{rep},raw,{n},{},0,0,0,0,0,0,0,0,0",raw(&plan,n,workers));
                    }
                } else {
                    let s = measure::run(plan.clone(), n, workers, mode=="device", sum);
                    println!("{shape:?},{workers},{rep},{mode},{n},{},{},{},{},{},{},{},{},{},{}",
                        s.ns,s.locks,s.alloc,s.foreign,s.transfers,s.migrations,s.packets,s.reads,s.bytes,s.recipes);
                }
            }
            if shape == Shape::Wide {
                let (ns,reads,bytes,packets,service) = bare::device(&plan,n,workers);
                eprintln!("direct device CPU ns {service}");
                println!("{shape:?},{workers},{rep},direct,{n},{ns},0,0,0,0,0,{packets},{reads},{bytes},0");
            }
        }
    }
}

#[cfg(all(test,feature="counts"))]
#[test]
fn private_reads_do_not_allocate_two_objects_per_landing() {
    shape::DRY.store(true,Relaxed);
    let plan = Arc::new(Shape::Wide.plan());
    let sum = (0..32).map(|pos| plan.expect(pos)).fold(0u64,u64::wrapping_add);
    let stats = measure::run(plan,32,1,true,sum);
    // One opaque Value per recipe, plus amortised storage for the region and packets.
    assert!(stats.alloc < stats.recipes + 150*32, "{} allocations per batch",stats.alloc/32);
}
