//! Standalone Output. Build with counts for the dry run first, then
//! without for three alternating pairs in one quiet session.
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::VecDeque;
use std::hint::black_box;
use std::ops::Range;
use std::sync::{Arc, Barrier, atomic::{AtomicU64, Ordering::Relaxed}};
use std::thread;

use scandal_next_core::lock_count;
use scandal_next_core::output::{Finish, Output, Packet, Rows, Token};
use scandal_next_core::seam::{Batch, Kinds, Selection, Value};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct Test;
impl Kinds for Test {
    type Selection = Run;
    type Error = ();
    type Bytes = Arc<[u8]>;
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct Run(Range<u64>);
impl Selection for Run {
    fn all(r: Range<u64>) -> Self { Self(r) }
    fn count(&self) -> u64 { self.0.end.saturating_sub(self.0.start) }
    fn first(&self, n: u64) -> Self { Self(self.0.start..self.0.start + n.min(self.count())) }
    fn clip(&self, r: &Range<u64>) -> Self { Self(self.0.start.max(r.start)..self.0.end.min(r.end)) }
    fn meets(&self, r: &Range<u64>) -> bool { !self.clip(r).0.is_empty() }
    fn and(&self, other: &Self) -> Self { self.clip(&other.0) }
}

struct Job(Rows<Test,Job>, Value);
impl Token<Test> for Job {
    fn rows(&self) -> &Rows<Test,Job> { &self.0 }
}
type Made = Finish<Test,Job>;

const DRY: bool = cfg!(feature = "counts");
thread_local! { static ALLOC: Cell<u64> = const { Cell::new(0) }; }

struct Counting;
// SAFETY: forward all allocations to System with their original layout.
unsafe impl GlobalAlloc for Counting {
    unsafe fn alloc(&self, l: Layout) -> *mut u8 {
        if DRY { let _ = ALLOC.try_with(|c| c.set(c.get()+1)); }
        unsafe { System.alloc(l) }
    }
    unsafe fn dealloc(&self, at: *mut u8, l: Layout) { unsafe { System.dealloc(at,l) } }
    unsafe fn realloc(&self, at: *mut u8, l: Layout, size: usize) -> *mut u8 {
        if DRY { let _ = ALLOC.try_with(|c| c.set(c.get()+1)); }
        unsafe { System.realloc(at,l,size) }
    }
}
#[global_allocator]
static GLOBAL: Counting = Counting;

fn cpu() -> u64 {
    if DRY { return 0; }
    unsafe extern "C" { fn clock_gettime(which: i32, time: *mut [i64;2]) -> i32; }
    let mut t = [0;2];
    // SAFETY: CLOCK_THREAD_CPUTIME_ID, Linux x86_64 timespec.
    assert_eq!(unsafe { clock_gettime(3,&mut t) },0);
    (t[0]*1_000_000_000+t[1]) as u64
}

#[inline(never)]
fn work(mut x: u64, steps: u64) -> u64 {
    for _ in 0..steps { x = x.rotate_left(13).wrapping_mul(0x9e3779b97f4a7c15) ^ 27; }
    black_box(x)
}

#[derive(Default)]
struct Counts {
    cpu: u64, locks: u64, alloc: u64, packets: u64, busy: u64, items: u64, sum: u64,
}

struct Case {
    workers: usize, cut: bool, n: u64, room: usize, steps: u64,
}

impl Case {
    fn width(&self, i: u64) -> u64 { if self.cut && i % 1000 == 999 { 1 } else { 40 } }

    // Run a packet of work. Only then close the regions in one call.
    fn finish(&self, jobs: &mut VecDeque<Job>, p: &mut Packet<Test,Job>, s: &mut Counts, room: usize) {
        let before = s.items;
        for Job(r,_) in jobs.iter() {
            let rows = r.range();
            let width = self.width(rows.start/40);
            for at in rows.step_by(width as usize) {
                s.sum ^= work(at,self.steps);
                s.items += 1;
            }
        }
        let mut made: Vec<Made> = Vec::with_capacity((s.items-before) as usize);
        for Job(mut r,v) in jobs.drain(..) {
            let width = self.width(r.range().start/40);
            while r.range().start+width < r.range().end {
                let at = r.range().start;
                let (a,b) = r.split(at+width,p).unwrap();
                made.push((a,Ok(Some(Batch { rows: Run(at..at+width),value: v.clone() }))));
                r = b;
            }
            let rows = Run(r.range());
            made.push((r,Ok(Some(Batch { rows,value: v }))));
        }
        assert!(p.exchange(made,room));
        s.packets += 1;
    }

    fn run(&self, control: bool, claim: bool) -> Counts {
        let (o, root) = Output::<Test,Job>::open(0..40*self.n,true,None,self.n*40,Arc::default());
        // Same frontier at the start of every worker comparison.
        let mut r = root.unwrap();
        let mut init = o.packet();
        for i in 1..self.n {
            let (a,b) = r.split(40*i,&mut init).unwrap();
            init.offer(Job(a,Value::new(i-1)));
            r = b;
        }
        init.offer(Job(r,Value::new(self.n-1)));
        drop(init);
        let gate = Barrier::new(self.workers);
        let next = AtomicU64::new(0);
        // Round-robin packet assignment leaves gaps under worker skew.
        let mut assigned: Vec<_> = (0..self.workers).map(|_| (o.packet(), vec![])).collect();
        if !claim && !control {
            for i in 0.. {
                if o.waiting() == 0 { break; }
                let (p,rows) = &mut assigned[i%self.workers];
                assert!(p.exchange(vec![],self.room));
                while let Some(r) = p.pop() { rows.push(r); }
            }
        }
        let run = |(mut p,rows): (Packet<Test,Job>,Vec<Job>)| {
            let mut s = Counts::default();

            let mut jobs = VecDeque::with_capacity(self.room);
            let alloc = ALLOC.get();
            let locks = lock_count();
            gate.wait();
            let start = cpu();
            if control {
                loop {
                    let first = next.fetch_add(self.room as u64,Relaxed);
                    if first >= self.n { break; }
                    for i in first..self.n.min(first+self.room as u64) {
                        for at in (40*i..40*i+40).step_by(self.width(i) as usize) {
                            s.sum ^= work(at,self.steps);
                            s.items += 1;
                        }
                    }
                }
            } else if !claim {
                let mut rows = rows.into_iter();
                while rows.len() > 0 {
                    jobs.extend(rows.by_ref().take(self.room));
                    self.finish(&mut jobs,&mut p,&mut s,0);
                }
            } else {
                while !p.exchange(vec![],self.room) {
                    s.busy += 1;
                    thread::yield_now();
                }
                loop {
                    p.start(&mut jobs);
                    if jobs.is_empty() { break; }
                    self.finish(&mut jobs,&mut p,&mut s,self.room);
                }
            }
            s.cpu = cpu()-start;
            s.locks = lock_count()-locks;
            assert!(s.locks <= s.packets+u64::from(claim), "{} locks, {} packets",s.locks,s.packets);
            s.alloc = ALLOC.get()-alloc;
            s
        };
        let mut sum = Counts::default();
        thread::scope(|scope| {
            let threads: Vec<_> = assigned.into_iter().map(|a| scope.spawn(move || run(a))).collect();
            for t in threads {
                let s = t.join().unwrap();
                sum.sum ^= s.sum;
                sum.items += s.items;
                sum.cpu += s.cpu;
                sum.alloc += s.alloc;
                sum.locks += s.locks;
                sum.busy += s.busy;
                sum.packets += s.packets;
            }
        });
        assert_eq!(sum.items,self.n+if self.cut { self.n/1000*39 } else { 0 });
        if DRY && !control && !claim && self.room == 1 {
            assert!(sum.alloc < 105*sum.packets/100, "{} allocations for {} single returns",sum.alloc,sum.packets);
        }
        if DRY && !control && self.room > 1 {
            assert!(sum.alloc <= 3*sum.packets, "allocations {} for {} packets",sum.alloc,sum.packets);
        }
        if !control {
            assert!(o.ended() && o.ready() as u64 == sum.items);
            let mut pos = 0;

            let std::task::Poll::Ready(run) = o.drain() else { panic!() };
            for item in run {
                let batch = item.unwrap();
                assert_eq!(batch.rows.0, pos..pos+self.width(pos/40));
                pos = batch.rows.0.end;
                assert_eq!(*batch.value.downcast_ref::<u64>().unwrap(),batch.rows.0.start/40);
            }
            assert_eq!(pos,40*self.n);
        }
        sum
    }
}

fn main() {
    let rate = if DRY { 0 } else {
        let start = cpu();
        work(1,10_000_000);
        10_000_000_000/(cpu()-start)
    };
    for workers in [1,16,32] {
        if !DRY && workers != 32 { continue; }
        for (us,room,n) in [(140,1,5000),(140,7,5000),(6,166,96000)] {
            for cut in [false,true] {
                let c = Case { workers, cut, room, n, steps: rate*us };
                let mut kept = [vec![],vec![]];
                for round in 0..if DRY { 1 } else { 3 } {
                    let mut runs: [Counts;3] = Default::default();
                    for i in 0..3 {
                        let mode = (round+i)%3;
                        runs[mode] = c.run(mode==0,mode==2);
                    }
                    let a = &runs[0];
                    for (j,b) in runs[1..].iter().enumerate() {
                        assert_eq!((a.items,a.sum),(b.items,b.sum));
                        if DRY {
                            println!("{workers} {us}/{room} {cut} {j} n={} packets={} locks={} alloc={} busy={}",b.items,b.packets,b.locks,b.alloc,b.busy);
                        } else {
                            kept[j].push(100.0*a.cpu as f64/b.cpu as f64);
                        }
                    }
                    if !DRY {
                        println!("ns/item {:?} busy {}",runs.each_ref().map(|s| s.cpu/s.items),runs[2].busy);
                    }
                }
                if !DRY {
                    for k in &mut kept { k.sort_by(f64::total_cmp); }
                    println!("kept {workers} {us}/{room} {cut} {kept:.2?}");
                }
            }
        }
    }
}
