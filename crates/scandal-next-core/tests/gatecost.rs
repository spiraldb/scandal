//! What one gate section costs as regions wait, on one thread. Run in release:
//! cargo +ohm test --release -p scandal-next-core --test gatecost -- --ignored --nocapture
#![cfg(not(all(loom, feature = "loom")))]
mod device;
mod toy;

use std::cell::{Cell, RefCell};
use std::ops::Range;
use std::sync::Arc;
use scandal_next_core::{Config, Scan, Turned, Worker};
use scandal_next_core::seam::{Ask, Frontier, Made, Node, Read, Region, Selection, Span, Standings, Step, Value, Work};
use toy::{Build, FILE, Rows, Toy};

const COLUMNS: u64 = 105;
struct Wide(u64);
impl Frontier<Toy> for Wide {
    type Facts = usize;
    fn open(&self) -> (Range<u64>, usize) { (0..self.0, 0) }
    fn split(&self, _: &Region, _: usize, _: u64) -> (usize, usize) { (0, 0) }
    fn next(&self, r: &Region, phase: &mut usize, _: &[Made<Toy>], _: &dyn Standings) -> Ask<Toy> {
        let i = r.rows.start;
        if r.rows.end > i+1 { return Ask::Cut(i+1); }
        *phase += 1;
        let rows = Rows::all(r.rows.clone());
        match *phase {
            1 => {
                let mut b = Build::new(0, Node::root(b"wide").child(i as u32).id(), r.rows.clone());
                b.0.seal();
                let spans: Vec<_> = (0..COLUMNS).map(|k| Span::new(FILE.source(), (i*COLUMNS+k)*2..(i*COLUMNS+k)*2+1)).collect();
                b.slot(Work::Emit, r.rows.clone(), &[], &spans, |_| Ok(Step::Ready(Value::new(()), 0))).enter()
            }
            2 => Ask::Slots(vec![(0, 0, rows)]),
            _ => Ask::Close(rows, None),
        }
    }
}

fn cpu() -> u64 {
    unsafe extern "C" { fn clock_gettime(clock: i32, time: *mut [i64;2]) -> i32; }
    let mut t = [0;2];
    // SAFETY: on Linux x86_64 timespec is two consecutive i64 fields.
    assert_eq!(unsafe { clock_gettime(3, &mut t) }, 0);
    (t[0]*1_000_000_000+t[1]) as u64
}

fn settle(device: &device::Device<Toy>, s: &Scan<Toy, Wide>, w: &mut Worker<Vec<u8>>, reads: &mut Vec<Read<Toy>>) {
    loop {
        match s.turn(w, &|| 0) {
            Turned::Did => {}
            _ => { reads.extend(device.take()); return; }
        }
    }
}

fn land(read: Read<Toy>) { read.take(0).complete(Ok(Arc::from([1])), 1); }
fn column(r: &Read<Toy>) -> u64 { r.span().bytes.start/2%COLUMNS }

fn round(workers: usize) -> [u64;5] {
    let (bank,device) = device::bank(usize::MAX, usize::MAX);
    let s = Scan::open(Wide(4096), bank, Config { workers, ..Config::default() });
    let (mut w, mut reads) = (Worker::new(0), vec![]);
    settle(&device,&s, &mut w, &mut reads);
    let regions = s.transfers();
    // A wake that finds the wave full and nothing to issue.
    let t = cpu();
    assert!(matches!(s.turn(&mut w, &|| 0), Turned::Idle));
    let refused = cpu()-t;
    // One landing that makes nothing ready.
    let i = reads.iter().position(|r| column(r) != COLUMNS-1).unwrap();
    let read = reads.swap_remove(i);
    let t = cpu();
    land(read);
    let landing = cpu()-t;
    // Everything but the last column of each region.
    loop {
        settle(&device,&s, &mut w, &mut reads);
        let (keep, go): (Vec<_>, Vec<_>) = reads.into_iter().partition(|r| column(r) == COLUMNS-1);
        reads = keep;
        if go.is_empty() { break; }
        for r in go { land(r); }
    }
    let mut finish = || {
        reads.sort_by_key(|r| std::cmp::Reverse(r.span().bytes.start));
        land(reads.pop().unwrap());
    };
    // The same region alone, and with a peer's close while it was out.
    finish();
    let t = cpu();
    assert!(matches!(s.turn(&mut w, &|| 0), Turned::Did));
    let alone = cpu()-t;
    finish();
    finish();
    let (ticks, since) = (Cell::new(0), Cell::new(0));
    let peer = RefCell::new(Worker::new(1));
    assert!(matches!(s.turn(&mut w, &|| {
        ticks.set(ticks.get()+1);
        if ticks.get() == 2 {
            assert!(matches!(s.turn(&mut peer.borrow_mut(), &|| 0), Turned::Did));
            since.set(cpu());
        }
        0
    }), Turned::Did));
    [regions, refused, landing, alone, cpu()-since.get()]
}

#[test]
#[ignore = "a measurement"]
fn cost_of_a_gate_section() {
    println!("workers, regions parked, ns: refused issue, one landing, close alone, close after a peer closed");
    for workers in [2, 8, 32, 64] {
        let mut runs: Vec<_> = (0..15).map(|_| round(workers)).collect();
        let median: Vec<_> = (0..5).map(|k| { runs.sort_by_key(|r| r[k]); runs[7][k] }).collect();
        println!("{workers:3} {median:?}");
    }
}
