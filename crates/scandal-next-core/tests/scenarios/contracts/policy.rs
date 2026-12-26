//! Contracts outside the small generated domain. Keep the real widths,
//! selection and expression kernels and the link's sample thresholds.
use std::ops::Range;
use std::sync::{Arc,Mutex};
use std::task::Poll;
use scandal_next_core::{Config,Estimate,Link,Scan,Turned,Worker};
use scandal_next_core::seam::{Ask,Failure,Frontier,Made,Region,Selection,Work};
use super::Read;
use super::{Rows,Test,Rng};
use script::Script;
use Trial::*;

#[path="script.rs"] mod script;
#[path="selection.rs"] mod selection;
#[path="values.rs"] mod values;

#[derive(Debug,Clone,Copy,PartialEq)]
enum Trial { Positions, Projection, Expression(i32), Remake(bool), Wide(bool), Rate(bool), Shorter(bool), Unasked(bool) }

type Check = Result<(), &'static str>;
fn require(ok: bool, error: &'static str) -> Check { ok.then_some(()).ok_or(error) }

type Trace = Arc<Mutex<Log>>;
#[derive(Debug,Default)]
struct Log {
    landed: usize, made_at: Option<usize>,
    rows: Vec<(u64,u64)>, given: Vec<u64>, memory: Vec<usize>,
    reads: Vec<(u32,Range<u64>)>, end: Option<Result<(),u32>>,
    projection: Vec<selection::Event>, decoded: Vec<u64>,
    batches: Vec<(Vec<u64>,Vec<u64>)>, evaluations: Vec<values::Call>,
    rebuilt: Vec<(u64,usize)>,
}

struct Disk(Trace, Vec<(Read,u32)>,Trial);
impl Disk {
    fn receive(&mut self, reads: Vec<Read>) {
        let mut log = self.0.lock().unwrap();
        for read in reads {
            let n = read.name();
            assert_eq!(n.source(),read.span().source);
            let v = u32::from_le_bytes(n.revision.try_into().unwrap());
            if self.2==Projection && v == 1 { log.projection.extend(read.span().bytes.clone().map(selection::Event::Issue)); }
            log.reads.push((v,read.span().bytes.clone()));
            self.1.push((read,v));
        }
    }
}
fn shape(seed: u64) -> (u64, u64) {
    let mut r = Rng(seed);
    let n = 4 + r.pick(28);
    (n as u64, 1 + r.pick(n - 1) as u64)
}
fn samples(bytes_first: bool) -> [(u64, u64); 3] {
    let (bytes, time) = if bytes_first { (2 << 20, 512) } else { (64_000, 1_000) };
    let unit = bytes / time;
    [(unit, 1), (bytes - 2 * unit, time - 2), (unit, 1)]
}
fn shuffle<T>(items: &mut [T], seed: u64) {
    if seed == 0 { return; }
    if seed == 1 { return items.reverse(); }
    let mut r = Rng(seed);
    for i in (1..items.len()).rev() { items.swap(i, r.pick(i + 1)); }
}

fn run(trial: Trial, seed: u64) {
    let trace = Trace::default();
    let (bank,device) = crate::device::bank(usize::MAX,128);
    let link = Arc::new(Link::new(Estimate { latency_ns: 5000,bytes_per_s: 200_000_000 }));
    let scan = Scan::open(Script { trial,seed,trace:trace.clone() },bank.clone(),
        // A lone worker of an ordered scan decodes in order. A second lets the right half run first.
        Config { link:link.clone(), workers: if matches!(trial,Shorter(_)) { 2 } else { 1 }, ..Config::default() });
    let mut disk = Disk(trace.clone(),vec![],trial);
    let mut worker = Worker::new(0);
    let mut now = 0;
    for _ in 0..4096 {
        let turn = scan.turn(&mut worker,&||now);
        disk.receive(device.take());
        if matches!(turn,Turned::Did) { continue; }
        let mut log = trace.lock().unwrap();
        let mut took = false;
        while let Poll::Ready(Some(batch)) = scan.next(now) {
            if let Unasked(_) = trial {
                assert!(matches!(batch,Err(Failure::Stuck(rows,"input not asked")) if rows == (1..2)));
                assert!(log.given.is_empty());
                return;
            }
            let b = batch.unwrap();
            took = true;
            match trial {
                Positions => log.batches.push((b.rows.iter().collect(),b.value.downcast_ref::<Vec<u64>>().unwrap().clone())),
                Expression(_) => {
                    let &(i,value) = b.value.downcast_ref::<(u64,u64)>().unwrap();
                    log.rows.push((i,b.rows.count()));
                    log.given.push(value);
                }
                _ => log.rows.extend(b.rows.iter().map(|i| (i,1))),
            }
        }
        if scan.ended() {
            log.end = Some(Ok(()));
            assert!(disk.1.is_empty() && scan.released());
            let check = match trial {
                Projection | Positions => selection::check(trial,seed,&log),
                Expression(_) | Remake(_) => values::check(trial,seed,&log),
                Wide(dict) => {
                    assert_eq!(log.rows,[(0,1)]);
                    assert_eq!(log.landed,105);
                    assert_eq!(log.made_at,Some(if dict && seed==0 { 1 } else { 105 }));
                    if !dict { assert_eq!(scan.landing_wakes(),1); }
                    Ok(())
                }
                Rate(b) => {
                    assert_eq!(link.estimate().bytes_per_s,if b { 4_096_000_000 } else { 64_000_000 });
                    Ok(())
                }
                Unasked(_) => Err("no failure"),
                Shorter(leaves) => {
                    assert_eq!(log.given,[7]);
                    assert_eq!(log.reads.iter().filter(|r| r.0 == if seed == 0 { 1 } else { 3 }).count(),1);
                    if leaves { assert_eq!(log.rows,[(2,1)]); } else {
                        assert_eq!(log.rows,[(0,1),(1,1),(2,1)]);
                        // Only the gate's byte is held: not the byte nor the value of the made input.
                        assert_eq!(log.memory,[1]);
                    }
                    Ok(())
                }
            };
            assert_eq!(check,Ok(()),"{trial:?} {log:?}");
            return;
        }
        if took { continue; }
        assert!(!disk.1.is_empty(),"{trial:?} stuck");
        if let Rate(_) = trial {
            assert_eq!(link.estimate().bytes_per_s,200_000_000);
            assert_eq!(link.estimate().round_trip_bytes(),1000);
        }
        if matches!(trial,Remake(_)) && disk.1.len()==1 && disk.1[0].1>=8 || trial==Shorter(false) && log.landed==2 {
            log.memory.push(bank.lock().unwrap().drawn()-1);
        }
        disk.1.sort_by_key(|r| r.1);
        let (read,_) = disk.1.remove(if seed==1 && matches!(trial,Wide(_)) { disk.1.len()-1 } else { 0 });
        now += if let Rate(b) = trial { samples(b)[log.landed].1*1000 } else { 1 };
        let bytes = vec![0;read.span().len() as usize];
        log.landed += 1;
        drop(log);
        read.take(0).complete(Ok(Arc::<[u8]>::from(bytes).into()),now);
    }
    panic!("no end for {trial:?}");
}

#[test]
fn price_width_selection_and_gather() {
    for seed in [0,1,6,26] {
        for trial in [Projection,Positions,Expression(-1),Expression(0),Expression(1),Remake(false),Remake(true)] {
            run(trial,seed);
        }
    }
    for b in [false,true] {
        run(Rate(b),0);
        for seed in [0,1] { run(Wide(b),seed); }
    }
}

// Scope 1 ends at row 1 and scope 2, whose slot reads from it, at row 3. The cut at row 2 comes
// while both slots are asked and unmade, so that the right half waits for the slot of scope 2
// and no longer meets scope 1. The slot reads what it was bound to when it was asked.
//
// In the first trial the right half gives the number of scope 1 to a scope of its own, whose
// slot is made first for seed 1. Once the left half has closed, the input's byte and value are
// given back although scope 2 lives on in the right half.
//
// In the second the left half, the last to hold scope 1, closes at once. The right half then
// owns the input's read, makes the input and closes with the slot of scope 2.
#[test]
fn an_input_stays_with_its_user_across_a_cut() {
    for seed in [0,1] {
        run(Shorter(false),seed);
        run(Shorter(true),seed);
    }
}

// A region waits by number for what it asked. So it has to ask every input of a slot it asks, in
// the scopes it holds: the right half asks a slot whose input only the left half asked, and the
// left half closes first. Nobody would make the input. The scan fails by name at the ask, whether
// the right half's ask is the slot's first or the left half asked the slot before.
#[test]
fn a_region_asks_the_inputs_of_what_it_asks() {
    for bound in [false,true] { run(Unasked(bound),0); }
}
