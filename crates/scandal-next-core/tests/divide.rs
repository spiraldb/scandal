#[allow(dead_code)]
#[path = "../examples/floor/shape.rs"]
mod shape;
mod toy;
mod driver;
use std::ops::Range;
use std::sync::{Arc, Mutex, Condvar};
use std::sync::atomic::{AtomicUsize,Ordering::SeqCst};
use std::time::Duration;
use scandal_next_core::{Bank, Config, Scan};
use scandal_next_core::seam::{Ask, Frontier, Input, Made, Node, Region, Selection, Span, Step, Value, Work};
use toy::{Build, FILE, Rows, Toy};

const PIECE: u64 = 122880;
const RUN: u64 = 15360;
#[derive(Default)]
struct Counts {
    timed: bool,
    opens: AtomicUsize,
    live: Mutex<usize>,
    peak: AtomicUsize,
    gate: Condvar,
}

struct Customer(Arc<Counts>);

impl Frontier<Toy> for Customer {
    type Facts = usize;
    fn open(&self) -> (Range<u64>,usize) { (0..PIECE,0) }
    fn split(&self,_:&Region,n:usize,at:u64) -> (usize,usize) {
        assert_eq!(at%RUN,0);
        (n,n)
    }
    fn next(&self,r:&Region,n:&mut usize,m:&[Made<'_,Toy>], _: &dyn scandal_next_core::seam::Standings) -> Ask<Toy> {
        let node = Node::root(b"customer");
        let here = r.rows.clone();
        let counts = self.0.clone();
        *n += 1;
        match *n {
            1 => {
                let spans = vec![Span::new(FILE.source(),0..65536)];
                Build::new(0,node.id(),here.clone()).slot(Work::Open(node.declare()),here,&[],&spans,move |_| {
                    counts.opens.fetch_add(1,SeqCst);
                    if counts.timed { shape::spin(8000); }
                    Ok(Step::Ready(Value::new(42),8))
                }).enter()
            }
            2 => Build::new(1,node.child(0).id(),here.clone())
                .slot(Work::Decode(node.declare()),here,&[Input { scope: 0,slot: 0,required: true }],&[],move |x| {
                    assert_eq!(x.values[0].unwrap().downcast_ref::<i32>(),Some(&42));
                    let mut live = counts.live.lock().unwrap();
                    *live += 1;
                    counts.peak.fetch_max(*live,SeqCst);
                    if counts.timed {
                        drop(live);
                        shape::spin(1_000_000);
                        *counts.live.lock().unwrap() -= 1;
                        return Ok(Step::Ready(Value::new(x.rows),0));
                    }
                    counts.gate.notify_all();
                    // A watchdog only. Count simultaneous entries without timing the workers.
                    let (mut live,_) = counts.gate.wait_timeout_while(live,Duration::from_secs(2),|_| counts.peak.load(SeqCst)<6).unwrap();
                    *live -= 1;
                    Ok(Step::Ready(Value::new(x.rows),0))
                }).enter(),
            3 => Ask::Slots(vec![(0,0,Rows::all(0..PIECE)),(1,0,Rows::all(here))]),
            _ if m.iter().any(|m| m.scope==1) => Ask::Close(Rows::all(here),Some((1,0))),
            _ => Ask::Wait,
        }
    }
}

#[test]
fn eight_workers_share_a_single_opening() { check(false); }

#[test]
#[ignore = "only under quiet.sh after counting"]
fn eight_ms_of_decode() {
    shape::calibrate();
    check(true);
}

fn check(timed:bool) {
    for device in [false,true] {
        let counts = Arc::new(Counts { timed,..Counts::default() });
        let bank = Arc::new(Mutex::new(Bank::new(131072,2)));
        let scan = Scan::open(Customer(counts.clone()),bank,Config { workers: 8,..Default::default() });
        let scan = scan.with_division(|_,region,phase| {
            let runs = (region.rows.end-region.rows.start)/RUN;
            (*phase == 1 && runs > 1).then_some((region.rows.start+runs/2*RUN, runs*1_000_000))
        });
        let scan = if device { scan } else {
            scan.with_resident(|_| Some(vec![0;65536].into()))
        };
        let (out,bytes,_) = driver::drive(scan,8,device,|_,_| Ok(vec![0;65536].into()));
        assert_eq!(bytes,if device { 65536 } else { 0 });
        assert_eq!(counts.opens.load(SeqCst),1);
        eprintln!("device {device} peak {}",counts.peak.load(SeqCst));
        assert!(counts.peak.load(SeqCst)>=6,"peak {}",counts.peak.load(SeqCst));
        assert_eq!(out.len(),8);
        for (i,b) in out.into_iter().enumerate() {
            let start = i as u64*RUN;
            assert_eq!(b.unwrap().rows,Rows::all(start..start+RUN));
        }
    }
}
