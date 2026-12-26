mod device;
mod toy;

use std::collections::VecDeque;
use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64,Ordering::Relaxed};
use std::task::Poll;

use scandal_next_core::{Config,Estimate,Link,Scan,Turned,Worker};
use scandal_next_core::seam::{Ask,Frontier,Made,Node,Read,Region,Selection,Span,Standings,Step,Value,Work};
use toy::{Build,FILE,Rows,Toy};

const DECODE: u64 = 1_000_000;
const LATENCY: u64 = 10 * DECODE;

struct Filter(Arc<AtomicU64>,Arc<AtomicU64>);

impl Frontier<Toy> for Filter {
    type Facts = u8;
    fn open(&self) -> (Range<u64>,u8) { (0..100,0) }
    fn split(&self,_:&Region,_:u8,_:u64) -> (u8,u8) { (0,0) }
    fn next(&self,r:&Region,state:&mut u8,made:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let i = r.rows.start;
        if r.rows.end > i+1 { return Ask::Cut(i+1) }
        *state += 1;
        let rows = Rows::all(r.rows.clone());
        match *state {
            1 => {
                self.0.fetch_add(1,Relaxed);
                let clock = self.1.clone();
                let at = i*1_000_000;
                let mut b = Build::new(0,Node::root(b"filter").child(i as u32).id(),r.rows.clone());
                b.0.seal();
                b.slot(Work::Emit,r.rows.clone(),&[],&[Span::new(FILE.source(),at..at+1)],move |inputs| {
                    clock.fetch_add(DECODE,Relaxed);
                    Ok(if inputs.bytes.len() == 1 {
                        Step::More(vec![Span::new(FILE.source(),at+2..at+3)])
                    } else { Step::Ready(Value::new(i),1) })
                }).enter()
            }
            2 => Ask::Slots(vec![(0,0,rows)]),
            _ if made.is_empty() => Ask::Wait,
            _ => Ask::Close(rows,Some((0,0))),
        }
    }
}

#[test]
fn dependent_reads_never_park_a_worker_with_fresh_work_and_credit() {
    let (bank,device) = device::bank(1<<20,128);
    let explored = Arc::new(AtomicU64::new(0));
    let clock = Arc::new(AtomicU64::new(0));
    let link = Arc::new(Link::new(Estimate { latency_ns:LATENCY, bytes_per_s:1_000_000 }));
    let scan = Scan::open(Filter(explored.clone(),clock.clone()),bank.clone(),
        Config { workers:8,link,batch_ns:DECODE,..Default::default() });
    let mut workers = (0..8).map(|i| (Worker::new(i),0)).collect::<Vec<_>>();
    let mut flights = VecDeque::<(u64,Read<Toy>)>::new();
    let mut rows = 0;
    let mut runnable = 0xff;
    let mut time: u64 = 0;
    let mut reads = 0;
    for _ in 0..2000 {
        runnable |= scan.take_wakes();
        let next = workers.iter_mut().enumerate().filter(|(i,_)| runnable & (1 << i) != 0)
            .min_by_key(|(_,(_,free))| *free);
        let start = next.as_ref().map_or(u64::MAX,|(_,(_,free))| time.max(*free));
        if flights.front().is_some_and(|(at,_)| *at <= start) {
            let (at,r) = flights.pop_front().unwrap();
            time = at;
            r.take(0).complete(Ok(Arc::from([1])),at);
            continue
        }
        let (id,(worker,free)) = next.expect("all workers asleep with no read in flight");
        time = start;
        clock.store(start,Relaxed);
        let now = || clock.load(Relaxed);
        let turn = scan.turn(worker,&now);
        if matches!(turn,Turned::Idle) {
            assert_eq!(explored.load(Relaxed),100,"park at {start} ns with {} bytes charged",bank.lock().unwrap().drawn());
            runnable &= !(1 << id);
        }
        for r in device.take() {
            flights.push_back((start+LATENCY,r));
            reads += 1;
        }
        *free = now()+10_000;
        while let Poll::Ready(Some(batch)) = scan.next(now()) {
            assert_eq!(batch.unwrap().value.downcast_ref::<u64>(),Some(&rows));
            rows += 1;
        }
        if scan.ended() { break }
    }
    assert_eq!((rows,reads,scan.recipes(),bank.lock().unwrap().drawn()),(100,200,200,0));
}
