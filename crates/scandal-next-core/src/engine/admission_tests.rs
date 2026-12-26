use super::*;
use crate::toy::{Build,FILE,Rows,Toy};
use crate::seam::{Ask,Made,Node,Region,Taken,Selection,Span,Standings,Step,Value,Work};
use std::ops::Range;
use std::sync::{Mutex,mpsc};

#[test]
fn full_device_needs_only_enough_unsent_work_for_refill() {
    let bank = Arc::new(Mutex::new(Bank::new(1<<30,256,|_| unreachable!())));
    let scan = Scan::open(PAGES,bank,Config { workers:8,..Config::default() });
    let mut state = scan.gate.enter();
    let State::Live(live) = &mut *state else { panic!() };
    let c = &scan.gate.config;
    live.open.clear();
    live.fresh.pop();
    live.insert(super::super::Job::new(1000..1001,false));
    for i in 0..256 {
        lock(&scan.gate.bank).fly(1000);
        live.open.insert((i,i),i+1);
    }
    // No prior. Fill a complete spare wave before the first reply.
    for i in 256..512 {
        assert_ne!(live.turns(c,&mut Exchange::new(&scan.gate.bank)).0,0);
        let j = Box::new(super::super::Job::new(i..i+1,false));
        live.open.insert(j.pos(),i+1);
        live.parked.enqueue(j.pos(),super::super::Park::required(j,Span::new(FILE.source(),i..i+1)));
    }
    assert_eq!(live.turns(c,&mut Exchange::new(&scan.gate.bank)).0,0,"full bank and another wave queued");
    live.parked.truncate(80);
    c.link.land(1000,0,0,30_000_000);
    live.rates.landed(30_000_000,1);
    for i in 1..=32 { live.rates.landed(30_000_000+i*1_000_000,1); }
    assert_eq!(live.turns(c,&mut Exchange::new(&scan.gate.bank)).0,0,"80 ms of demand covers 30 ms");
    for i in 1..=32 { live.rates.landed(62_000_000+i*100_000,1); }
    assert_ne!(live.turns(c,&mut Exchange::new(&scan.gate.bank)).0,0,"8 ms at the faster drain");
}

struct Pages { shared: u64 }
const PAGES: Pages = Pages { shared: 0 };

impl Frontier<Toy> for Pages {
    type Facts = bool;
    fn open(&self) -> (Range<u64>,bool) { (0..2048,false) }
    fn split(&self,_:&Region,_:bool,_:u64) -> (bool,bool) { (false,false) }
    fn next(&self,r:&Region,entered:&mut bool,made:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
        let i = r.rows.start;
        if r.rows.end > i+1 { return Ask::Cut(i+1); }
        if !std::mem::replace(entered,true) {
            let at = if i < self.shared { 0 } else { i*8192 };
            let span = Span::new(FILE.source(),at..at+1024);
            return Build::new(0,Node::root(b"page").child(i as u32).id(),r.rows.clone())
                .slot(Work::Emit,r.rows.clone(),&[],&[span],move |_| Ok(Step::Ready(Value::new(i),8))).enter()
        }
        let rows = Rows::all(r.rows.clone());
        if made.is_empty() { Ask::Slots(vec![(0,0,rows)]) }
        else { Ask::Close(rows,Some((0,0))) }
    }
}

#[test]
fn cold_device_fills_then_refills_behind_a_late_ordered_head() {
    let (tx,rx) = mpsc::channel();
    let bank = Arc::new(Mutex::new(Bank::new(1<<20,256,move |reads| tx.send(reads).unwrap())));
    let s = Scan::open(PAGES,bank.clone(),Config { workers:8,..Config::default() });
    let mut workers = (0..8).map(Worker::new).collect::<Vec<_>>();
    let mut drive = |now| {
        for _ in 0..4096 {
            let mut busy = false;
            for w in &mut workers {
                busy |= matches!(s.turn(w,&||now),Turned::Did);
            }
            if !busy { return rx.try_iter().flatten().collect::<Vec<_>>() }
        }
        panic!("no quiescence");
    };
    let mut first = drive(0);
    assert_eq!(first.len(),256);
    {
        let state = s.gate.enter();
        let State::Live(live) = &*state else { panic!() };
        assert_eq!(live.open.len(),513); // in flight, queued, unvisited suffix
    }
    let head = first.remove(0);
    let data: Arc<[u8]> = Arc::from([0;1024]);
    Taken::complete_all(first.into_iter().map(|r|(r.take(0),Ok(data.clone()))),30_000_000);
    assert_eq!(lock(&bank).taken(),256,"refill without waiting for workers");
    let rest = drive(30_000_000);
    assert!(s.next(30_000_000).is_pending());
    assert!(lock(&bank).drawn() <= 1<<20);
    head.take(0).complete(Ok(data),200_000_000);
    let extra = drive(200_000_000);
    assert!(s.next(200_000_000).is_ready());
    s.cancel(Failure::Lost(0..2048));
    drop((rest,extra));
    assert_eq!(lock(&bank).drawn(),0);
}

#[cfg(feature="counts")]
#[test]
fn timeline_counts_physical_flights_and_separates_credit_from_device_wait() {
    let (tx,rx) = mpsc::channel();
    let bank = Arc::new(Mutex::new(Bank::new(1024,4,move |reads| tx.send(reads).unwrap())));
    let (events,log) = mpsc::channel();
    let scan = Scan::open(PAGES,bank.clone(),Config { workers:2,..Config::default() })
        .observe_waits(move |s| events.send((s,bank.try_lock().is_ok())).unwrap());
    let mut w = Worker::new(0);
    for _ in 0..8 {
        if matches!(scan.turn(&mut w,&||0),Turned::Idle) { break }
    }
    let (snapshot,unlocked) = log.try_iter().last().unwrap();
    assert!(unlocked,"held the device across a host callback");
    assert_eq!((snapshot.reason,snapshot.reads,snapshot.flying,snapshot.free),("bytes",1,1024,3));
    rx.recv().unwrap().pop().unwrap().take(0).complete(Ok(Arc::from([0;1024])),1);
    scan.turn(&mut w,&||1);
    assert_eq!(log.try_iter().last().unwrap().0.flying,0);
}

#[test]
fn waiting_regions_leave_room_to_decode() {
    let (tx,rx) = mpsc::channel();
    // Pages emit eight bytes for a 1024-byte read. After one observation,
    // four reservations leave less than four decodes of headroom.
    let bank = Arc::new(Mutex::new(Bank::new(4*1024+16,16,move |reads| tx.send(reads).unwrap())));
    let scan = Scan::open(PAGES,bank,Config { workers:4,..Config::default() });
    let mut w = Worker::new(0);
    for _ in 0..2 { scan.turn(&mut w,&||0); }
    rx.recv().unwrap().pop().unwrap().take(0).complete(Ok(Arc::from([0;1024])),10);
    scan.turn(&mut w,&||10);
    assert!(scan.next(10).is_ready());
    for _ in 0..8 { scan.turn(&mut w,&||11); }
    let state = scan.gate.enter();
    let State::Live(live) = &*state else { panic!() };
    assert_eq!(live.io.flying.len(),4);
    assert_eq!(live.turns(&scan.gate.config,&mut Exchange::new(&scan.gate.bank)).0,0);
}

#[test]
fn the_handoff_is_not_also_the_next_turns_scratch() {
    struct Packed;
    impl Frontier<Toy> for Packed {
        type Facts = bool;
        fn open(&self) -> (Range<u64>,bool) { (0..2,false) }
        fn split(&self,_:&Region,_:bool,_:u64) -> (bool,bool) { (false,false) }
        fn next(&self,r:&Region,f:&mut bool,made:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
            if r.rows.end-r.rows.start > 1 { return Ask::Cut(1) }
            let node = Node::root(b"packed");
            if !std::mem::replace(f,true) {
                return Build::new(0,node.id(),r.rows.clone())
                    .slot(Work::Decode(node.declare()),r.rows.clone(),&[],&[],|_| Ok(Step::Ready(Value::new(1),128)))
                    .slot(Work::Emit,r.rows.clone(),&[],&[],|_| Ok(Step::Ready(Value::new(2),128))).enter()
            }
            let rows = Rows::all(r.rows.clone());
            if made.is_empty() { Ask::Slots(vec![(0,0,rows.clone()),(0,1,rows)]) }
            else { Ask::Close(rows,Some((0,1))) }
        }
    }
    let bank = Arc::new(Mutex::new(Bank::new(512,2,|_| unreachable!())));
    let s = Scan::open(Packed,bank.clone(),Config::default());
    s.turn(&mut Worker::new(0),&||0);
    let state = s.gate.enter();
    let State::Live(live) = &*state else { panic!() };
    assert_eq!(lock(&bank).drawn(),128);
    assert_eq!(live.rates.weight,128);
}

#[test]
fn running_decodes_compete_with_ready_and_fresh_work_for_the_same_credit() {
    let bank = Arc::new(Mutex::new(Bank::new(4096,16,|_| unreachable!())));
    let scan = Scan::open(PAGES,bank,Config {workers:4,..Config::default()});
    let mut state = scan.gate.enter();
    let State::Live(live) = &mut *state else { panic!() };
    live.rates.weight = 2048;
    live.fresh.pop();
    live.open.clear();
    live.open.insert((0,0),1);
    live.open.insert((1,1),2);
    live.io.owners = 3;
    let ready = Box::new(super::super::Job::new(2..3,false));
    live.open.insert(ready.pos(),3);
    live.ready.enqueue(ready.pos(),ready);
    live.insert(super::super::Job::new(3..2048,false));
    assert_eq!(live.turns(&scan.gate.config,&mut Exchange::new(&scan.gate.bank)),(0,0));
    live.io.owners = 1;
    live.open.remove(&(1,1));
    assert_eq!(live.turns(&scan.gate.config,&mut Exchange::new(&scan.gate.bank)),(0,1));
}

#[test]
fn unissued_regions_also_need_decode_credit() {
    let bank = Arc::new(Mutex::new(Bank::new(4096,16,|_| unreachable!())));
    let scan = Scan::open(PAGES,bank,Config {workers:4,..Config::default()});
    let mut state = scan.gate.enter();
    let State::Live(live) = &mut *state else { panic!() };
    live.rates.weight = 2048;
    for i in 0..3 {
        let j = Box::new(super::super::Job::new(i..i+1,false));
        live.open.insert(j.pos(),i+1);
        live.parked.enqueue(j.pos(),super::super::Park::required(j,Span::new(FILE.source(),i..i+1)));
    }
    live.fresh.pop();
    live.insert(super::super::Job::new(3..2048,false));
    assert_eq!(live.turns(&scan.gate.config,&mut Exchange::new(&scan.gate.bank)).0,0);
}

#[test]
fn one_returned_slot_does_not_sort_a_full_refill_queue() {
    let bank = Arc::new(Mutex::new(Bank::new(1<<20,1,|_| unreachable!())));
    lock(&bank).fly(0);
    let s = Scan::open(PAGES,bank.clone(),Config {workers:32,..Config::default()});
    let mut worker = Worker::new(0);
    for _ in 0..32 { s.turn(&mut worker,&||0); }
    let mut state = s.gate.enter();
    let State::Live(live) = &mut *state else { panic!() };
    assert_eq!(live.parked.len(),32);
    lock(&bank).landed(1);
    let reads = s.gate.issue(live,1,&mut Exchange::new(&bank));
    let examined = live.io.holes.capacity();
    drop(state);
    s.cancel(Failure::Lost(0..2048));
    assert_eq!(reads.len(),1);
    assert_eq!(reads[0].span().bytes,0..1024);
    assert!(examined < 32,"sorted the entire queue for one slot");
}

#[cfg(feature="counts")]
#[test]
fn one_bank_sample_covers_issue_and_both_admission_decisions() {
    let bank = Arc::new(Mutex::new(Bank::new(1<<20,16,|_| unreachable!())));
    let s = Scan::open(PAGES,bank,Config { workers:4,..Config::default() });
    let mut state = s.gate.enter();
    let State::Live(live) = &mut *state else { panic!() };
    live.fresh.pop();
    live.insert(super::super::Job::new(1..2048,false));
    live.rates.weight = 8;
    let mut j = Box::new(super::super::Job::new(0..1,false));
    let span = Span::new(FILE.source(),0..1024);
    let files = rustc_hash::FxHashMap::from_iter([(span.source,FILE.into())]);
    let mut edge = super::super::io::Edge::Device(span.clone(),Default::default(),usize::MAX);
    live.io.pin(&mut edge,&files,&mut j.pins);
    live.parked.enqueue(j.pos(),super::super::Park::required(j,span));
    let before = crate::lock_count();
    s.gate.exit(live,None);
    assert_eq!(crate::lock_count()-before,1);
}

#[test]
fn opening_before_a_split_does_not_reserve_the_parent_output_for_each_child() {
    struct Wide;
    impl Frontier<Toy> for Wide {
        type Facts = bool;
        fn open(&self) -> (Range<u64>,bool) { (0..1024,false) }
        fn output_width(&self) -> usize { 8 }
        fn split(&self,_:&Region,_:bool,_:u64) -> (bool,bool) { unreachable!() }
        fn next(&self,r:&Region,entered:&mut bool,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
            let node = Node::root(b"wide");
            if !std::mem::replace(entered,true) {
                return Build::new(0,node.id(),r.rows.clone())
                    .slot(Work::Open(node.declare()),r.rows.clone(),&[],&[Span::new(FILE.source(),0..8)],|_| unreachable!()).enter()
            }
            Ask::Slots(vec![(0,0,Rows::all(r.rows.clone()))])
        }
    }
    let (tx,_rx) = mpsc::channel();
    let bank = Arc::new(Mutex::new(Bank::new(8192,8,move |reads| tx.send(reads).unwrap())));
    let scan = Scan::open(Wide,bank,Config {workers:8,..Config::default()});
    scan.turn(&mut Worker::new(0),&||0);
    let state = scan.gate.enter();
    let State::Live(live) = &*state else { panic!() };
    assert_eq!(live.rates.weight,0);
}

#[test]
fn a_shared_read_leaves_the_other_slots_to_later_regions() {
    let (tx,rx) = mpsc::channel();
    let bank = Arc::new(Mutex::new(Bank::new(1<<30,8,move |reads| tx.send(reads).unwrap())));
    let scan = Scan::open(Pages { shared:4 },bank,Config { workers:2,..Config::default() });
    let mut workers = (0..2).map(Worker::new).collect::<Vec<_>>();
    for _ in 0..256 { for w in &mut workers { scan.turn(w,&||0); } }
    let reads = rx.try_iter().flatten().collect::<Vec<_>>();
    scan.cancel(Failure::Lost(0..2048));
    assert_eq!(reads.len(),8);
}

#[test]
fn a_shared_read_does_not_invite_the_whole_file_before_the_first_decode() {
    let (tx,rx) = mpsc::channel();
    let slots = 8;
    let bank = Arc::new(Mutex::new(Bank::new(1<<30,slots,move |reads| tx.send(reads).unwrap())));
    let scan = Scan::open(Pages { shared:2048 },bank,Config::default());
    let mut worker = Worker::new(0);
    for _ in 0..256 {
        if matches!(scan.turn(&mut worker,&||0),Turned::Idle) { break }
    }
    let read = rx.try_recv().unwrap().pop().unwrap();
    assert!(rx.try_recv().is_err());
    {
        let state = scan.gate.enter();
        let State::Live(live) = &*state else { panic!() };
        assert_eq!(live.open.len(),slots+2,"one flight, one replacement per slot, the unvisited suffix");
    }
    read.take(0).complete(Ok(Arc::from([0;1024])),10);
    for _ in 0..8 {
        scan.turn(&mut worker,&||11);
        if let std::task::Poll::Ready(Some(Ok(batch))) = scan.next(11) {
            assert_eq!(batch.rows,Rows::all(0..1));
            return
        }
    }
    panic!("the head did not resume");
}

#[test]
fn a_ranked_wave_counts_granted_turns_and_keeps_ready_work_runnable() {
    let bank = Arc::new(Mutex::new(Bank::new(1<<30,16,|_| unreachable!())));
    let scan = Scan::open(PAGES,bank,Config {workers:4,ordered:false,..Config::default()});
    let mut state = scan.gate.enter();
    let State::Live(live) = &mut *state else { panic!() };
    live.bound_sensitive = true;
    live.fresh.pop();
    live.open.clear();
    live.io.owners = 0b11;
    for i in 0..5 { live.open.insert((i,i),i+1); }
    for i in 2..4 {
        let job = Box::new(super::super::Job::new(i..i+1,false));
        let mut parked = super::super::Park::required(job,Span::new(FILE.source(),i..i+1));
        parked.payload = true;
        live.parked.enqueue((i,i),parked);
    }
    let ready = Box::new(super::super::Job::new(4..5,false));
    live.ready.enqueue(ready.pos(),ready);
    live.insert(super::super::Job::new(5..2048,false));
    let turns = || live.turns(&scan.gate.config,&mut Exchange::new(&scan.gate.bank));
    assert_eq!(turns(),(0,1));
    live.io.owners = 1;
    live.open.remove(&(1,1));
    assert_eq!(live.turns(&scan.gate.config,&mut Exchange::new(&scan.gate.bank)),(1,1));
}

#[test]
fn a_parked_emit_prices_selected_rows_across_directory_gaps() {
    struct Sparse;
    impl Frontier<Toy> for Sparse {
        type Facts = bool;
        fn open(&self) -> (Range<u64>,bool) { (0..1<<40,false) }
        fn output_width(&self) -> usize { 4 }
        fn split(&self,_:&Region,_:bool,_:u64) -> (bool,bool) { unreachable!() }
        fn next(&self,r:&Region,entered:&mut bool,_:&[Made<Toy>],_:&dyn Standings) -> Ask<Toy> {
            if !std::mem::replace(entered,true) {
                return Build::new(0,Node::root(b"sparse").id(),r.rows.clone())
                    .slot(Work::Emit,r.rows.clone(),&[],&[Span::new(FILE.source(),0..8)],|_| unreachable!()).enter()
            }
            Ask::Slots(vec![(0,0,Rows::all(0..1_000_000))])
        }
    }
    let (tx,_rx) = mpsc::channel();
    let bank = Arc::new(Mutex::new(Bank::new(1<<30,8,move |reads| tx.send(reads).unwrap())));
    let scan = Scan::open(Sparse,bank,Config {workers:8,..Config::default()});
    scan.turn(&mut Worker::new(0),&||0);
    let state = scan.gate.enter();
    let State::Live(live) = &*state else { panic!() };
    assert_eq!(live.rates.weight,4_000_000);
}
