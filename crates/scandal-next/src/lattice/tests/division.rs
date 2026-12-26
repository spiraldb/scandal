use super::*;
use std::sync::Mutex;
use std::task::Poll;
use scandal_next_core::{Bank, Config, Scan, Turned, Worker};
use crate::lattice::Engine;
use crate::policy::BATCH_ROWS;

fn scan(l: Lattice, workers: usize) -> Scan<Engine,Lattice> {
    Scan::open(l,Arc::new(Mutex::new(Bank::new(1<<30,16))),Config { workers,..Default::default() })
}

fn drain(s: &Scan<Engine,Lattice>) -> Vec<Rows> {
    let mut out = vec![];
    let mut w = Worker::new(0);
    while !s.ended() {
        match s.next() {
            Poll::Ready(Some(b)) => out.push(b.unwrap().rows),
            Poll::Ready(None) => break,
            Poll::Pending => assert!(matches!(s.turn(&mut w,&|| 0), Turned::Did)),
        }
    }
    out
}

#[test]
fn suffix_before_guard_and_shared_open() {
    let n = 8 * BATCH_ROWS;
    let calls = Arc::new(AtomicI64::new(0));
    let opens = calls.clone();
    let guard = Arc::new(ColumnPlan::array(n,ints([1]).dtype().clone(),Cell::ready(()),move |_| {
        opens.fetch_add(1,Relaxed);
        Ok(PrimitiveArray::from_iter(0..n as i64).into_array())
    }));
    let half = ints(0..(n/2) as i64);
    let output = Arc::new(ColumnPlan::concat(half.dtype().clone(),vec![half.clone(),half]).unwrap());
    let l = lattice(group(vec![guard,output]),Some(lt("a",n as i64-1)),&[1],Wanted::All,None);
    let s = scan(l,2);
    let idle = s.events().register(1);
    assert!(matches!(s.turn(&mut Worker::new(0), &|| 0),Turned::Did));
    assert_eq!(calls.load(Relaxed),0,"a cut must precede the guard");
    assert!(!idle.waiting(),"publish the suffix on the cutting turn");
    assert!(matches!(s.turn(&mut Worker::new(1), &|| 0),Turned::Did));
    let batches = drain(&s);
    assert_eq!(calls.load(Relaxed),1);
    assert_eq!(batches, [Rows::all(0..n/2),Rows::all(n/2..n-1)]);
}

#[test]
fn whole_open_is_shared_and_a_full_queue_keeps_long_pieces() {
    let n = 32 * BATCH_ROWS;
    for workers in [1,2] {
        let calls = Arc::new(AtomicI64::new(0));
        let opens = calls.clone();
        let col = Arc::new(ColumnPlan::array(n,ints([1]).dtype().clone(),Cell::ready(()),move |_| {
            opens.fetch_add(1,Relaxed);
            Ok(PrimitiveArray::from_iter(0..n as i64).into_array())
        }));
        let s = scan(lattice(group(vec![col]),None,&[0],Wanted::All,None),workers);
        let mut w = Worker::new(0);
        for _ in 0..64 {
            if matches!(s.turn(&mut w,&|| 0),Turned::Idle(_)) { break }
        }
        let parts = drain(&s);
        assert_eq!(calls.load(Relaxed),1);
        assert_eq!(parts.iter().map(Selection::count).sum::<u64>(),n);
        if workers == 1 { assert_eq!(parts.len(),1); }
        else {
            assert!(parts.len()>1,"decode pieces were never offered");
            assert!(parts.iter().any(|r| r.count() > BATCH_ROWS),"cut the entire backlog");
        }
    }
}

#[test]
fn closing_a_page_releases_its_open_before_the_next_page() {
    let n = BATCH_ROWS as i64;
    let page = ints(0..n);
    let pages = Arc::new(ColumnPlan::concat(page.dtype().clone(),vec![page;4]).unwrap());
    let l = lattice(group(vec![pages]),None,&[0],Wanted::All,None);
    let bank = Arc::new(Mutex::new(Bank::new(1<<30,16)));
    let s = Scan::open(l,bank.clone(),Config { workers:4,..Default::default() });
    let mut w = Worker::new(0);
    loop {
        assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
        if let Poll::Ready(Some(b)) = s.next() {
            assert_eq!(b.unwrap().rows,Rows::all(0..BATCH_ROWS));
            break
        }
    }
    assert!(!s.ended());
    assert_eq!(bank.lock().unwrap().drawn(),0,"an unrelated suffix pinned a completed page");
}

#[test]
fn the_shared_open_outlives_each_private_decode() {
    let n = 8*BATCH_ROWS;
    let l = lattice(group(vec![ints(0..n as i64)]),None,&[0],Wanted::All,None);
    let bank = Arc::new(Mutex::new(Bank::new(1<<30,16)));
    let s = Scan::open(l,bank.clone(),Config { workers:2,..Default::default() });
    let mut w = Worker::new(0);
    loop {
        assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
        if let Poll::Ready(Some(b)) = s.next() {
            assert!(b.unwrap().rows.count() < n);
            break
        }
    }
    assert_eq!(bank.lock().unwrap().drawn(),n as usize*8,"only the opened array is shared");
    drain(&s);
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[test]
fn a_codec_split_must_repay_the_extra_kernel_run() {
    let n = 2 * BATCH_ROWS;
    let l = lattice(group(vec![ints(0..n as i64)]),None,&[0],Wanted::All,None);
    let s = scan(l,4);
    assert_eq!(drain(&s),[Rows::all(0..n)]);
}

#[test]
fn a_made_description_does_not_serialize_its_children() {
    let n = 8 * BATCH_ROWS;
    let data = group(vec![ints(0..n as i64)]);
    let plan = Arc::new(Plan::unopened(n,data.dtype().clone(),Cell::ready(data)));
    let s = scan(lattice(plan,None,&[0],Wanted::All,None),2);
    let idle = s.events().register(1);
    assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did));
    assert_eq!(s.recipes(),1,"the description alone enables a cut");
    assert!(!idle.waiting());
    let batches = drain(&s);
    assert!(batches.len()>1);
    assert_eq!(batches.iter().map(Selection::count).sum::<u64>(),n);
}

#[test]
fn seek_a_common_live_boundary_beyond_the_nearest_pages() {
    let page = |len:u64| ints(0..(len*BATCH_ROWS) as i64);
    let columns = [[2,2,4],[2,3,3]].map(|lengths| {
        Arc::new(ColumnPlan::concat(ints([0]).dtype().clone(),lengths.map(page).into()).unwrap())
    });
    let l = lattice(group(columns.into()),Some(lt("a",i64::MAX)),&[0,1],Wanted::All,None);
    let s = scan(l,2);
    assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did));
    assert_eq!(s.recipes(),0,"both outputs end at the second run");
    assert_eq!(drain(&s)[0],Rows::all(0..2*BATCH_ROWS));
}

#[test]
fn replenish_decode_cover_before_the_last_fresh_piece_is_taken() {
    let n = 32*BATCH_ROWS;
    let s = scan(lattice(group(vec![ints(0..n as i64)]),None,&[0],Wanted::All,None),2);
    let mut w = Worker::new(0);
    for _ in 0..2 {
        assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
    }
    assert_eq!(s.recipes(),0,"one waiting piece does not cover two consumers");
    assert_eq!(drain(&s).iter().map(Selection::count).sum::<u64>(),n);
}

#[test]
fn each_piece_interprets_only_its_own_zones() {
    let page = ints(0..BATCH_ROWS as i64);
    let ends = (1..=8).map(|i| i*BATCH_ROWS).collect::<Vec<_>>();
    let zones = vec![Zone { min:Some(0i64.into()),..Zone::default() };8];
    let table = ZoneTable::from_zones(page.dtype().clone(),ends.into(),&zones,
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let plan = ColumnPlan::concat(page.dtype().clone(),vec![page;8]).unwrap()
        .with_evidence(Evidence::zones(Cell::ready(table)));
    let l = lattice(group(vec![Arc::new(plan)]),Some(lt("a",0)),&[0],Wanted::All,None);
    let s = scan(l,8);
    crate::tests::work::ZONES.set(0);
    crate::condition::ZONE_TRIALS.set(0);
    let mut w = Worker::new(0);
    while !s.ended() {
        assert!(!matches!(s.turn(&mut w,&||0),Turned::Idle(_)));
        assert!(!matches!(s.next(),Poll::Ready(Some(_))));
    }
    assert_eq!(crate::condition::ZONE_TRIALS.get(),1,"replayed table for another piece");
    assert_eq!(crate::tests::work::ZONES.get(),0);
}

#[test]
fn a_second_division_does_not_copy_fixed_columns() {
    struct Divide;
    impl Standings for Divide {
        fn division_cost(&self) -> Option<u64> { Some(0) }
        fn link(&self) -> scandal_next_core::Estimate { Script.link() }
        fn cost(&self,_:&[scandal_next_core::seam::Span]) -> i128 { unreachable!() }
        fn standing(&self,_:u16,_:u32) -> Option<Standing> { None }
    }
    let n = 32*BATCH_ROWS;
    let a = ints(0..n as i64);
    let l = lattice(group(vec![a.clone(),a]),None,&[0,1],Wanted::All,None);
    let (rows,mut f) = l.open();
    let region = Region { rows };
    let Ask::Divide(at) = l.next(&region,&mut f,&[],&Divide) else { panic!() };
    let (left,mut right) = l.split(&region,f,at);
    assert!(matches!(l.next(&Region { rows:at..n },&mut right,&[],&Divide),Ask::Divide(_)));
    assert!(std::ptr::eq(left.path[0].column(0),right.path[0].column(0)));
    assert!(Arc::ptr_eq(&left.sources,&right.sources));
}
