//! A host asks for each read when it can start one.
use super::*;
use std::collections::BTreeSet;

/// One row a page, `pages` of them in each file, two bytes apart in one object.
fn paged(files:u64,pages:u64,wanted:Wanted,config:Config) -> scan::Scan {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype.clone()]),NonNullable);
    let files = (0..files).map(|f| {
        let column = (0..pages).map(|p| Arc::new(Plan::array(1,dtype.clone(),Span { object:0,offset:f*1_000_000+p*step(pages),len:1 },
            move |_|Ok(PrimitiveArray::from_iter([(f*pages+p) as i64]).into_array())))).collect();
        Arc::new(Plan::group(pages,root.clone(),Children::resident(vec![Arc::new(ColumnPlan::concat(dtype.clone(),column).unwrap())])).unwrap())
    }).collect();
    let query = Query { rows:None,filter:None,ordered:false,wanted,emit:Path::project(&root,vec![FieldOrdinal(0).into()]).unwrap() };
    let config = Config { engine:scan::Engine::Cursor,objects:vec![Object { name:vec![1],revision:vec![] }],..config };
    scan::Scan::open(Arc::new(Plan::concat(root.clone(),files).unwrap()),query,config).unwrap()
}
/// Pages of a file with more than two are too far from each other to share a read.
fn step(pages:u64) -> u64 { if pages>2 { 10_000 } else { 1 } }

fn config() -> Config { Config { memory:1<<20,reads:8,workers:4,..Config::new(scandal::session::new_scan_session()) } }

fn bytes(read:&scan::Read) -> ByteBuffer { vec![0;read.span().len as usize].into() }

/// Reads whatever is asked for to the end.
fn finish(scan:&scan::Scan,worker:&mut scan::Worker) -> VortexResult<Vec<u64>> {
    let mut rows = vec![];
    for _ in 0..10_000 {
        match worker.step(||9,0)? {
            Progress::Output(batch) => rows.extend(batch.positions()),
            Progress::Done => { rows.sort_unstable(); return Ok(rows) }
            Progress::Continue => (),
            _ => for read in reads(scan) { let b = bytes(&read); read.complete(9,Ok(b)) },
        }
    }
    panic!("stalled")
}

#[test]
fn wants_that_come_in_pieces_before_the_host_asks_are_one_read() {
    let scan = paged(1,2,Wanted::All,config());
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
    // Two pages asked for one after the other. Neither had been joined or counted as a read.
    assert_eq!((scan.stats().reads,scan.more_reads()>0),(0,true));
    let read = scan.next_read(1).unwrap();
    assert_eq!((read.span().offset,read.span().len),(0,2));
    assert!(scan.next_read(1).is_none());
    read.complete(2,Ok(vec![0,0].into()));
    assert_eq!(finish(&scan,&mut worker).unwrap(),[0,1]);
    assert_eq!(scan.stats().reads,1);
}

#[test]
fn what_is_cancelled_before_the_host_asks_is_never_read() {
    // By the host.
    let scan = paged(1,2,Wanted::All,config());
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
    assert!(scan.more_reads()>0);
    scan.cancel(vortex_err!("enough"));
    assert_eq!((scan.more_reads(),scan.next_read(1).is_none(),scan.drawn()),(0,true,0));
    // By a limit that the first file meets while the second is wanted.
    let scan = paged(3,2,Wanted::First(2),Config { workers:4,reads:1,..config() });
    let mut worker = scan.worker();
    assert_eq!(finish(&scan,&mut worker).unwrap().len(),2);
    assert_eq!((scan.stats().reads,scan.next_read(1).is_none()),(1,true));
}

#[test]
fn a_dropped_read_can_be_read_again_and_holds_no_memory() {
    let scan = paged(2,2,Wanted::All,config());
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
    let held = scan.drawn();
    for _ in 0..100 {
        let spans:Vec<_> = reads(&scan).iter().map(scan::Read::span).collect();
        assert_eq!(spans.iter().map(|s|(s.offset,s.len)).collect::<Vec<_>>(),[(0,2),(1_000_000,2)]);
        assert_eq!(scan.drawn(),held);
    }
    assert_eq!(finish(&scan,&mut worker).unwrap(),[0,1,2,3]);
    assert_eq!(scan.drawn(),0);
}

#[test]
fn a_read_that_ends_after_the_scan_is_harmless() {
    for drop_it in [false,true] {
        let scan = paged(1,2,Wanted::All,config());
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
        let read = scan.next_read(1).unwrap();
        scan.cancel(vortex_err!("enough"));
        if drop_it { drop(read) } else { read.complete(2,Ok(vec![0,0].into())) }
        assert!(scan.next_read(3).is_none());
        assert!(matches!(advance(&mut worker),Err(e) if e.to_string().contains("enough")));
    }
}

#[test]
fn a_host_that_was_told_none_hears_of_the_next_want() {
    let heard = Arc::new(AtomicUsize::new(0));
    let bell = heard.clone();
    let scan = paged(1,2,Wanted::All,Config { reader:Arc::new(move || { bell.fetch_add(1,Relaxed); }),..config() });
    let mut worker = scan.worker();
    assert!(scan.next_read(0).is_none());
    assert_eq!(heard.load(Relaxed),0);
    assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
    assert_eq!(heard.load(Relaxed),1);
    // Told of none again while its only read is out, and that read comes back unread.
    let read = scan.next_read(1).unwrap();
    assert!(scan.next_read(1).is_none());
    drop(read);
    assert_eq!(heard.load(Relaxed),2);
    assert_eq!(finish(&scan,&mut worker).unwrap(),[0,1]);
}

/// A host that keeps as many askers as the scan says, up to its own limit.
#[test]
fn the_reads_under_way_follow_the_count_up_and_down() {
    for limit in [1,3,8] {
        let rises = Arc::new(AtomicUsize::new(0));
        let bell = rises.clone();
        let scan = paged(4,64,Wanted::All,Config { reads:limit,workers:limit,reader:Arc::new(move || { bell.fetch_add(1,Relaxed); }),..config() });
        let mut worker = scan.worker();
        let (mut under_way,mut seen,mut rows) = (vec![],BTreeSet::new(),0);
        for turn in 1..100_000 {
            let more = scan.more_reads();
            assert!(under_way.len()+more<=limit,"{} and {more} more of {limit}",under_way.len());
            for _ in 0..more { under_way.extend(scan.next_read(turn)) }
            assert!(under_way.len()<=limit);
            seen.insert(under_way.len());
            let before = rises.load(Relaxed);
            let idle = match worker.step(||turn,0).unwrap() {
                Progress::Output(batch) => { rows += batch.rows.len(); false }
                Progress::Done => break,
                progress => matches!(progress,Progress::Idle),
            };
            if idle {
                if rises.load(Relaxed)==before { assert!(!under_way.is_empty(),"nobody was told") }
                if !under_way.is_empty() { let read = under_way.swap_remove(turn as usize%under_way.len()); let b = bytes(&read); read.complete(turn+1,Ok(b)) }
            }
            assert!(turn<99_999);
        }
        assert_eq!((rows,under_way.len(),scan.more_reads()),(256,0,0));
        assert_eq!((*seen.first().unwrap(),*seen.last().unwrap()),(0,limit),"{seen:?}");
    }
}

/// Askers and workers on their own threads. Each asker leaves when it is told there is none, and
/// only the scan's call brings another.
#[test]
fn askers_that_leave_are_called_back() {
    for seed in 0..200 {
        let (send,calls) = std::sync::mpsc::channel();
        let scan = paged(8,8,Wanted::All,Config { reads:1+seed%4,workers:3,reader:Arc::new(move || { let _ = send.send(()); }),..config() });
        let rows = AtomicUsize::new(0);
        let done = AtomicBool::new(false);
        std::thread::scope(|scope| {
            for _ in 0..3 {
                let mut worker = scan.worker();
                let (rows,done) = (&rows,&done);
                scope.spawn(move || loop {
                    match worker.step(||1,0).unwrap() {
                        Progress::Output(batch) => { rows.fetch_add(batch.rows.len() as usize,Relaxed); }
                        Progress::Done => { done.store(true,Release); break }
                        _ => std::thread::yield_now(),
                    }
                });
            }
            while !done.load(Acquire) {
                if calls.recv_timeout(std::time::Duration::from_millis(20)).is_err() { continue }
                for _ in 0..scan.more_reads() {
                    let scan = &scan;
                    scope.spawn(move || while let Some(read) = scan.next_read(1) { let b = bytes(&read); if b.len()%3==seed%3 { std::thread::yield_now() } read.complete(2,Ok(b)) });
                }
            }
        });
        assert_eq!(rows.load(Relaxed),64);
    }
}

#[test]
fn interior_empty_chunk_is_neither_a_user_nor_an_arrival() {
    let plan = table(vec![ints(0..4,&[4],0),ints(0..4,&[2,2,4],100)]);
    let emit = Path::project(plan.dtype(),vec![FieldOrdinal(0).into(),FieldOrdinal(1).into()]).unwrap();
    let scan = scan::Scan::open(plan,Query { emit,rows:None,filter:None,ordered:true,wanted:Wanted::All },
        Config { engine:scan::Engine::Cursor,..config() }).unwrap();
    assert_eq!(finish(&scan,&mut scan.worker()).unwrap(),[0,1,2,3]);
}

#[test]
fn rank_releases_unpulled_and_in_flight_wants_in_the_same_file() {
    for pull in [0,1,2,3] {
        let plan = table(vec![ints(0..8,&[4,8],0)]);
        let emit = Path::project(plan.dtype(),vec![FieldOrdinal(0).into()]).unwrap();
        let filter = Some(vortex_expr::gt(vortex_expr::col("a"),vortex_expr::lit(-1i64)).bind(plan.dtype()).unwrap());
        let scan = scan::Scan::open(plan,Query { emit,rows:None,filter,ordered:true,wanted:Wanted::First(3) },
            Config { engine:scan::Engine::Cursor,..config() }).unwrap();
        let mut worker = scan.worker();
        assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
        let head = scan.next_read(1).unwrap();
        assert_eq!(head.span().offset,0);
        let tail = (pull!=0).then(||scan.next_read(1).unwrap());
        head.complete(2,Ok(vec![0].into()));
        let Progress::Output(batch) = advance(&mut worker).unwrap() else { panic!("missing prefix") };
        assert_eq!(batch.positions(),[0,1,2]);
        assert!(scan.next_read(3).is_none());
        if pull==1 { tail.unwrap().complete(4,Err(vortex_err!("unwanted suffix"))) }
        else if pull==2 { drop(tail); assert!(scan.next_read(4).is_none()) }
        else { assert!(matches!(advance(&mut worker),Ok(Progress::Done))); drop(tail); }
        assert!(matches!(advance(&mut worker),Ok(Progress::Done)));
    }
}

#[test]
fn returning_a_parked_seat_passes_on_even_a_consumed_ring() {
    for early in [false,true] {
        let rings = Arc::new(AtomicUsize::new(0));
        let seen = rings.clone();
        let scan = paged(1,1,Wanted::All,Config { workers:2,
            ring:Some(Arc::new(move |i| { seen.fetch_or(1<<i,Relaxed); })),..config() });
        let mut a = scan.worker();
        let mut b = scan.worker();
        assert!(matches!(advance(&mut a),Ok(Progress::Idle)));
        let read = scan.next_read(1).unwrap();
        assert!(matches!(advance(&mut b),Ok(Progress::Idle)));
        rings.store(0,Relaxed);
        if early { read.complete(2,Ok(vec![0].into())); drop(a) }
        else { drop(a); read.complete(2,Ok(vec![0].into())) }
        assert_ne!(rings.load(Relaxed)&(1<<b.seat()),0);
        assert_eq!(finish(&scan,&mut b).unwrap(),[0]);
    }
}

#[test]
fn adjacent_spans_of_one_revision_join_across_local_ordinals() {
    let key = Object { name:b"same".to_vec(), revision:b"v2".to_vec() };
    let plan = Arc::try_unwrap(table(vec![Arc::new(ColumnPlan::array(1,DType::from(PType::I64),
        (Span { object:7,offset:0,len:1 },Span { object:9,offset:1,len:1 }),
        |(a,b)|Ok(PrimitiveArray::from_iter([i64::from(a[0])+i64::from(b[0])]).into_array())))]))
        .ok().unwrap().with_objects([(7,key.clone()),(9,key.clone())]).unwrap();
    let emit = Path::project(plan.dtype(),vec![FieldOrdinal(0).into()]).unwrap();
    let scan = scan::Scan::open(Arc::new(plan),Query { emit,rows:None,filter:None,ordered:true,wanted:Wanted::All },
        Config { engine:scan::Engine::Cursor,..config() }).unwrap();
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
    let read = scan.next_read(1).unwrap();
    assert_eq!(read.object(),Some(&key));
    assert_eq!(read.span().len,2);
    read.complete(2,Ok(vec![1,2].into()));
    assert_eq!(finish(&scan,&mut worker).unwrap(),[0]);
}
