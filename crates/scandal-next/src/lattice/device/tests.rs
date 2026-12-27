use scandal::plan::IntegerSum;
use super::*;
use crate::lattice::cursor::tests::{case,values};
use crate::condition::{Advice,InclusiveUpper,Zone};
use std::sync::atomic::AtomicI64;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_functions::expr::dynamic;
use crate::fields::Path;
use crate::lattice::Object;
use crate::plan::{Children,Step};
use crate::scan::{self, Wanted};
use scandal::plan::{AggRequest,Emit,FieldOrdinal,SumWidth};
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::ExecutionCtx;
use std::sync::mpsc;
use vortex_array::{IntoArray, arrays::PrimitiveArray, dtype::{DType, PType, StructFields, Nullability::NonNullable}};

#[test]
fn one_poller_sleeps_for_joined_read_and_shares_its_failure() {
    for fault in ["", "file unavailable", "bad payload"] {
        let dtype = DType::Primitive(PType::I64,NonNullable);
        let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
        let fields = (0..2).map(|i| Arc::new(Plan::array(4,dtype.clone(),
            Span { object:0,offset:i,len:1 },move |_| {
                if fault == "bad payload" { return Err(vortex_err!("bad payload")) }
                Ok(PrimitiveArray::from_iter(0..4i64).into_array())
            }))).collect();
        let plan = Arc::new(Plan::group(4,root.clone(),Children::resident(fields)).unwrap());
        let query = Query { rows:None, filter:None, ordered:false, wanted:Wanted::All,
            emit:Path::project(&root,vec![FieldOrdinal(0).into(),FieldOrdinal(1).into()]).unwrap() };
        let (tx,rx) = mpsc::channel();
        let bank = scan::Bank::new(1024,8,move |jobs| tx.send(jobs).unwrap());
        let bells = Arc::new(AtomicUsize::new(0));
        let ring = bells.clone();
        let config = Config { engine:scan::Engine::Cursor, bank:Some(bank), workers:128,
            objects:vec![Object { name:vec![1],revision:vec![0] }],
            notify:Arc::new(move || { ring.fetch_add(1,Relaxed); }),
            ..Config::new(scandal::session::new_scan_session()) };
        let scan = scan::Scan::open(plan,query,config).unwrap();
        let mut worker = scan.worker();
        let mut step = || loop {
            match worker.step(||0,0) {
                Ok(Progress::Continue) => (),
                other => return other,
            }
        };
        assert!(matches!(step(),Ok(Progress::Idle)));
        let mut reads = rx.try_recv().unwrap();
        assert_eq!(reads.len(),1);
        let read = reads.pop().unwrap();
        assert_eq!(read.span().bytes,0..2);
        let before = bells.load(Relaxed);
        let result = if fault == "file unavailable" { Err(vortex_err!("file unavailable")) }
            else { Ok(Bytes(vec![0,1].into())) };
        read.take(1).complete(result,2);
        assert!(bells.load(Relaxed)>before);
        if fault.is_empty() {
            assert!(matches!(step(),Ok(Progress::Output(b)) if b.rows.len()==4));
            assert!(matches!(step(),Ok(Progress::Done)));
        } else {
            assert!(matches!(step(),Err(e) if e.to_string().contains(fault)));
            scan.cancel(vortex_err!("host abandoning after first failure"));
            assert!(matches!(scan.worker().step(||0,0),Err(e) if e.to_string().contains(fault)));
        }
    }
}

#[test]
fn reverse_landings_cannot_reorder_unequal_pages() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
    let field = |ends: [u64;3], base:u64| {
        let mut start = 0;
        let pages = ends.into_iter().map(|end| {
            let begin = std::mem::replace(&mut start,end);
            Arc::new(Plan::array(end-begin,dtype.clone(),
                Span { object:0,offset:base+begin*1000,len:1 },move |_| {
                    Ok(PrimitiveArray::from_iter(begin as i64..end as i64).into_array())
                }))
        }).collect();
        Arc::new(ColumnPlan::concat(dtype.clone(),pages).unwrap())
    };
    let fields = vec![field([3,7,12],0),field([5,9,12],100000)];
    let plan = Arc::new(Plan::group(12,root.clone(),Children::resident(fields)).unwrap());
    let query = Query { rows:None, filter:None, ordered:true, wanted:Wanted::All,
        emit:Path::project(&root,vec![FieldOrdinal(0).into(),FieldOrdinal(1).into()]).unwrap() };
    let (tx,rx) = mpsc::channel();
    let bank = scan::Bank::new(1024,8,move |jobs| tx.send(jobs).unwrap());
    let config = Config { engine:scan::Engine::Cursor, bank:Some(bank), workers:8,
        objects:vec![Object { name:vec![1],revision:vec![0] }],
        ..Config::new(scandal::session::new_scan_session()) };
    let scan = scan::Scan::open(plan,query,config).unwrap();
    let mut worker = scan.worker();
    let mut ranges = vec![];
    let mut pending = vec![];
    loop {
        match worker.step(||0,0).unwrap() {
            Progress::Continue => (),
            Progress::Idle => {
                pending.extend(rx.try_iter().flatten());
                pending.sort_by_key(|r| r.span().bytes.start);
                pending.pop().unwrap().take(1).complete(Ok(Bytes(vec![0].into())),2);
            }
            Progress::Output(batch) => {
                assert_eq!(batch.sequence,ranges.len() as u64);
                ranges.push(batch.rows.bounds().unwrap());
            }
            Progress::Done => break,
            Progress::Reads(_) => unreachable!(),
        }
    }
    // Both columns cross the five-row planning grid.
    assert_eq!(ranges, [0..5,5..10,10..12]);
}

#[test]
fn limit_closes_crossing_pages_without_visiting_the_suffix() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
    let field = |end| Arc::new(ColumnPlan::lazy(dtype.clone(),[end,12].into(),move |i| {
        assert_eq!(i,0,"opened a page beyond the prefix");
        Ok(ColumnPlan::resident(PrimitiveArray::from_iter(0..end as i64).into_array()))
    }).unwrap());
    let fields = vec![field(4),field(9)];
    let first = Arc::new(Plan::group(12,root.clone(),Children::resident(fields)).unwrap());
    let plan = Arc::new(Plan::lazy(root.clone(),[12,24].into(),move |i| {
        assert_eq!(i,0,"planned the second file");
        Ok(first.clone())
    }).unwrap());
    let query = Query { rows:None, filter:Some(vortex_expr::lt(vortex_expr::col("x"),vortex_expr::lit(4i64)).bind(&root).unwrap()),
        ordered:false,wanted:Wanted::First(2),
        emit:Path::project(&root,vec![FieldOrdinal(1).into(),FieldOrdinal(0).into()]).unwrap() };
    let config = Config { engine:scan::Engine::Cursor,
        bank:Some(scan::Bank::new(1024,8,|_|unreachable!())),workers:32,
        ..Config::new(scandal::session::new_scan_session()) };
    let scan = scan::Scan::open(plan,query,config).unwrap();
    let mut worker = scan.worker();
    let mut out = vec![];
    loop {
        match worker.step(||0,0).unwrap() {
            Progress::Continue => (),
            Progress::Output(batch) => out.extend(batch.positions()),
            Progress::Done => break,
            _ => panic!("stalled"),
        }
    }
    assert_eq!(out,[0,1]);
    assert_eq!(scan.stats().cursor_max_pages,1);
}

#[test]
fn bound_between_decodes_tightens_settled_rows() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
    let bound = Arc::new(AtomicI64::new(-1));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lt,move || {
        let value = read.load(Relaxed);
        (value >= 0).then(|| value.into())
    },dtype,true,vortex_expr::col("x"));
    let advice = Advice::new(expr.bind(&root).unwrap()).unwrap();
    let field = ColumnPlan::resident(PrimitiveArray::from_iter(0..12i64).into_array());
    let plan = Arc::new(Plan::group(12,root.clone(),Children::resident(vec![field.clone(),field])).unwrap());
    let query = Query { rows:None, filter:None, ordered:false, wanted:Wanted::Candidates(vec![advice]),
        emit:Path::project(&root,vec![FieldOrdinal(1).into(),FieldOrdinal(0).into()]).unwrap() };
    let config = Config { engine:scan::Engine::Cursor, workers:1,
        bank:Some(scan::Bank::new(1024,1,|_|unreachable!())),
        ..Config::new(scandal::session::new_scan_session()) };
    let scan = scan::Scan::open(plan,query,config).unwrap();
    let mut worker = scan.worker();
    let mut out = vec![];
    loop {
        match worker.step(||0,0).unwrap() {
            Progress::Continue => {
                // Both projected columns are eligible only after settlement.
                if scan.stats().leaves_opened == 1 { bound.store(3,Relaxed) }
            }
            Progress::Output(batch) => out.extend(batch.positions()),
            Progress::Done => break,
            _ => panic!("stalled"),
        }
    }
    assert_eq!(out,[0,1,2]);
    assert_eq!(scan.stats().cursor_late,9);
    assert_eq!(scan.stats().cursor_rechecks,[12,0]);
    assert_eq!(scan.stats().cursor_decoded,[12,3]);
}

#[test]
fn generated_cases_on_device() { check_cases(false) }

#[test]
fn generated_unnest() { check_cases(true) }

fn check_cases(expand:bool) {
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(64,|s| s.parse().unwrap());
    let session = scandal::session::new_scan_session();
    'seeds: for seed in 0..cases {
        let mut state = seed as u64+1;
        let mut pick = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state>>32)%n
        };
        let slots = 1+pick(4) as usize;
        let workers = [1,2,8,128][seed%4];
        let ordered = seed%3 != 0;
        let case = case(seed,expand,&mut pick);
        // Cut inside a passing list, exactly before a possible failure, or after it.
        let limit = if expand {
            let n = case.rows.len() as u64;
            [pick(n+1),n,n+1,u64::MAX][pick(4) as usize]
        } else if seed%5 < 3 { pick(case.n+1) } else { u64::MAX };
        let wanted = if limit == u64::MAX { Wanted::All } else { Wanted::First(limit) };
        let unnested = matches!(case.emit,Emit::Unnest(_));
        let query = Query { rows:case.given,filter:Some(case.filter),ordered,wanted,emit:case.emit };
        let (tx,rx) = mpsc::channel();
        let bank = scan::Bank::new(1024,slots,move |jobs| tx.send(jobs).unwrap());
        let config = Config { engine:scan::Engine::Cursor,bank:Some(bank),workers,
            objects:(0..2).map(|i| Object { name:vec![i],revision:vec![] }).collect(),
            ..Config::new(session.clone()) };
        let scan = scan::Scan::open(case.plan,query,config).unwrap();
        let mut pollers:Vec<_> = (0..workers).map(|_| scan.worker()).collect();
        let mut pending = vec![];
        let mut out = vec![];
        let mut ctx = ExecutionCtx::new(session.clone());
        for turn in 1..10000 {
            let seat = if seed%2 == 0 { 0 } else { pick(workers as u64) as usize };
            let step = pollers[seat].step(||turn,0);
            // The failure counts unless the rows before it are all that is wanted.
            let step = match step {
                Err(_) if case.fails.is_some() && (case.rows.len() as u64)<limit => continue 'seeds,
                step => step.unwrap(),
            };
            pending.extend(rx.try_iter().flatten());
            assert!(pending.len() <= slots);
            let idle = matches!(step,Progress::Idle);
            match step {
                Progress::Idle | Progress::Continue => (),
                Progress::Output(batch) => {
                    // The output of an UNNEST has no place in the table.
                    let mut at = batch.positions().into_iter();
                    out.extend(values(&batch.array,&mut ctx).into_iter().map(|row|(at.next(),row)));
                }
                Progress::Done => break,
                Progress::Reads(_) => unreachable!(),
            }
            if idle || (!pending.is_empty() && pick(2)==0) {
                assert!(!pending.is_empty(),"no work at seed {seed}");
                let read = pending.swap_remove(pick(pending.len() as u64) as usize);
                let len = read.span().len() as usize;
                read.take(turn).complete(Ok(Bytes(vec![0;len].into())),turn);
            }
            assert!(turn<9999,"seed {seed}");
        }
        assert!(pending.is_empty());
        assert!(case.fails.is_none() || case.rows.len() as u64>=limit,"no failure at seed {seed}");
        let mut expected:Vec<_> = case.rows.into_iter().take(limit as usize).map(|(at,row)|((!unnested).then_some(at),row)).collect();
        if !ordered { out.sort_unstable(); expected.sort_unstable() }
        assert_eq!(out,expected,"seed {seed}");
    }
}

#[test]
fn one_worker_reads_no_future_file_ends_and_folds_all_files() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype.clone()]),NonNullable);
    let request = AggRequest::top_field(&root,FieldOrdinal(0),IntegerSum.bind(SumWidth::Wide)).unwrap();
    let next = Arc::new(AtomicUsize::new(0));
    let planned = next.clone();
    let schema = root.clone();
    let ends = (1..=100).map(|i| i*3).collect();
    let plan = Plan::lazy(root,ends,move |file| {
        assert_eq!(planned.load(Relaxed),file,"planned ahead of a full device");
        let start = file as i64 * 3;
        let column = Plan::array(3,dtype.clone(),Span { object:0,offset:file as u64,len:1 },
            move |_| Ok(PrimitiveArray::from_iter(start..start+3).into_array()));
        Ok(Arc::new(Plan::group(3,schema.clone(),Children::resident(vec![Arc::new(column)]))?))
    }).unwrap();
    let query = Query { rows:None,filter:None,ordered:false,wanted:Wanted::All,
        emit:Emit::scalar_aggregate(vec![request]) };
    let (tx,rx) = mpsc::channel();
    let config = Config { engine:scan::Engine::Cursor,workers:1,
        bank:Some(scan::Bank::new(1024,1,move |jobs| tx.send(jobs).unwrap())),
        objects:vec![Object { name:vec![0],revision:vec![] }],
        ..Config::new(scandal::session::new_scan_session()) };
    let mut ctx = ExecutionCtx::new(config.session.clone());
    let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
    assert_eq!(scan.stats().nodes_explored,0);
    let mut worker = scan.worker();
    let mut partials = vec![];
    loop {
        match worker.step(||0,0).unwrap() {
            Progress::Continue => (),
            Progress::Idle => {
                let mut jobs = rx.try_recv().unwrap();
                let job = jobs.pop().unwrap();
                let file = next.fetch_add(1,Relaxed) as u64;
                assert_eq!(job.span().bytes,file..file+1);
                assert_eq!(scan.stats().nodes_explored,file+1);
                job.take(1).complete(Ok(Bytes(vec![0].into())),2);
            }
            Progress::Output(batch) => {
                let state = crate::lattice::cursor::tests::partial(&batch.array,0,&mut ctx).unwrap();
                partials.push(IntegerSum::wide_value(&state).unwrap().unwrap());
            }
            Progress::Done => break,
            Progress::Reads(_) => unreachable!(),
        }
    }
    assert_eq!(next.load(Relaxed),100);
    assert_eq!(partials,[44850]);
}

/// The same physical ends and the same limit. Only the first test page
/// can tell whether the second is required. The output covers both.
#[test]
fn one_hit_short_on_a_crossing_page() {
    for first in [2,1] {
        let dtype = DType::Primitive(PType::I64,NonNullable);
        let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
        let x = ColumnPlan::lazy(dtype,[4,8].into(),move |i| {
            assert!(i==0 || first==1,"opened an unnecessary test page");
            let values = if i==0 { [0i64,2-first,1,1] } else { [0,1,1,1] };
            Ok(ColumnPlan::resident(PrimitiveArray::from_iter(values).into_array()))
        }).unwrap();
        let y = ColumnPlan::resident(PrimitiveArray::from_iter(0..8i64).into_array());
        let plan = Plan::group(8,root.clone(),Children::resident(vec![Arc::new(x),y])).unwrap();
        let query = Query { rows:None, ordered:true, wanted:Wanted::First(2),
            filter:Some(vortex_expr::lt(vortex_expr::col("x"),vortex_expr::lit(1i64)).bind(&root).unwrap()),
            emit:Path::project(&root,vec![FieldOrdinal(1).into()]).unwrap() };
        let config = Config { engine:scan::Engine::Cursor, workers:1,
            bank:Some(scan::Bank::new(1024,1,|_|unreachable!())),
            ..Config::new(scandal::session::new_scan_session()) };
        let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
        let mut worker = scan.worker();
        let mut out = vec![];
        loop {
            match worker.step(||0,0).unwrap() {
                Progress::Continue => (),
                Progress::Output(batch) => out.extend(batch.positions()),
                Progress::Done => break,
                _ => panic!("no landing can enable the next stretch"),
            }
        }
        assert_eq!(out,[0,if first==2 { 1 } else { 4 }]);
    }
}

fn small(bank:Arc<scan::Bank>, bells:Arc<AtomicUsize>, sizes:&[u64]) -> scan::Scan {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype.clone()]),NonNullable);
    let files = sizes.iter().map(|&n| {
        let field = Plan::array(n,dtype.clone(),Span { object:0,offset:0,len:1 },
            move |_|Ok(PrimitiveArray::from_iter(0..n as i64).into_array()));
        Arc::new(Plan::group(n,root.clone(),Children::resident(vec![Arc::new(field)])).unwrap())
    }).collect();
    let plan = Plan::concat(root.clone(),files).unwrap();
    let query = Query { rows:None, filter:None, ordered:true, wanted:Wanted::All,
        emit:Path::project(&root,vec![FieldOrdinal(0).into()]).unwrap() };
    let config = Config { engine:scan::Engine::Cursor, workers:1, bank:Some(bank),
        objects:vec![Object { name:vec![1],revision:vec![] }],
        notify:Arc::new(move || { bells.fetch_add(1,Relaxed); }), ..Config::new(scandal::session::new_scan_session()) };
    scan::Scan::open(Arc::new(plan),query,config).unwrap()
}

fn advance(worker:&mut scan::Worker) -> VortexResult<Progress> {
    for turn in 1..100 {
        match worker.step(||turn,0)? { Progress::Continue => (), other => return Ok(other) }
    }
    panic!("refused work spun")
}

#[test]
fn empty_files_before_between_and_after() {
    let bank = scan::Bank::new(1024,2,|jobs| for job in jobs {
        job.take(2).complete(Ok(Bytes(vec![0].into())),3);
    });
    for sizes in [&[0,4,0,3,0][..],&[0],&[]] {
        let scan = small(bank.clone(),Arc::default(),sizes);
        let mut worker = scan.worker();
        let mut rows = vec![];
        loop {
            match advance(&mut worker).unwrap() {
                Progress::Output(b) => rows.extend(b.positions()),
                Progress::Done => break,
                _ => panic!("stalled"),
            }
        }
        assert_eq!(rows,(0..sizes.iter().sum()).collect::<Vec<u64>>());
    }
}

#[test]
fn unanswered_read_fails_and_returns_the_bank_slot() {
    let (tx,rx) = mpsc::channel();
    let bank = scan::Bank::new(1024,1,move |jobs|tx.send(jobs).unwrap());
    let scan = small(bank.clone(),Arc::default(),&[4]);
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
    let taken = bank.budget().lock().unwrap().taken();
    drop(rx.try_recv().unwrap());
    assert!(matches!(advance(&mut worker),Err(e) if e.to_string().contains("Dropped")));
    assert_eq!((taken,bank.budget().lock().unwrap().taken()),(1,0));
}

#[test]
fn the_end_returns_memory_and_reads_that_no_reader_took() {
    for how in ["cancelled","abandoned"] {
        let (tx,rx) = mpsc::channel();
        let bank = scan::Bank::new(1024,2,move |jobs|tx.send(jobs).unwrap());
        let held = || { let b = bank.budget().lock().unwrap(); (b.drawn()>0,b.taken()) };
        let scan = small(bank.clone(),Arc::default(),&[4,4]);
        let mut worker = scan.worker();
        while rx.try_recv().map(|reads|reads.into_iter().for_each(|r|r.take(2).complete(Ok(Bytes(vec![0].into())),3))).is_err() {
            assert!(!matches!(advance(&mut worker),Ok(Progress::Done)));
        }
        // The first file is decoded. The second waits for a reader.
        assert!(matches!(advance(&mut worker),Ok(Progress::Output(_))));
        assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
        let reads:Vec<_> = rx.try_iter().flatten().collect();
        assert_eq!((reads.len(),held()),(1,(true,1)),"{how}");
        assert!(reads[0].wanted());
        match how {
            // The worker exists, and may never be polled again.
            "cancelled" => scan.cancel(vortex_err!("enough")),
            _ => drop(scan),
        }
        assert!(!reads[0].wanted(),"{how}");
        assert_eq!(held(),(false,1),"{how}");
        drop(reads);
        assert_eq!(held(),(false,0),"{how}");
        for _ in 0..2 {
            match how {
                "abandoned" => assert!(matches!(advance(&mut worker),Err(e) if e.to_string().contains("dropped"))),
                _ => assert!(matches!(advance(&mut worker),Err(e) if e.to_string().contains("enough"))),
            }
        }
    }
}

#[test]
fn retained_after_landing_and_oversized_handoff_runs_alone() {
    let (tx,rx) = mpsc::channel();
    let bank = scan::Bank::new(16,2,move |jobs|tx.send(jobs).unwrap());
    let bells = Arc::new(AtomicUsize::new(0));
    let scan = small(bank.clone(),bells.clone(),&[4,4]);
    let mut a = scan.worker();
    assert!(matches!(advance(&mut a),Ok(Progress::Idle)));
    rx.try_recv().unwrap().pop().unwrap().take(2).complete(Ok(Bytes(vec![0].into())),3);
    assert!(bank.budget().lock().unwrap().drawn()>=4*8);
    assert!(rx.try_recv().is_err());
    let before = bells.load(Relaxed);
    assert!(matches!(advance(&mut a),Ok(Progress::Output(_))));
    assert!(bells.load(Relaxed)>before);
    assert!(matches!(advance(&mut a),Ok(Progress::Idle)));
    rx.try_recv().unwrap().pop().unwrap().take(4).complete(Ok(Bytes(vec![0].into())),5);
    assert!(matches!(advance(&mut a),Ok(Progress::Output(_))));
    assert_eq!(bank.budget().lock().unwrap().drawn(),0);
}

#[test]
fn restart_after_pending() {
    let (tx,rx) = mpsc::channel();
    let bank = scan::Bank::new(1024,1,move |jobs|tx.send(jobs).unwrap());
    let scan = small(bank,Arc::default(),&[4]);
    assert!(matches!(advance(&mut scan.worker()),Ok(Progress::Idle)));
    let mut replacement = scan.worker();
    rx.try_recv().unwrap().pop().unwrap().take(2).complete(Ok(Bytes(vec![0].into())),3);
    assert!(matches!(advance(&mut replacement),Ok(Progress::Output(b)) if b.positions()==[0,1,2,3]));
    assert!(matches!(advance(&mut replacement),Ok(Progress::Done)));
}

#[test]
fn bound_after_settlement_suppresses_payload_read() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
    let bound = Arc::new(AtomicI64::new(-1));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lt,move || {
        let value = read.load(Relaxed);
        (value>=0).then(||value.into())
    },dtype.clone(),true,vortex_expr::col("x"));
    let advice = Advice::new(expr.bind(&root).unwrap()).unwrap();
    let x = ColumnPlan::resident(PrimitiveArray::from_iter(0..4i64).into_array());
    let y = Arc::new(Plan::array(4,dtype,Span { object:0,offset:0,len:1 },|_|panic!("payload")));
    let plan = Plan::group(4,root.clone(),Children::resident(vec![x,y])).unwrap();
    let query = Query { rows:None,filter:None,ordered:false,wanted:Wanted::Candidates(vec![advice]),
        emit:Path::project(&root,vec![FieldOrdinal(1).into(),FieldOrdinal(0).into()]).unwrap() };
    let config = Config { engine:scan::Engine::Cursor,workers:1,
        objects:vec![Object { name:vec![1],revision:vec![] }],
        bank:Some(scan::Bank::new(1024,1,|_|panic!("payload issued"))),
        ..Config::new(scandal::session::new_scan_session()) };
    let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
    let mut worker = scan.worker();
    while matches!(worker.step(||0,0).unwrap(),Progress::Continue) {
        if scan.stats().leaves_opened==1 { bound.store(0,Relaxed) }
    }
    assert_eq!(scan.stats().cursor_late,4);
    assert_eq!(scan.stats().reads,0);
}

#[test]
fn two_scans_share_one_device_slot() {
    for outcome in ["complete","cancel","drop"] {
        let (tx,rx) = mpsc::channel();
        let bank = scan::Bank::new(1024,1,move |jobs|tx.send(jobs).unwrap());
        let bells = Arc::new(AtomicUsize::new(0));
        let first = small(bank.clone(),Arc::default(),&[4]);
        let b = small(bank.clone(),bells.clone(),&[4]);
        let (mut a,mut b) = (first.worker(),b.worker());
        assert!(matches!(advance(&mut a),Ok(Progress::Idle)));
        let read = rx.try_recv().unwrap().pop().unwrap();
        assert!(matches!(advance(&mut b),Ok(Progress::Idle)));
        assert!(rx.try_recv().is_err());
        assert_eq!(bank.budget().lock().unwrap().taken(),1);
        let before = bells.load(Relaxed);
        match outcome {
            "complete" => read.take(2).complete(Ok(Bytes(vec![0].into())),3),
            "cancel" => {
                first.cancel(vortex_err!("enough"));
                assert!(!read.wanted());
                drop(read);
            }
            _ => drop(read.take(2)),
        }
        assert!(bells.load(Relaxed)>before);
        assert!(matches!(advance(&mut b),Ok(Progress::Idle)));
        rx.try_recv().unwrap().pop().unwrap().take(4).complete(Ok(Bytes(vec![0].into())),5);
        if outcome!="complete" { assert!(advance(&mut a).is_err()); }
        for worker in [&mut a,&mut b].into_iter().skip(usize::from(outcome!="complete")) {
            assert!(matches!(advance(worker),Ok(Progress::Output(_))));
            assert!(matches!(advance(worker),Ok(Progress::Done)));
        }
        let budget = bank.budget().lock().unwrap();
        assert_eq!((budget.taken(),budget.drawn()),(0,0));
    }
}

#[test]
fn rejecting_a_wave_can_wake_a_peer_without_reentering_the_device() {
    let peer = Arc::new(Mutex::new(None::<scan::Worker>));
    let waiting = peer.clone();
    let busy = Mutex::new(());
    let bank = scan::Bank::new(1024,1,move |reads| {
        let _guard = busy.try_lock().expect("recursive submission");
        drop(reads);
        let worker = waiting.lock().take();
        if let Some(mut worker) = worker {
            assert!(matches!(advance(&mut worker), Ok(Progress::Idle)));
        }
    });
    let first = small(bank.clone(),Arc::default(),&[4]);
    let second = small(bank.clone(),Arc::default(),&[4]);
    *peer.lock() = Some(second.worker());
    assert!(advance(&mut first.worker()).is_err());
    assert!(advance(&mut second.worker()).is_err());
    assert_eq!(bank.budget().lock().unwrap().taken(),0);
}

#[test]
fn head_needs_a_crossing_payload_whose_last_user_needs_a_crossing_bound() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
    let expr = dynamic(CompareOperator::Lt,||None,dtype.clone(),true,vortex_expr::col("x"));
    let advice = Advice::new(expr.bind(&root).unwrap()).unwrap();
    let pieces = |ends:&[i64]| {
        let mut start = 0;
        let chunks = ends.iter().map(|&end| {
            let array = PrimitiveArray::from_iter(start..end).into_array();
            start=end;
            ColumnPlan::resident(array)
        }).collect();
        Arc::new(ColumnPlan::concat(dtype.clone(),chunks).unwrap())
    };
    // The step is four. The payload at 0..5 needs the second
    // decision. That decision's advice column at 4..9 needs the third.
    let fields = Children::resident(vec![pieces(&[4,9,12]),pieces(&[5,12])]);
    let plan = Plan::group(12,root.clone(),fields).unwrap();
    let query = Query { rows:None,filter:None,ordered:true,wanted:Wanted::Candidates(vec![advice]),
        emit:Path::project(&root,vec![FieldOrdinal(1).into(),FieldOrdinal(0).into()]).unwrap() };
    let config = Config { engine:scan::Engine::Cursor,workers:1,
        bank:Some(scan::Bank::new(1,1,|_|unreachable!())),
        ..Config::new(scandal::session::new_scan_session()) };
    let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
    let mut worker = scan.worker();
    let mut positions = vec![];
    loop {
        match advance(&mut worker).unwrap() {
            Progress::Output(batch) => positions.extend(batch.positions()),
            Progress::Done => break,
            _ => panic!("head held back"),
        }
    }
    assert_eq!(positions,(0..12).collect::<Vec<_>>());
}

#[test]
fn reversed_footer_waves_cross_empty_slots_and_finish_a_prefix() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype.clone()]),NonNullable);
    let step = crate::plan::Directory::STRIDE;
    for (limit,selection,test) in [(None,None,false),(Some(3),None,false),(None,Some(3*step+1),false),(None,None,true)] {
        let files = [0,2,0,2,0].into_iter().enumerate().map(|(i,n)| {
            let span = move |part| Span { object:0,offset:100*i as u64+part,len:1 };
            let field = Plan::array(n,dtype.clone(),span(0),
                move |_|Ok(PrimitiveArray::from_iter(0..n as i64).into_array()));
            let child = Arc::new(Plan::group(n,root.clone(),Children::resident(vec![Arc::new(field)])).unwrap());
            crate::plan::Cell::read((span(2),None::<Span>),move |(_,more)| {
                if more.is_none() { return Ok(Step::More(span(1))) }
                Ok(Step::Ready(child.clone(),0))
            })
        }).collect();
        let plan = crate::plan::Directory::plan(root.clone(),files);
        let filter = test.then(||vortex_expr::lt(vortex_expr::col("x"),vortex_expr::lit(2i64)).bind(&root).unwrap());
        let query = Query { rows:selection.map(|x|RowSet::from_range(x..x+1)),filter,ordered:true,wanted:limit.map_or(Wanted::All,Wanted::First),
            emit:Path::project(&root,vec![FieldOrdinal(0).into()]).unwrap() };
        let (tx,rx) = mpsc::channel();
        let config = Config { engine:scan::Engine::Cursor,workers:1,
            bank:Some(scan::Bank::new(1024,4,move |jobs|tx.send(jobs).unwrap())),
            objects:vec![Object { name:vec![1],revision:vec![] }],..Config::new(scandal::session::new_scan_session()) };
        let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
        let mut worker = scan.worker();
        let mut rows = vec![];
        let mut peak = 0;
        loop {
            match advance(&mut worker).unwrap() {
                Progress::Output(b) => rows.extend(b.positions()),
                Progress::Done => break,
                Progress::Idle => {
                    let wave = rx.try_iter().flatten().collect::<Vec<_>>();
                    assert!(!wave.is_empty());
                    peak = peak.max(wave.len());
                    for job in wave.into_iter().rev() {
                        job.take(2).complete(Ok(Bytes(vec![0].into())),3);
                    }
                }
                _ => unreachable!(),
            }
        }
        if let Some(pos) = selection {
            assert_eq!(rows,[pos]);
            assert_eq!(scan.stats().reads,3);
            continue
        }
        if limit.is_none() { assert!(peak>1) }
        assert_eq!(rows,[step,step+1,3*step,3*step+1][..limit.unwrap_or(4) as usize]);
    }
}

#[test]
fn a_moving_bound_only_shrinks_the_window_when_it_wastes_a_bet() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype.clone()]),NonNullable);
    let bound = Arc::new(AtomicI64::new(-1));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lt,move || {
        let value = read.load(Relaxed);
        (value>=0).then(||value.into())
    },dtype.clone(),true,vortex_expr::col("x"));
    let advice = Advice::new(expr.bind(&root).unwrap()).unwrap();
    let pages = (0..8).map(|i| Arc::new(Plan::array(1,dtype.clone(),
        Span {object:0,offset:2*i,len:1},move |_| {
            Ok(PrimitiveArray::from_iter([i as i64]).into_array())
        }))).collect();
    let field = Arc::new(ColumnPlan::concat(dtype,pages).unwrap());
    let plan = Plan::group(8,root.clone(),Children::resident(vec![field])).unwrap();
    let query = Query { rows:None,filter:None,ordered:false,wanted:Wanted::Candidates(vec![advice]),
        emit:Path::project(&root,vec![FieldOrdinal(0).into()]).unwrap() };
    let (tx,rx) = mpsc::channel();
    let config = Config { engine:scan::Engine::Cursor,workers:1,
        objects:vec![Object { name:vec![1],revision:vec![] }],
        bank:Some(scan::Bank::new(4096,8,move |jobs|tx.send(jobs).unwrap())),
        ..Config::new(scandal::session::new_scan_session()) };
    let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
    let mut worker = scan.worker();
    let mut pending = vec![];
    let mut rows = vec![];
    for (turn,limit,expected) in [(None,-1,vec![0,1]),(Some(0),8,vec![1,2,3]),(Some(2),2,vec![1,3])] {
        bound.store(limit,Relaxed);
        if let Some(page) = turn {
            let i = pending.iter().position(|r:&scandal_next_core::seam::Read<Engine>|r.span().bytes.start==2*page).unwrap();
            pending.remove(i).take(1).complete(Ok(Bytes(vec![0].into())),2);
        }
        loop {
            match advance(&mut worker).unwrap() {
                Progress::Output(batch) => rows.extend(batch.positions()),
                Progress::Idle => break,
                _ => panic!("unfinished reads"),
            }
        }
        pending.extend(rx.try_iter().flatten());
        let mut actual = pending.iter().map(|r|r.span().bytes.start/2).collect::<Vec<_>>();
        actual.sort_unstable();
        assert_eq!(actual,expected);
    }
    assert_eq!(rows,[0]);
}


#[test]
fn a_cursor_head_progresses_while_core_holds_the_bank() {
    let (tx,rx) = mpsc::channel();
    let bank = scan::Bank::new(65,2,move |jobs|tx.send(jobs).unwrap());
    let first = small(bank.clone(),Arc::default(),&[4]);
    let mut a = first.worker();
    assert!(matches!(advance(&mut a),Ok(Progress::Idle)));
    let held = rx.try_recv().unwrap().pop().unwrap();
    let drawn = bank.budget().lock().unwrap().drawn();
    assert!(drawn>0);
    let second = small(bank.clone(),Arc::default(),&[4,4]);
    let mut b = second.worker();
    assert!(matches!(advance(&mut b),Ok(Progress::Idle)));
    let head = rx.try_recv().expect("the first handoff must run").pop().unwrap();
    assert_eq!(bank.budget().lock().unwrap().drawn(),drawn+65);
    head.take(1).complete(Ok(Bytes(vec![0].into())),2);
    assert!(matches!(advance(&mut b),Ok(Progress::Output(batch)) if batch.positions()==[0,1,2,3]));
    assert!(matches!(advance(&mut b),Ok(Progress::Idle)));
    rx.try_recv().unwrap().pop().unwrap().take(3).complete(Ok(Bytes(vec![0].into())),4);
    assert!(matches!(advance(&mut b),Ok(Progress::Output(_))));
    assert!(matches!(advance(&mut b),Ok(Progress::Done)));
    assert_eq!(bank.budget().lock().unwrap().drawn(),drawn);
    held.take(5).complete(Ok(Bytes(vec![0].into())),6);
    assert!(matches!(advance(&mut a),Ok(Progress::Output(_))));
    assert!(matches!(advance(&mut a),Ok(Progress::Done)));
    assert_eq!(bank.budget().lock().unwrap().drawn(),0);
}

#[test]
fn shared_page_input_is_read_and_funded_once() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
    let shared = Span { object:0,offset:3,len:101 };
    let columns = (0..2).map(|i| Arc::new(Plan::array(4,dtype.clone(),shared,move |_| {
        Ok(PrimitiveArray::from_iter(i..i+4i64).into_array())
    }))).collect();
    let plan = Plan::group(4,root.clone(),Children::resident(columns)).unwrap();
    let query = Query { rows:None,filter:None,ordered:false,wanted:Wanted::All,
        emit:Path::project(&root,vec![FieldOrdinal(0).into(),FieldOrdinal(1).into()]).unwrap() };
    let (tx,rx) = mpsc::channel();
    let bank = scan::Bank::new(1024,2,move |jobs|tx.send(jobs).unwrap());
    let config = Config { engine:scan::Engine::Cursor, workers:1, bank:Some(bank.clone()),
        objects:vec![Object { name:vec![1],revision:vec![] }],
        ..Config::new(scandal::session::new_scan_session()) };
    let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
    let mut worker = scan.worker();
    assert!(matches!(advance(&mut worker),Ok(Progress::Idle)));
    let mut jobs = rx.try_recv().unwrap();
    assert_eq!(jobs.len(),1);
    assert_eq!(bank.budget().lock().unwrap().drawn(),101+2*2*4*8);
    jobs.pop().unwrap().take(2).complete(Ok(Bytes(vec![0;101].into())),3);
    assert!(matches!(advance(&mut worker),Ok(Progress::Output(b)) if b.positions()==[0,1,2,3]));
    assert!(matches!(advance(&mut worker),Ok(Progress::Done)));
    assert_eq!(bank.budget().lock().unwrap().drawn(),0);
}

#[test]
fn shared_irregular_page_ends_need_no_reassembly() {
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
    let fields = (0..2).map(|_| {
        let pages = [0..2,2..9,9..12].map(|rows| {
            ColumnPlan::resident(PrimitiveArray::from_iter(rows.map(i64::from)).into_array())
        });
        Arc::new(ColumnPlan::concat(dtype.clone(),pages.into()).unwrap())
    }).collect();
    let plan = Plan::group(12,root.clone(),Children::resident(fields)).unwrap();
    let query = Query { rows:None,filter:None,ordered:true,wanted:Wanted::All,
        emit:Path::project(&root,vec![FieldOrdinal(0).into(),FieldOrdinal(1).into()]).unwrap() };
    let config = Config { engine:scan::Engine::Cursor,bank:Some(scan::Bank::new(1024,1,|_| unreachable!())),
        ..Config::new(scandal::session::new_scan_session()) };
    let scan = scan::Scan::open(Arc::new(plan),query,config).unwrap();
    let mut worker = scan.worker();
    let mut rows = vec![];
    while let Progress::Output(batch) = advance(&mut worker).unwrap() {
        rows.extend(batch.positions());
    }
    assert_eq!(rows,(0..12).collect::<Vec<_>>());
    for counts in scan.stats().cursor_columns {
        assert_eq!((counts[0],counts[3],counts[5]),(3,0,0));
    }
}

/// The host keeps the least or greatest y and tells the scan its bound after each batch. A catalog
/// knows the zones of y, whose ends are not those of the groups.
#[test]
fn generated_heaps() {
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(64,|s| s.parse().unwrap());
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I64,NonNullable);
    for seed in 0..cases {
        let mut state = seed as u64+1;
        let mut pick = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state>>32)%n
        };
        let case = case(seed,false,&mut pick);
        // A bound may hide the failure or not.
        if case.fails.is_some() { continue }
        let (k,descending) = (1+pick(9),pick(2)==0);
        let (mut ends,mut zones) = (vec![],vec![]);
        while ends.last()!=Some(&case.n) {
            let start = ends.last().copied().unwrap_or(0);
            ends.push(start+1+pick(case.n-start));
            let part = &case.y[start as usize..*ends.last().unwrap() as usize];
            zones.push(Zone { min:part.iter().min().map(|&v|v.into()),upper:part.iter().max().map(|&v|InclusiveUpper(v.into())),..Default::default() });
        }
        let table = crate::plan::Cell::ready(ZoneTable::from_zones(dtype.clone(),ends.into(),&zones,&mut ctx).unwrap());
        let plan = case.plan.with_catalog(move |i|(i==1).then(||table.clone())).unwrap();
        let bound = Arc::new(Mutex::new(None::<i64>));
        let read = bound.clone();
        let op = if descending { CompareOperator::Gte } else { CompareOperator::Lte };
        let expr = dynamic(op,move ||read.lock().map(|v|v.into()),dtype.clone(),true,vortex_expr::col("y"));
        let advice = Advice::new(expr.bind(plan.dtype()).unwrap()).unwrap();
        let query = Query { rows:case.given,filter:Some(case.filter),ordered:false,wanted:Wanted::Candidates(vec![advice]),emit:case.emit };
        let config = Config { engine:scan::Engine::Cursor,workers:[1,3,8][seed%3],
            bank:Some(scan::Bank::new(1024,4,|jobs|for job in jobs { let len = job.span().len() as usize; job.take(0).complete(Ok(Bytes(vec![0;len].into())),0) })),
            objects:vec![Object { name:vec![0],revision:vec![] }],
            top_k:Some(scan::TopK { field:FieldOrdinal(1),descending,fetch:k }),
            ..Config::new(session.clone()) };
        let workers = config.workers as u64;
        let scan = scan::Scan::open(plan,query,config).unwrap();
        let mut pollers:Vec<_> = (0..workers).map(|_| scan.worker()).collect();
        let order = |v:&i64| if descending { -v } else { *v };
        let mut heap = vec![];
        for turn in 0..20000 {
            match pollers[pick(workers) as usize].step(||0,0).unwrap() {
                Progress::Output(batch) => {
                    assert!(!heap.is_empty() || batch.rows.len()<=k,"seed {seed}: {} rows for an empty heap of {k}",batch.rows.len());
                    heap.extend(values(&batch.array,&mut ctx).into_iter().map(|row|row[0].unwrap()));
                    heap.sort_by_key(order);
                    heap.truncate(k as usize);
                    if heap.len()==k as usize { *bound.lock() = heap.last().copied() }
                }
                Progress::Done => break,
                Progress::Idle | Progress::Continue => (),
                Progress::Reads(_) => unreachable!(),
            }
            assert!(turn<19999,"seed {seed}");
        }
        let mut expected:Vec<_> = case.rows.iter().map(|(_,row)|row[0].unwrap()).collect();
        expected.sort_by_key(order);
        expected.truncate(k as usize);
        assert_eq!(heap,expected,"seed {seed}");
    }
}

/// The first or last group fills the heap, depending on which end the host wants.
#[test]
fn a_heap_starts_where_the_catalog_puts_the_best_keys() {
    for descending in [false,true] {
        let dtype = DType::Primitive(PType::I64,NonNullable);
        let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype.clone()]),NonNullable);
        let bound = Arc::new(AtomicI64::new(-1));
        let read = bound.clone();
        let expr = dynamic(if descending { CompareOperator::Gte } else { CompareOperator::Lte },move || {
            let value = read.load(Relaxed);
            (value >= 0).then(|| value.into())
        },dtype.clone(),true,vortex_expr::col("x"));
        let zones:Vec<_> = (0..8i64).map(|g|Zone { min:Some((70-g*10).into()),upper:Some(InclusiveUpper((79-g*10).into())),..Default::default() }).collect();
        let ends:Vec<u64> = (1..=8).map(|g|g*10).collect();
        let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
        let table = ZoneTable::from_zones(dtype.clone(),ends.clone().into(),&zones,&mut ctx).unwrap();
        let parts = table.clone();
        let schema = root.clone();
        let plan = Plan::groups(root.clone(),ends.into(),move |g| {
            let column = ColumnPlan::array(10,dtype.clone(),Span { object:0,offset:g as u64,len:1 },
                move |_|Ok(PrimitiveArray::from_iter((0..10i64).map(|i|79-g as i64*10-i)).into_array()));
            let zone = ZoneTable::from_zones(dtype.clone(),[10].into(),&zones[g..g+1],&mut ExecutionCtx::new(scandal::session::new_scan_session()))?;
            let zones = crate::plan::Evidence::Zones(Arc::new(move |_|Some(crate::plan::Cell::ready(zone.clone()))));
            Ok((Children::resident(vec![Arc::new(column)]),vec![zones]))
        }).unwrap();
        let plan = Arc::new(plan).with_catalog(move |_|Some(crate::plan::Cell::ready(parts.clone()))).unwrap();
        let query = Query { rows:None,filter:None,ordered:false,wanted:Wanted::Candidates(vec![Advice::new(expr.bind(&schema).unwrap()).unwrap()]),
            emit:Path::project(&schema,vec![FieldOrdinal(0).into()]).unwrap() };
        let (sent,reads) = mpsc::channel();
        let at_issue = bound.clone();
        let config = Config { engine:scan::Engine::Cursor,workers:1,
            bank:Some(scan::Bank::new(4096,1,move |jobs|for job in jobs {
                sent.send((job.span().bytes.clone(),at_issue.load(Relaxed))).unwrap();
                job.take(0).complete(Ok(Bytes(vec![0].into())),0)
            })),
            objects:vec![Object { name:vec![0],revision:vec![] }],
            top_k:Some(scan::TopK { field:FieldOrdinal(0),descending,fetch:3 }),
            ..Config::new(scandal::session::new_scan_session()) };
        let scan = scan::Scan::open(plan,query,config).unwrap();
        let mut worker = scan.worker();
        let mut out = vec![];
        loop {
            match worker.step(||0,0).unwrap() {
                Progress::Output(batch) => {
                    out.extend(batch.positions());
                    bound.store(if descending { 77 } else { 2 },Relaxed);
                }
                Progress::Done => break,
                _ => (),
            }
        }
        assert_eq!(out,if descending { [0,1,2] } else { [77,78,79] });
        // One idle seat may already have asked for the runner-up. Once the
        // heap publishes its bound every remaining group is excluded.
        let issued:Vec<_> = reads.try_iter().collect();
        let ranked = if descending { [(0..1,-1),(1..2,-1)] } else { [(7..8,-1),(6..7,-1)] };
        assert!(!issued.is_empty() && ranked.starts_with(&issued), "{issued:?}");
        assert_eq!(scan.stats().reads,issued.len() as u64);
    }
}

/// Pages of a column that end where given, each with a read of its own.
pub(in super::super) fn ints(values:impl IntoIterator<Item=i64>,ends:&[u64],offset:u64) -> Arc<ColumnPlan> {
    let values:Vec<_> = values.into_iter().collect();
    let mut start = 0;
    let pages = ends.iter().map(|&end| {
        let from = std::mem::replace(&mut start,end);
        let page = values[from as usize..end as usize].to_vec();
        Arc::new(ColumnPlan::array(end-from,DType::Primitive(PType::I64,NonNullable),Span { object:0,offset:offset+2*from,len:1 },
            move |_|Ok(PrimitiveArray::from_iter(page.clone()).into_array())))
    }).collect();
    Arc::new(ColumnPlan::concat(DType::Primitive(PType::I64,NonNullable),pages).unwrap())
}

/// One group of the columns a, b and c.
pub(in super::super) fn table(columns:Vec<Arc<ColumnPlan>>) -> Arc<Plan> {
    let names = ["a","b","c"].into_iter().take(columns.len()).collect();
    let root = DType::Struct(StructFields::new(names,columns.iter().map(|c|c.dtype().clone()).collect()),NonNullable);
    Arc::new(Plan::group(columns[0].rows(),root,Children::resident(columns)).unwrap())
}

/// One question to either engine. The first worker of several gets the turns that the others leave.
pub(in super::super) struct Ask {
    pub engine:scan::Engine, pub workers:usize, pub plan:Arc<Plan>, pub filter:Option<vortex_expr::Expression>,
    pub rows:Option<RowSet>, pub wanted:Wanted, pub emit:Option<Emit>,
}
impl Ask {
    pub fn batches(self) -> Result<Vec<Batch>,String> { Ok(self.run(None)?.0) }
    /// A late read arrives when nothing else is left to do.
    fn run(self,late:Option<u64>) -> Result<(Vec<Batch>,Vec<u64>),String> {
        let Self { engine,workers,plan,filter,rows,wanted,emit } = self;
        let emit = emit.unwrap_or_else(||Path::project(plan.dtype(),vec![FieldOrdinal(0).into()]).unwrap());
        let query = Query { rows,filter:filter.map(|f|f.bind(plan.dtype()).unwrap()),ordered:true,wanted,emit };
        let read = Arc::new(Mutex::new(vec![]));
        let log = read.clone();
        let (hold,held) = mpsc::channel();
        let config = Config { engine,workers,objects:vec![Object { name:vec![1],revision:vec![] }],
            bank:Some(scan::Bank::new(1<<20,4,move |jobs|for job in jobs { log.lock().push(job.span().bytes.clone()); if Some(job.span().bytes.start)==late { hold.send(job).unwrap(); continue } let len = job.span().len() as usize; job.take(0).complete(Ok(Bytes(vec![0;len].into())),0) })),
            ..Config::new(scandal::session::new_scan_session()) };
        let scan = scan::Scan::open(plan,query,config).map_err(|e|e.to_string())?;
        let mut seats:Vec<_> = (0..workers).map(|_|scan.worker()).collect();
        let mut out = vec![];
        for turn in 0..10_000 {
            match seats[turn%workers].step(||0,0).map_err(|e|e.to_string())? {
                Progress::Output(batch) => out.push(batch),
                Progress::Done => return Ok((out,read.lock().iter().map(|r|r.start).collect())),
                Progress::Idle => for job in held.try_iter() { job.take(0).complete(Ok(Bytes(vec![0].into())),0) },
                _ => (),
            }
        }
        panic!("no end")
    }
    pub fn positions(self) -> Result<Vec<u64>,String> { Ok(self.batches()?.iter().flat_map(|b|b.positions()).collect()) }
    /// Every value as a number, lists flat.
    pub fn output(self) -> Result<Vec<Vec<Option<i64>>>,String> { Ok(self.reads(None)?.0) }
    /// And where each read starts, sorted.
    pub fn reads(self,late:Option<u64>) -> Result<(Vec<Vec<Option<i64>>>,Vec<u64>),String> {
        let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
        let (out,mut reads) = self.run(late)?;
        reads.sort_unstable();
        Ok((out.iter().flat_map(|b|values(&b.array,&mut ctx)).collect(),reads))
    }
}
