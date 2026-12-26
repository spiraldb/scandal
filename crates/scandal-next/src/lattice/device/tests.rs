use super::*;
use crate::condition::Advice;
use std::sync::atomic::AtomicI64;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_functions::expr::dynamic;
use crate::fields::Path;
use crate::lattice::Object;
use crate::plan::Children;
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
    assert_eq!(scan.stats().cursor_decoded,[12,3]);
}

#[test]
fn generated_cases_on_device() {
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(64,|s| s.parse().unwrap());
    let session = scandal::session::new_scan_session();
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
    for seed in 0..cases {
        let mut state = seed as u64+1;
        let mut pick = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state>>32)%n
        };
        let n = 1+pick(127);
        let slots = 1+pick(4) as usize;
        let workers = [1,2,8,128][seed%4];
        let ordered = seed%3 != 0;
        let limit = if seed%5 < 3 { pick(n+1) } else { n };
        let mut field = |object,factor| {
            let mut start = 0;
            let mut pages = vec![];
            while start < n {
                let end = (start+1+pick(n)).min(n);
                let span = Span { object,offset:start,len:(end-start) as u32 };
                pages.push(Arc::new(Plan::array(end-start,dtype.clone(),span,move |_| {
                    Ok(PrimitiveArray::from_iter((start..end).map(|i| ((i*factor)%n) as i64)).into_array())
                })));
                start = end;
            }
            Arc::new(ColumnPlan::concat(dtype.clone(),pages).unwrap())
        };
        let fields = vec![field(0,1u64),field(1,31u64)];
        let plan = Arc::new(Plan::group(n,root.clone(),Children::resident(fields)).unwrap());
        let high = [0,1,n/2,n-1,n,pick(n)][seed%6];
        let filter = vortex_expr::and(
            vortex_expr::lt(vortex_expr::col("x"),vortex_expr::lit(high as i64)),
            vortex_expr::lt(vortex_expr::col("x"),vortex_expr::col("y")));
        let wanted = if limit == n { Wanted::All } else { Wanted::First(limit) };
        let query = Query { rows:None, filter:Some(filter.bind(&root).unwrap()), ordered,wanted,
            emit:Path::project(&root,vec![FieldOrdinal(1).into(),FieldOrdinal(0).into()]).unwrap() };
        let (tx,rx) = mpsc::channel();
        let bank = scan::Bank::new(1024,slots,move |jobs| tx.send(jobs).unwrap());
        let config = Config { engine:scan::Engine::Cursor,bank:Some(bank),workers,
            objects:(0..2).map(|i| Object { name:vec![i],revision:vec![] }).collect(),
            ..Config::new(session.clone()) };
        let scan = scan::Scan::open(plan,query,config).unwrap();
        let mut pollers:Vec<_> = (0..workers).map(|_| scan.worker()).collect();
        let mut pending = vec![];
        let mut out = vec![];
        for turn in 1..10000 {
            let seat = if seed%2 == 0 { 0 } else { pick(workers as u64) as usize };
            let step = pollers[seat].step(||turn,0).unwrap();
            pending.extend(rx.try_iter().flatten());
            assert!(pending.len() <= slots);
            let idle = matches!(step,Progress::Idle);
            match step {
                Progress::Idle | Progress::Continue => (),
                Progress::Output(batch) => out.extend(batch.positions()),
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
        if !ordered { out.sort_unstable() }
        let expected:Vec<_> = (0..high).filter(|&i| i < i*31%n).take(limit as usize).collect();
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
                let state = crate::recipes::partial(&batch.array,0,&mut ctx).unwrap();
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
