use super::*;
use crate::condition::{Advice, Zone, InclusiveUpper};
use crate::plan::{Plan, Children, Cell, Evidence, Span};
use crate::scan::{Query, Wanted};
use crate::lattice::Engine;
use crossbeam_queue::SegQueue;
use scandal::plan::IntegerSum;
use crate::scan::Progress;
use std::sync::Mutex;
use std::hash::{BuildHasher, RandomState};
use scandal::plan::{AggRequest, Emit, FieldOrdinal, SumWidth};
use std::sync::OnceLock;
use std::thread;
use vortex_array::ExecutionCtx;
use vortex_array::arrays::{Dict,DictArray,dict::DictArraySlotsExt};
use scandal_next_core::seam::Node;
use vortex_array::aggregate_fn::AggregateFnVTableExt;
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};


use crate::lattice::Serial;
use vortex_array::{IntoArray,arrays::PrimitiveArray};
use vortex_expr::{col,lit,lt};

#[test]
fn cursor_staggered() {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["a","b"].into(), vec![dtype.clone();2]),NonNullable);
    let column = |object,ends:Vec<u64>| {
        let mut start = 0;
        Plan::concat(dtype.clone(),ends.into_iter().map(|end| {
            let from = std::mem::replace(&mut start,end);
            let span = Span { object, offset:from*65536,len:1 };
            Arc::new(Plan::array(end-from,dtype.clone(),span,move |_| {
                Ok(PrimitiveArray::from_iter(from as i64..end as i64).into_array())
            }))
        }).collect()).unwrap()
    };
    let zone = |lo:i64,hi:i64| Zone { min:Some(lo.into()),upper:Some(InclusiveUpper(hi.into())),
                                     null_count:Some(0),..Default::default() };
    let table = ZoneTable::from_zones(dtype.clone(),[11,24,37].into(),
        &[zone(0,10),zone(11,23),zone(24,36)],&mut ctx).unwrap();
    let a = column(0,vec![11,24,37]).with_evidence(Evidence::zones(Cell::ready(table)));
    let b = column(1,vec![7,17,27,37]);
    let plan = Arc::new(Plan::group(37,root.clone(),Children::resident(vec![Arc::new(a),Arc::new(b)])).unwrap());
    let sum = AggRequest::top_field(&root,FieldOrdinal(1),IntegerSum.bind(SumWidth::Wide)).unwrap();
    let lattice = || {
        let filter = Some(lt(col("a"),lit(19i64)).bind(&root).unwrap());
        let query = Query { rows:None,filter,emit:Emit::scalar_aggregate(vec![sum.clone()]),ordered:false,wanted:Wanted::All };
        let mut l = Lattice::new(b"unequal",plan.clone(),query,session.clone()).unwrap();
        l.sources = (0..2).map(|i| crate::lattice::Object { name:vec![i], revision:vec![0] }).collect();
        l.batch = 3;
        l
    };
    let mut value = |a:&ArrayRef| IntegerSum::wide_value(&crate::recipes::partial(a,0,&mut ctx).unwrap()).unwrap().unwrap();
    let oracle = Serial::<Engine> { fetch:&mut |_,s| Ok(Bytes(vec![0;s.len() as usize].into())),
        pick:None,clock:&||0 }.run(&lattice()).unwrap();
    let expected:i128 = oracle.batches.iter().map(|b| value(b.as_ref().unwrap().value.downcast_ref().unwrap())).sum();
    assert_eq!(expected,171);
    for n in [1,2,8,32] {
        let reads = Arc::new(Mutex::new(vec![]));
        let spans = reads.clone();
        let (mut poll,finish) = lattice().cursors(n, |_| {}, move |s| {
            spans.lock().unwrap().push((s.object,s.offset/65536));
            vec![0].into()
        });
        let rng = RandomState::new();
        for i in 0..1000 {
            if matches!(poll[rng.hash_one(i) as usize%n](&||0),Poll::Ready(Ok(false))) { break }
        }
        drop(poll);
        assert_eq!(finish().iter().map(&mut value).sum::<i128>(),expected);
        let mut got = reads.lock().unwrap();
        got.sort_unstable();
        assert_eq!(*got,[(0,11),(1,0),(1,7),(1,17)]);
    }
}

use crate::fields::Path;
use vortex_array::arrays::{StructArray,struct_::StructArrayExt};
use vortex_expr::and;

/// Marks 0, 0.1, 50, 99.9 or 100% of the rows. The two shares next to the ends are one row of these few.
pub(super) fn share(n:u64,pick:&mut impl FnMut(u64)->u64) -> Vec<bool> {
    let (kind,one) = (pick(5),pick(n));
    (0..n).map(|i| match kind { 0 => false, 1 => i==one, 2 => pick(2)==0, 3 => i!=one, _ => true }).collect()
}
pub(super) fn marked(flags:&[bool]) -> RowSet {
    RowSet::from_ranges(flags.iter().enumerate().filter(|(_,f)|**f).map(|(i,_)|i as u64..i as u64+1))
}

#[test]
fn generated_cases() {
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
        let workers = [1,2,8,32][seed%4];
        let n = 1+pick(137);
        let mut column = |factor:u64| {
            let mut start = 0;
            let mut parts = vec![];
            while start<n {
                let end = (start+1+pick(n)).min(n);
                let data = PrimitiveArray::from_iter((start..end).map(|i| ((i*factor)%n) as i64));
                parts.push(ColumnPlan::resident(data.into_array()));
                start = end;
            }
            Arc::new(ColumnPlan::concat(dtype.clone(),parts).unwrap())
        };
        let plan = Arc::new(Plan::group(n,root.clone(),Children::resident(vec![column(1),column(31)])).unwrap());
        let a = [0,1,n/2,n-1,n,pick(n)][seed%6] as i64;
        let b = pick(n+1) as i64;
        let given = (pick(2)==0).then(|| marked(&share(n,&mut pick)));
        let both = pick(2)==0;
        let lattice = || {
            let mut filter = and(lt(col("x"),lit(a)),lt(col("y"),lit(b)));
            if both { filter = and(filter,lt(col("y"),col("x"))) }
            let filter = filter.bind(&root).unwrap();
            let emit = Path::project(&root,vec![FieldOrdinal(1).into(),FieldOrdinal(0).into()]).unwrap();
            let query = Query { rows:given.clone(),filter:Some(filter),emit,ordered:false,wanted:Wanted::All };
            Lattice::new(b"random",plan.clone(),query,session.clone()).unwrap()
        };
        let oracle = Serial::<Engine> { fetch:&mut |_,_| unreachable!(),pick:None,clock:&||0 }.run(&lattice()).unwrap();
        let rows = |arrays:Vec<ArrayRef>| {
            let mut ctx = ExecutionCtx::new(session.clone());
            let mut rows = vec![];
            for array in arrays {
                let batch = array.execute::<StructArray>(&mut ctx).unwrap();
                for i in 0..batch.len() {
                    rows.push([0,1].map(|j| batch.unmasked_field(j).execute_scalar(i,&mut ctx).unwrap()
                        .as_primitive().as_::<i64>().unwrap()));
                }
            }
            rows.sort_unstable();
            rows
        };
        let expected = rows(oracle.batches.into_iter().map(|b| b.unwrap().value.downcast_ref::<ArrayRef>().unwrap().clone()).collect());
        let mut l = lattice();
        l.batch = 1+pick(19);
        let (mut poll,finish) = l.cursors(workers,|_| {},|_| unreachable!());
        for _ in 0..10_000 {
            match poll[pick(workers as u64) as usize](&||0) {
                Poll::Ready(Ok(true)) => (),
                Poll::Ready(Ok(false)) => break,
                _ => panic!("stalled at seed {seed}"),
            }
        }
        drop(poll);
        assert_eq!(rows(finish()),expected,"seed {seed}");
    }
}

use std::sync::{Barrier, mpsc};

#[test]
fn idle_seat_waits_for_the_chosen_test() {
    let session = scandal::session::new_scan_session();
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x","y"].into(),vec![dtype.clone();2]),NonNullable);
    let column = |object, values:[i64;4]| {
        Arc::new(Plan::array(4,dtype.clone(),Span { object, offset:0, len:1 },move |_| {
            Ok(PrimitiveArray::from_iter(values).into_array())
        }))
    };
    let children = Children::resident(vec![column(0,[1,2,3,4]),column(1,[4,3,2,1])]);
    let plan = Arc::new(Plan::group(4,root.clone(),children).unwrap());
    let filter = and(lt(col("x"),lit(4i64)),lt(col("y"),lit(4i64))).bind(&root).unwrap();
    let emit = Path::project(&root,vec![FieldOrdinal(0).into()]).unwrap();
    let query = Query { rows:None,filter:Some(filter),emit,ordered:false,wanted:Wanted::All };
    let mut l = Lattice::new(b"late test",plan,query,session.clone()).unwrap();
    l.sources = (0..2).map(|i| crate::lattice::Object { name:vec![i], revision:vec![0] }).collect();

    let (tx,rx) = mpsc::channel();
    let release = Arc::new(Barrier::new(2));
    let paused = release.clone();
    let first = OnceLock::new();
    let (mut poll,finish) = l.cursors(2,|_| {},move |s| {
        let block = first.set(()).is_ok();
        tx.send(s.object).unwrap();
        if block { paused.wait(); }
        vec![0].into()
    });
    thread::scope(|scope| {
        let (a,b) = poll.split_at_mut(1);
        scope.spawn(move || {
            while matches!(a[0](&||0),Poll::Ready(Ok(true))) {}
        });
        let a = rx.recv().unwrap();
        let mut result = b[0](&||0);
        while matches!(result, Poll::Ready(Ok(true))) { result = b[0](&||0) }
        let b = rx.try_recv();
        release.wait();
        assert!(result.is_pending());
        assert!(b.is_err());
        assert_ne!(a,rx.recv().unwrap());
    });
    drop(poll);
    assert!(rx.try_recv().is_err(), "projection read its test page twice");
    let mut ctx = ExecutionCtx::new(session);
    let out = finish();
    assert_eq!(out.len(),1);
    let batch = out[0].clone().execute::<StructArray>(&mut ctx).unwrap();
    assert_eq!(batch.len(),2);
    let x = batch.unmasked_field(0);
    assert_eq!([0,1].map(|i| x.execute_scalar(i,&mut ctx).unwrap().as_primitive().as_::<i64>().unwrap()),[2,3]);
}

#[test]
fn dense_prefix_refills_only_after_the_last_slice() {
    let session = scandal::session::new_scan_session();
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype.clone()]),NonNullable);
    let groups = (0..3).map(|object| {
        let col = Plan::array(4,dtype.clone(),Span { object,offset:0,len:1 },move |_| {
            Ok(PrimitiveArray::from_iter(0..4i64).into_array())
        });
        Arc::new(Plan::group(4,root.clone(),Children::resident(vec![Arc::new(col)])).unwrap())
    }).collect();
    let plan = Arc::new(Plan::concat(root.clone(),groups).unwrap());
    let emit = Path::project(&root,vec![FieldOrdinal(0).into()]).unwrap();
    let query = Query { rows:None,filter:None,emit,ordered:false,wanted:Wanted::All };
    let mut l = Lattice::new(b"admission",plan,query,session).unwrap();
    l.sources = (0..3).map(|i| crate::lattice::Object { name:vec![i], revision:vec![0] }).collect();
    l.batch = 3;
    let events = Arc::new(Mutex::new(vec![]));
    let issued = events.clone();
    let delivered = events.clone();
    // Two groups, each with a one-byte input and two four-i64 views.
    let mut poll = l.drive_cursors(1,|_| {},move |span| {
        issued.lock().unwrap().push((u64::from(span.object),0));
        vec![0].into()
    },Some((130,1))).unwrap();
    loop {
        match poll[0](&||0).unwrap() {
            Progress::Output(batch) => delivered.lock().unwrap().push((batch.start,batch.array.len())),
            Progress::Continue => (),
            Progress::Done => break,
            _ => panic!("synchronous reads stalled"),
        }
    }
    assert_eq!(*events.lock().unwrap(),[(0,0),(1,0),(0,3),(3,1),(2,0),(4,3),(7,1),(8,3),(11,1)]);
}

impl Lattice {
    pub fn cursors(self, workers:usize, ring:impl Fn(usize)+Send+Sync+'static,
        read:impl Fn(Span)->ByteBuffer+Sync+Send+'static,
    ) -> (Vec<impl FnMut(&dyn Fn()->u64)->Poll<Result<bool,Failure<Engine>>> + Send>,
          impl FnOnce()->Vec<ArrayRef>) {
        let out = Arc::new(SegQueue::new());
        let finish = out.clone();
        let drivers = self.drive_cursors(workers,ring,read,None).unwrap().into_iter().map(|mut drive| {
            let out = out.clone();
            move |clock:&dyn Fn()->u64| match drive(clock) {
                Ok(Progress::Output(batch)) => { out.push(batch.array); Poll::Ready(Ok(true)) }
                Ok(Progress::Continue) => Poll::Ready(Ok(true)),
                Ok(Progress::Idle) => Poll::Pending,
                Ok(Progress::Done) => Poll::Ready(Ok(false)),
                Ok(Progress::Reads(_)) => unreachable!(),
                Err(e) => Poll::Ready(Err(Failure::Format(e))),
            }
        }).collect();
        (drivers,move || std::iter::from_fn(||finish.pop()).collect())
    }
}

#[test]
fn only_a_whole_proven_page_skips_its_input() {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype.clone()]),NonNullable);
    let pages = (0..2).map(|i| Arc::new(Plan::array(3,dtype.clone(),
        Span { object:0,offset:i,len:1 },move |_| {
            assert_eq!(i,1);
            Ok(PrimitiveArray::from_iter([7i64,8,9]).into_array())
        }))).collect();
    let column = Arc::new(ColumnPlan::concat(dtype.clone(),pages).unwrap());
    let zone = Zone { min:Some(7i64.into()),upper:Some(InclusiveUpper(7i64.into())),..Default::default() };
    let table = ZoneTable::from_zones(dtype,[4,6].into(),&[zone,Zone::default()],&mut ctx).unwrap();
    let cell = Cell::ready(table);
    let plan = Plan::group(6,root.clone(),Children::resident(vec![column])).unwrap()
        .with_evidence(Evidence::Zones(Arc::new(move |_| Some(cell.clone()))));
    let sum = AggRequest::top_field(&root,FieldOrdinal(0),IntegerSum.bind(SumWidth::Wide)).unwrap();
    let query = Query { rows:Some(RowSet::from_range(1..6)),filter:None,
        emit:Emit::scalar_aggregate(vec![sum]),ordered:false,wanted:Wanted::All };
    let mut lattice = Lattice::new(b"constant",Arc::new(plan),query,session).unwrap();
    lattice.sources.push(crate::lattice::Object { name:vec![0], revision:vec![0] });
    let (mut poll,finish) = lattice.cursors(1, |_| {}, |s| {
        assert_eq!((s.offset,s.len),(1,1));
        vec![0].into()
    });
    while let Poll::Ready(Ok(true)) = poll[0](&||0) {}
    drop(poll);
    let state = crate::recipes::partial(&finish()[0],0,&mut ctx).unwrap();
    assert_eq!(IntegerSum::wide_value(&state).unwrap(),Some(38));
}

#[test]
fn footer_rejection_needs_neither_the_finer_map_nor_the_page() {
    let session = scandal::session::new_scan_session();
    let mut ctx = ExecutionCtx::new(session.clone());
    let dtype = DType::Primitive(PType::I64,NonNullable);
    let root = DType::Struct(StructFields::new(["x"].into(),vec![dtype.clone()]),NonNullable);
    let zone = Zone { min:Some(7i64.into()),upper:Some(InclusiveUpper(9i64.into())),..Default::default() };
    let table = ZoneTable::from_zones(dtype.clone(),[3].into(),&[zone],&mut ctx).unwrap();
    let cell = Cell::ready(table);
    let map = Cell::read(Span { object:0,offset:0,len:1 }, |_| panic!("map"));
    let column = Plan::array(3,dtype,Span { object:0,offset:1,len:1 }, |_| panic!("page"))
        .with_evidence(Evidence::zones(map));
    let plan = Plan::group(3,root.clone(),Children::resident(vec![Arc::new(column)])).unwrap()
        .with_evidence(Evidence::Zones(Arc::new(move |_| Some(cell.clone()))));
    let advice = Advice::new(lt(col("x"),lit(7i64)).bind(&root).unwrap()).unwrap();
    let query = Query { rows:None,filter:None,
        emit:Path::project(&root,vec![FieldOrdinal(0).into()]).unwrap(),
        ordered:false,wanted:Wanted::Candidates(vec![advice]) };
    let mut lattice = Lattice::new(b"reject",Arc::new(plan),query,session).unwrap();
    lattice.sources.push(crate::lattice::Object { name:vec![0], revision:vec![0] });
    let (mut poll,finish) = lattice.cursors(1, |_| {}, |_| panic!("unnecessary read"));
    loop {
        match poll[0](&||0) {
            Poll::Ready(Ok(true)) => (),
            Poll::Ready(Ok(false)) => break,
            other => panic!("{other:?}"),
        }
    }
    drop(poll);
    assert!(finish().is_empty());
}

#[test]
fn row_pieces_keep_the_dictionary_and_select_only_codes() -> VortexResult<()> {
    let values = PrimitiveArray::from_iter([12i64,31,17]).into_array();
    let codes = PrimitiveArray::from_iter([1u8,2,0,1,0,2]).into_array();
    let array = DictArray::try_new(codes,values.clone())?.into_array();
    let pages:Arc<[Page]> = Arc::from([Slot::new(0..6)]);
    let column:Column = (Node::root(b"piece").declare(),ColumnPlan::resident(array.clone()),pages,
        OnceLock::new(),Default::default());
    column.2[0].land(parking_lot::Mutex::new(Some((RowSet::from_range(0..6),array,None))),|_|unreachable!());
    let mut ctx = ExecutionCtx::new(scandal::session::new_scan_session());
    for rows in [RowSet::from_range(1..5),RowSet::from_range(1..5).difference(&RowSet::from_range(2..4))] {
        let result = selected(&column,&(1..5),&rows)?;
        assert_eq!(result.as_::<Dict>().values().addr(),values.addr());
        let expected:&[i64] = if rows.len()==4 { &[17,12,31,12] } else { &[17,12] };
        assert_eq!(result.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),expected);
    }
    Ok(())
}
