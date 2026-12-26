use super::*;
use crate::condition::{Advice, Zone, InclusiveUpper};
use crate::plan::{Plan, Children, Cell, Codec, Cuts, Evidence, Opening, Run, Span, Step};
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
use vortex_array::dtype::{DType, Nullability::{NonNullable,Nullable}, PType, StructFields};


use crate::lattice::Serial;
use vortex_buffer::ByteBuffer;
use vortex_array::{IntoArray,arrays::{BoolArray,PrimitiveArray}};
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
pub(super) fn share(n:u64,pick:&mut dyn FnMut(u64)->u64) -> Vec<bool> {
    let (kind,one) = (pick(5),pick(n));
    (0..n).map(|i| match kind { 0 => false, 1 => i==one, 2 => pick(2)==0, 3 => i!=one, _ => true }).collect()
}
pub(super) fn marked(flags:&[bool]) -> RowSet {
    RowSet::from_ranges(flags.iter().enumerate().filter(|(_,f)|**f).map(|(i,_)|i as u64..i as u64+1))
}

/// A column of any shape over the same values, each part with ends of its own.
/// Leaves of one codec, which decodes consecutive ones in one call. A part is its first row.
struct Joined { values:Vec<i64>, codes:bool, whole:bool }

impl Codec for Joined {
    type Inputs = Span;
    type Opened = u32;
    fn dtype(&self) -> DType { DType::Primitive(if self.codes { PType::U8 } else { PType::I64 },NonNullable) }
    fn cuts(&self,_:u32,_:Option<&u32>) -> Cuts { if self.whole { Cuts::Whole } else { Cuts::Anywhere } }
    fn open(&self,part:u32,_:&ByteBuffer) -> VortexResult<Opening<Self>> { Ok(Step::Ready(part,0)) }
    fn decode(&self,run:Run<'_,u32>,_:&mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let rows = run.iter().flat_map(|p| {
            let from = u64::from(*p.opened);
            (from+p.rows.start..from+p.rows.end).enumerate().filter(|&(i,_)|p.mask.value(i)).map(|(_,row)|self.values[row as usize]).collect::<Vec<_>>()
        });
        Ok(if self.codes { PrimitiveArray::from_iter(rows.map(|v|v as u8)).into_array() } else { PrimitiveArray::from_iter(rows).into_array() })
    }
}

/// One page of several leaves, or of several dictionaries over the same entries.
fn joined(values:&[i64],pick:&mut dyn FnMut(u64)->u64) -> VortexResult<ColumnPlan> {
    let codes = pick(2)==0;
    let mut table = values.to_vec();
    table.sort_unstable();
    table.dedup();
    let values = values.iter().map(|v|if codes { table.binary_search(v).unwrap() as i64 } else { *v }).collect::<Vec<_>>();
    let mut span = || Span { object:0,offset:1+pick(1<<32),len:1 };
    let entries = Arc::new(Plan::array(table.len() as u64,DType::Primitive(PType::I64,NonNullable),span(),
        move |_|Ok(PrimitiveArray::from_iter(table.clone()).into_array())));
    let n = values.len();
    let spans:[_;3] = std::array::from_fn(|_|span());
    let codec = Arc::new(Joined { values,codes,whole:pick(2)==0 });
    let mut ends:Vec<_> = (0..2).map(|_|pick(n as u64) as usize).chain([0,n]).collect();
    ends.sort_unstable();
    ends.dedup();
    let parts = ends.windows(2).zip(spans).map(|(w,span)| {
        let leaf = Arc::new(ColumnPlan::leaf((w[1]-w[0]) as u64,codec.leaf(w[0] as u32,span)));
        Ok(if codes { Arc::new(ColumnPlan::dict(leaf,entries.clone())?) } else { leaf })
    }).collect::<VortexResult<_>>()?;
    ColumnPlan::concat(DType::Primitive(PType::I64,NonNullable),parts)
}

fn shape(values:Vec<Option<i64>>,dtype:&DType,depth:usize,pick:&mut dyn FnMut(u64)->u64) -> Arc<ColumnPlan> {
    let n = values.len() as u64;
    let spans:[_;2] = std::array::from_fn(|_|Span { object:0,offset:1+pick(1<<32),len:1 });
    let number = matches!(dtype,DType::Primitive(PType::I64,_));
    let plan = match if depth==0 { 0 } else { pick(9) } {
        1 | 2 if n>1 => {
            let mut parts = vec![];
            let mut left = &values[..];
            while !left.is_empty() {
                let (part,rest) = left.split_at(1+pick(left.len() as u64) as usize);
                parts.push(shape(part.to_vec(),dtype,depth-1,pick));
                left = rest;
            }
            ColumnPlan::concat(dtype.clone(),parts)
        }
        3 | 4 if dtype.is_nullable() => {
            let flags = values.iter().map(|v|Some(v.is_some() as i64)).collect();
            let values = values.iter().map(|v|Some(v.unwrap_or(1))).collect();
            ColumnPlan::nullable(shape(values,&dtype.as_nonnullable(),depth-1,pick),
                shape(flags,&DType::Bool(NonNullable),depth-1,pick))
        }
        5 if number => {
            let mut table:Vec<_> = values.iter().flatten().copied().chain([0]).collect();
            table.sort_unstable();
            table.dedup();
            let codes = values.iter().map(|v|v.map(|v|table.binary_search(&v).unwrap() as i64)).collect();
            let entries = Plan::array(table.len() as u64,dtype.as_nonnullable(),spans[0],move |_|Ok(PrimitiveArray::from_iter(table.clone()).into_array()));
            ColumnPlan::dict(shape(codes,&DType::Primitive(PType::U8,dtype.nullability()),depth-1,pick),Arc::new(entries))
        }
        8 if number && !dtype.is_nullable() => joined(&values.iter().map(|v|v.unwrap()).collect::<Vec<_>>(),pick),
        k @ (6 | 7) => {
            let [first,second] = spans;
            let inner = shape(values,dtype,depth-1,pick);
            let cell = Cell::read((first,None::<Span>),move |(_,more)| Ok(match more {
                None => Step::More(second),
                Some(_) => Step::Ready(inner.clone(),0),
            }));
            Ok(if k==6 { ColumnPlan::unopened(n,dtype.clone(),cell) } else { ColumnPlan::packed(n,dtype.clone(),cell) })
        }
        _ => {
            let ty = dtype.clone();
            Ok(ColumnPlan::array(n,dtype.clone(),spans[0],move |_| {
                let null = ty.is_nullable();
                let all = || values.iter().map(|v|v.unwrap());
                Ok(match ty {
                    DType::Bool(_) => BoolArray::from_iter(all().map(|v|v!=0)).into_array(),
                    DType::Primitive(PType::U8,_) if null => PrimitiveArray::from_option_iter(values.iter().map(|v|v.map(|v|v as u8))).into_array(),
                    DType::Primitive(PType::U8,_) => PrimitiveArray::from_iter(all().map(|v|v as u8)).into_array(),
                    _ if null => PrimitiveArray::from_option_iter(values.iter().copied()).into_array(),
                    _ => PrimitiveArray::from_iter(all()).into_array(),
                })
            }))
        }
    };
    Arc::new(plan.unwrap())
}

/// Rows x, y, s.a and s.b.c in random shapes, and what a filter over them leaves.
pub(super) struct Case {
    pub n:u64, pub plan:Arc<Plan>, pub filter:vortex_array::expr::BoundExpression, pub emit:Emit,
    pub given:Option<RowSet>, pub y:Vec<i64>, pub rows:Vec<(u64,[Option<i64>;4])>,
}
pub(super) fn case(seed:usize,pick:&mut dyn FnMut(u64)->u64) -> Case {
    let n = 1+pick(137);
    let int = DType::Primitive(PType::I64,NonNullable);
    let null = int.as_nullable();
    let b = DType::Struct(StructFields::new(["c"].into(),vec![null.clone()]),Nullable);
    let s = DType::Struct(StructFields::new(["a","b"].into(),vec![int.clone(),b.clone()]),Nullable);
    let root = DType::Struct(StructFields::new(["x","y","s"].into(),vec![null.clone(),int.clone(),s.clone()]),NonNullable);
    let mut nulls = || share(n,pick);
    let (nx,ns,nb,nc) = (nulls(),nulls(),nulls(),nulls());
    let value = |i:u64,factor:u64,null:bool| (!null).then_some(((i*factor)%n) as i64);
    let x:Vec<_> = (0..n).map(|i|value(i,1,nx[i as usize])).collect();
    let y:Vec<_> = (0..n).map(|i|value(i,31,false)).collect();
    let a:Vec<_> = (0..n).map(|i|value(i,7,false)).collect();
    let c:Vec<_> = (0..n).map(|i|value(i,13,nc[i as usize])).collect();
    let flags = |nulls:&[bool],pick:&mut dyn FnMut(u64)->u64|
        Some(shape(nulls.iter().map(|n|Some(!n as i64)).collect(),&DType::Bool(NonNullable),2,pick));
    let structs = |range:std::ops::Range<usize>,pick:&mut dyn FnMut(u64)->u64| {
        let rows = range.len() as u64;
        let inner = ColumnPlan::structure(rows,b.clone(),Children::resident(vec![shape(c[range.clone()].to_vec(),&null,3,pick)]),
            flags(&nb[range.clone()],pick)).unwrap();
        let fields = vec![shape(a[range.clone()].to_vec(),&int,3,pick),Arc::new(inner)];
        Arc::new(ColumnPlan::structure(rows,s.clone(),Children::resident(fields),flags(&ns[range],pick)).unwrap())
    };
    let gone = if pick(2)==0 { vec![false;n as usize] } else { share(n,pick) };
    let mut group = |range:std::ops::Range<usize>| {
        let cut = range.start+pick(range.len() as u64) as usize;
        let nested = if cut==range.start { structs(range.clone(),pick) } else {
            Arc::new(ColumnPlan::concat(s.clone(),vec![structs(range.start..cut,pick),structs(cut..range.end,pick)]).unwrap())
        };
        let fields = vec![shape(x[range.clone()].to_vec(),&null,3,pick),
            shape(y[range.clone()].to_vec(),&int,3,pick),nested];
        let plan = Arc::new(Plan::group(range.len() as u64,root.clone(),Children::resident(fields)).unwrap());
        let gone = &gone[range];
        if !gone.contains(&true) && pick(4)!=0 { return plan }
        // A set of positions, which has to be read, or a column of flags.
        Arc::new(if pick(2)==0 {
            let set = marked(gone);
            Plan::deleting(plan,Cell::read(Span { object:0,offset:1+pick(1<<32),len:1 },move |_|Ok(Step::Ready(set.clone(),0))))
        } else {
            let flags = gone.iter().map(|g|Some(*g as i64)).collect();
            Plan::deletes(plan,shape(flags,&DType::Bool(NonNullable),3,pick))
        }.unwrap())
    };
    // One group, two files, or a file of two groups behind its footer.
    let cut = n as usize/2;
    let plan = if cut==0 || seed%2==0 { group(0..n as usize) } else {
        let both = Arc::new(Plan::concat(root.clone(),vec![group(0..cut),group(cut..n as usize)]).unwrap());
        if seed%3==0 { both } else {
            Arc::new(Plan::unopened(n,root.clone(),Cell::read(Span { object:0,offset:0,len:1 },move |_|Ok(Step::Ready(both.clone(),0)))))
        }
    };

    let given = (pick(2)==0).then(||share(n,pick));
    let high = [0,1,n/2,n-1,n,pick(n)][seed%6] as i64;
    let low = pick(n+1) as i64;
    let mut kept:Vec<_> = (0..n as usize).filter(|&i|!gone[i] && given.as_ref().is_none_or(|g|g[i])).collect();
    let sa = || vortex_expr::get_item("a",col("s"));
    let sc = || vortex_expr::get_item("c",vortex_expr::get_item("b",col("s")));
    let mut filter = vortex_expr::lt(col("y"),lit(high));
    kept.retain(|&i|y[i].unwrap()<high);
    let mut also = |test,pass:&dyn Fn(usize)->bool| { filter = and(filter.clone(),test); kept.retain(|&i|pass(i)) };
    let sees = |i:usize|!ns[i] && !nb[i];
    if pick(3)==0 { also(lt(col("x"),lit(low)),&|i|x[i].is_some_and(|x|x<low)) }
    if pick(3)==0 { also(lt(col("y"),col("x")),&|i|x[i].is_some_and(|x|y[i].unwrap()<x)) }
    if pick(4)==0 { also(lt(sa(),lit(low)),&|i|!ns[i] && a[i].unwrap()<low) }
    if pick(4)==0 { also(vortex_expr::is_not_null(col("s")),&|i|!ns[i]) }
    if pick(4)==0 { also(vortex_expr::not(vortex_expr::is_not_null(sc())),&|i|!sees(i) || c[i].is_none()) }
    let paths:Vec<Path> = [&[1][..],&[0],&[2,0],&[2,1,0]].map(|p|Path::from(&p.iter().map(|&i|FieldOrdinal(i)).collect::<Vec<_>>()[..])).into();
    let rows = kept.into_iter().map(|i|(i as u64,[y[i],x[i],a[i].filter(|_|!ns[i]),c[i].filter(|_|sees(i))])).collect();
    Case { n,plan,filter:filter.bind(&root).unwrap(),emit:Path::project(&root,paths).unwrap(),given:given.map(|g|marked(&g)),y:y.into_iter().flatten().collect(),rows }
}

pub(super) fn values(array:&ArrayRef,ctx:&mut ExecutionCtx) -> Vec<[Option<i64>;4]> {
    let batch = array.clone().execute::<StructArray>(ctx).unwrap();
    (0..batch.len()).map(|i|std::array::from_fn(|j|
        batch.unmasked_field(j).execute_scalar(i,ctx).unwrap().as_primitive().as_::<i64>())).collect()
}

#[test]
fn generated_cases() {
    let cases = std::env::var("SCANDAL_CASE_COUNT").map_or(64,|s| s.parse().unwrap());
    let session = scandal::session::new_scan_session();
    for seed in 0..cases {
        let mut state = seed as u64+1;
        let mut pick = |n| {
            state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
            (state>>32)%n
        };
        let workers = [1,2,8,32][seed%4];
        let case = case(seed,&mut pick);
        let query = Query { rows:case.given,filter:Some(case.filter),emit:case.emit,ordered:false,wanted:Wanted::All };
        let mut l = Lattice::new(b"random",case.plan,query,session.clone()).unwrap();
        l.sources = vec![crate::lattice::Object { name:vec![0],revision:vec![] }];
        l.batch = 1+pick(19);
        let (mut poll,finish) = l.cursors(workers,|_| {},|s| vec![0;s.len as usize].into());
        for turn in 0..10_000 {
            match poll[pick(workers as u64) as usize](&||0) {
                Poll::Ready(Ok(true)) => (),
                Poll::Ready(Ok(false)) => break,
                other => panic!("{other:?} at seed {seed}"),
            }
            assert!(turn<9999,"seed {seed}");
        }
        drop(poll);
        let mut ctx = ExecutionCtx::new(session.clone());
        let mut got:Vec<_> = finish().iter().flat_map(|a|values(a,&mut ctx)).collect();
        got.sort_unstable();
        let mut expected:Vec<_> = case.rows.into_iter().map(|(_,row)|row).collect();
        expected.sort_unstable();
        assert_eq!(got,expected,"seed {seed}");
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
