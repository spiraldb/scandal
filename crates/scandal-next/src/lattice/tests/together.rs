use super::*;
use crate::lattice::{Bytes, Engine, Facts, Object};
use crate::plan::{Span, Step};
use scandal::plan::{AggRequest, Emit};
use scandal_next_core::{Bank, Config, Scan, Turned, Worker};
use scandal_next_core::seam::{Made, Value};
use std::ops::Range;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::task::Poll;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::sum::Sum};

struct Count(Lattice, AtomicUsize);

impl Frontier<Engine> for Count {
    type Facts = Facts;
    fn open(&self) -> (Range<u64>,Facts) { self.0.open() }
    fn split(&self,r:&Region,f:Facts,at:u64) -> (Facts,Facts) { self.0.split(r,f,at) }
    fn next(&self,r:&Region,f:&mut Facts,m:&[Made<'_,Engine>],v:&dyn Standings) -> Ask<Engine> {
        let ask = self.0.next(r,f,m,v);
        if matches!(ask, Ask::Slots(_)) { self.1.fetch_add(1,Relaxed); }
        ask
    }
}

// Record the actual joined extents and the ask turn on which they left.
fn reads(mut l:Lattice) -> (usize,Vec<(usize,Range<u64>)>) {
    l.sources.push(Object { name:vec![0],revision:vec![] });
    let frontier = Count(l,AtomicUsize::new(0));
    let (tx,rx) = std::sync::mpsc::channel();
    let bank = Bank::new(1<<28,32,move |packet| tx.send(packet).unwrap());
    let s = Scan::open(&frontier,Arc::new(Mutex::new(bank)),Config { workers:1,..Default::default() });
    let mut w = Worker::new(0);
    let mut result = vec![];
    loop {
        match s.next(0) {
            Poll::Ready(Some(batch)) => { batch.unwrap(); }
            Poll::Ready(None) => break,
            Poll::Pending => {
                let turn = s.turn(&mut w,&|| 0);
                let mut landed = false;
                for read in rx.try_iter().flatten() {
                    result.push((frontier.1.load(Relaxed),read.span().bytes.clone()));
                    let n = read.span().len();
                    read.take(0).complete(Ok(Bytes(vec![0;n as usize].into())),0);
                    landed = true;
                }
                assert!(landed || !matches!(turn,Turned::Idle));
            }
        }
    }
    (frontier.1.load(Relaxed),result)
}

fn dictionaries() -> Arc<Plan> {
    let dtype = ints([1]).dtype().clone();
    let cols = (0..7).map(|i| {
        let offset = 1024*i;
        let page = Cell::read(Span { object:0,offset,len:64 },|_| Ok(Step::Ready((),0)));
        let values = ColumnPlan::read_entries(dtype.clone(),page,|_|
            Ok(Step::Ready(PrimitiveArray::from_iter([3i64,7]).into_array(),16)));
        let codes = ColumnPlan::resident(PrimitiveArray::from_iter((0..128u32).map(|i|i%2)).into_array());
        let codes = Plan::packed(128,codes.dtype().clone(),Cell::read(
            Span { object:0,offset:offset+64,len:960 },move |_| Ok(Step::Ready(codes.clone(),0))));
        Arc::new(ColumnPlan::dict(Arc::new(codes),values).unwrap())
    }).collect();
    let names = ["a","b","c","d","e","f","g"].into_iter().collect();
    let dt = DType::Struct(StructFields::new(names,vec![dtype;7]),Nullability::NonNullable);
    Arc::new(Plan::group(128,dt,Children::resident(cols)).unwrap())
}

#[test]
fn covered_pack() {
    let l = lattice(dictionaries(),None,&[0,1,2,3,4,5,6],Wanted::All,None);
    assert_eq!(reads(l),(2,vec![(1,0..7168)]));
}

#[test]
fn reductions() {
    for grouped in [true,false] {
        let p = dictionaries();
        let mut sums:Vec<_> = (2..7).map(|i|
            AggRequest::top_field(p.dtype(),FieldOrdinal(i),Sum.bind(Default::default())).unwrap()).collect();
        let add = binary(NumericOperator::Add,col("b"),col("c")).bind(p.dtype()).unwrap();
        sums.push(AggRequest::expr(add,Sum.bind(Default::default())));
        if !grouped {
            sums.push(AggRequest::top_field(p.dtype(),FieldOrdinal(0),Sum.bind(Default::default())).unwrap());
        }
        let emit = if grouped {
            Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()],sums).unwrap()
        } else { Emit::scalar_aggregate(sums) };
        let q = ScanQuery { rows:None,filter:None,emit,ordered:true,wanted:Wanted::All };
        let l = Lattice::new(b"seven",p,q,SESSION.clone()).unwrap();
        assert_eq!(reads(l),(2,vec![(1,0..7168)]),"grouped={grouped}");
    }
}

#[test]
fn refusing_dictionary() {
    let l = lattice(dictionaries(),Some(lt("a",2)),&[1],Wanted::All,None);
    assert_eq!(reads(l),(2,vec![(1,0..64)]));
}

#[test]
fn joint_discovery_asks_for_both_continuations() {
    let a = super::planner::data(128,8192);
    let map = |offset| Cell::read(None::<Span>,move |part| Ok(match part {
        None => Step::More(Span { object:0,offset,len:32 }),
        Some(_) => Step::Ready(super::planner::table(vec![128],&[Zone {min:Some(7i64.into()),..Default::default()}]),0),
    }));
    let a = a.with_evidence(Evidence::zones(map(0))).with_evidence(Evidence::zones(map(0)));
    let l = lattice(group(vec![Arc::new(a)]),Some(lt("a",2)),&[],Wanted::All,None);
    assert_eq!(reads(l),(2,vec![(2,0..32)]));
}

#[test]
fn comparison_needs_both_fields() {
    let l = lattice(dictionaries(),Some(vortex_expr::lt(col("a"),col("b"))),&[],Wanted::All,None);
    assert_eq!(reads(l).1,[(1,0..2048)]);
}

#[test]
fn priced_comparison_opens_every_selected_leaf() {
    let p = group(vec![Arc::new(super::planner::data(128,0)),Arc::new(super::planner::data(128,4096)),ints(0..128)]);
    let both = vortex_expr::lt(col("a"),col("b"));
    let l = lattice(p,Some(and(both,lt("c",5))),&[],Wanted::All,None);
    l.ledger.filtered((ConditionId(0).into(),0),128,128,1);
    l.ledger.filtered((ConditionId(1).into(),0),128,0,100_000_000);
    assert_eq!(reads(l).1,[(1,0..8192)]);
}

#[test]
fn independent_lists() {
    let list = |i| {
        let dtype = ints([0]).dtype().clone();
        let offsets = Plan::array(3,dtype.clone(),Span { object:0,offset:i*32,len:32 },
            |_| Ok(PrimitiveArray::from_iter([0i64,1,4]).into_array()));
        let values = Plan::array(4,dtype.clone(),Span { object:0,offset:64+i*32,len:32 },
            |_| Ok(PrimitiveArray::from_iter(0..4i64).into_array()));
        let dt = DType::List(Arc::new(dtype),Nullability::NonNullable);
        Arc::new(ColumnPlan::list(dt,Arc::new(offsets),Arc::new(values),None).unwrap())
    };
    let l = lattice(group(vec![list(0u64),list(1u64)]),None,&[0,1],Wanted::All,None);
    assert_eq!(reads(l),(2,vec![(1,0..64),(2,64..128)]));
}

#[test]
fn second_description_lands_between_enter_and_slots() {
    let page = ints(0..8);
    let column = || Arc::new(Plan::packed(8,page.dtype().clone(),Cell::ready(page.clone())));
    let l = lattice(group(vec![column(),column()]),None,&[0,1],Wanted::All,None);
    let (rows,mut f) = l.open();
    let r = Region { rows };
    let next = |f:&mut Facts,made:&[_]| l.next(&r,f,made,&Script);
    assert!(matches!(next(&mut f,&[]),Ask::Enter(_)));
    let Ask::Slots(fields) = next(&mut f,&[]) else { panic!() };
    let value = Value::new(Arc::new(page) as crate::plan::Value);
    let description = |i:usize| Made { scope:fields[i].0,slot:fields[i].1,value:Ok(&value),ns:0 };
    assert!(matches!(next(&mut f,&[description(0)]),Ask::Enter(_)));
    let Ask::Slots(first) = next(&mut f,&[description(1)]) else { panic!() };
    let done = first.iter().map(|&(scope,slot,_)| Made { scope,slot,value:Ok(&value),ns:0 }).collect::<Vec<_>>();
    assert!(matches!(next(&mut f,&done),Ask::Enter(_)),"lost sibling notification");
}

#[test]
fn comparison_can_finish_codes_before_either_dictionary_lands() {
    let mut l = lattice(dictionaries(),Some(vortex_expr::lt(col("a"),col("b"))),&[],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,|| 0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    reads.sort_by_key(|r| r.span().len());
    assert_eq!(reads.iter().map(|r| r.span().len()).collect::<Vec<_>>(),[64,64,960,960]);
    while let Some(read) = reads.pop() {
        let len = read.span().len();
        read.take(0).complete(Ok(Bytes(vec![0;len as usize].into())),0);
        while core.turn(&mut reads).unwrap() {}
    }
    assert!(core.next().is_none() && core.done());
}
