use super::*;
use super::aggregate::run;
use crate::plan::{Span,Step};
use crate::condition::InclusiveUpper;
use crate::lattice::{Bytes,Object,Serial};
use scandal::plan::{AggRequest,Emit};
use vortex_array::aggregate_fn::{AggregateFnVTableExt,fns::{count::Count,sum::Sum,max::Max}};
use vortex_array::arrays::BoolArray;
use vortex_expr::{get_item,lt as less};
use vortex_functions::expr::is_null;
use std::sync::atomic::AtomicUsize;

pub(super) fn table(ends: Vec<u64>, zones: &[Zone]) -> ZoneTable {
    ZoneTable::from_zones(ints([1]).dtype().clone(),ends.into(),zones,&mut ExecutionCtx::new(SESSION.clone())).unwrap()
}

pub(super) fn data(n:u64, offset:u64) -> ColumnPlan {
    Plan::array(n,ints([0]).dtype().clone(),Span {object:0,offset,len:4096},
        move |_| Ok(PrimitiveArray::from_iter(0..n as i64).into_array()))
}

#[test]
fn description_stops_at_a_proof_that_can_remove_the_rest() {
    let visits = Arc::new(AtomicUsize::new(0));
    let v = visits.clone();
    let pages = Plan::lazy(ints([1]).dtype().clone(),(1..=10000).collect::<Vec<_>>().into(),move |_| {
        v.fetch_add(1,Relaxed);
        Ok(ints([8]))
    }).unwrap().with_evidence(Evidence::zones(Cell::ready(table(vec![10000],&[Zone { min:Some(8i64.into()),..Default::default() }]))));
    let p = group(vec![Arc::new(pages),ints(0..10000)]);
    let (_,out) = trace(&lattice(p,Some(lt("a",1)),&[1],Wanted::All,None),|_| {});
    assert!(out.is_empty());
    assert!(visits.load(Relaxed) <= 1,"visited {}",visits.load(Relaxed));
}

#[test]
fn held_middle_and_overlaps_are_not_bought_twice() {
    let a = Plan::array(1,ints([1]).dtype().clone(),Span {object:0,offset:4,len:12},|b| {
        assert_eq!(b.as_slice(),(4u8..16).collect::<Vec<_>>());
        Ok(PrimitiveArray::from_iter([4i64]).into_array())
    }).holding_bytes(0,6,vec![6,7,8].into()).holding_bytes(0,8,vec![8,9,10,11].into());
    let mut l = lattice(group(vec![Arc::new(a)]),None,&[0],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut missing = vec![];
    let out = Serial { clock:&|| 0,pick:None,fetch:&mut |_,s| {
        missing.push(s.bytes.clone());
        Ok(Bytes(s.bytes.clone().map(|v| v as u8).collect::<Vec<_>>().into()))
    }}.run(&l).unwrap();
    assert!(out.batches[0].is_ok());
    missing.sort_by_key(|r| r.start);
    assert_eq!(missing,[4..6,12..16]);
}

#[test]
fn a_cheap_second_wave_can_answer_a_measure() {
    let stats = table(vec![8],&[Zone { upper:Some(InclusiveUpper(7i64.into())),max_exact:true,null_count:Some(0),..Default::default() }]);
    let map = Cell::read(None::<Span>,move |part| Ok(match part {
        None => Step::More(Span { object:0,offset:8192,len:8 }),
        Some(_) => Step::Ready(stats.clone(),0),
    }));
    let p = group(vec![Arc::new(data(8,0).with_evidence(Evidence::zones(map)))]);
    let max = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Max.bind(Default::default())).unwrap();
    let (rows,reads) = run(p,Emit::scalar_aggregate(vec![max]),None,Wanted::All);
    assert_eq!(reads,[8192]);
    assert_eq!(rows[0][0].as_primitive().as_::<i64>(),Some(7));
}

#[test]
fn tiny_constant_zones_cannot_split_a_required_measure_read() {
    let keys = [1i64,2,1,2];
    let zones = keys.map(|v| Zone {min:Some(v.into()),upper:Some(InclusiveUpper(v.into())),null_count:Some(0),..Default::default()});
    let key = Arc::try_unwrap(ints(keys)).ok().unwrap().with_evidence(Evidence::zones(Cell::ready(table(vec![1,2,3,4],&zones))));
    let p = group(vec![Arc::new(key),Arc::new(data(4,0))]);
    let req = AggRequest::top_field(p.dtype(),FieldOrdinal(1),Sum.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()],vec![req]).unwrap();
    let (rows,reads) = run(p,emit,None,Wanted::All);
    assert_eq!(reads,[0]);
    assert_eq!(rows.len(),2);
    assert_eq!(rows.iter().map(|r|r[1].as_primitive().as_::<i64>().unwrap()).sum::<i64>(),6);
}

fn nullable(values:Arc<ColumnPlan>) -> Arc<Plan> {
    let dtype = DType::Struct(StructFields::new(["x"].into_iter().collect(),vec![values.dtype().clone()]),Nullability::Nullable);
    let bits = ColumnPlan::resident(BoolArray::from_iter([true,false,true,true,true,false,true,true]).into_array());
    group(vec![Arc::new(Plan::structure(8,dtype,Children::resident(vec![values]),Some(bits)).unwrap())])
}

#[test]
fn child_dictionary_excludes_even_with_nullable_parent() {
    let d = ColumnPlan::dict(Arc::new(Plan::array(8,ints([0]).dtype().clone(),Span { object:0,offset:0,len:64 },|_| Ok(PrimitiveArray::from_iter([0i64;8]).into_array()))),ints([9])).unwrap();
    let p = nullable(Arc::new(d));
    let (out,reads) = run(p,Emit::scalar_aggregate(vec![AggRequest::row_count()]),Some(less(get_item("x",col("a")),lit(2i64))),Wanted::All);
    assert_eq!(out[0][0],0u64.into());
    assert!(reads.is_empty());
}

#[test]
fn count_needs_only_struct_validity() {
    let p = nullable(Arc::new(data(8,0)));
    let count = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Count.bind(Default::default())).unwrap();
    let (out,reads) = run(p,Emit::scalar_aggregate(vec![count]),None,Wanted::All);
    assert_eq!(out[0][0],6u64.into());
    assert!(reads.is_empty());
}

#[test]
fn is_null_needs_only_struct_validity() {
    let x = ints(0..8);
    let p = nullable(Arc::new(Plan::packed(8,x.dtype().clone(),Cell::read(Span { object:0, offset:0,len:64 },move |_| Ok(Step::Ready(x.clone(),0))))));
    let (out,reads) = run(p,Emit::scalar_aggregate(vec![AggRequest::row_count()]),Some(is_null(col("a"))),Wanted::All);
    assert_eq!(out[0][0],2u64.into());
    assert!(reads.is_empty());
}

#[test]
fn learning_no_return_also_stops_flag_and_measure_maps() {
    for visibility in [true,false] {
        let mut groups = vec![];
        for i in 0..6 {
            let map = |dtype| {
                let z = ZoneTable::from_zones(dtype,vec![8].into(),&[Zone::default()],&mut ExecutionCtx::new(SESSION.clone())).unwrap();
                Evidence::zones(Cell::read(Span {object:0,offset:i*10000+8192,len:8},move |_| Ok(Step::Ready(z.clone(),0))))
            };
            let a = data(8,i*10000);
            let p = if visibility {
                let dtype = DType::Bool(Nullability::NonNullable);
                let flags = Plan::array(8,dtype.clone(),Span {object:0,offset:i*10000+4096,len:4096},|_| Ok(BoolArray::from_iter([false;8]).into_array()));
                Arc::new(Plan::deletes(group(vec![Arc::new(a)]),Arc::new(flags.with_evidence(map(dtype)))).unwrap())
            } else {
                group(vec![Arc::new(a.with_evidence(map(ints([1]).dtype().clone())))])
            };
            groups.push(p);
        }
        let p = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
        let max = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Max.bind(Default::default())).unwrap();
        let (rows,reads) = run(p,Emit::scalar_aggregate(vec![max]),None,Wanted::All);
        assert_eq!(rows.iter().filter_map(|r|r[0].as_primitive().as_::<i64>()).max(),Some(7));
        assert!((1..6).contains(&reads.iter().filter(|&&b| b%10000 == 8192).count()),"{visibility} {reads:?}");
    }
}

#[test]
fn exact_does_not_buy_a_declined_table() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,0,1,0,1,0,1]).into_array());
    let d = Arc::new(ColumnPlan::dict(codes,ints([3,7])).unwrap());
    let l = lattice(group(vec![d]),Some(lt("a",5)),&[],Wanted::All,None);
    l.ledger.filtered((ConditionId(0).into(),0),1000,500,100);
    let (events,out) = trace(&l,|_| {});
    assert_eq!(out,[0,2,4,6]);
    assert!(!events.contains(&Event::Eval(vec![0,1],vec![0,1])),"{events:?}");
}

#[test]
fn wide_output_does_not_force_descriptions_past_a_cheaper_guard() {
    let visits = Arc::new(AtomicUsize::new(0));
    let v = visits.clone();
    let pages = Plan::lazy(ints([1]).dtype().clone(),(1..=10000).collect::<Vec<_>>().into(),move |i| {
        v.fetch_add(1,Relaxed);
        Ok(Arc::new(data(1,i as u64 * 5000)))
    }).unwrap();
    let p = group(vec![Arc::new(pages),ints(0..10000),ints(0..10000)]);
    let (rows,reads) = run(p.clone(),Path::project(p.dtype(),vec![FieldOrdinal(2).into()]).unwrap(),
        Some(and(lt("a",1),lt("b",0))),Wanted::All);
    assert!(rows.is_empty() && reads.is_empty());
    assert!(visits.load(Relaxed) <= 1,"visited {}",visits.load(Relaxed));
}

#[test]
fn descriptions_and_covered_payloads_can_start_together() {
    let deferred = |offset| Arc::new(Plan::packed(8,ints([1]).dtype().clone(),
        Cell::read(Span {object:0,offset,len:4},move |_| Ok(Step::Ready(ints(0..8),0)))));
    let p = group(vec![deferred(0),Arc::new(data(8,1024)),deferred(8192)]);
    let mut l = lattice(p,None,&[0,1,2],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,|| 0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let mut offsets = reads.iter().map(|r|r.span().bytes.start).collect::<Vec<_>>();
    offsets.sort();
    assert_eq!(offsets,[0,1024,8192]);
}

#[test]
fn a_finished_description_unlocks_its_leaf_while_another_waits() {
    let deferred = |offset| Arc::new(Plan::packed(8,ints([1]).dtype().clone(),
        Cell::read(Span {object:0,offset,len:4},move |_| Ok(Step::Ready(Arc::new(data(8,offset+16)),0)))));
    let p = group(vec![deferred(0),deferred(8192)]);
    let mut l = lattice(p,None,&[0,1],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,|| 0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let i = reads.iter().position(|r|r.span().bytes.start == 8192).unwrap();
    reads.remove(i).take(0).complete(Ok(Bytes(vec![0;4].into())), 0);
    while core.turn(&mut reads).unwrap() {}
    assert!(reads.iter().any(|r|r.span().bytes.start == 8208));
    while !core.done() {
        for r in reads.drain(..) {
            let n = r.span().len();
            r.take(0).complete(Ok(Bytes(vec![0;n as usize].into())), 0);
        }
        while core.turn(&mut reads).unwrap() {}
        if let Some(b) = core.next() { assert_eq!(b.unwrap().rows,Rows::all(0..8)); }
    }
    assert_eq!(core.counts().reads,4);
}

#[test]
fn second_wave_of_a_test_loses_to_a_cheaper_guard() {
    let first = Cell::read(None::<Span>,move |part| Ok(match part {
        None => Step::More(Span {object:0,offset:8192,len:65536}),
        Some(_) => Step::Ready(PrimitiveArray::from_iter(0..8i64).into_array(),0),
    }));
    let a = Arc::new(Plan::array(8,ints([0]).dtype().clone(),first,|v| Ok(v.as_ref().clone())));
    let p = group(vec![a,Arc::new(data(8,0))]);
    let (rows,reads) = run(p.clone(),Path::project(p.dtype(),vec![FieldOrdinal(0).into()]).unwrap(),
        Some(and(lt("a",8),lt("b",0))),Wanted::All);
    assert!(rows.is_empty());
    assert_eq!(reads,[0]);
}

#[test]
fn output_can_share_a_table_over_repeated_entries() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter((0..32).map(|i|i%2u32)).into_array());
    let d = Arc::new(ColumnPlan::dict(codes,ints([3,7])).unwrap());
    let p = group(vec![d]);
    let expr = vortex_expr::pack([("hit",lt("a",5))],Nullability::NonNullable).bind(p.dtype()).unwrap();
    let scan = ScanQuery { rows:None,filter:None,emit:Emit::Project(expr),ordered:true,wanted:Wanted::All };
    let mut l = Lattice::new(b"test",p,scan,SESSION.clone()).unwrap();
    l.batch = 8;
    let (events,rows) = trace(&l,|_| {});
    assert_eq!(rows.len(),32);
    assert_eq!(events.iter().filter(|e|**e == Event::Eval(vec![0,1],vec![0,1])).count(),1,"{events:?}");
}

struct LateOpen;
impl crate::plan::Codec for LateOpen {
    type Inputs = Option<Span>;
    type Opened = ();
    fn dtype(&self) -> DType { ints([1]).dtype().clone() }
    fn open(&self,_:u32,b:crate::plan::Bound<'_,Self::Inputs>) -> vortex_error::VortexResult<crate::plan::Opening<Self>> {
        Ok(match b {
            None => Step::More(Span { object:0,offset:8192,len:65536 }),
            Some(_) => Step::Ready((),0),
        })
    }
    fn decode(&self,_:crate::plan::Run<'_,()>,_:&mut ExecutionCtx) -> vortex_error::VortexResult<vortex_array::ArrayRef> {
        Ok(PrimitiveArray::from_iter(0..8i64).into_array())
    }
}

#[test]
fn an_open_continuation_can_lose_to_a_guard() {
    let leaf = crate::plan::Codec::leaf(&Arc::new(LateOpen),0,None);
    let p = group(vec![Arc::new(Plan::leaf(8,leaf)),Arc::new(data(8,0))]);
    let (rows,reads) = run(p.clone(),Path::project(p.dtype(),vec![FieldOrdinal(0).into()]).unwrap(),
        Some(and(lt("a",8),lt("b",0))),Wanted::All);
    assert!(rows.is_empty());
    assert_eq!(reads,[0]);
}

#[test]
fn a_learned_empty_exact_guard_precedes_a_profitable_index() {
    let stats = table(vec![8],&[Zone::default()]);
    let a = data(8,0).with_evidence(Evidence::zones(Cell::read(Span {object:0,offset:8192,len:32},
        move |_| Ok(Step::Ready(stats.clone(),0)))));
    let mut l = lattice(group(vec![Arc::new(a),ints(0..8)]),Some(and(lt("a",5),lt("b",0))),&[0],Wanted::All,None);
    l.ledger.filtered((ConditionId(1).into(),0),800,800,800);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut reads = vec![];
    let result = Serial {clock:&|| 0,pick:None,fetch:&mut |_,s| {
        reads.push(s.bytes.start);
        Ok(Bytes(vec![0;s.len() as usize].into()))
    }}.run(&l).unwrap();
    assert!(result.batches.is_empty());
    assert!(reads.is_empty(),"{reads:?}");
}

#[test]
fn optional_failure_does_not_cancel_a_required_description() {
    let p = group(vec![ints(0..8)]);
    let l = lattice(p,None,&[0],Wanted::All,None);
    let (rows,mut f) = l.open();
    let region = Region { rows:rows.clone() };
    let at = f.path[0].at.clone();
    let mut optional = super::super::Candidate::offer(&at,&FieldOrdinal(0).into(),
        Cell::ready(table(vec![8],&[Zone::default()])).erase(),crate::ledger::Kind::ColumnZones,vec![],None);
    optional.goal = super::super::Goal::Rank;
    f.pending.entry((1,0)).or_default().0.push(optional);
    f.pending.entry((2,0)).or_default().0.push(super::super::Candidate::new(super::super::Goal::Field(at.own),rows));
    let failure = scandal_next_core::seam::Failure::EmptyMore(scandal_next_core::seam::Work::Cell(at.own));
    let m = scandal_next_core::seam::Made {scope:1,slot:0,value:Err(&failure),ns:0};
    assert!(matches!(l.next(&region,&mut f,&[m],&Script),Ask::Wait));
}

#[test]
fn direct_grouping_does_not_materialize_an_intermediate_projection() {
    let p = group(vec![ints([3,4,3,4]),ints([7,8,9,10])]);
    let sum = AggRequest::top_field(p.dtype(),FieldOrdinal(1),Sum.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()],vec![sum]).unwrap();
    let query = ScanQuery {rows:None,filter:None,emit,ordered:true,wanted:Wanted::All};
    let l = Lattice::new(b"test",p,query,SESSION.clone()).unwrap();
    let (events,_) = trace(&l,|_| {});
    assert!(!events.iter().any(|e| matches!(e,Event::Eval(path,_) if path.is_empty())),"{events:?}");
}

#[test]
fn visibility_descriptions_stop_at_the_same_guard_as_tests() {
    let visits = Arc::new(AtomicUsize::new(0));
    let v = visits.clone();
    let flags = Plan::lazy(DType::Bool(Nullability::NonNullable),(1..=512).collect::<Vec<_>>().into(),move |i| {
        v.fetch_add(1,Relaxed);
        Ok(Arc::new(Plan::array(1,DType::Bool(Nullability::NonNullable),Span {object:0,offset:i as u64*4096,len:4096},
            |_| Ok(BoolArray::from_iter([false]).into_array()))))
    }).unwrap();
    let p = Plan::deletes(group(vec![ints(0..512)]),Arc::new(flags)).unwrap();
    // Plan::deletes also compiles a whole-column cell for the present
    // engine. Only count planner visits after that constructor returns.
    visits.store(0,Relaxed);
    let (_,out) = trace(&lattice(Arc::new(p),Some(lt("a",0)),&[],Wanted::All,None),|_| {});
    assert!(out.is_empty());
    assert!(visits.load(Relaxed)<=1,"visited {}",visits.load(Relaxed));
}

#[test]
fn a_wide_output_cannot_expand_a_one_row_limit_into_every_test_page() {
    let visits = Arc::new(AtomicUsize::new(0));
    let v = visits.clone();
    let pages = Plan::lazy(ints([0]).dtype().clone(),(1..=512).collect::<Vec<_>>().into(),move |_| {
        v.fetch_add(1,Relaxed);
        Ok(ints([1]))
    }).unwrap();
    let p = group(vec![Arc::new(pages),ints(0..512)]);
    let (out,_) = run(p.clone(),Path::project(p.dtype(),vec![FieldOrdinal(1).into()]).unwrap(),
        Some(lt("a",2)),Wanted::First(1));
    assert_eq!(out.len(),1);
    assert_eq!(visits.load(Relaxed),1);
}

#[test]
fn rank_learns_when_tables_supply_no_ordering_bound() {
    let groups = (0..4).map(|_| {
        let z = Cell::ready(table(vec![2],&[Zone::default()]));
        let a = Arc::try_unwrap(ints([7,8])).ok().unwrap().with_evidence(Evidence::zones(z));
        group(vec![Arc::new(a)])
    }).collect::<Vec<_>>();
    let plan = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
    let mut l = lattice(plan,None,&[0],Wanted::All,None);
    l.best_first(FieldOrdinal(0).into(),false);
    let (events,out) = trace(&l,|_| {});
    assert_eq!(out.len(),8);
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Cell)).count(),2);
}

#[test]
fn a_covered_dictionary_starts_its_entries_while_a_sibling_is_packed() {
    let slow = Arc::new(Plan::packed(8,ints([1]).dtype().clone(),
        Cell::read(Span {object:0,offset:8192,len:4},move |_| Ok(Step::Ready(ints(0..8),0)))));
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,0,1,0,1,0,1]).into_array());
    let dict = ColumnPlan::dict(codes,Arc::new(data(2,0))).unwrap();
    let mut l = lattice(group(vec![slow,Arc::new(dict)]),None,&[0,1],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,|| 0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let mut offsets = reads.iter().map(|r|r.span().bytes.start).collect::<Vec<_>>();
    offsets.sort();
    assert_eq!(offsets,[0,8192]);
}

#[test]
fn an_exact_result_also_releases_output_before_a_slow_description() {
    let slow = Arc::new(Plan::packed(4,ints([1]).dtype().clone(),
        Cell::read(Span {object:0,offset:8192,len:4},move |_| Ok(Step::Ready(ints(0..4),0)))));
    let a = Arc::new(Plan::concat(slow.dtype().clone(),vec![slow,ints(4..8)]).unwrap());
    let z = table(vec![4,8],&[Zone { upper:Some(InclusiveUpper(3i64.into())),..Default::default() }, Zone::default()]);
    let c = data(8,0).with_evidence(Evidence::zones(Cell::ready(z)));
    let mut l = lattice(group(vec![a,Arc::new(data(8,16384)),Arc::new(c)]),Some(lt("c",8)),&[0,1],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,|| 0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    assert!(reads.iter().any(|r| r.span().bytes.start == 8192));
    assert!(!reads.iter().any(|r| r.span().bytes.start == 16384));
    let i = reads.iter().position(|r| r.span().bytes.start == 0).unwrap();
    reads.remove(i).take(0).complete(Ok(Bytes(vec![0;4096].into())), 0);
    while core.turn(&mut reads).unwrap() {}
    assert!(reads.iter().any(|r| r.span().bytes.start == 16384));
}

#[test]
fn visibility_must_reprice_an_expensive_continuation() {
    let first = Cell::read(None::<Span>,move |part| Ok(match part {
        None => Step::More(Span {object:0,offset:8192,len:65536}),
        Some(_) => Step::Ready(BoolArray::from_iter([false;8]).into_array(),0),
    }));
    let flags = Plan::array(8,DType::Bool(Nullability::NonNullable),first,|v| Ok(v.as_ref().clone()));
    let p = Arc::new(Plan::deletes(group(vec![Arc::new(data(8,0))]),Arc::new(flags)).unwrap());
    let (out,reads) = run(p.clone(),Path::project(p.dtype(),vec![FieldOrdinal(0).into()]).unwrap(),Some(lt("a",0)),Wanted::All);
    assert!(out.is_empty());
    assert_eq!(reads,[0]);
}

#[test]
fn only_validity_can_answer_primitive_counts_and_null_tests() {
    let bits = Arc::new(Plan::array(8,DType::Bool(Nullability::NonNullable),Span {object:0,offset:8000,len:1},
        |_| Ok(BoolArray::from_iter([true,false,true,true,true,false,true,true]).into_array())));
    let a = ColumnPlan::nullable(Arc::new(data(8,0)),bits).unwrap();
    let p = group(vec![Arc::new(a)]);
    let count = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Count.bind(Default::default())).unwrap();
    let (rows,reads) = run(p.clone(),Emit::scalar_aggregate(vec![count]),None,Wanted::All);
    assert_eq!(rows[0][0],6u64.into());
    assert_eq!(reads,[8000]);
    let (rows,reads) = run(p.clone(),Emit::scalar_aggregate(vec![AggRequest::row_count()]),Some(is_null(col("a"))),Wanted::All);
    assert_eq!(rows[0][0],2u64.into());
    assert_eq!(reads,[8000]);
    let (rows,mut reads) = run(p.clone(),Path::project(p.dtype(),vec![FieldOrdinal(0).into()]).unwrap(),None,Wanted::All);
    reads.sort();
    assert_eq!(reads,[0,8000]);
    assert!(rows[1][0].is_null());
    assert_eq!(rows[4][0].as_primitive().as_::<i64>(),Some(4));
}

#[test]
fn dictionary_validity_uses_codes_even_before_the_table_size_is_known() {
    let keys = ColumnPlan::resident(PrimitiveArray::from_option_iter([Some(1u32),None,Some(0)]).into_array());
    let values = ColumnPlan::deferred_array(ints([0]).dtype().clone(),
        Cell::read(Span {object:0,offset:4096,len:8},|_| panic!("unexpected dictionary read")));
    let p = group(vec![Arc::new(ColumnPlan::dict(keys,values).unwrap())]);
    let count = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Count.bind(Default::default())).unwrap();
    let (rows,reads) = run(p.clone(),Emit::scalar_aggregate(vec![count]),None,Wanted::All);
    assert_eq!(rows[0][0],2u64.into());
    assert!(reads.is_empty());
    let (rows,reads) = run(p,Emit::scalar_aggregate(vec![AggRequest::row_count()]),Some(is_null(col("a"))),Wanted::All);
    assert_eq!(rows[0][0],1u64.into());
    assert!(reads.is_empty());
}

#[test]
fn asking_only_for_flags_never_describes_values() {
    let bits = ColumnPlan::resident(BoolArray::from_iter([true,false,true,true,true,false,true,true]).into_array());
    let deferred = Arc::new(Plan::packed(8,ints([1]).dtype().clone(),
        Cell::read(Span {object:0,offset:8192,len:4},move |_| Ok(Step::Ready(Arc::new(data(8,0)),0)))));
    let p = group(vec![Arc::new(ColumnPlan::nullable(deferred,bits).unwrap())]);
    let count = AggRequest::top_field(p.dtype(),FieldOrdinal(0),Count.bind(Default::default())).unwrap();
    let (rows,reads) = run(p.clone(),Emit::scalar_aggregate(vec![count]),None,Wanted::All);
    assert_eq!(rows[0][0],6u64.into());
    assert!(reads.is_empty(),"{reads:?}");
    let (rows,reads) = run(p,Emit::scalar_aggregate(vec![AggRequest::row_count()]),Some(is_null(col("a"))),Wanted::All);
    assert_eq!(rows[0][0],2u64.into());
    assert!(reads.is_empty(),"{reads:?}");
}

#[test]
fn a_flag_probe_does_not_visit_or_inherit_the_childs_statistics() {
    let bits = ColumnPlan::resident(BoolArray::from_iter([true,false,true,false]).into_array());
    let visits = Arc::new(AtomicUsize::new(0));
    let v = visits.clone();
    let stats = table(vec![4],&[Zone { min:Some(0i64.into()),null_count:Some(0),..Default::default() }]);
    let child = Plan::lazy(ints([1]).dtype().clone(),vec![2,4].into(),move |_| {
        v.fetch_add(1,Relaxed);
        Ok(ints([1,3]))
    }).unwrap().with_evidence(Evidence::zones(Cell::ready(stats)));
    let p = group(vec![Arc::new(ColumnPlan::nullable(Arc::new(child),bits).unwrap())]);
    let (rows,_) = run(p,Emit::scalar_aggregate(vec![AggRequest::row_count()]),Some(is_null(col("a"))),Wanted::All);
    assert_eq!(rows[0][0],2u64.into());
    assert_eq!(visits.load(Relaxed),0);
}

#[test]
fn partial_test_only_certifies_tested_survivors() {
    let mut rows = crate::region::Rows::new(10..18);
    let test = Some(ConditionId(0));
    let set = |v| RowSet::from_indices(v).unwrap();
    rows.settle(10..18,test,&set(vec![11,13,16]),&set(vec![11,16]));
    assert_eq!(rows.selected(test),set(vec![10,12,14,15,17]));
    rows.settle(12..17,test,&set(vec![12,15]),&set(vec![12]));
    assert_eq!(rows.selected(test),set(vec![10,14,17]));
    assert_eq!(rows.selected(None),set(vec![10,11,12,14,16,17]));
}

#[test]
fn partial_proof_waits_for_a_whole_code_segment_before_entries() {
    for split in [false,true] {
        let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,0,1]).into_array());
        let codes = if split {
            Arc::new(Plan::concat(codes.dtype().clone(),vec![codes.clone(),codes]).unwrap())
        } else {
            ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,0,1,0,1,0,1]).into_array())
        };
        let dict = ColumnPlan::dict(codes,Arc::new(data(2,8192))).unwrap();
        let z = table(vec![4,8],&[Zone { upper:Some(InclusiveUpper(3i64.into())),..Default::default() }, Zone::default()]);
        let filter = data(8,0).with_evidence(Evidence::zones(Cell::ready(z)));
        let mut l = lattice(group(vec![Arc::new(filter),Arc::new(dict)]),Some(lt("a",8)),&[1],Wanted::All,None);
        l.sources.push(Object {name:vec![0],revision:vec![]});
        let mut core = scandal_next_core::seam::serial::Stepped::start(&l,|| 0);
        let mut reads = vec![];
        while core.turn(&mut reads).unwrap() {}
        assert_eq!(reads.iter().any(|r| r.span().bytes.start == 8192),split);
        let i = reads.iter().position(|r| r.span().bytes.start == 0).unwrap();
        reads.remove(i).take(0).complete(Ok(Bytes(vec![0;4096].into())),0);
        while core.turn(&mut reads).unwrap() {}
        assert_eq!(reads.iter().filter(|r| r.span().bytes.start == 8192).count(),1);
    }
}

#[test]
fn a_single_emit_prices_only_the_whole_and_the_avoidable_input() {
    let z = table(vec![8],&[Zone { upper:Some(InclusiveUpper(7i64.into())),max_exact:true,null_count:Some(0),..Default::default() }]);
    let p = group(vec![Arc::new(data(8,0).with_evidence(Evidence::zones(Cell::ready(z)))),
        Arc::new(data(8,8192)),Arc::new(data(8,16384))]);
    let requests = (0..3).map(|i| AggRequest::top_field(p.dtype(),FieldOrdinal(i),Max.bind(Default::default())).unwrap()).collect();
    let scan = ScanQuery {emit:Emit::scalar_aggregate(requests),filter:None,rows:None,ordered:true,wanted:Wanted::All};
    let mut l = Lattice::new(b"test",p,scan,SESSION.clone()).unwrap();
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let (rows,mut f) = l.open();
    let r = Region { rows };
    super::super::work::take();
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_)));
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_)));
    assert_eq!(super::super::work::take()[1].prices,2);
}

#[test]
fn a_known_leaf_has_no_description_to_rediscover() {
    let p = group(vec![ints(0..8),ints(0..8)]);
    let l = lattice(p,Some(and(lt("a",5),lt("b",2))),&[],Wanted::All,None);
    let (rows,mut f) = l.open();
    super::super::work::take();
    assert!(matches!(l.next(&Region { rows },&mut f,&[],&Script),Ask::Enter(_)));
    let turn = super::super::work::take()[0];
    assert_eq!(turn.leaves,2);
    assert!(turn.visits <= 3,"two demands and one open, got {turn:?}");
}

#[test]
fn two_guards_release_only_the_proven_page_of_codes() {
    let a = table(vec![12],&[Zone { upper:Some(InclusiveUpper(9i64.into())),..Default::default() }]);
    let b = table(vec![4,8,12],&[
        Zone { min:Some(7i64.into()),upper:Some(InclusiveUpper(7i64.into())),..Default::default() },
        Zone { min:Some(8i64.into()),upper:Some(InclusiveUpper(9i64.into())),..Default::default() },
        Zone { min:Some(5i64.into()),upper:Some(InclusiveUpper(9i64.into())),..Default::default() },
    ]);
    let left = Arc::try_unwrap(ints([9;12])).ok().unwrap().with_evidence(Evidence::zones(Cell::ready(a)));
    let right = Arc::try_unwrap(ints([7,7,7,7,8,9,8,9,5,7,9,7])).ok().unwrap()
        .with_evidence(Evidence::zones(Cell::ready(b)));
    let page = ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,1,0]).into_array());
    let codes = Arc::new(Plan::concat(page.dtype().clone(),vec![page;3]).unwrap());
    let city = ColumnPlan::dict(codes,ints([42,43])).unwrap();
    let p = group(vec![Arc::new(left),Arc::new(right),Arc::new(city)]);
    let eq = compare_with_mode(CompareOperator::Eq,CompareMode::TOTAL_ORDER,col("b"),lit(7i64));
    let l = lattice(p,Some(and(lt("a",10),eq)),&[2],Wanted::All,None);
    let (events,rows) = trace(&l, |_| {});
    assert_eq!(rows,[0,1,2,3,9,11]);
    let decodes = events.into_iter().filter(|e| matches!(e,Event::Decode(..))).collect::<Vec<_>>();
    assert_eq!(decodes,[
        Event::Decode(vec![2,0,0],vec![0,1,2,3]),
        Event::Decode(vec![1],vec![8,9,10,11]),
        Event::Decode(vec![2,0,2],vec![9,11]),
        // The concat assembles both pieces. Emit takes the table directly.
        Event::Decode(vec![2,0],vec![0,1,2,3,9,11]),
    ]);
}

#[test]
fn grouped_key_and_measure_descriptions_start_together_after_coverage() {
    let packed = |offset| Arc::new(Plan::packed(8,ints([1]).dtype().clone(),
        Cell::read(Span {object:0,offset,len:4},move |_| {
            let page = ints(0..4);
            let run = Plan::concat(page.dtype().clone(),vec![page.clone(),page])?;
            Ok(Step::Ready(Arc::new(run),0))
        })));
    let p = group(vec![packed(0),packed(8192)]);
    let sum = AggRequest::top_field(p.dtype(),FieldOrdinal(1),Sum.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()],vec![sum]).unwrap();
    let query = ScanQuery {rows:None,filter:None,emit,ordered:true,wanted:Wanted::All};
    let mut l = Lattice::new(b"test",p,query,SESSION.clone()).unwrap();
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,|| 0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let mut offsets = reads.iter().map(|r|r.span().bytes.start).collect::<Vec<_>>();
    offsets.sort();
    assert_eq!(offsets,[0,8192]);
    // One description is still outstanding. The other column should
    // have one description, two opens and one decode for the whole run.
    reads.pop().unwrap().take(0).complete(Ok(Bytes(vec![0;4].into())),0);
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(core.counts().recipes,4);
    reads.pop().unwrap().take(0).complete(Ok(Bytes(vec![0;4].into())),0);
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(core.next().unwrap().unwrap().rows.count(),8);
    assert_eq!(core.counts().recipes,9);
}

#[test]
fn independent_footers_before_the_first_count() {
    let child = group(vec![ints(0..8)]);
    let dtype = child.dtype().clone();
    let root = crate::plan::Directory::lazy(dtype,20,move |i| {
        let plan = child.clone();
        Cell::read(Span {object:i as u32,offset:0,len:8}, move |_| Ok(Step::Ready(plan.clone(),0)))
    });
    let scan = ScanQuery { rows:None, filter:None, ordered:true, wanted:Wanted::All,
        emit:Emit::scalar_aggregate(vec![AggRequest::row_count()]) };
    let mut l = Lattice::new(b"directory",Arc::new(root),scan,SESSION.clone()).unwrap();
    l.sources = (0..20).map(|i| Object { name:vec![i],revision:vec![] }).collect();
    let (rows,mut facts) = l.open();
    let mut region = Region { rows };
    for i in 1..20 {
        loop {
            match l.next(&region,&mut facts,&[],&Script) {
                Ask::Enter(_) => continue,
                Ask::Cut(at) => {
                    assert_eq!(at,region.rows.end / 20 * i);
                    (_,facts) = l.split(&region,facts,at);
                    region.rows.start = at;
                    break
                }
                _ => panic!("waited for footer {i} before exposing the next file"),
            }
        }
    }
}

#[test]
fn remote_rank_uses_a_file_minimum_before_the_first_bound() {
    let stats = table(vec![4],&[Zone { min:Some(7i64.into()),..Default::default() }]);
    let zones = Cell::zones(Cell::ready(()),move |_| Ok(stats.clone()));
    let plan = Arc::new(Arc::try_unwrap(group(vec![ints(7..11)])).ok().unwrap()
        .with_evidence(Evidence::Zones(Arc::new(move |_| Some(zones.clone())))));
    let expr = dynamic(CompareOperator::Lte,|| None,ints([0]).dtype().clone(),true,col("a"));
    let bound = Advice::new(expr.bind(plan.dtype()).unwrap()).unwrap();
    let mut l = lattice(plan,None,&[0],Wanted::Candidates(vec![bound]),None);
    l.best_first(FieldOrdinal(0).into(),false);
    let (events,out) = trace(&l,|_| {});
    assert_eq!(out.len(),4);
    assert!(events.iter().any(|e| matches!(e,Event::Cell)));
}
