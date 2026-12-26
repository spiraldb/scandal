//! Read waves and the lifetime of evidence offers.
use super::*;
use super::planner::{data,table};
use crate::plan::{Span,Step};
use crate::lattice::{Bytes,Object,Serial};
use scandal::plan::{AggRequest,Emit};
use vortex_array::aggregate_fn::{AggregateFnVTableExt,fns::sum::Sum};

fn packed_dictionary() -> Arc<ColumnPlan> {
    let dtype = ints([1]).dtype().clone();
    let codes = ColumnPlan::packed(16,dtype.clone(),Cell::read(Span { object:0,offset:32,len:4096 },
        |_| Ok(Step::Ready(ints((0..16).map(|i| i%2)),0))));
    let values = ColumnPlan::deferred_array(dtype,Cell::read(Span { object:0,offset:0,len:32 },
        |_| Ok(Step::Ready(PrimitiveArray::from_iter([3i64,7]).into_array(),16))));
    Arc::new(ColumnPlan::dict(Arc::new(codes),values).unwrap())
}

#[test]
fn grouped_outputs_request_codes_with_their_dictionary() {
    let p = group(vec![packed_dictionary(),ints(0..16)]);
    let req = AggRequest::top_field(p.dtype(),FieldOrdinal(1),Sum.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()],vec![req]).unwrap();
    let scan = ScanQuery { rows:None,filter:None,emit,ordered:true,wanted:Wanted::All };
    let mut l = Lattice::new(b"group",p,scan,SESSION.clone()).unwrap();
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let mut spans = reads.iter().map(|r| r.span().bytes.clone()).collect::<Vec<_>>();
    spans.sort_by_key(|r| r.start);
    assert_eq!(spans,[0..32,32..4128]);
}

#[test]
fn only_an_affordable_exclusion_can_delay_codes() {
    for (latency,expected) in [(0,32),(100_000,4128)] {
        let mut l = lattice(group(vec![packed_dictionary()]),Some(lt("a",2)),&[],Wanted::All,None);
        l.sources.push(Object {name:vec![0],revision:vec![]});
        let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
            .with_link(scandal_next_core::Estimate { latency_ns:latency, bytes_per_s:1_000_000_000 });
        let mut reads = vec![];
        while core.turn(&mut reads).unwrap() {}
        // Stepped reports the physical components of a wave separately.
        assert_eq!(reads.iter().map(|r| r.span().len()).sum::<u64>(),expected);
        for read in reads.drain(..) {
            let len = read.span().len();
            read.complete(Ok(Bytes(vec![0;len as usize].into())),0);
        }
        while core.turn(&mut reads).unwrap() {}
        assert!(reads.is_empty() && core.done() && core.next().is_none());
    }
}

#[test]
fn a_spent_zone_offer_does_not_snapshot_other_workers_reads() {
    let z = table(vec![16],&[Zone::default()]);
    let col = data(16,0).with_evidence(Evidence::zones(Cell::ready(z)));
    let mut l = lattice(group(vec![Arc::new(col)]),Some(lt("a",8)),&[],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    for _ in 0..2 {
        l.ledger.observed((ConditionId(0).into(),0),&FieldOrdinal(0).into(),crate::ledger::Kind::ColumnZones,16,0);
    }
    let (rows,mut f) = l.open();
    let r = Region { rows };
    super::super::work::take();
    for _ in 0..2 { assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_))); }
    assert_eq!(super::super::work::take()[1].prices,0);
}

#[test]
fn repricing_one_map_does_not_spend_the_next_trial() {
    let z = table(vec![16],&[Zone::default()]);
    let col = data(16,0).with_evidence(Evidence::zones(Cell::ready(z)));
    let l = lattice(group(vec![Arc::new(col)]),Some(lt("a",8)),&[],Wanted::All,None);
    let (span,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    for _ in 0..2 {
        l.ledger.observed((ConditionId(0).into(),0),&FieldOrdinal(0).into(),crate::ledger::Kind::ColumnZones,16,0);
    }
    let trials = (0..64).filter(|_| l.choose(&f,span.clone(),None,&Script).0.kind.is_some()).count();
    assert_eq!(trials,0);
}

#[test]
fn a_measure_map_cannot_replace_grouping_by_a_varying_key() {
    let z = table(vec![16],&[Zone::default()]);
    let value = data(16,0).with_evidence(Evidence::zones(Cell::ready(z)));
    let p = group(vec![ints(0..16),Arc::new(value)]);
    let req = AggRequest::top_field(p.dtype(),FieldOrdinal(1),Sum.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()],vec![req]).unwrap();
    let scan = ScanQuery { rows:None,filter:None,emit,ordered:true,wanted:Wanted::All };
    let l = Lattice::new(b"group",p,scan,SESSION.clone()).unwrap();
    let (span,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    let agg = l.query.aggregate().unwrap();
    let (_,r) = agg.cover(&l,&f,span.clone(),&mut ExecutionCtx::new(SESSION.clone()));
    assert!(l.choose(&f,span,Some(&(agg,r)),&Script).0.kind.is_none());
}

#[test]
fn repeated_dictionaries_share_the_bound_split() {
    let groups = (0..16).map(|_| {
        let codes = ColumnPlan::resident(PrimitiveArray::from_iter((0..64).map(|i| i%2u32)).into_array());
        group(vec![Arc::new(ColumnPlan::dict(codes,ints([2,8])).unwrap())])
    }).collect::<Vec<_>>();
    let p = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
    let l = lattice(p,Some(lt("a",6)),&[],Wanted::All,None);
    super::super::work::take();
    let out = Serial {clock:&||0,pick:None,fetch:&mut |_,_| panic!()}.run(&l).unwrap();
    assert_eq!(out.batches.iter().map(|b| b.as_ref().unwrap().rows.count()).sum::<u64>(),512);
    let turns = super::super::work::take();
    let interns = turns.iter().map(|t| t.interns).sum::<usize>();
    assert!(interns <= 2,"looked up bound parts {interns} times");
    let splits = turns.iter().map(|t| t.splits).sum::<usize>();
    assert!(splits <= 1,"split the same dictionary expression {splits} times");
}

#[test]
fn direct_projection_can_finish_codes_before_the_entries_land() {
    let mut l = lattice(group(vec![packed_dictionary()]),None,&[0],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    reads.sort_by_key(|r| r.span().bytes.start);
    assert_eq!(reads.len(),2);
    reads.pop().unwrap().complete(Ok(Bytes(vec![0;4096].into())),0);
    while core.turn(&mut reads).unwrap() {}
    reads.pop().unwrap().complete(Ok(Bytes(vec![0;32].into())),0);
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(core.next().unwrap().unwrap().rows.count(),16);
}

#[test]
fn plain_code_leaves_join_the_entry_wave_for_an_exact_test() {
    let dtype = ints([1]).dtype().clone();
    let codes = Plan::array(16,dtype.clone(),Span { object:0,offset:32,len:4096 },
        |_| Ok(PrimitiveArray::from_iter((0..16).map(|i| i%2i64)).into_array()));
    let values = ColumnPlan::deferred_array(dtype,Cell::read(Span { object:0,offset:0,len:32 },
        |_| Ok(Step::Ready(PrimitiveArray::from_iter([3i64,7]).into_array(),16))));
    let dict = Arc::new(ColumnPlan::dict(Arc::new(codes),values).unwrap());
    let mut l = lattice(group(vec![dict]),Some(lt("a",5)),&[],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
        .with_link(scandal_next_core::Estimate { latency_ns:100_000, bytes_per_s:1_000_000_000 });
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(reads.iter().map(|r| r.span().len()).sum::<u64>(),4128);
    for read in reads.drain(..) {
        let n = read.span().len() as usize;
        read.complete(Ok(Bytes(vec![0;n].into())),0);
    }
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(core.next().unwrap().unwrap().rows.count(),8);
}

#[test]
fn only_changed_rows_need_a_new_eligibility_check() {
    let l = lattice(group(vec![zoned()]),Some(lt("a",9)),&[],Wanted::All,None);
    let (_,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    let choose = |span| l.choose(&f,span,None,&Script).0.tested;
    assert_eq!(choose(0..4),4);
    assert_eq!(choose(4..8),4);
    let before = super::super::work::measured();
    let pass = RowSet::from_range(0..2);
    f.rows.settle(0..4,Some(ConditionId(0)),&pass,&pass);
    assert_eq!(l.choose(&f,0..4,None,&Script).0.tested,2);
    for _ in 0..3 { assert_eq!(l.choose(&f,4..8,None,&Script).0.tested,4); }
    assert!(before.relevance >= 2);
    assert_eq!(super::super::work::measured().relevance,1);
}

#[test]
fn shared_cell_is_priced_once_per_snapshot() {
    let stats: Cell<ZoneTable> = Cell::read(Span {object:0,offset:8192,len:64}, |_| { unreachable!() });
    let field = |offset| Arc::new(data(16,offset).with_evidence(Evidence::zones(stats.clone())));
    let l = lattice(group(vec![field(0),field(4096)]),Some(and(lt("a",8),lt("b",8))),&[],Wanted::All,None);
    let (span,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    super::super::work::measured();
    for _ in 0..2 {
        assert!(l.choose(&f,span.clone(),None,&Script).1);
        assert_eq!(super::super::work::measured().unpaid,1);
    }
}

#[test]
fn a_spent_single_offer_needs_no_input_walk_until_rates_change() {
    let stats: Cell<ZoneTable> = Cell::read(Span {object:0,offset:8192,len:64}, |_| { unreachable!() });
    let field = Arc::new(data(16,0).with_evidence(Evidence::zones(stats)));
    let l = lattice(group(vec![field]),Some(lt("a",8)),&[],Wanted::All,None);
    let (span,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    let observe = |saved| l.ledger.observed((ConditionId(0).into(),0),&FieldOrdinal(0).into(),crate::ledger::Kind::ColumnZones,16,saved);
    observe(0);
    observe(0);
    super::super::work::measured();
    assert!(!l.choose(&f,span.clone(),None,&Script).1);
    assert_eq!(super::super::work::measured().unpaid,0);
    observe(16);
    assert!(l.choose(&f,span,None,&Script).1);
}

#[test]
fn settling_a_guard_retires_it_during_prerequisite_waits() {
    let l = lattice(group(vec![ints(0..8),ints(0..8)]),Some(and(lt("a",8),lt("b",4))),&[],Wanted::All,None);
    let (span,mut f) = l.open();
    let all = RowSet::from_range(span.clone());
    f.rows.settle(span.clone(),Some(ConditionId(0)),&all,&all);
    let pending = l.choose(&f,span.clone(),None,&Script).0;
    assert_eq!(pending.goal,ConditionId(1).into());
    super::super::work::measured();
    assert_eq!(l.choose(&f,span,None,&Script).0.goal,pending.goal);
    assert_eq!(super::super::work::measured().guard_checks,0);
}

#[test]
fn spent_maps_can_revive_as_a_joint_proof_only_on_matching_inputs() {
    for shared in [false,true] {
        let resident = || Cell::ready(table(vec![16],&[Zone::default()]));
        let other = if shared { resident() } else {
            Cell::read(Span {object:0,offset:8192,len:64}, |_| unreachable!())
        };
        let field = data(16,0).with_evidence(Evidence::zones(resident())).with_evidence(Evidence::zones(other));
        let l = lattice(group(vec![Arc::new(field)]),Some(lt("a",8)),&[],Wanted::All,None);
        let (span,mut f) = l.open();
        f.fields(&l,&l.fields).unwrap();
        for _ in 0..2 {
            l.ledger.observed((ConditionId(0).into(),0),&FieldOrdinal(0).into(),crate::ledger::Kind::ColumnZones,16,0);
        }
        super::super::work::measured();
        let (step,priced) = l.choose(&f,span,None,&Script);
        assert_eq!(priced,shared);
        assert_eq!(step.kind,shared.then_some(crate::ledger::Kind::Joint));
        assert_eq!(super::super::work::measured().unpaid,0);
    }
}
