//! Read waves and the lifetime of evidence offers.
use super::*;
use super::planner::{data,table};
use crate::plan::{Span,Step};
use crate::lattice::{Bytes,Goal,Missing,Object,Serial};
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

// D84 concerns asks. The serial driver also buys affordable D71 offers,
// so assert the required inputs separately from physical traffic.
fn only_entries_are_required(l:&Lattice) {
    let (rows,mut facts) = l.open();
    let region = Region { rows };
    assert!(matches!(l.next(&region,&mut facts,&[],&Script),Ask::Enter(_))); // names
    let Ask::Enter(scope) = l.next(&region,&mut facts,&[],&Script) else { panic!() };
    assert_eq!(scope.layout().spans().iter().map(|s|s.bytes.clone()).collect::<Vec<_>>(),[0..32]);
}

#[test]
fn a_possible_exclusion_holds_codes_even_on_a_slow_link() {
    for (latency,expected) in [(0,32),(100_000,4128)] {
        let mut l = lattice(group(vec![packed_dictionary()]),Some(lt("a",2)),&[],Wanted::All,None);
        l.sources.push(Object {name:vec![0],revision:vec![]});
        only_entries_are_required(&l);
        let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
            .with_link(scandal_next_core::Estimate { latency_ns:latency, bytes_per_s:1_000_000_000 });
        let mut reads = vec![];
        while core.turn(&mut reads).unwrap() {}
        // Stepped reports the physical components of a wave separately.
        assert_eq!(reads.iter().map(|r| r.span().len()).sum::<u64>(),expected);
        for read in reads.drain(..) {
            let len = read.span().len();
            read.take(0).complete(Ok(Bytes(vec![0;len as usize].into())),0);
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
    let trials = (0..64).filter(|_| l.choose(&l.ledger.rates.load(),&f,span.clone(),None,&mut Missing::new(&Script)).0.kind.is_some()).count();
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
    let (_,r) = agg.cover(&l.ledger.rates.load(),&l,&f,span.clone(),&mut ExecutionCtx::new(SESSION.clone()));
    assert!(l.choose(&l.ledger.rates.load(),&f,span,Some(&(agg,r)),&mut Missing::new(&Script)).0.kind.is_none());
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
    reads.pop().unwrap().take(0).complete(Ok(Bytes(vec![0;4096].into())),0);
    while core.turn(&mut reads).unwrap() {}
    reads.pop().unwrap().take(0).complete(Ok(Bytes(vec![0;32].into())),0);
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(core.next().unwrap().unwrap().rows.count(),16);
}

#[test]
fn plain_code_leaves_wait_for_the_entry_verdict() {
    let dtype = ints([1]).dtype().clone();
    let codes = Plan::array(16,dtype.clone(),Span { object:0,offset:32,len:4096 },
        |_| Ok(PrimitiveArray::from_iter((0..16).map(|i| i%2i64)).into_array()));
    let values = ColumnPlan::deferred_array(dtype,Cell::read(Span { object:0,offset:0,len:32 },
        |_| Ok(Step::Ready(PrimitiveArray::from_iter([3i64,7]).into_array(),16))));
    let dict = Arc::new(ColumnPlan::dict(Arc::new(codes),values).unwrap());
    let mut l = lattice(group(vec![dict]),Some(lt("a",5)),&[],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    // D84 holds the code ask until the verdict. With exposed delay
    // the same bytes can already have arrived as an offer.
    only_entries_are_required(&l);
    for latency_ns in [0,100_000] {
        let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
            .with_link(scandal_next_core::Estimate { latency_ns, bytes_per_s:1_000_000_000 });
        let mut reads = vec![];
        while core.turn(&mut reads).unwrap() {}
        assert_eq!(reads.iter().map(|r| r.span().len()).sum::<u64>(),if latency_ns == 0 {32} else {4128});
        for read in reads.drain(..) {
            let n = read.span().len() as usize;
            read.take(0).complete(Ok(Bytes(vec![0;n].into())),0);
        }
        while core.turn(&mut reads).unwrap() {}
        if latency_ns == 0 {
            assert_eq!(reads.len(),1);
            let codes = reads.pop().unwrap();
            assert_eq!(codes.span().bytes,32..4128);
            codes.take(0).complete(Ok(Bytes(vec![0;4096].into())),0);
            while core.turn(&mut reads).unwrap() {}
        }
        assert!(reads.is_empty());
        assert_eq!(core.next().unwrap().unwrap().rows.count(),8);
    }
}

#[test]
fn remote_suffix_uses_the_observed_missing_prefix() {
    let child = group(vec![ints([1])]);
    let dtype = child.dtype().clone();
    let root = crate::plan::Directory::lazy(dtype,3,move |i| {
        let plan = child.clone();
        let size = [200000,180000,70000][i];
        let object = i as u32;
        Cell::trailer(object,size,move |(tail,prefix)| {
            let need = size.min(90000) - tail.len() as u64;
            if need > 0 && prefix.is_none() {
                return Ok(Step::More(Span { object,offset:size.saturating_sub(90000),len:need as u32 }))
            }
            assert_eq!(prefix.map_or(0,|b| b.len() as u64),need);
            Ok(Step::Ready(plan.clone(),0))
        })
    });
    let mut l = lattice(Arc::new(root),None,&[0],Wanted::All,None);
    l.sources = (0..3).map(|i| Object { name:vec![i],revision:vec![] }).collect();
    let mut requests = vec![];
    let out = Serial { clock:&||0,pick:None,fetch:&mut |_,s| {
        requests.push(s.bytes.clone());
        Ok(Bytes(vec![0;s.len() as usize].into()))
    }}.run_by_rank(&l,1).unwrap();
    assert!(out.batches.iter().all(Result::is_ok));
    assert_eq!(requests,[134464..200000,110000..134464,90000..180000,0..70000]);
}

#[test]
fn remote_independent_segments_can_wait_in_parallel() {
    let n = crate::policy::BATCH_ROWS;
    let chunks = |at| Arc::new(Plan::concat(ints([1]).dtype().clone(),
        vec![Arc::new(data(n,at)),Arc::new(data(n,at+8192))]).unwrap());
    let mut l = lattice(group(vec![chunks(0),chunks(16384)]),Some(lt("a",1)),&[1],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
        .with_link(scandal_next_core::Estimate { latency_ns:30_000_000,bytes_per_s:1_000_000_000 });
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    assert!(reads.iter().any(|r| r.span().bytes.start == 8192),"second segment still waits");
}

#[test]
fn remote_output_bytes_can_arrive_before_cover_but_never_open() {
    for (trip,expected) in [(0,1),(100,1),(5000,2),(30_000_000,2)] {
        let output = Plan::array(8,ints([0]).dtype().clone(),Span {object:0,offset:8192,len:4096},
            |_| panic!("excluded output opened"));
        let mut l = lattice(group(vec![Arc::new(data(8,0)),Arc::new(output)]),Some(lt("a",0)),&[1],Wanted::All,None);
        l.sources.push(Object {name:vec![0],revision:vec![]});
        let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
            .with_link(scandal_next_core::Estimate { latency_ns:trip,bytes_per_s:1_000_000_000 });
        let mut reads = vec![];
        while core.turn(&mut reads).unwrap() {}
        assert_eq!(reads.len(),expected);
        reads.sort_by_key(|r| r.span().bytes.start);
        while let Some(read) = reads.pop() {
            read.take(0).complete(Ok(Bytes(vec![0;4096].into())),0);
            while core.turn(&mut reads).unwrap() {}
        }
        assert!(core.done() && core.next().is_none());
    }
}

#[test]
fn remote_groups_can_read_past_a_shared_dictionary() {
    let n = crate::policy::BATCH_ROWS;
    let codes = Arc::new(Plan::concat(ints([0]).dtype().clone(),vec![
        Arc::new(data(n,0)),Arc::new(data(n,8192))]).unwrap());
    let key = Arc::new(ColumnPlan::dict(codes,Arc::new(data(n,16384))).unwrap());
    let p = group(vec![key,Arc::new(data(2*n,24576))]);
    let req = AggRequest::top_field(p.dtype(),FieldOrdinal(1),Sum.bind(Default::default())).unwrap();
    let emit = Emit::grouped_aggregate(vec![col("a").bind(p.dtype()).unwrap()],vec![req]).unwrap();
    let scan = ScanQuery { rows:None,filter:None,emit,ordered:true,wanted:Wanted::All };
    let mut l = Lattice::new(b"group",p,scan,SESSION.clone()).unwrap();
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
        .with_link(scandal_next_core::Estimate { latency_ns:30_000_000,bytes_per_s:1_000_000_000 });
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let mut offsets = reads.iter().map(|r| r.span().bytes.start).collect::<Vec<_>>();
    offsets.sort_unstable();
    assert_eq!(offsets,[0,8192,16384,24576]);
}

#[test]
fn remote_filter_on_independent_dictionaries_can_overlap() {
    let dict = |at| {
        let codes = Plan::array(2048,ints([0]).dtype().clone(),Span {object:0,offset:at,len:4096},
            |_| Ok(PrimitiveArray::from_iter((0..2048i64).map(|i| i%16)).into_array()));
        Arc::new(ColumnPlan::dict(Arc::new(codes),Arc::new(data(16,at+4096))).unwrap())
    };
    let keys = Arc::new(Plan::concat(ints([1]).dtype().clone(),vec![dict(0),dict(8192)]).unwrap());
    let mut l = lattice(group(vec![keys,Arc::new(data(4096,16384))]),Some(lt("a",6)),&[1],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
        .with_link(scandal_next_core::Estimate { latency_ns:30_000_000,bytes_per_s:1_000_000_000 });
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let mut offsets = reads.iter().map(|r| r.span().bytes.start).collect::<Vec<_>>();
    offsets.sort_unstable();
    assert_eq!(offsets,[0,4096,8192,12288,16384]);
    for read in reads.drain(..).rev() {
        read.take(0).complete(Ok(Bytes(vec![0;4096].into())),0);
    }
    while core.turn(&mut reads).unwrap() {}
    let mut rows = 0;
    while let Some(batch) = core.next() { rows += batch.unwrap().rows.count(); }
    assert!(reads.is_empty() && core.done());
    assert_eq!(rows,2*128*6);
}

#[test]
fn remote_optional_description_cannot_fail_an_excluded_projection() {
    let child = data(8,8192).with_objects([(0,Object {name:vec![1],revision:vec![1]})]).unwrap();
    let broken = Plan::lazy(ints([0]).dtype().clone(),vec![8].into(),
        |_| Err(vortex_error::vortex_err!("unavailable child"))).unwrap();
    for out in [child,broken] {
        let mut l = lattice(group(vec![Arc::new(data(8,0)),Arc::new(out)]),Some(lt("a",0)),&[1],Wanted::All,None);
        l.sources.push(Object {name:vec![0],revision:vec![]});
        let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
            .with_link(scandal_next_core::Estimate { latency_ns:30_000_000,bytes_per_s:1_000_000_000 });
        let mut reads = vec![];
        while core.turn(&mut reads).unwrap() {}
        for read in reads.drain(..) {
            assert!(core.name(read.span().source).is_some());
            read.take(0).complete(Ok(Bytes(vec![0;4096].into())),0);
        }
        while core.turn(&mut reads).unwrap() {}
        assert!(core.done());
    }
}

#[test]
fn no_ledger_access_in_next() {
    let z = table(vec![16],&[Zone::default()]);
    let col = data(16,0).with_evidence(Evidence::zones(Cell::ready(z)));
    let mut l = lattice(group(vec![Arc::new(col)]),Some(lt("a",8)),&[],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let (rows,mut f) = l.open();
    crate::ledger::LOCKS.set(0);
    let r = Region {rows};
    for _ in 0..2 { assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_))); }
    assert_eq!(crate::ledger::LOCKS.get(),0);
}

#[test]
fn feedback_travels_with_only_the_prefix_until_close() {
    let l = lattice(group(vec![ints(0..8)]),None,&[0],Wanted::All,None);
    let (rows,mut f) = l.open();
    let goal = crate::lattice::Goal::Emit(0);
    let mut step = crate::lattice::Candidate::new(goal,0..4);
    step.under = Rows::all(0..4);
    f.end = 4;
    l.learn(&l.ledger.rates.load(),&mut f,step,(0,0),&mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let (mut left,mut right) = l.split(&Region {rows},f,4);
    let old = l.ledger.rates.load();
    assert_eq!(old.filter(goal,0).1,0.5);
    crate::ledger::LOCKS.set(0);
    l.closed(&mut right);
    assert_eq!(crate::ledger::LOCKS.get(),0);
    l.closed(&mut left);
    assert_eq!(crate::ledger::LOCKS.get(),1);
    assert_eq!(l.ledger.rates.load().filter(goal,0).1,0.1);
    assert_eq!(old.filter(goal,0).1,0.5);
}

#[test]
fn only_changed_rows_need_a_new_eligibility_check() {
    let l = lattice(group(vec![zoned()]),Some(lt("a",9)),&[],Wanted::All,None);
    let (_,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    let choose = |span| l.choose(&l.ledger.rates.load(),&f,span,None,&mut Missing::new(&Script)).0.tested;
    assert_eq!(choose(0..4),4);
    assert_eq!(choose(4..8),4);
    let before = super::super::work::measured();
    let pass = RowSet::from_range(0..2);
    f.rows.settle(0..4,Some(ConditionId(0)),&pass,&pass);
    assert_eq!(l.choose(&l.ledger.rates.load(),&f,0..4,None,&mut Missing::new(&Script)).0.tested,2);
    for _ in 0..3 { assert_eq!(l.choose(&l.ledger.rates.load(),&f,4..8,None,&mut Missing::new(&Script)).0.tested,4); }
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
        assert!(l.choose(&l.ledger.rates.load(),&f,span.clone(),None,&mut Missing::new(&Script)).1);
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
    assert!(!l.choose(&l.ledger.rates.load(),&f,span.clone(),None,&mut Missing::new(&Script)).1);
    assert_eq!(super::super::work::measured().unpaid,0);
    observe(16);
    assert!(l.choose(&l.ledger.rates.load(),&f,span,None,&mut Missing::new(&Script)).1);
}

#[test]
fn settling_a_guard_retires_it_during_prerequisite_waits() {
    let l = lattice(group(vec![ints(0..8),ints(0..8)]),Some(and(lt("a",8),lt("b",4))),&[],Wanted::All,None);
    let (span,mut f) = l.open();
    let all = RowSet::from_range(span.clone());
    f.rows.settle(span.clone(),Some(ConditionId(0)),&all,&all);
    let pending = l.choose(&l.ledger.rates.load(),&f,span.clone(),None,&mut Missing::new(&Script)).0;
    assert_eq!(pending.goal,ConditionId(1).into());
    super::super::work::measured();
    assert_eq!(l.choose(&l.ledger.rates.load(),&f,span,None,&mut Missing::new(&Script)).0.goal,pending.goal);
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
        let (step,priced) = l.choose(&l.ledger.rates.load(),&f,span,None,&mut Missing::new(&Script));
        assert_eq!(priced,shared);
        assert_eq!(step.kind,shared.then_some(crate::ledger::Kind::Joint));
        assert_eq!(super::super::work::measured().unpaid,0);
    }
}

#[test]
fn an_offer_reuses_the_quote_from_the_guard_choice() {
    // The map and the projected chunk interpret the same bytes differently.
    // The expensive map loses to the guard, but the chunk is still an offer.
    let span = Span { object:0,offset:8192,len:8192 };
    let stats = Cell::read(span, |_| unreachable!());
    let guard = data(16,0).with_evidence(Evidence::zones(stats));
    let chunk = ColumnPlan::packed(16,ints([1]).dtype().clone(),Cell::read(span, |_| unreachable!()));
    let mut l = lattice(group(vec![Arc::new(guard),Arc::new(chunk)]),Some(lt("a",8)),&[1],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
        .with_link(scandal_next_core::Estimate {latency_ns:100_000,bytes_per_s:1_000_000_000});
    super::super::work::take();
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(reads.iter().map(|r| r.span().bytes.clone()).collect::<Vec<_>>(),[0..4096,8192..16384]);
    assert_eq!(super::super::work::take().iter().map(|t| t.unpaid).sum::<usize>(),1);
}

#[test]
fn a_mixed_guard_waits_for_entries_when_codes_land_first() {
    let p = group(vec![packed_dictionary(),ints(0..16)]);
    let mut l = lattice(p,Some(or(lt("a",2),lt("b",5))),&[],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    reads.sort_by_key(|r| r.span().bytes.start);
    assert_eq!(reads.iter().map(|r| r.span().bytes.clone()).collect::<Vec<_>>(),[0..32,32..4128]);
    let codes = reads.pop().unwrap();
    let entries = reads.pop().unwrap();
    codes.take(0).complete(Ok(Bytes(vec![0;4096].into())),0);
    while core.turn(&mut reads).unwrap() {}
    assert!(reads.is_empty() && !core.done() && core.next().is_none());
    entries.take(0).complete(Ok(Bytes(vec![0;32].into())),0);
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(core.next().unwrap().unwrap().rows,Rows::all(0..5));
    assert!(reads.is_empty() && core.done() && core.next().is_none());
}

#[test]
fn projection_prices_the_extent_of_survivors_and_can_lose_the_index() {
    let dtype = ints([0]).dtype().clone();
    let page = |i: u64| Arc::new(ColumnPlan::array(10,dtype.clone(),
        Span { object:0,offset:i*1024,len:1024 },move |_| {
            Ok(PrimitiveArray::from_iter(i as i64*10..i as i64*10+10).into_array())
        }));
    let pages = Arc::new(ColumnPlan::concat(dtype.clone(),(0..4).map(page).collect()).unwrap());
    let index = Cell::read(Span { object:0,offset:4096,len:32 },move |_| Ok(Step::Ready(pages.clone(),0)));
    let second = index.clone();
    let plan = group(vec![Arc::new(data(40,0).with_refine(index).unwrap())]);
    for (rows,fail,expected) in [
        (vec![12,13,14,15],false,vec![4096..4128,1024..2048]),
        (vec![2,12,22,32],false,vec![0..4096]),
        (vec![12,13,14,15],true,vec![4096..4128,0..4096]),
    ] {
        let rows = Rows::from(RowSet::from_indices(rows).unwrap());
        let mut l = lattice(plan.clone(),None,&[0],Wanted::All,Some(rows.clone()));
        l.sources.push(Object { name:vec![0], revision:vec![] });
        let mut reads = vec![];
        let out = Serial { clock:&|| 0,pick:None,fetch:&mut |_,s| {
            reads.push(s.bytes.clone());
            if fail && s.bytes.start == 4096 { return Err(vortex_error::vortex_err!("index unavailable")) }
            Ok(Bytes(vec![0;s.len() as usize].into()))
        }}.run(&l).unwrap();
        assert_eq!(out.batches[0].as_ref().unwrap().rows,rows);
        assert_eq!(reads,expected);
    }

    // A second projection still needs the same bytes in full.
    let shared = group(vec![Arc::new(data(40,0).with_refine(second).unwrap()),Arc::new(data(40,0))]);
    let rows = Rows::from(RowSet::from_indices(vec![12,13,14,15]).unwrap());
    let mut l = lattice(shared,None,&[0,1],Wanted::All,Some(rows.clone()));
    l.sources.push(Object { name:vec![0], revision:vec![] });
    let mut reads = vec![];
    let out = Serial { clock:&|| 0,pick:None,fetch:&mut |_,s| {
        reads.push(s.bytes.clone());
        Ok(Bytes(vec![0;s.len() as usize].into()))
    }}.run(&l).unwrap();
    assert_eq!(out.batches[0].as_ref().unwrap().rows,rows);
    assert_eq!(reads,[0..4096]);
}

#[test]
fn repricing_a_projection_subscribes_to_the_missing_dictionary_size() {
    let p = group(vec![packed_dictionary(),ints(0..16)]);
    let bound = dynamic(CompareOperator::Lt,|| None,ints([1]).dtype().clone(),true,col("b"));
    let wanted = Wanted::Candidates(vec![Advice::new(bound.bind(p.dtype()).unwrap()).unwrap()]);
    let expr = vortex_expr::pack([("hit",lt("a",5))],Nullability::NonNullable).bind(p.dtype()).unwrap();
    let scan = ScanQuery { rows:None,filter:None,emit:Emit::Project(expr),ordered:true,wanted };
    let mut l = Lattice::new(b"deferred",p,scan,SESSION.clone()).unwrap();
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    reads.sort_by_key(|r| r.span().bytes.start);
    assert_eq!(reads.len(),2);
    reads.pop().unwrap().take(0).complete(Ok(Bytes(vec![0;4096].into())),0);
    while core.turn(&mut reads).unwrap() {}
    assert!(reads.len()==1 && !core.done() && core.next().is_none());
    reads.pop().unwrap().take(0).complete(Ok(Bytes(vec![0;32].into())),0);
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(core.next().unwrap().unwrap().rows,Rows::all(0..16));
    assert!(core.done() && core.next().is_none());
}

#[test]
fn parallel_groups_sample_scattered_zone_inputs_until_one_pays() {
    let n = 1 << 18;
    let groups = (0..32).map(|i| {
        let base = i*65536;
        let stats = table(vec![n],&[Zone::default()]);
        let inputs = [8192,16384].map(|offset| Span {object:0,offset:base+offset,len:32});
        let zones = Cell::read((inputs[0],inputs[1]),move |_| Ok(Step::Ready(stats.clone(),0)));
        group(vec![Arc::new(data(n,base).with_evidence(Evidence::zones(zones)))])
    }).collect::<Vec<_>>();
    let plan = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
    let mut l = lattice(plan,Some(lt("a",8)),&[],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    // Each worker plans against the same book before any group closes.
    let trials = || (0..32).filter(|&i| {
        let (_,mut f) = l.open();
        let g = f.path[0].piece(i).unwrap();
        let span = g.at.rows.clone();
        f.visit(&l,g);
        f.fields(&l,&l.fields).unwrap();
        l.choose(&l.ledger.rates.load(),&f,span,None,&mut Missing::new(&Script)).0.kind.is_some()
    }).count();
    assert!((1..8).contains(&trials()));
    l.ledger.observed((ConditionId(0).into(),0),&FieldOrdinal(0).into(),crate::ledger::Kind::ColumnZones,n,n);
    assert_eq!(trials(),32);
}

#[test]
fn a_second_conjunct_gates_output_but_not_the_first_dictionary_offer() {
    let mut l = lattice(group(vec![packed_dictionary(),Arc::new(data(16,8192)),Arc::new(data(16,16384))]),
        Some(and(lt("a",5),lt("b",8))),&[2],Wanted::All,None);
    l.ledger.filtered((ConditionId(0).into(),0),100,50,100);
    l.ledger.filtered((ConditionId(1).into(),0),100,50,100000);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0)
        .with_link(scandal_next_core::Estimate {latency_ns:100_000,bytes_per_s:1_000_000_000});
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let mut offsets = reads.iter().map(|r| r.span().bytes.start).collect::<Vec<_>>();
    offsets.sort_unstable();
    assert_eq!(offsets,[0,32]);
}

#[test]
fn a_bounded_walk_starts_at_the_selected_dictionary() {
    struct Pair;
    impl Standings for Pair {
        fn link(&self) -> scandal_next_core::Estimate { Script.link() }
        fn cost(&self, spans:&[scandal_next_core::seam::Span]) -> i128 { Script.cost(spans) }
        fn standing(&self, _:u16, _:u32) -> Option<Standing> { None }
        fn request_limit(&self) -> usize { 2 }
    }

    let plan = group(vec![Arc::new(data(16,8192)),packed_dictionary()]);
    let mut l = lattice(plan,Some(lt("b",5)),&[0],Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let (rows,mut f) = l.open();
    let r = Region {rows};
    assert!(matches!(l.next(&r,&mut f,&[],&Pair),Ask::Enter(_)));
    let Ask::Enter(scope) = l.next(&r,&mut f,&[],&Pair) else { panic!() };
    assert_eq!(scope.layout().spans().iter().map(|s| s.bytes.clone()).collect::<Vec<_>>(),[0..32]);
    let ahead = &scope.layout().ahead;
    assert_eq!(ahead.iter().map(|(s,_)| s.bytes.clone()).collect::<Vec<_>>(),[32..4128]);
}

#[test]
fn projected_advice_uses_the_key_once_and_narrows_its_peers() {
    let p = group(vec![ints(0..128), ints(200..328)]);
    let advice = Advice::new(lt("a", 3).bind(p.dtype()).unwrap()).unwrap();
    let l = lattice(p.clone(), None, &[0, 1], Wanted::Candidates(vec![advice.clone()]), None);
    // A costly lookup is still useful when the host avoids almost all probes.
    l.ledger.filtered((Goal::Advice(ConditionId(0)),0), 128, 125, 12_800);
    let (events, rows) = trace(&l, |_| {});
    assert_eq!(rows, [0, 1, 2]);
    let decodes = events.iter().filter_map(|e| match e {
        Event::Decode(field, rows) => Some((field.clone(), rows.len())),
        _ => None,
    }).collect::<Vec<_>>();
    assert_eq!(decodes, [(vec![0], 128), (vec![1], 3)]);

    let l = lattice(p, None, &[0, 1], Wanted::Candidates(vec![advice.clone()]), None);
    l.ledger.filtered((Goal::Advice(ConditionId(0)),0), 128, 3, 12_800);
    assert_eq!(trace(&l, |_| {}).1.len(), 128);

    // A cold non-projected column would add a read.
    let hidden = Plan::array(128, ints([1]).dtype().clone(), Span { object:0, offset:0, len:512 },
        |_| panic!("optional column fetched"));
    let p = group(vec![Arc::new(hidden), ints(200..328)]);
    let l = lattice(p, None, &[1], Wanted::Candidates(vec![advice]), None);
    let (events, rows) = trace(&l, |_| {});
    assert_eq!(rows.len(), 128);
    assert!(!events.iter().any(|e| matches!(e, Event::Decode(f, _) if f == &[0])));
}

#[test]
fn a_ranked_probe_cannot_split_the_only_remaining_read() {
    let p = group(vec![Arc::new(data(128,0)),ints(0..128)]);
    let advice = Advice::new(lt("a",3).bind(p.dtype()).unwrap()).unwrap();
    let mut l = lattice(p,None,&[0,1],Wanted::Candidates(vec![advice]),None);
    l.top_k(crate::scan::TopK { field:FieldOrdinal(0),descending:false,fetch:10 });
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let (span,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    let (step,_) = l.choose(&l.ledger.rates.load(),&f,span,None,&mut Missing::new(&Script));
    assert_eq!(step.goal,Goal::Advice(ConditionId(0)));
    assert_eq!(step.tested,128);
}

#[test]
fn a_decision_gathers_its_exact_inputs_once_for_all_dictionaries() {
    let work = |n:u64| {
        let leaf = |rows:u64,offset:u64,len:u32| Arc::new(Plan::array(rows,ints([1]).dtype().clone(),Span { object:0,offset,len },|_| unreachable!()));
        let chunks = (0..n).map(|i| Arc::new(ColumnPlan::dict(leaf(4096,i*100_000,8192),leaf(64,i*100_000+50_000,512)).unwrap())).collect::<Vec<_>>();
        let col = Plan::concat(ints([1]).dtype().clone(),chunks).unwrap();
        let mut l = lattice(group(vec![Arc::new(col)]),Some(lt("a",32)),&[],Wanted::All,None);
        l.sources.push(Object {name:vec![0],revision:vec![]});
        let (rows,mut f) = l.open();
        let r = Region { rows };
        super::super::work::take();
        for _ in 0..2 { assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_))); }
        let log = super::super::work::take();
        (log.iter().map(|t| t.offers).max().unwrap(),log.iter().map(|t| t.gathered).sum::<usize>())
    };
    // One test and a dictionary for each chunk. The test reads all codes
    // and all dictionaries.
    assert_eq!(work(16),(17,32));
    assert_eq!(work(64),(65,128));
}
