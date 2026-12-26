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
    let trials = (0..64).filter(|_| l.choose(&l.ledger.rates.load(),&f,span.clone(),None,&Script).0.kind.is_some()).count();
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
    assert!(l.choose(&l.ledger.rates.load(),&f,span,Some(&(agg,r)),&Script).0.kind.is_none());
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
            read.complete(Ok(Bytes(vec![0;n].into())),0);
        }
        while core.turn(&mut reads).unwrap() {}
        if latency_ns == 0 {
            assert_eq!(reads.len(),1);
            let codes = reads.pop().unwrap();
            assert_eq!(codes.span().bytes,32..4128);
            codes.complete(Ok(Bytes(vec![0;4096].into())),0);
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
            read.complete(Ok(Bytes(vec![0;4096].into())),0);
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
        read.complete(Ok(Bytes(vec![0;4096].into())),0);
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
            read.complete(Ok(Bytes(vec![0;4096].into())),0);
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
fn projection_prices_the_extent_of_survivors_and_can_lose_the_index() {
    let dtype = ints([0]).dtype().clone();
    let page = |i: u64| Arc::new(ColumnPlan::array(10,dtype.clone(),
        Span { object:0,offset:i*1024,len:1024 },move |_| {
            Ok(PrimitiveArray::from_iter(i as i64*10..i as i64*10+10).into_array())
        }));
    let pages = Arc::new(ColumnPlan::concat(dtype.clone(),(0..4).map(page).collect()).unwrap());
    let index = Cell::read(Span { object:0,offset:4096,len:32 },move |_| Ok(Step::Ready(pages.clone(),0)));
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
}
