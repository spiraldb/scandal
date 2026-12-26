//! ClickBench Q24. The host publishes a tighter bound after taking a batch.
use super::*;
use scandal_next_core::seam::serial::Stepped;
use crate::lattice::{Bytes,Object};
use crate::plan::{Span,Step};

const GROUPS: [(u64,i64,u32,u32);8] = [
    (0,1123202,119154,283115),(30,0,451587,534972),(33,52,1210962,546607),
    (34,7,326777,419580),(78,12,254996,497683),(79,1,914976,573568),
    (80,0,296413,518096),(81,13,79801,129659),
];

fn run(deferred: bool, first: Option<i64>, map_bytes: u32) -> (Vec<u64>,Vec<u64>,u64) {
    let dtype = ints([1]).dtype().clone();
    let mut offset = u64::from(map_bytes);
    let mut spans = vec![];
    let mut plans = vec![];
    let mut zones = vec![];
    for (id,min,s,e) in GROUPS {
        let mut leaf = |n,base: i64| {
            let span = Span { object:0,offset,len:n };
            spans.push((offset,id,n));
            offset += u64::from(n);
            Arc::new(Plan::array(8,dtype.clone(),span,move |_| Ok(PrimitiveArray::from_iter(base..base+8).into_array())))
        };
        plans.push(group(vec![leaf(s,0),leaf(e,min)]));
        zones.push(Zone { min:Some(min.into()),..Default::default() });
    }
    let ends = (1..=8).map(|i| i*8).collect::<Vec<_>>();
    let table = ZoneTable::from_zones(dtype.clone(),ends.into(),&zones,&mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let map = if deferred {
        Cell::read(Span { object:0,offset:0,len:map_bytes },move |_| Ok(Step::Ready(table.clone(),0)))
    } else { Cell::ready(table) };
    let root = Plan::concat(plans[0].dtype().clone(),plans).unwrap().with_evidence(Evidence::Zones(Arc::new(move |path|
        (path == [FieldOrdinal(1)]).then(|| map.clone()))));
    let bound = Arc::new(AtomicI64::new(first.unwrap_or(-1)));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lte, move || {
        let n = read.load(Relaxed);
        (n >= 0).then(|| n.into())
    },dtype,true,col("b"));
    let advice = Advice::new(expr.bind(root.dtype()).unwrap()).unwrap();
    let mut l = lattice(Arc::new(root), Some(lt("a",4)),&[1],Wanted::Candidates(vec![advice]),None);
    l.sources.push(Object { name:b"hits".to_vec(),revision:vec![] });
    l.best_first(FieldOrdinal(1).into(),false);
    let mut core = Stepped::start(&l,|| 0).with_link(scandal_next_core::Estimate { latency_ns: 0, bytes_per_s: 1_000_000_000 }).by_rank(1);
    let (mut reads,mut batches) = (vec![],vec![]);
    while !core.done() {
        let mut issued = vec![];
        let progress = core.turn(&mut issued).unwrap();
        assert!(progress || !issued.is_empty() || core.done());
        for read in issued {
            let len = read.span().len() as usize;
            reads.push(if read.span().bytes.start == 0 {
                assert_eq!(len,map_bytes as usize);
                999
            } else {
                let i = spans.iter().position(|s| s.0 == read.span().bytes.start).unwrap();
                assert_eq!(len,spans[i].2 as usize);
                let data_reads = reads.iter().filter(|&&id| id != 999).count();
                assert_eq!(i % 2,data_reads % 2,"S must precede E in each group");
                spans[i].1
            });
            read.take(0).complete(Ok(Bytes(vec![0;len].into())), 0);
        }
        while let Some(batch) = core.next() {
            let rows = batch.unwrap().rows;
            let start = rows.as_set().bounds().unwrap().start;
            assert_eq!(rows,Rows::all(start..start+4));
            let id = GROUPS[start as usize/8].0;
            batches.push(id);
            match id {
                0 => bound.store(1123236,Relaxed),
                30 => bound.store(357,Relaxed),
                80 => bound.store(20,Relaxed),
                _ => {}
            }
        }
    }
    assert_eq!(reads.len() as u64,core.counts().reads);
    (reads,batches,core.counts().bytes)
}

#[test]
fn known() {
    crate::tests::work::ZONES.set(0);
    let (reads,batches,bytes) = run(false,None,5436);
    assert_eq!(reads,[30,30,80,80,79,79,34,34,78,78,81,81]);
    assert_eq!(batches,[30,80,79,34,78,81]);
    assert_eq!(bytes,4_998_108);
    assert_eq!(crate::tests::work::ZONES.get(),0,"rank unpacked all the claims");
}

#[test]
fn buy_after_first() {
    let (reads,batches,bytes) = run(true,None,5436);
    assert_eq!(reads,[0,0,999,30,30,80,80,79,79,34,34,78,78,81,81]);
    assert_eq!(batches,[0,30,80,79,34,78,81]);
    assert_eq!(bytes,5_405_813);
}

#[test]
fn rank_alone_never_buys_a_map() {
    let (reads,_,_) = run(true,None,10_000_000);
    assert!(!reads.contains(&999));
}

#[test]
fn a_declined_map_competes_again_under_a_tighter_bound() {
    // Too expensive for either read of group 0, affordable for group 30.
    let (reads,batches,_) = run(true,Some(2_000_000),120_000);
    assert_eq!(reads,[0,0,999,30,30,80,80,79,79,34,34,78,78,81,81]);
    assert_eq!(batches,[0,30,80,79,34,78,81]);
}

#[test]
fn descending_order_uses_resident_upper_bounds_without_a_predicate() {
    let g = group(vec![ints([1,2])]);
    let table = ZoneTable::from_zones(ints([1]).dtype().clone(),vec![2,4].into(),
        &[2i64,10].map(|v| Zone { upper: Some(crate::condition::InclusiveUpper(v.into())), ..Default::default() }),
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let map = Cell::ready(table);
    let root = Plan::concat(g.dtype().clone(),vec![g,group(vec![ints([5,10])])]).unwrap()
        .with_evidence(Evidence::Zones(Arc::new(move |_| Some(map.clone()))));
    let mut l = lattice(Arc::new(root),None,&[0],Wanted::All,None);
    l.best_first(FieldOrdinal(0).into(),true);
    let out = super::super::Serial { clock:&|| 0,pick:None,fetch:&mut |_,_| panic!() }.run_by_rank(&l,1).unwrap();
    assert_eq!(out.batches[0].as_ref().unwrap().rows,Rows::all(2..4));
}

#[test]
fn advice_without_a_filter_can_pay_for_itself_in_projection_reads() {
    let dtype = ints([1]).dtype().clone();
    let stats = ZoneTable::from_zones(dtype.clone(),vec![4].into(),
        &[Zone { min:Some(7i64.into()),..Default::default() }],&mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let map = Cell::read(Span { object:0,offset:0,len:32 },move |_| Ok(Step::Ready(stats.clone(),0)));
    let a = Plan::array(4,dtype.clone(),Span { object:0,offset:100,len:4096 },
        |_| Ok(PrimitiveArray::from_iter(7i64..11).into_array())).with_evidence(Evidence::zones(map));
    let p = group(vec![Arc::new(a)]);
    let expr = dynamic(CompareOperator::Lte,|| Some(3i64.into()),dtype,true,col("a"));
    let bound = Advice::new(expr.bind(p.dtype()).unwrap()).unwrap();
    let mut l = lattice(p,None,&[0],Wanted::Candidates(vec![bound]),None);
    l.sources.push(Object { name:b"x".to_vec(),revision:vec![] });
    let out = super::super::Serial { clock:&|| 0,pick:None,fetch:&mut |_,s| Ok(Bytes(vec![0;s.len() as usize].into())) }.run(&l).unwrap();
    assert_eq!(out.counts.bytes,32);
    assert!(out.batches.is_empty());
}

#[test]
fn resident_file_minima_rank_unopened_siblings() {
    let files = [70i64,2,41].map(|n| {
        let g = group(vec![ints(n..n+4)]);
        let table = ZoneTable::from_zones(ints([n]).dtype().clone(),vec![4].into(),
            &[Zone { min:Some(n.into()),..Default::default() }],&mut ExecutionCtx::new(SESSION.clone())).unwrap();
        let zones = Cell::zones(Cell::ready(()),move |_| Ok(table.clone()));
        Arc::new(Plan::concat(g.dtype().clone(),vec![g]).unwrap()
            .with_evidence(Evidence::Zones(Arc::new(move |_| Some(zones.clone())))))
    });
    let root = Arc::new(Plan::concat(files[0].dtype().clone(),files.into()).unwrap());
    let mut l = lattice(root,None,&[0],Wanted::All,None);
    l.best_first(FieldOrdinal(0).into(),false);
    let out = super::super::Serial { clock:&||0,pick:None,fetch:&mut |_,_| panic!() }.run_by_rank(&l,1).unwrap();
    assert_eq!(out.batches.iter().map(|b| b.as_ref().unwrap().rows.as_set().bounds().unwrap().start)
        .collect::<Vec<_>>(),[4,8,0]);
}

#[test]
fn one_advice_table_can_save_many_output_reads() {
    let dtype = ints([1]).dtype().clone();
    let stats = ZoneTable::from_zones(dtype.clone(),vec![32].into(),
        &[Zone { min:Some(7i64.into()),..Default::default() }],&mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let map = Cell::read(Span { object:0,offset:0,len:32 },move |_| Ok(Step::Ready(stats.clone(),0)));
    let pages = (0..8).map(|i| Arc::new(Plan::array(4,dtype.clone(),Span { object:0,offset:100+i*4096,len:4096 },
        |_| Ok(PrimitiveArray::from_iter(7i64..11).into_array())))).collect();
    let a = Plan::concat(dtype.clone(),pages).unwrap().with_evidence(Evidence::zones(map));
    let p = group(vec![Arc::new(a)]);
    let expr = dynamic(CompareOperator::Lte,|| Some(3i64.into()),dtype,true,col("a"));
    let bound = Advice::new(expr.bind(p.dtype()).unwrap()).unwrap();
    let mut l = lattice(p,None,&[0],Wanted::Candidates(vec![bound]),None);
    l.sources.push(Object { name:b"x".to_vec(),revision:vec![] });
    l.batch = 4;
    let mut core = Stepped::start(&l,||0).with_link(scandal_next_core::Estimate { latency_ns:100_000, bytes_per_s:1_000_000_000 });
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(reads.iter().map(|r| r.span().len()).collect::<Vec<_>>(),[32]);
}

#[test]
fn an_unasked_ranked_prefix_rechecks_the_heap_before_submitting() {
    let a = ints([7,8,9,10]);
    let dtype = a.dtype().clone();
    let pages = Arc::new(Plan::concat(dtype.clone(),vec![a,ints(0..4)]).unwrap());
    let p = group(vec![pages]);
    let bound = Arc::new(AtomicI64::new(99));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lte,move || Some(read.load(Relaxed).into()),dtype.clone(),true,col("a"));
    let advice = Advice::new(expr.bind(p.dtype()).unwrap()).unwrap();
    let mut l = lattice(p,None,&[0],Wanted::Candidates(vec![advice]),None);
    l.best_first(FieldOrdinal(0).into(),false);
    l.batch = 4;
    let (rows,mut f) = l.open();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let map = ZoneTable::from_zones(dtype,vec![4,8].into(),
        &[7i64,0].map(|v| Zone { min:Some(v.into()),..Default::default() }),&mut ctx).unwrap();
    let runs = crate::condition::Runs::map(FieldOrdinal(0).into(),0,Arc::new(map),&mut ctx);
    f.rows.learn(rows.clone(),&runs,None,&l.query.conditions,&mut ctx);
    let r = Region { rows };
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_)));
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Cut(4)));
    let (mut left,mut right) = l.split(&r,f,4);
    let goal = crate::lattice::Goal::Advice(ConditionId(0));
    let generation = l.query.conditions.get(ConditionId(0)).generation();
    let kind = crate::ledger::Kind::ColumnZones;
    left.feedback.push(crate::lattice::Sample::Evidence((goal,generation),FieldOrdinal(0).into(),kind,4,4));
    bound.store(4,Relaxed);
    assert!(matches!(l.next(&Region {rows:0..4},&mut left,&[],&Script),Ask::Close(rows,None) if rows.count()==0));
    l.closed(&mut left);
    assert_eq!(l.ledger.rates.load().expected(goal,kind),0.25,"credited a proof under the old bound");
    assert!(matches!(l.next(&Region {rows:4..8},&mut right,&[],&Script),Ask::Enter(_)));
}

#[test]
fn a_finished_prefix_releases_its_scopes_before_a_better_suffix() {
    let p = group(vec![ints([7,8,9,10,0,1,2,3])]);
    let mut l = lattice(p,None,&[0],Wanted::All,None);
    l.best_first(FieldOrdinal(0).into(),false);
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let map = ZoneTable::from_zones(ints([0]).dtype().clone(),vec![4,8].into(),
        &[7i64,0].map(|v| Zone { min:Some(v.into()),..Default::default() }),&mut ctx).unwrap();
    let runs = crate::condition::Runs::map(FieldOrdinal(0).into(),0,Arc::new(map),&mut ctx);
    let left = Region { rows:0..4 };
    let right = Region { rows:4..8 };
    for finished in [false,true] {
        let (rows,mut f) = l.open();
        f.rows.learn(rows.clone(),&runs,None,&l.query.conditions,&mut ctx);
        if finished {
            f.rows.settle(0..4,None,&RowSet::from_range(0..4),&RowSet::empty());
            f.end = 4;
            assert!(matches!(l.next(&Region {rows:rows.clone()},&mut f,&[],&Script),Ask::Cut(4)));
        }
        let (mut prefix,suffix) = l.split(&Region {rows},f,4);
        assert_eq!(l.rank(&left,&prefix) < l.rank(&right,&suffix),finished);
        if finished {
            assert!(matches!(l.next(&left,&mut prefix,&[],&Script),Ask::Close(_,None)));
        }
    }
}

#[test]
fn completed_prefixes_feed_the_heap_before_better_ranked_suffixes() {
    let dtype = ints([1]).dtype().clone();
    let values = (0..128i64).rev();
    let zones = values.clone().map(|v| Zone { min: Some(v.into()), ..Default::default() }).collect::<Vec<_>>();
    let table = ZoneTable::from_zones(dtype.clone(), (1..=128).collect::<Vec<_>>().into(),
        &zones, &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let map = Cell::ready(table);
    let plan = Arc::into_inner(group(vec![ints(values)])).unwrap()
        .with_evidence(Evidence::Zones(Arc::new(move |_| Some(map.clone()))));
    let expr = dynamic(CompareOperator::Lte, || None, dtype, true, col("a"));
    let advice = Advice::new(expr.bind(plan.dtype()).unwrap()).unwrap();
    let mut l = lattice(Arc::new(plan), None, &[0], Wanted::Candidates(vec![advice]), None);
    l.top_k(crate::scan::TopK { field: FieldOrdinal(0), descending: false, fetch: 2 });
    let out = super::super::Serial { clock: &|| 0, pick: None, fetch: &mut |_,_| unreachable!() }
        .run_by_rank(&l, 1).unwrap();
    let mut rows = vec![];
    for batch in out.batches {
        batch.unwrap().rows.as_set().visit_runs(|run| rows.extend(run));
    }
    rows.sort_unstable();
    assert_eq!(rows, (0..128).collect::<Vec<_>>());
    // With one worker the prefix should grow geometrically after the first two deliveries.
    assert!(out.counts.regions <= 8, "{} regions", out.counts.regions);
}
