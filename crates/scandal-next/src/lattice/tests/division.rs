use super::*;
use scandal::{AggRequest, Emit};
use scandal_next_core::seam::{Made, Value, Work};
use std::sync::Mutex;
use std::task::Poll;
use scandal_next_core::{Bank, Config, Scan, Turned, Worker};
use crate::lattice::Engine;
use crate::policy::BATCH_ROWS;
use crate::plan::{Codec, Cuts, Opening, Run, Step};
use vortex_array::ArrayRef;
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_error::VortexResult;

fn scan(l: Lattice, workers: usize) -> Scan<Engine,Lattice> {
    Scan::open(l,Arc::new(Mutex::new(Bank::new(1<<30,16,|_| unreachable!()))),Config { workers,..Default::default() })
}

fn drain(s: &Scan<Engine,Lattice>) -> Vec<Rows> {
    let mut out = vec![];
    let mut w = Worker::new(0);
    while !s.ended() {
        match s.next(0) {
            Poll::Ready(Some(b)) => out.push(b.unwrap().rows),
            Poll::Ready(None) => break,
            Poll::Pending => assert!(matches!(s.turn(&mut w,&|| 0), Turned::Did)),
        }
    }
    out
}

#[test]
fn suffix_before_guard_and_shared_open() {
    let n = 8 * BATCH_ROWS;
    let calls = Arc::new(AtomicI64::new(0));
    let opens = calls.clone();
    let guard = Arc::new(ColumnPlan::array(n,ints([1]).dtype().clone(),Cell::ready(()),move |_| {
        opens.fetch_add(1,Relaxed);
        Ok(PrimitiveArray::from_iter(0..n as i64).into_array())
    }));
    let half = ints(0..(n/2) as i64);
    let output = Arc::new(ColumnPlan::concat(half.dtype().clone(),vec![half.clone(),half]).unwrap());
    let l = lattice(group(vec![guard,output]),Some(lt("a",n as i64-1)),&[1],Wanted::All,None);
    let s = scan(l,2);
    assert!(matches!(s.turn(&mut Worker::new(0), &|| 0),Turned::Did));
    assert_eq!(calls.load(Relaxed),0,"a cut must precede the guard");
    assert!(matches!(s.next(0),Poll::Pending));
    assert!(matches!(s.turn(&mut Worker::new(1), &|| 0),Turned::Did));
    let batches = drain(&s);
    assert_eq!(calls.load(Relaxed),1);
    assert_eq!(batches, [Rows::all(0..n/2),Rows::all(n/2..n-1)]);
}

#[test]
fn whole_open_is_shared_and_a_full_queue_keeps_long_pieces() {
    let n = 32 * BATCH_ROWS;
    for workers in [1,2] {
        let calls = Arc::new(AtomicI64::new(0));
        let opens = calls.clone();
        let col = Arc::new(ColumnPlan::array(n,ints([1]).dtype().clone(),Cell::ready(()),move |_| {
            opens.fetch_add(1,Relaxed);
            Ok(PrimitiveArray::from_iter(0..n as i64).into_array())
        }));
        let s = scan(lattice(group(vec![col]),None,&[0],Wanted::All,None),workers);
        let mut w = Worker::new(0);
        for _ in 0..64 {
            if matches!(s.turn(&mut w,&|| 0),Turned::Idle) { break }
        }
        let parts = drain(&s);
        assert_eq!(calls.load(Relaxed),1);
        assert_eq!(parts.iter().map(Selection::count).sum::<u64>(),n);
        if workers == 1 { assert_eq!(parts.len(),1); }
        else {
            assert!(parts.len()>1,"decode pieces were never offered");
            assert!(parts.iter().any(|r| r.count() > BATCH_ROWS),"cut the entire backlog");
        }
    }
}

#[test]
fn closing_a_page_releases_its_open_before_the_next_page() {
    let n = BATCH_ROWS as i64;
    let page = ints(0..n);
    let pages = Arc::new(ColumnPlan::concat(page.dtype().clone(),vec![page;4]).unwrap());
    let l = lattice(group(vec![pages]),None,&[0],Wanted::All,None);
    let bank = Arc::new(Mutex::new(Bank::new(1<<30,16,|_| unreachable!())));
    let s = Scan::open(l,bank.clone(),Config { workers:4,..Default::default() });
    let mut w = Worker::new(0);
    loop {
        assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
        if let Poll::Ready(Some(b)) = s.next(0) {
            assert_eq!(b.unwrap().rows,Rows::all(0..BATCH_ROWS));
            break
        }
    }
    assert!(!s.ended());
    assert_eq!(bank.lock().unwrap().drawn(),0,"an unrelated suffix pinned a completed page");
}

#[test]
fn the_shared_open_outlives_each_private_decode() {
    let n = 8*BATCH_ROWS;
    let l = lattice(group(vec![ints(0..n as i64)]),None,&[0],Wanted::All,None);
    let bank = Arc::new(Mutex::new(Bank::new(1<<30,16,|_| unreachable!())));
    let s = Scan::open(l,bank.clone(),Config { workers:2,..Default::default() });
    let mut w = Worker::new(0);
    loop {
        assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
        if let Poll::Ready(Some(b)) = s.next(0) {
            assert!(b.unwrap().rows.count() < n);
            break
        }
    }
    assert_eq!(bank.lock().unwrap().drawn(),n as usize*8,"only the opened array is shared");
    drain(&s);
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[test]
fn a_codec_split_must_repay_the_extra_kernel_run() {
    let n = 2 * BATCH_ROWS;
    let l = lattice(group(vec![ints(0..n as i64)]),None,&[0],Wanted::All,None);
    let s = scan(l,4);
    assert_eq!(drain(&s),[Rows::all(0..n)]);
}

#[test]
fn a_made_description_does_not_serialize_its_children() {
    let n = 8 * BATCH_ROWS;
    let data = group(vec![ints(0..n as i64)]);
    let plan = Arc::new(Plan::unopened(n,data.dtype().clone(),Cell::ready(data)));
    let s = scan(lattice(plan,None,&[0],Wanted::All,None),2);
    assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did));
    assert_eq!(s.recipes(),1,"the description alone enables a cut");
    assert!(matches!(s.next(0),Poll::Pending));
    let batches = drain(&s);
    assert!(batches.len()>1);
    assert_eq!(batches.iter().map(Selection::count).sum::<u64>(),n);
}

#[test]
fn seek_a_common_live_boundary_beyond_the_nearest_pages() {
    let page = |len:u64| ints(0..(len*BATCH_ROWS) as i64);
    let columns = [[2,2,4],[2,3,3]].map(|lengths| {
        Arc::new(ColumnPlan::concat(ints([0]).dtype().clone(),lengths.map(page).into()).unwrap())
    });
    let l = lattice(group(columns.into()),Some(lt("a",i64::MAX)),&[0,1],Wanted::All,None);
    let s = scan(l,2);
    assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did));
    assert_eq!(s.recipes(),0,"both outputs end at the second run");
    assert_eq!(drain(&s)[0],Rows::all(0..2*BATCH_ROWS));
}

#[test]
fn a_fresh_peer_already_has_a_turn() {
    let n = 32*BATCH_ROWS;
    let s = scan(lattice(group(vec![ints(0..n as i64)]),None,&[0],Wanted::All,None),2);
    let mut w = Worker::new(0);
    for _ in 0..2 {
        assert!(matches!(s.turn(&mut w,&||0),Turned::Did));
    }
    assert!(s.recipes() > 0,"a queued sibling fills the other turn");
    let parts = drain(&s);
    assert_eq!(parts[0].count(),n/2);
    assert_eq!(parts.iter().map(Selection::count).sum::<u64>(),n);
}

#[test]
fn each_piece_interprets_only_its_own_zones() {
    let page = ints(0..BATCH_ROWS as i64);
    let ends = (1..=8).map(|i| i*BATCH_ROWS).collect::<Vec<_>>();
    let zones = vec![Zone { min:Some(0i64.into()),..Zone::default() };8];
    let table = ZoneTable::from_zones(page.dtype().clone(),ends.into(),&zones,
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let plan = ColumnPlan::concat(page.dtype().clone(),vec![page;8]).unwrap()
        .with_evidence(Evidence::zones(Cell::ready(table)));
    let l = lattice(group(vec![Arc::new(plan)]),Some(lt("a",0)),&[0],Wanted::All,None);
    let s = scan(l,8);
    crate::tests::work::ZONES.set(0);
    crate::condition::ZONE_TRIALS.set(0);
    let mut w = Worker::new(0);
    while !s.ended() {
        assert!(!matches!(s.turn(&mut w,&||0),Turned::Idle));
        assert!(!matches!(s.next(0),Poll::Ready(Some(_))));
    }
    assert_eq!(crate::condition::ZONE_TRIALS.get(),1,"replayed table for another piece");
    assert_eq!(crate::tests::work::ZONES.get(),0);
}

#[test]
fn a_second_division_does_not_copy_fixed_columns() {
    let n = 32*BATCH_ROWS;
    let a = ints(0..n as i64);
    let l = lattice(group(vec![a.clone(),a]),None,&[0,1],Wanted::All,None);
    let (rows,mut f) = l.open();
    let region = Region { rows };
    let Ask::Divide(at) = l.next(&region,&mut f,&[],&Starved) else { panic!() };
    let (left,mut right) = l.split(&region,f,at);
    assert!(matches!(l.next(&Region { rows:at..n },&mut right,&[],&Starved),Ask::Divide(_)));
    assert!(std::ptr::eq(left.path[0].column(0),right.path[0].column(0)));
    assert!(Arc::ptr_eq(&left.sources,&right.sources));
}

#[test]
fn an_aligned_end_beats_a_nearer_crossing_even_without_a_guard() {
    let columns = [[3,3,6],[3,4,5]].map(|runs| {
        let pages = runs.map(|n| ints(0..(n*BATCH_ROWS) as i64));
        Arc::new(ColumnPlan::concat(pages[0].dtype().clone(),pages.into()).unwrap())
    });
    let l = lattice(group(columns.into()),None,&[0,1],Wanted::All,None);
    let (rows,mut facts) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut facts,&[],&Starved),Ask::Divide(at) if at==3*BATCH_ROWS));
}

struct Starved;

impl Standings for Starved {
    fn pressure(&self) -> usize { 31 }
    fn division_cost(&self) -> Option<u64> { Some(1000) }
    fn link(&self) -> scandal_next_core::Estimate { Script.link() }
    fn cost(&self, spans:&[scandal_next_core::seam::Span]) -> i128 { Script.cost(spans) }
    fn standing(&self, at:u16, slot:u32) -> Option<Standing> { Script.standing(at,slot) }
}

#[test]
fn idle_workers_cannot_pay_for_a_short_or_cheap_interior_cut() {
    for (runs,ns) in [(4,0),(4,40_000_000),(32,1000)] {
        let n = runs*BATCH_ROWS;
        let l = lattice(group(vec![ints(0..n as i64)]),None,&[0],Wanted::All,None);
        l.ledger.filtered((crate::lattice::Goal::Emit(0),0),n,0,ns);
        let (rows,mut facts) = l.open();
        assert!(!matches!(l.next(&Region { rows },&mut facts,&[],&Starved),Ask::Divide(_)),"{runs}");
    }
}

#[test]
fn a_large_fixed_recipe_cost_cannot_be_charged_as_divisible_work() {
    let n = 32*BATCH_ROWS;
    let l = lattice(group(vec![ints(0..n as i64)]),None,&[0],Wanted::All,None);
    for rows in [n/2,n] {
        l.ledger.filtered((crate::lattice::Goal::Emit(0),0),rows,0,4_000_000+rows);
    }
    let (rows,mut facts) = l.open();
    assert!(!matches!(l.next(&Region { rows },&mut facts,&[],&Starved),Ask::Divide(_)));
}

#[test]
fn independent_groups_supply_turns_without_pressure_divisions() {
    let field = ints(0..BATCH_ROWS as i64);
    let g = group(vec![field]);
    let root = Arc::new(Plan::concat(g.dtype().clone(),vec![g;128]).unwrap());
    let l = lattice(root,None,&[0],Wanted::All,None);
    let (rows,mut facts) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut facts,&[],&Starved),Ask::Cut(BATCH_ROWS)));
}

#[test]
fn a_single_proof_can_remove_all_the_proposed_pieces() {
    let page = ints(0..BATCH_ROWS as i64);
    let n = 16*BATCH_ROWS;
    let table = ZoneTable::from_zones(page.dtype().clone(),vec![n].into(),
        &[Zone { min:Some(0i64.into()),..Zone::default() }],&mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let column = ColumnPlan::concat(page.dtype().clone(),vec![page;16]).unwrap()
        .with_evidence(Evidence::zones(Cell::ready(table)));
    let l = lattice(group(vec![Arc::new(column)]),Some(lt("a",0)),&[0],Wanted::All,None);
    let s = scan(l,32);
    assert!(matches!(s.turn(&mut Worker::new(0),&||0),Turned::Did));
    assert!(s.ended(),"a winning proof was deferred behind a cut");
}

#[test]
fn an_unresolved_predicate_also_pays_its_setup_again() {
    let n = 16*BATCH_ROWS;
    let page = ints(0..n as i64);
    let col = Arc::new(ColumnPlan::concat(page.dtype().clone(),vec![page;2]).unwrap());
    let l = lattice(group(vec![col]),Some(lt("a",2)),&[0],Wanted::All,None);
    for rows in [n/2,n] {
        l.ledger.filtered((crate::lattice::Goal::Test(ConditionId(0)),0),rows,0,10_000_000+rows);
    }
    let (rows,mut facts) = l.open();
    assert!(!matches!(l.next(&Region { rows },&mut facts,&[],&Starved),Ask::Divide(_)));
}

#[test]
fn a_first_batch_can_set_the_bound_before_speculative_cuts() {
    let page = ints(0..BATCH_ROWS as i64);
    let expr = dynamic(CompareOperator::Lte,|| None,page.dtype().clone(),true,col("a"));
    let col = Arc::new(ColumnPlan::concat(page.dtype().clone(),vec![page;32]).unwrap());
    let root = group(vec![col]);
    let advice = Advice::new(expr.bind(root.dtype()).unwrap()).unwrap();
    let l = lattice(root,None,&[0],Wanted::Candidates(vec![advice]),None);
    let (rows,mut facts) = l.open();
    assert!(!matches!(l.next(&Region { rows },&mut facts,&[],&Starved),Ask::Divide(_)));
}

#[test]
fn an_ordered_wave_starts_with_neighboring_chunks() {
    let page = ints(0..(2*BATCH_ROWS) as i64);
    let col = Arc::new(ColumnPlan::concat(page.dtype().clone(),vec![page;128]).unwrap());
    let l = lattice(group(vec![col]),None,&[0],Wanted::All,None);
    let (rows,mut facts) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut facts,&[],&Starved),Ask::Divide(at) if at==2*BATCH_ROWS));
}

#[test]
fn a_footer_proof_can_follow_an_ordinary_group_cut() {
    let page = ints(0..BATCH_ROWS as i64);
    let ends = (1..=16).map(|i| i*BATCH_ROWS).collect::<Vec<_>>();
    let table = ZoneTable::from_zones(page.dtype().clone(),ends.into(),&vec![Zone::default();16],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let g = group(vec![page]);
    let zones = Cell::zones(Cell::ready(()),move |_| Ok(table.clone()));
    let root = Plan::concat(g.dtype().clone(),vec![g;16]).unwrap()
        .with_evidence(Evidence::Zones(Arc::new(move |_| Some(zones.clone()))));
    let mut l = lattice(Arc::new(root),None,&[0],Wanted::All,None);
    l.best_first(FieldOrdinal(0).into(),false);
    let (rows,mut facts) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut facts,&[],&Starved),Ask::Cut(BATCH_ROWS)));
}

#[test]
fn a_cold_pack_leaves_credit_for_the_first_wave_of_values() {
    let n = 1024;
    let groups = (0..16).map(|i| {
        let bytes = crate::plan::Span {object:0, offset:i*8192,len:32};
        let col = ColumnPlan::array(n,ints([1]).dtype().clone(),bytes,
            move |_| Ok(PrimitiveArray::from_iter(0..n as i64).into_array()));
        group(vec![Arc::new(col)])
    }).collect::<Vec<_>>();
    let root = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
    let mut l = lattice(root,None,&[0],Wanted::All,None);
    l.sources.push(crate::lattice::Object {name:vec![0],revision:vec![]});
    let flights = Arc::new(Mutex::new(vec![]));
    let held = flights.clone();
    let bank = Bank::new(n as usize*8*3,32,move |batch| held.lock().unwrap().extend(batch));
    let s = Scan::open(l,Arc::new(Mutex::new(bank)),Config {workers:8,..Default::default()});
    let mut w = Worker::new(0);
    while matches!(s.turn(&mut w,&||0),Turned::Did) {}
    let reads = flights.lock().unwrap().len();
    assert!((1..=3).contains(&reads),"{reads} regions before any decode had closed");
}

#[test]
fn ranked_feedback_does_not_fill_the_device_before_the_first_bound() {
    let dtype = ints([0]).dtype().clone();
    let groups = (0..32).map(|i| {
        let a = Plan::array(4,dtype.clone(),crate::plan::Span {object:0,offset:i*8192,len:4096},
            |_| Ok(PrimitiveArray::from_iter(0i64..4).into_array()));
        group(vec![Arc::new(a)])
    }).collect::<Vec<_>>();
    let plan = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
    let expr = dynamic(CompareOperator::Lte,|| None,dtype,true,col("a"));
    let bound = Advice::new(expr.bind(plan.dtype()).unwrap()).unwrap();
    let mut l = lattice(plan,None,&[0],Wanted::Candidates(vec![bound]),None);
    l.best_first(FieldOrdinal(0).into(),false);
    l.sources.push(crate::lattice::Object {name:vec![0],revision:vec![]});
    let reads = Arc::new(Mutex::new(vec![]));
    let held = reads.clone();
    let bank = Bank::new(1<<30,64,move |batch| held.lock().unwrap().extend(batch));
    let s = Scan::open(l,Arc::new(Mutex::new(bank)),Config {workers:4,ordered:false,..Default::default()});
    let mut w = Worker::new(0);
    while matches!(s.turn(&mut w,&||0),Turned::Did) {}
    assert_eq!(reads.lock().unwrap().len(),4);
}

struct Encoded(AtomicI64);
impl Codec for Encoded {
    type Inputs = Cell<()>;
    type Opened = u32;
    fn dtype(&self) -> DType { ints([1]).dtype().clone() }
    fn open(&self, n:u32, _:Arc<()>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready(n, 16 << 20))
    }
    fn decode(&self, run:Run<'_,u32>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let page = run.iter().next().unwrap();
        assert_eq!(page.rows,0..u64::from(*page.opened));
        self.0.fetch_add(1,Relaxed);
        Ok(PrimitiveArray::from_iter(0..i64::from(*page.opened)).into_array())
    }
}

#[test]
fn a_shallow_pack_carries_the_decoded_columns_charge_through_handoff() {
    let n = BATCH_ROWS;
    let codec = Arc::new(Encoded(AtomicI64::new(0)));
    let col = Arc::new(ColumnPlan::leaf(n,codec.leaf(n as u32,Cell::ready(()))));
    let l = lattice(group(vec![col;2]),None,&[0,1],Wanted::All,None);
    let bytes = n as usize * 16;
    let bank = Arc::new(Mutex::new(Bank::new(bytes,1,|_| unreachable!())));
    let s = Scan::open(l,bank.clone(),Config::default());
    let mut worker = Worker::new(0);
    while matches!(s.turn(&mut worker,&||0),Turned::Did) {}
    assert_eq!(bank.lock().unwrap().drawn(),bytes);
    assert_eq!(s.peak_drawn(),bytes as u64);
    assert_eq!(drain(&s),[Rows::all(0..n)]);
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[test]
fn one_physical_page_per_field_has_no_interior_page_end() {
    let n = 4*BATCH_ROWS;
    let codec = Arc::new(Encoded(AtomicI64::new(0)));
    let col = Arc::new(ColumnPlan::leaf(n,codec.leaf(n as u32,Cell::ready(()))));
    let l = lattice(group(vec![col;2]),None,&[0,1],Wanted::All,None);
    let bank = Arc::new(Mutex::new(Bank::new(BATCH_ROWS as usize*16,1,|_| unreachable!())));
    let s = Scan::open(l,bank,Config::default());
    assert_eq!(drain(&s),[Rows::all(0..n)]);
    assert_eq!(s.recipes(),3,"only two resident page decodes and their pack");
}

#[test]
fn crossing_an_encoded_page_decodes_it_once_without_retaining_the_open() {
    let n = 4*BATCH_ROWS;
    let codec = Arc::new(Encoded(AtomicI64::new(0)));
    let col = Arc::new(ColumnPlan::leaf(n,codec.leaf(n as u32,Cell::ready(()))));
    let other = ints(0..BATCH_ROWS as i64);
    let pages = Arc::new(ColumnPlan::concat(other.dtype().clone(),vec![other;4]).unwrap());
    let l = lattice(group(vec![col,pages]),None,&[0,1],Wanted::All,None);
    let bank = Arc::new(Mutex::new(Bank::new(BATCH_ROWS as usize*16,1,|_| unreachable!())));
    let s = Scan::open(l,bank.clone(),Config::default());
    let mut parts = Vec::new();
    let mut worker = Worker::new(0);
    while !s.ended() {
        s.turn(&mut worker,&||0);
        if let Poll::Ready(Some(batch)) = s.next(0) {
            parts.push(batch.unwrap().rows);
            assert!(bank.lock().unwrap().drawn() < 16 << 20);
        }
    }
    assert_eq!(codec.0.load(Relaxed),1);
    assert_eq!(parts.len(),4);
}

#[test]
fn packed_pages_choose_the_cut_before_opening_crossing_values() {
    let n = 4 * BATCH_ROWS;
    let opens = Arc::new(AtomicI64::new(0));
    let columns = [vec![1,1,1,1],vec![4],vec![2,2]].map(|lengths| {
        let known = lengths.len() == 1;
        let pages = lengths.into_iter().map(|len| {
            let rows = len * BATCH_ROWS;
            let calls = opens.clone();
            Arc::new(ColumnPlan::array(rows,ints([1]).dtype().clone(),Cell::ready(()),move |_| {
                calls.fetch_add(1,Relaxed);
                Ok(PrimitiveArray::from_iter(0..rows as i64).into_array())
            }))
        }).collect();
        let dtype = ints([1]).dtype().clone();
        let plan = ColumnPlan::concat(dtype.clone(),pages).unwrap();
        if known { return Arc::new(plan) }
        Arc::new(ColumnPlan::packed(n,dtype,Cell::ready(Arc::new(plan))))
    });
    let l = lattice(group(columns.into()),None,&[0,1,2],Wanted::All,None);
    let bank = Arc::new(Mutex::new(Bank::new(BATCH_ROWS as usize*24,1,|_| unreachable!())));
    let scan = Scan::open(l,bank.clone(),Config::default());
    scan.turn(&mut Worker::new(0),&||0);
    assert_eq!(opens.load(Relaxed),0,"header walk committed full decodes");
    let batches = drain(&scan);
    assert_eq!(opens.load(Relaxed),7);
    assert_eq!(batches,(0..4).map(|i| Rows::all(i*BATCH_ROWS..(i+1)*BATCH_ROWS)).collect::<Vec<_>>());
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[test]
fn remote_ranked_metadata_cannot_produce_a_bound() {
    let child = group(vec![ints(0..4)]);
    let root = crate::plan::Directory::lazy(child.dtype().clone(),20,move |i| {
        let plan = child.clone();
        Cell::read(crate::plan::Span {object:i as u32,offset:0,len:8},
            move |_| Ok(crate::plan::Step::Ready(plan.clone(),0)))
    });
    let expr = dynamic(CompareOperator::Lte,|| None,ints([0]).dtype().clone(),true,col("a"));
    let bound = Advice::new(expr.bind(root.dtype()).unwrap()).unwrap();
    let mut l = lattice(Arc::new(root),None,&[0],Wanted::Candidates(vec![bound]),None);
    l.best_first(FieldOrdinal(0).into(),false);
    l.sources = (0..20).map(|i| crate::lattice::Object {name:vec![i],revision:vec![]}).collect();
    let reads = Arc::new(Mutex::new(vec![]));
    let held = reads.clone();
    let bank = Bank::new(1<<30,64,move |batch| held.lock().unwrap().extend(batch));
    let s = Scan::open(l,Arc::new(Mutex::new(bank)),Config { workers:4,ordered:false,..Default::default() });
    let mut w = Worker::new(0);
    while matches!(s.turn(&mut w,&||0),Turned::Did) {}
    assert_eq!(reads.lock().unwrap().len(),20);
}

#[test]
fn wide_output_is_bounded_even_without_a_spare_worker() {
    let n = 4*BATCH_ROWS;
    let opens = Arc::new(AtomicI64::new(0));
    let columns = (0..3).map(|_| {
        let calls = opens.clone();
        Arc::new(ColumnPlan::array(n,ints([1]).dtype().clone(),Cell::ready(()),move |_| {
            calls.fetch_add(1,Relaxed);
            Ok(PrimitiveArray::from_iter(0..n as i64).into_array())
        }))
    }).collect();
    let l = lattice(group(columns),None,&[0,1,2],Wanted::All,None);
    let bank = Arc::new(Mutex::new(Bank::new(BATCH_ROWS as usize*3*8,1,|_| unreachable!())));
    let s = Scan::open(l,bank.clone(),Config::default());
    let parts = drain(&s);
    assert_eq!(opens.load(Relaxed),3,"one shared opening per crossing leaf");
    assert_eq!(parts.iter().map(Selection::count).sum::<u64>(),n);
    assert!(parts.iter().all(|p| p.count() <= BATCH_ROWS),"oversized output");
    assert_eq!(bank.lock().unwrap().drawn(),0);
}

#[test]
fn a_starved_suffix_supplies_more_than_one_adjacent_explorer() {
    let (at,end) = suffix_cut(&Starved);
    assert!(end > at+BATCH_ROWS,"only one worker can explore the remainder");
    assert!(end <= at+Starved.pressure() as u64*BATCH_ROWS,"skipped the next wave");
}

#[test]
fn an_explorer_cannot_skip_a_workers_worth_of_output() {
    struct Tight;
    impl Standings for Tight {
        fn pressure(&self) -> usize { Starved.pressure() }
        fn worker_bytes(&self) -> usize { BATCH_ROWS as usize*8 }
        fn link(&self) -> scandal_next_core::Estimate { Script.link() }
        fn cost(&self, spans:&[scandal_next_core::seam::Span]) -> i128 { Script.cost(spans) }
        fn standing(&self, at:u16, slot:u32) -> Option<Standing> { Script.standing(at,slot) }
    }
    let (at,end) = suffix_cut(&Tight);
    assert_eq!(end,at+BATCH_ROWS);
}

fn suffix_cut(prices:&dyn Standings) -> (u64,u64) {
    let g = group(vec![ints(0..BATCH_ROWS as i64)]);
    let root = Arc::new(Plan::concat(g.dtype().clone(),vec![g;128]).unwrap());
    let l = lattice(root,None,&[0],Wanted::All,None);
    let (rows,mut facts) = l.open();
    let root = Region { rows };
    let Ask::Cut(at) = l.next(&root,&mut facts,&[],prices) else { panic!() };
    let (_,mut suffix) = l.split(&root,facts,at);
    let rest = Region { rows:at..root.rows.end };
    let Ask::Cut(end) = l.next(&rest,&mut suffix,&[],prices) else { panic!() };
    (at,end)
}

#[test]
fn without_pressure_a_group_keeps_its_pages_together() {
    let page = ints(0..BATCH_ROWS as i64);
    let pages = Arc::new(ColumnPlan::concat(page.dtype().clone(),vec![page;4]).unwrap());
    let p = group(vec![pages]);
    let s = scan(lattice(p.clone(),None,&[0],Wanted::All,None),1);
    assert_eq!(drain(&s),[Rows::all(0..4*BATCH_ROWS)]);
    let mut capped = lattice(p,None,&[0],Wanted::All,None);
    capped.batch = BATCH_ROWS;
    assert_eq!(drain(&scan(capped,1)).len(),4);
}

#[test]
fn fewer_crossings_matter_more_than_distance_to_half() {
    let cols = [[4,4,12],[4,7,9],[10,2,8]].map(|lengths| {
        let pages = lengths.map(|n| ints(0..(n*BATCH_ROWS) as i64));
        Arc::new(ColumnPlan::concat(pages[0].dtype().clone(),pages.into()).unwrap())
    });
    let l = lattice(group(cols.into()),None,&[0,1,2],Wanted::All,None);
    let (rows,mut f) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut f,&[],&Starved),Ask::Divide(at) if at==4*BATCH_ROWS));
}

#[test]
fn a_complete_run_can_overlap_transfer_even_when_prior_work_covers_latency() {
    let n = 2*BATCH_ROWS;
    for (bytes,expected,prices) in [(4096,4*n,&Script as &dyn Standings),(400_000,n,&Script),(400_000,n,&Covered)] {
        let pages = (0..4).map(|i| {
            let input = crate::plan::Span { object:0,offset:i*u64::from(bytes),len:bytes };
            Arc::new(ColumnPlan::array(n,ints([1]).dtype().clone(),input,move |_|
                Ok(PrimitiveArray::from_iter(0..n as i64).into_array())))
        }).collect();
        let col = Arc::new(Plan::concat(ints([1]).dtype().clone(),pages).unwrap());
        let mut l = lattice(group(vec![col]),None,&[0],Wanted::All,None);
        l.sources.push(crate::lattice::Object { name:vec![0],revision:vec![] });
        let (rows,mut f) = l.open();
        let r = Region { rows };
        assert!(matches!(l.next(&r,&mut f,&[],prices),Ask::Enter(_)));
        assert!(matches!(l.next(&r,&mut f,&[],prices),Ask::Enter(_)));
        assert_eq!(f.end,expected);
    }
}

#[test]
fn one_selected_row_still_pays_for_a_whole_page() {
    let codec = Arc::new(Encoded(AtomicI64::new(0)));
    let page = Arc::new(ColumnPlan::leaf(1024,codec.leaf(1024,Cell::ready(()))));
    let l = lattice(group(vec![page,ints(0..1024)]),Some(and(lt("a",1),lt("b",1))),&[],Wanted::All,None);
    let (span,mut facts) = l.open();
    facts.fields(&l,&l.fields).unwrap();
    facts.rows.keep(&RowSet::from_range(0..1));
    let (choice,_) = l.choose(&l.ledger.rates.load(),&facts,span,None,&Script);
    assert_eq!(choice.goal,ConditionId(1).into());
}

#[test]
fn partial_rejection_cannot_discount_a_later_whole_decode() {
    let codec = Arc::new(Encoded(AtomicI64::new(0)));
    let page = Arc::new(ColumnPlan::leaf(1024,codec.leaf(1024,Cell::ready(()))));
    let l = lattice(group(vec![ints(0..1024),page]),Some(and(lt("a",512),lt("b",512))),&[],Wanted::All,None);
    let (span,mut facts) = l.open();
    facts.fields(&l,&l.fields).unwrap();
    // Equal dense costs. Only 'a' gets cheaper as a second guard.
    let (choice,_) = l.choose(&l.ledger.rates.load(),&facts,span,None,&Script);
    assert_eq!(choice.goal,ConditionId(1).into());
}

struct Framed([u64;2]);

impl Codec for Framed {
    type Inputs = Cell<()>;
    type Opened = ();
    fn dtype(&self) -> DType { ints([1]).dtype().clone() }
    fn cuts(&self,_:u32,_:Option<&()>) -> crate::plan::Cuts {
        crate::plan::Cuts::At(self.0.map(|n| n*BATCH_ROWS).into())
    }
    fn open(&self,_:u32,_:Arc<()>) -> VortexResult<Opening<Self>> { unreachable!() }
    fn decode(&self,_:Run<'_,()>,_:&mut ExecutionCtx) -> VortexResult<ArrayRef> { unreachable!() }
}

#[test]
fn crossing_chunks_use_the_nearest_shared_frame_end() {
    let n = 16*BATCH_ROWS;
    let cols = [[5,10],[7,10]].map(|ends| {
        let leaf = Arc::new(ColumnPlan::leaf(n,Arc::new(Framed(ends)).leaf(0,Cell::ready(()))));
        Arc::new(ColumnPlan::concat(leaf.dtype().clone(),vec![leaf]).unwrap())
    });
    let l = lattice(group(cols.into()),None,&[0,1],Wanted::All,None);
    let (rows,mut f) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut f,&[],&Starved),Ask::Divide(at) if at == 10*BATCH_ROWS));
}

struct Covered;
impl Standings for Covered {
    fn link(&self) -> scandal_next_core::Estimate {
        scandal_next_core::Estimate { latency_ns:0,..Script.link() }
    }
    fn cost(&self, spans:&[scandal_next_core::seam::Span]) -> i128 { Script.cost(spans) }
    fn standing(&self, at:u16, slot:u32) -> Option<Standing> { Script.standing(at,slot) }
}

#[test]
fn one_whole_column_does_not_serialize_its_peers() {
    let n = 32*BATCH_ROWS;
    let codec = Arc::new(Encoded(AtomicI64::new(0)));
    let col = Arc::new(ColumnPlan::leaf(n,codec.leaf(n as u32,Cell::ready(()))));
    let peer = ints(0..n as i64);
    let l = lattice(group(vec![col,peer.clone(),peer]),None,&[0,1,2],Wanted::All,None);
    let parts = drain(&scan(l,8));
    assert_eq!(parts.iter().map(Selection::count).sum::<u64>(),n);
    assert!(parts.len()>1);
    assert_eq!(codec.0.load(Relaxed),1);
}

#[test]
fn a_partial_flight_stays_together_on_a_long_link() {
    let n = 2*BATCH_ROWS;
    let pages = (0..4).map(|i| {
        let input = crate::plan::Span { object:0,offset:i*400_000,len:400_000 };
        Arc::new(ColumnPlan::array(n,ints([1]).dtype().clone(),input,move |_|
            Ok(PrimitiveArray::from_iter(0..n as i64).into_array())))
    }).collect();
    let col = Arc::new(Plan::concat(ints([1]).dtype().clone(),pages).unwrap());
    for learned in [false,true] {
        let mut l = lattice(group(vec![col.clone()]),None,&[0],Wanted::All,None);
        l.sources.push(crate::lattice::Object { name:vec![0],revision:vec![] });
        let (tx,rx) = std::sync::mpsc::channel();
        let bank = Arc::new(Mutex::new(Bank::new(1<<30,64,move |reads| tx.send(reads).unwrap())));
        let link = Arc::new(scandal_next_core::Link::new(scandal_next_core::Estimate {
            latency_ns:if learned { 10_000 } else { 30_000_000 }, bytes_per_s:2_000_000_000,
        }));
        if learned {
            for i in 0..4 {
                let start = i*40_000_000;
                link.land(1<<20,start,start,start+30_500_000);
            }
        }
        let s = Scan::open(l,bank,Config {link,..Default::default()});
        let mut w = Worker::new(0);
        while matches!(s.turn(&mut w,&||0),Turned::Did) {}
        let bytes = rx.try_iter().flatten().map(|r| r.span().len()).collect::<Vec<_>>();
        assert_eq!(bytes,[1_600_000]);
    }
}

#[derive(Default)]
struct Hidden([AtomicI64;4]);

impl Codec for Hidden {
    type Inputs = Cell<(u64,u64)>;
    type Opened = (usize,u64,u64);
    fn dtype(&self) -> DType { ints([1]).dtype().clone() }
    fn cuts(&self,_:u32,opened:Option<&Self::Opened>) -> Cuts {
        if opened.is_some() { Cuts::Whole } else { Cuts::Unknown }
    }
    fn open(&self,part:u32,rows:Arc<(u64,u64)>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready((part as usize,rows.0,rows.1),0))
    }
    fn decode(&self,run:Run<'_,Self::Opened>,_:&mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let mut values = vec![];
        for page in run.iter() {
            let &(i,start,len) = page.opened;
            assert_eq!(page.rows,0..len);
            assert_eq!(self.0[i].fetch_add(1,Relaxed),0,"repeated decode of page {i}");
            values.extend(start as i64..(start+len) as i64);
        }
        Ok(PrimitiveArray::from_iter(values).into_array())
    }
}

#[test]
fn an_early_cut_shares_a_whole_page_across_misaligned_runs() {
    let codec = Arc::new(Hidden::default());
    let column = |i,n| {
        let pages = [n,32-n].into_iter().enumerate().map(|(j,len)| {
            let rows = len * BATCH_ROWS;
            Arc::new(ColumnPlan::leaf(rows,codec.leaf(i+j as u32,Cell::ready((j as u64*n*BATCH_ROWS,rows)))))
        }).collect();
        Arc::new(ColumnPlan::concat(codec.dtype(),pages).unwrap())
    };
    let l = lattice(group(vec![column(0,16),column(2,12)]),None,&[0,1],Wanted::All,None);
    let (rows,mut f) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut f,&[],&Starved),Ask::Divide(at) if at == 16*BATCH_ROWS));
    let s = scan(l,8);
    let mut worker = Worker::new(0);
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut next = 0;
    let mut batches = 0;
    loop {
        match s.next(0) {
            Poll::Ready(Some(batch)) => {
                let batch = batch.unwrap();
                let data = batch.value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx).unwrap();
                for field in 0..2 {
                    for i in [0,data.len()-1] {
                        let value = data.unmasked_field(field).execute_scalar(i,&mut ctx).unwrap();
                        assert_eq!(value.as_primitive().as_::<i64>().unwrap(),next+i as i64);
                    }
                }
                next += data.len() as i64;
                batches += 1;
            }
            Poll::Ready(None) => break,
            Poll::Pending => assert!(matches!(s.turn(&mut worker,&|| 0),Turned::Did)),
        }
    }
    assert!(batches > 1);
    assert_eq!(next,32*BATCH_ROWS as i64);
    assert!(codec.0.iter().all(|calls| calls.load(Relaxed) == 1));
}

struct Late;

impl Codec for Late {
    type Inputs = Cell<()>;
    type Opened = ();
    fn dtype(&self) -> DType { ints([1]).dtype().clone() }
    fn cuts(&self,_:u32,opened:Option<&()>) -> Cuts {
        if opened.is_some() { Cuts::Anywhere } else { Cuts::Unknown }
    }
    fn open(&self,_:u32,_:Arc<()>) -> VortexResult<Opening<Self>> {
        Ok(Step::Ready((),0))
    }
    fn decode(&self,run:Run<'_,()>,_:&mut ExecutionCtx) -> VortexResult<ArrayRef> {
        let rows = run.iter().flat_map(|p| p.rows.start as i64..p.rows.end as i64);
        Ok(PrimitiveArray::from_iter(rows).into_array())
    }
}

fn late(n:u64) -> Arc<ColumnPlan> {
    Arc::new(ColumnPlan::leaf(n,Arc::new(Late).leaf(0,Cell::ready(()))))
}

fn halves(n:u64) -> Arc<ColumnPlan> {
    let mid = n as i64/2;
    Arc::new(ColumnPlan::concat(ints([1]).dtype().clone(),vec![ints(0..mid),ints(mid..n as i64)]).unwrap())
}

#[test]
fn filter_on_an_unopened_leaf_still_divides() {
    let n = 32*BATCH_ROWS;
    let l = lattice(group(vec![late(n),halves(n)]),Some(lt("a",n as i64-1)),&[1],Wanted::All,None);
    assert!(drain(&scan(l,8)).len() > 1);
}

#[test]
fn grouping_on_an_unopened_leaf_still_divides() {
    let n = 64*BATCH_ROWS;
    let p = group(vec![late(n),halves(n)]);
    let keys = ["a","b"].map(|c| col(c).bind(p.dtype()).unwrap()).to_vec();
    let emit = Emit::grouped_aggregate(keys,vec![AggRequest::row_count()]).unwrap();
    let q = ScanQuery {rows:None,filter:None,emit,ordered:false,wanted:Wanted::All};
    assert!(drain(&scan(Lattice::new(b"g",p,q,SESSION.clone()).unwrap(),8)).len() > 1);
}

#[test]
fn first_projection_open_releases_work_before_its_peer_lands() {
    let n = 32*BATCH_ROWS;
    let l = lattice(group(vec![late(n),late(n)]),None,&[0,1],Wanted::All,None);
    let (rows,mut f) = l.open();
    let r = Region { rows };
    let Ask::Enter(pack) = l.next(&r,&mut f,&[],&Starved) else { panic!() };
    let Ask::Slots(all) = l.next(&r,&mut f,&[],&Starved) else { panic!() };
    let &(scope,slot,_) = all.iter().find(|(_,s,_)|
        matches!(pack.layout().get(*s).unwrap().work,Work::Open(_))).unwrap();
    let value = Value::new(Arc::new(()) as crate::plan::Opened);
    let made = Made { scope,slot,value:Ok(&value),ns:0 };
    let Ask::Divide(at) = l.next(&r,&mut f,&[made],&Starved) else { panic!("waiting for the sibling") };
    let (mut left,_) = l.split(&r,f,at);
    let Ask::Enter(pack) = l.next(&Region { rows:0..at },&mut left,&[],&Script) else { panic!() };
    let layout = pack.layout();
    assert!((0..layout.len()).any(|i| matches!(layout.get(i as u32).unwrap().work,Work::Decode(_))));
}

#[test]
fn a_measured_rate_is_not_multiplied_by_the_page_again() {
    let page = Arc::new(ColumnPlan::leaf(1024,Arc::new(Encoded(AtomicI64::new(0))).leaf(1024,Cell::ready(()))));
    let l = lattice(group(vec![page,ints(0..1024)]),Some(and(lt("a",1),lt("b",1))),&[],Wanted::All,None);
    for (id,rejected,ns) in [(0,5,3_000),(1,10,10_000),(1,0,10_000)] {
        l.ledger.filtered((crate::lattice::Goal::Test(ConditionId(id)),0),10,rejected,ns);
    }
    let (span,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    f.rows.keep(&RowSet::from_range(0..10));
    assert_eq!(l.choose(&l.ledger.rates.load(),&f,span,None,&Script).0.goal,ConditionId(0).into());
}

#[test]
fn early_release_keeps_a_crossing_page_out_of_a_private_run() {
    let n = 32*BATCH_ROWS;
    let pages = vec![late(n/4),late(3*n/4)];
    let col = Arc::new(ColumnPlan::concat(pages[0].dtype().clone(),pages).unwrap());
    let l = lattice(group(vec![halves(n),col]),None,&[0,1],Wanted::All,None);
    let (rows,mut f) = l.open();
    let r = Region { rows };
    let Ask::Divide(at) = l.next(&r,&mut f,&[],&Starved) else { panic!() };
    assert_eq!(at,n/2);
    let (mut left,_) = l.split(&r,f,at);
    let Some(Ask::Enter(pack)) = left.unlock(&l,0..at).unwrap() else { panic!() };
    let crossing = left.path.last().unwrap().column(1).child(1).unwrap();
    let layout = pack.layout();
    assert!((0..layout.len()).any(|i| layout.get(i as u32).unwrap().work == Work::Decode(crossing.at.own)));
}

#[test]
fn a_full_queue_does_not_commit_the_entire_filter_tail() {
    struct Busy;
    impl Standings for Busy {
        fn request_limit(&self) -> usize { 16 }
        fn link(&self) -> scandal_next_core::Estimate { Script.link() }
        fn cost(&self, spans:&[scandal_next_core::seam::Span]) -> i128 { Script.cost(spans) }
        fn standing(&self, at:u16, slot:u32) -> Option<Standing> { Script.standing(at,slot) }
    }
    let page = ints(0..BATCH_ROWS as i64);
    let col = Arc::new(ColumnPlan::concat(page.dtype().clone(),vec![page;32]).unwrap());
    let l = lattice(group(vec![col.clone(),col]),Some(lt("a",1)),&[1],Wanted::All,None);
    let (rows,mut f) = l.open();
    let r = Region { rows };
    let Ask::Cut(at) = l.next(&r,&mut f,&[],&Busy) else { panic!("no unstarted remainder") };
    let (_,mut tail) = l.split(&r,f,at);
    let rest = Region { rows:at..r.rows.end };
    assert!(matches!(l.next(&rest,&mut tail,&[],&Starved),Ask::Divide(_)));
}
