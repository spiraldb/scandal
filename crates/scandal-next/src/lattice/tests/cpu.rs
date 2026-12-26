use super::*;
use crate::lattice::{Object,Serial,work};
use crate::plan::Span;
use scandal_next_core::seam::Work;

fn wide(n:usize, deferred:bool) -> Lattice {
    let a = ints([1,2]);
    let mut columns = vec![a.clone();n];
    let dtype = DType::Struct(StructFields::new(
        (0..n).map(|i| format!("f{i}")).collect(),vec![a.dtype().clone();n]),Nullability::NonNullable);
    if deferred {
        columns[n-1] = Arc::new(Plan::packed(2,a.dtype().clone(),Cell::ready(a)));
    }
    let p = Arc::new(Plan::group(2,dtype,Children::resident(columns)).unwrap());
    lattice(p,None,&(0..n).collect::<Vec<_>>(),Wanted::All,None)
}

fn initial(n:usize) -> work::Turn {
    let l = wide(n,false);
    let (rows,mut f) = l.open();
    work::take();
    let Ask::Enter(scope) = l.next(&Region { rows },&mut f,&[],&Script) else { panic!() };
    let layout = scope.layout();
    assert_eq!(layout.len(),2*n+1);
    assert!(matches!(layout.get(2*n as u32).unwrap().work,Work::Emit));
    work::take()[0]
}

#[test]
fn one_pass_to_project_known_leaves() {
    let t = initial(105);
    assert!(t.visits <= 105 && t.choices <= 1,"{t:?}");
}

#[test]
fn fewer_than_two_allocations_per_leaf() {
    let t = initial(105);
    assert!(t.allocations < 2*t.leaves,"{t:?}");
}

#[test]
fn last_description_only_wakes_its_column_and_pack() {
    let l = wide(105,true);
    work::take();
    let out = Serial { clock:&|| 0,pick:None,fetch:&mut |_,_| unreachable!() }.run(&l).unwrap();
    assert_eq!(out.batches[0].as_ref().unwrap().rows,Rows::all(0..2));
    let log = work::take();
    let last = log.iter().find(|t| t.emits > 0).unwrap();
    assert!(last.visits <= 3,"{last:?}");
}

#[test]
fn shared_filter_program_across_groups() {
    let g = group(vec![ints([1,2])]);
    let p = Arc::new(Plan::concat(g.dtype().clone(),vec![g;3]).unwrap());
    let l = lattice(p,Some(lt("a",2)),&[0],Wanted::All,None);
    work::take();
    assert_eq!(trace(&l,|_| {}).1,[0,2,4]);
    let log = work::take();
    assert!(log.iter().map(|t| t.splits).sum::<usize>() <= 2);
}

#[test]
fn tiny_local_choice_cannot_repay_a_quote() {
    struct Local;
    impl Standings for Local {
        fn cost(&self,_:&[scandal_next_core::seam::Span]) -> i128 { panic!("two one-byte reads on a hidden link") }
        fn standing(&self,_:u16,_:u32) -> Option<Standing> { None }
        fn link(&self) -> scandal_next_core::Estimate { scandal_next_core::Estimate {latency_ns:0,bytes_per_s:3_000_000_000} }
    }
    let a = |offset| Arc::new(Plan::array(1,ints([1]).dtype().clone(),Span {object:0,offset,len:1},
        |_| Ok(PrimitiveArray::from_iter([1i64]).into_array())));
    let p = group(vec![a(0),a(2)]);
    let mut l = lattice(p,Some(and(lt("a",2),lt("b",2))),&[],Wanted::All,None);
    l.sources.push(Object { name:vec![1], revision:vec![] });
    let (rows,mut f) = l.open();
    let r = Region { rows };
    for _ in 0..2 { assert!(matches!(l.next(&r,&mut f,&[],&Local),Ask::Enter(_))); }
}

#[test]
fn unrelated_open_does_not_requeue_the_only_consumer() {
    let l = wide(2,false);
    let (rows,mut f) = l.open();
    let r = Region { rows };
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_)));
    let Ask::Slots(batch) = l.next(&r,&mut f,&[],&Script) else { panic!() };
    let value = scandal_next_core::seam::Value::new(());
    let (scope,slot,_) = batch[0];
    let made = scandal_next_core::seam::Made {scope,slot,value:Ok(&value),ns:0};
    work::take();
    assert!(matches!(l.next(&r,&mut f,&[made],&Script),Ask::Wait));
    assert_eq!(work::take()[0].allocations,0);
}

#[test]
fn a_table_only_needs_claims_within_the_live_bounds() {
    let zones = ZoneTable::from_zones(ints([1]).dtype().clone(),(1..=64).collect::<Vec<_>>().into(),
        &vec![Zone { min:Some(7i64.into()),..Default::default() };64],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let col = Plan::array(64,ints([7]).dtype().clone(),Span {object:0,offset:0,len:4096}, |_| unreachable!())
        .with_evidence(Evidence::zones(Cell::ready(zones)));
    let mut l = lattice(group(vec![Arc::new(col)]),Some(lt("a",5)),&[],Wanted::All,Some(Rows::all(31..33)));
    l.sources.push(Object {name:vec![0],revision:vec![]});
    crate::tests::work::ZONES.set(0);
    let out = Serial { clock:&|| 0,pick:None,fetch:&mut |_,_| unreachable!() }.run(&l).unwrap();
    assert!(out.batches.is_empty());
    assert_eq!(crate::tests::work::ZONES.get(),0);
}

#[test]
fn a_dominated_refinement_cannot_serialize_the_exact_run() {
    let pages = Arc::try_unwrap(ints(0..128)).ok().unwrap().with_refine(Cell::ready(ints(0..128))).unwrap();
    let l = lattice(group(vec![Arc::new(pages)]),Some(lt("a",2)),&[],Wanted::All,None);
    let (rows,mut facts) = l.open();
    let Ask::Enter(scope) = l.next(&Region { rows },&mut facts,&[],&Script) else { panic!() };
    let layout = scope.layout();
    assert!(matches!(layout.get(layout.len() as u32-1).unwrap().work,Work::Eval(..)));
}

#[test]
fn fixed_leaf_declarations_live_in_the_column_vector() {
    let t = initial(256);
    assert!(t.allocations < t.leaves,"{t:?}");
}

#[test]
fn one_pass_through_a_known_projection_run() {
    let page = ints([1,2]);
    let pages = Arc::new(Plan::concat(page.dtype().clone(),vec![page;128]).unwrap());
    let l = lattice(group(vec![pages]),None,&[0],Wanted::All,None);
    let (rows,mut f) = l.open();
    work::take();
    let Ask::Enter(scope) = l.next(&Region { rows },&mut f,&[],&Script) else { panic!() };
    let t = work::take()[0];
    assert_eq!(scope.layout().len(),130);
    assert!(t.visits <= 129 && t.allocations < 256,"{t:?}");
}

#[test]
fn an_emitting_prefix_has_no_more_column_decisions() {
    let a = ints([1]);
    let pages = Arc::new(Plan::concat(a.dtype().clone(),vec![a;128]).unwrap());
    let mut l = lattice(group(vec![pages]),None,&[0],Wanted::All,None);
    l.batch = 64;
    let (rows,mut f) = l.open();
    let r = Region { rows };
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_)));
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Cut(64)));
    let (mut left,_) = l.split(&r,f,64);
    assert!(left.path.is_empty(),"finished planning must release the walk");
    assert!(matches!(l.next(&Region {rows:0..64},&mut left,&[],&Script),Ask::Slots(_)));
}

#[test]
fn deferred_projection_records_positions_without_goals() {
    let n = 105;
    let columns = (0..n).map(|_| {
        let a = ints([1,2]);
        Arc::new(Plan::packed(2,a.dtype().clone(),Cell::ready(a)))
    }).collect::<Vec<_>>();
    let dtype = DType::Struct(StructFields::new(
        (0..n).map(|i| format!("f{i}")).collect(),vec![columns[0].dtype().clone();n]),Nullability::NonNullable);
    let p = Arc::new(Plan::group(2,dtype,Children::resident(columns)).unwrap());
    let l = lattice(p,None,&(0..n).collect::<Vec<_>>(),Wanted::All,None);
    let (rows,mut f) = l.open();
    work::take();
    let Ask::Enter(scope) = l.next(&Region { rows },&mut f,&[],&Script) else { panic!() };
    let t = work::take()[0];
    assert_eq!(scope.layout().len(),n);
    assert!(t.choices <= 1 && t.visits <= n && t.allocations < 2*n,"{t:?}");
}

#[test]
fn the_final_deferred_field_only_wires_the_pack() {
    let n = 105;
    let columns = (0..n).map(|i| {
        let span = Span {object:0,offset:8192*i as u64,len:4};
        Arc::new(Plan::packed(2,ints([1]).dtype().clone(),Cell::read(span,
            move |_| Ok(crate::plan::Step::Ready(ints([i as i64,1]),0)))))
    }).collect::<Vec<_>>();
    let dtype = DType::Struct(StructFields::new(
        (0..n).map(|i| format!("f{i}")).collect(),vec![columns[0].dtype().clone();n]),Nullability::NonNullable);
    let p = Arc::new(Plan::group(2,dtype,Children::resident(columns)).unwrap());
    let mut l = lattice(p,None,&(0..n).collect::<Vec<_>>(),Wanted::All,None);
    l.sources.push(Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,|| 0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(reads.len(),n);
    let last = reads.pop().unwrap();
    for read in reads.drain(..) { read.take(0).complete(Ok(crate::lattice::Bytes(vec![0;4].into())),0); }
    while core.turn(&mut reads).unwrap() {}
    work::take();
    last.take(0).complete(Ok(crate::lattice::Bytes(vec![0;4].into())),0);
    while core.turn(&mut reads).unwrap() {}
    let log = work::take();
    let last = log.iter().find(|t| t.emits > 0).unwrap();
    assert!(last.visits <= 2,"{last:?}");
}

#[test]
fn live_cut_shares_the_placed_columns() {
    let l = wide(256,false);
    let (rows,mut f) = l.open();
    f.fields(&l,&l.fields).unwrap();
    let (left,right) = l.split(&Region { rows },f,1);
    assert!(std::ptr::eq(left.path[0].column(200),right.path[0].column(200)));
    assert_eq!(left.rows.selected(None),RowSet::from_range(0..1));
    assert_eq!(right.rows.selected(None),RowSet::from_range(1..2));
}

#[test]
fn bound_filter_ids_survive_group_and_leaf_boundaries() {
    for n in [3,105] {
        let column = ints([1,2]);
        let dtype = DType::Struct(StructFields::new(
            (0..n).map(|i| format!("f{i}")).collect(),vec![column.dtype().clone();n]),Nullability::NonNullable);
        let field = Arc::new(Plan::concat(column.dtype().clone(),vec![column;3]).unwrap());
        let group = Arc::new(Plan::group(6,dtype.clone(),Children::resident(vec![field;n])).unwrap());
        let plan = Arc::new(Plan::concat(dtype,vec![group;4]).unwrap());
        let l = lattice(plan,Some(lt("f0",2)),&[1],Wanted::All,None);
        work::take();
        let out = Serial { clock:&||0,pick:None,fetch:&mut |_,_| unreachable!() }.run(&l).unwrap();
        assert_eq!(out.batches.iter().map(|b| b.as_ref().unwrap().rows.count()).sum::<u64>(),12);
        let interns = work::take().iter().map(|turn| turn.interns).sum::<usize>();
        assert_eq!(interns,0,"rehashed a bound expression with {n} schema columns");
    }
}

#[test]
fn a_plain_test_produces_only_the_selection() {
    let a = ints([0,4,2,5]);
    for plan in [a.clone(), Arc::new(Plan::concat(a.dtype().clone(),vec![a.clone(),a]).unwrap())] {
        let n = plan.rows();
        let l = lattice(group(vec![plan,ints(0..n as i64)]),Some(lt("a",3)),&[1],Wanted::All,None);
        let (events,rows) = trace(&l,|_| {});
        assert_eq!(rows,(0..n).step_by(2).collect::<Vec<_>>());
        assert_eq!(events.iter().filter(|e| matches!(e,Event::Eval(..))).count(),1,"{events:?}");
    }
}

fn encoded() -> Arc<ColumnPlan> {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter((0..32).map(|x| x % 2u32)).into_array());
    Arc::new(ColumnPlan::dict(codes,ints([3,7])).unwrap())
}

#[test]
fn entry_tests_borrow_the_table_cell() {
    let l = lattice(group(vec![encoded()]),Some(lt("a",2)),&[],Wanted::All,None);
    let (events,rows) = trace(&l,|_| {});
    assert!(rows.is_empty());
    assert!(events.iter().any(|e| matches!(e,Event::Eval(_,r) if r == &[0,1])));
    assert!(!events.iter().any(|e| matches!(e,Event::Decode(..))),"{events:?}");
}

#[test]
fn a_paid_entry_test_gathers_straight_to_the_selection() {
    let l = lattice(group(vec![encoded()]),Some(lt("a",5)),&[],Wanted::All,None);
    let (events,rows) = trace(&l,|_| {});
    assert_eq!(rows,(0..32).step_by(2).collect::<Vec<_>>());
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Eval(..))).count(),2,"{events:?}");
}

#[test]
fn direct_outputs_take_the_codes_and_table() {
    let l = lattice(group(vec![encoded(),ints(0..32)]),Some(lt("b",9)),&[0,1],Wanted::All,None);
    let (events,rows) = trace(&l,|_| {});
    assert_eq!(rows,(0..9).collect::<Vec<_>>());
    assert!(events.contains(&Event::Decode(vec![0,0],rows)));
    assert!(!events.iter().any(|e| matches!(e,Event::Decode(p,_) if p == &[0])),"{events:?}");
}

#[test]
fn a_fresh_decode_has_one_address_probe_and_insertion() {
    let t = initial(32);
    // Each leaf has an open and a decode. The emit is unique.
    assert!(t.lookups <= 2*(2*t.leaves+1),"{t:?}");
}

#[test]
fn slot_lists_are_built_once() {
    // Two decoded inputs and a pack need one list each of declarations
    // and arguments. They don't need a second staging layout.
    let t = initial(2);
    assert!(t.allocations <= 20,"{t:?}");
}

#[test]
fn a_deferred_table_decodes_into_its_consumer_cell() {
    let source = Cell::ready(9i64);
    let table = ColumnPlan::read_entries(ints([1]).dtype().clone(),source,
        |n| Ok(crate::plan::Step::Ready(PrimitiveArray::from_iter([1,*n]).into_array(),16)));
    let codes = PrimitiveArray::from_iter([1u32,0]).into_array();
    let plan = Arc::new(ColumnPlan::dict(ColumnPlan::resident(codes),table).unwrap());
    let l = lattice(group(vec![plan]),None,&[0],Wanted::All,None);
    let (events,rows) = trace(&l,|_| {});
    assert_eq!(rows,[0,1]);
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Cell)).count(),1,"{events:?}");
}

#[test]
fn a_bound_filter_and_pack_borrow_their_programs() {
    let l = lattice(group(vec![ints([1,4,2]),ints([11,12,13])]),Some(lt("a",3)),&[1],Wanted::All,None);
    work::take();
    let (events,rows) = trace(&l,|_| {});
    assert_eq!(rows,[0,2],"{events:?}");
    let turns = work::take();
    let filter = turns.iter().find(|t| t.evals != 0).unwrap();
    let pack = turns.iter().find(|t| t.emits != 0).unwrap();
    assert!(filter.allocations <= 14 && pack.allocations <= 12,"{filter:?} {pack:?}");
}
