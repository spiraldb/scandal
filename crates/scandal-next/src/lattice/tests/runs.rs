use super::*;

#[test]
fn one_decode_under_one_cover_even_with_a_skipped_page() {
    let page = ints([1, 2, 3]);
    let pages = Arc::new(Plan::concat(page.dtype().clone(), vec![page.clone(),page.clone(),page]).unwrap());
    let selected = Rows::from(RowSet::from_indices(vec![0,2,6,7]).unwrap());
    let l = lattice(group(vec![pages]), Some(lt("a",3)), &[0], Wanted::All, Some(selected));
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out, [0,6,7]);
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Decode(..))).count(), 1, "{events:?}");
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Open(..))).count(), 2);
}

#[test]
fn a_packed_field_is_not_a_separate_slot_for_each_page() {
    let pages = Arc::new(Plan::concat(ints([1]).dtype().clone(),vec![ints(0..3),ints(3..6)]).unwrap());
    let l = lattice(group(vec![pages]),None,&[0],Wanted::All,None);
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out,[0,1,2,3,4,5]);
    assert!(!events.iter().any(|e| matches!(e,Event::Eval(p,_) if p.len() > 1)), "{events:?}");
}

#[test]
fn bytes_from_more_can_also_pay_for_a_map() {
    let a = ints(7..15);
    let zones = ZoneTable::from_zones(a.dtype().clone(), vec![8].into(),
        &[Zone { min: Some(7i64.into()), ..Zone::default() }],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let bytes = crate::plan::Span { object: 0, offset: 0, len: 1024 };
    let map = Cell::read(bytes, move |_| Ok(crate::plan::Step::Ready(zones.clone(),0)));
    let a = Arc::new(Arc::try_unwrap(a).ok().unwrap().with_evidence(Evidence::zones(map)));
    let child = group(vec![a]);
    let dtype = child.dtype().clone();
    let description = Cell::read(None::<crate::plan::Span>, move |input| Ok(match input {
        None => crate::plan::Step::More(bytes),
        Some(_) => crate::plan::Step::Ready(child.clone(),0),
    }));
    let p = Plan::unopened(8,dtype,description);
    let mut l = lattice(Arc::new(p),Some(lt("a",5)),&[0],Wanted::All,None);
    l.sources.push(super::super::Object { name: vec![1],revision: vec![] });
    let result = super::super::Serial { clock: &|| 0,pick:None,fetch:&mut |_,_| Ok(super::super::Bytes(vec![0;1024].into())) }.run(&l).unwrap();
    assert!(result.batches.is_empty());
    assert_eq!(result.counts.reads,1);
    assert_eq!(result.counts.asked,2, "description and map, no exact filter");
}

#[test]
fn only_the_exposed_part_of_a_trip_can_deter_a_map() {
    let a = ints(7..15);
    let zones = ZoneTable::from_zones(a.dtype().clone(), vec![8].into(),
        &[Zone { min: Some(7i64.into()), ..Zone::default() }],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let at = |offset,len| crate::plan::Span { object: 0, offset, len };
    let cell = Cell::read(at(10000,32), move |_| Ok(crate::plan::Step::Ready(zones.clone(),0)));
    let data = || Plan::array(8,a.dtype().clone(),at(0,4096), |_| Ok(PrimitiveArray::from_iter(7i64..15).into_array()));
    for (exposed, first) in [(0,10000),(100,10000),(100000,0)] {
        let p = group(vec![Arc::new(data().with_evidence(Evidence::zones(cell.clone())))]);
        let mut l = lattice(p,Some(lt("a",5)),&[0],Wanted::All,None);
        l.sources.push(super::super::Object { name: vec![1],revision: vec![] });
        let (rows,mut facts) = l.open();
        let r = Region { rows };
        let prices = Trip(exposed);
        assert!(matches!(l.next(&r,&mut facts,&[],&prices),Ask::Enter(_)));
        let Ask::Enter(scope) = l.next(&r,&mut facts,&[],&prices) else { panic!() };
        assert_eq!(scope.layout().get(0).unwrap().spans[0].bytes.start, first);
    }
}

struct Trip(u64);
impl Standings for Trip {
    fn cost(&self, spans: &[scandal_next_core::seam::Span]) -> i128 {
        spans.iter().map(|s| i128::from(s.len())).sum()
    }
    fn standing(&self, _: u16, _: u32) -> Option<Standing> { None }
    fn link(&self) -> scandal_next_core::Estimate { scandal_next_core::Estimate { latency_ns: self.0, bytes_per_s: 3_000_000_000 } }
}

#[test]
fn a_batch_goal_alone_does_not_break_a_whole_leaf() {
    let l = lattice(group(vec![ints(0..100_000)]),None,&[0],Wanted::All,None);
    let out = super::super::Serial { clock: &|| 0,pick: None,fetch: &mut |_,_| unreachable!() }.run(&l).unwrap();
    assert_eq!(out.counts.regions,1);
    assert_eq!(out.batches[0].as_ref().unwrap().rows,Rows::all(0..100_000));
}

#[test]
fn packing_one_direct_field_is_the_emit_slot() {
    let l = lattice(group(vec![ints(0..4)]),None,&[0],Wanted::All,None);
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out,[0,1,2,3]);
    assert!(!events.iter().any(|e| matches!(e,Event::Eval(..))), "{events:?}");
}

#[test]
fn a_projection_can_ask_for_deferred_tables_and_codes_together() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,1]).into_array());
    let entries = PrimitiveArray::from_iter([5i64,6]).into_array();
    let values = ColumnPlan::deferred_array(entries.dtype().clone(),Cell::ready(entries));
    let d = Arc::new(ColumnPlan::dict(codes,values).unwrap());
    let l = lattice(group(vec![d]),None,&[0],Wanted::All,None);
    let (rows,mut f) = l.open();
    let Ask::Enter(scope) = l.next(&Region { rows },&mut f,&[],&Script) else { panic!() };
    let layout = scope.layout();
    assert!(matches!(layout.get(layout.len() as u32-1).unwrap().work,super::super::Work::Emit));
}

#[test]
fn small_pages_do_not_cut_a_wider_projection_leaf() {
    let a = ints(0..100_000);
    let b = Arc::new(Plan::concat(a.dtype().clone(),vec![ints(0..50000),ints(50000..100000)]).unwrap());
    let l = lattice(group(vec![a,b]),None,&[0,1],Wanted::All,None);
    let result = super::super::Serial { clock:&|| 0,pick:None,fetch:&mut |_,_| unreachable!() }.run(&l).unwrap();
    assert_eq!(result.counts.regions,1);
    assert_eq!(result.batches[0].as_ref().unwrap().rows,Rows::all(0..100_000));
}

#[test]
fn a_dictionary_sibling_does_not_split_a_leaf_run() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,1]).into_array());
    let dict = Arc::new(ColumnPlan::dict(codes,ints([5,6])).unwrap());
    let page = ints([1,2,3]);
    let pages = Arc::new(Plan::concat(page.dtype().clone(),vec![page.clone(),page,dict]).unwrap());
    let l = lattice(group(vec![pages]),None,&[0],Wanted::All,None);
    let (events,rows) = trace(&l, |_| {});
    assert_eq!(rows,(0..9).collect::<Vec<_>>());
    let run: Vec<_> = events.iter().filter_map(|e| match e {
        Event::Decode(p,rows) if p == &[0,0] || p == &[0,1] => Some(rows.clone()),
        _ => None,
    }).collect();
    assert_eq!(run,[vec![0,1,2,3,4,5]],"{events:?}");
}

#[test]
fn entering_a_layout_cannot_by_itself_rule_out_refinement() {
    let l = lattice(group(vec![ints(0..4)]),None,&[0],Wanted::All,None);
    let (rows,mut f) = l.open();
    let r = Region { rows };
    assert!(matches!(l.next(&r,&mut f,&[],&Trip(0)),Ask::Enter(_)));
    let decl = f.path.last().unwrap().column(0).at.own;
    assert!(!f.slots.decoded(&decl,&Trip(0)));
    assert!(f.slots.decoded(&decl,&Script));
}

#[test]
fn a_retained_tail_covers_whole_and_partial_inputs() {
    let span = |offset| crate::plan::Span { object:0,offset,len:4 };
    let a = Plan::array(1,ints([0]).dtype().clone(),(span(0),span(4)),|(x,y)| {
        assert_eq!(x.as_slice(),[0,1,2,3]);
        assert_eq!(y.as_slice(),[4,5,6,7]);
        Ok(PrimitiveArray::from_iter([1i64]).into_array())
    });
    let p = Arc::try_unwrap(group(vec![Arc::new(a)])).ok().unwrap().holding_bytes(0,2,vec![2,3,4,5,6,7].into());
    let mut l = lattice(Arc::new(p),None,&[0],Wanted::All,None);
    l.sources.push(super::super::Object { name:vec![0],revision:vec![] });
    let out = super::super::Serial { clock:&|| 0,pick:None,fetch:&mut |_,s| {
        Ok(super::super::Bytes(s.bytes.clone().map(|v|v as u8).collect::<Vec<_>>().into()))
    }}.run(&l).unwrap();
    assert!(out.batches[0].is_ok());
    assert_eq!((out.counts.reads,out.counts.bytes),(1,2));
}

#[test]
fn no_repricing_when_only_one_test_remains() {
    struct NoChoice;
    impl Standings for NoChoice {
        fn cost(&self,_:&[scandal_next_core::seam::Span]) -> i128 { panic!("only one continuation") }
        fn standing(&self,_:u16,_:u32) -> Option<Standing> { None }
        fn link(&self) -> scandal_next_core::Estimate { Script.link() }
    }
    let coarse = Arc::try_unwrap(ints(0..8)).ok().unwrap().with_refine(Cell::ready(ints(0..8))).unwrap();
    for col in [ints(0..8),Arc::new(coarse)] {
        // Refinement can save no bytes when every row still needs the test.
        let l = lattice(group(vec![col]),Some(lt("a",4)),&[],Wanted::All,None);
        let (rows,mut f) = l.open();
        assert!(matches!(l.next(&Region { rows },&mut f,&[],&NoChoice),Ask::Enter(_)));
    }
}

#[test]
fn one_price_per_column_across_four_cuts() {
    let p = group(vec![ints(0..8),ints(0..8)]);
    let mut l = lattice(p,Some(and(lt("a",10),lt("b",10))),&[],Wanted::All,None);
    l.batch = 2;
    super::super::ledger::QUOTES.set(0);
    let (events,rows) = trace(&l, |_| {});
    assert_eq!(rows,(0..8).collect::<Vec<_>>());
    assert!(events.contains(&Event::Cut(2)));
    assert_eq!(super::super::ledger::QUOTES.get(),2);
}

#[test]
fn only_unproved_survivors_need_flags() {
    let flags = Plan::array(4,DType::Bool(Nullability::NonNullable),crate::plan::Span {object:0,offset:0,len:4096},
        |_| panic!("only rejected rows lack proof"));
    let z = ZoneTable::from_zones(flags.dtype().clone(),[2,4].into(),&[
        Zone { upper:Some(crate::condition::InclusiveUpper(false.into())),..Default::default() }, Zone::default(),
    ],&mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let p = Plan::deletes(group(vec![ints(0..4)]),Arc::new(flags.with_evidence(Evidence::zones(Cell::ready(z))))).unwrap();
    let mut l = lattice(Arc::new(p),Some(lt("a",2)),&[0],Wanted::All,None);
    l.sources.push(super::super::Object { name:vec![0],revision:vec![] });
    let result = super::super::Serial { clock:&|| 0,pick:None,fetch:&mut |_,_| panic!("no flag read") }.run(&l).unwrap();
    assert_eq!(result.batches[0].as_ref().unwrap().rows,Rows::all(0..2));
}

#[test]
fn retained_bytes_allow_independent_groups_to_run_together() {
    let g = group(vec![ints([1,2])]);
    let plan = Plan::concat(g.dtype().clone(), vec![g.clone(),g]).unwrap()
        .holding_bytes(0,0,vec![0;4].into());
    let l = lattice(Arc::new(plan), None, &[0], Wanted::All, None);
    let (rows,mut f) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut f,&[],&Script), Ask::Cut(2)));
}

#[test]
fn a_local_emit_can_publish_the_suffix_before_requesting_its_inputs() {
    let a = ints(0..3);
    let pages = Arc::new(Plan::concat(a.dtype().clone(),vec![a,ints(3..6)]).unwrap());
    let mut l = lattice(group(vec![pages]),None,&[0],Wanted::All,None);
    l.batch = 3;
    let (rows,mut f) = l.open();
    let r = Region { rows };
    let Ask::Enter(scope) = l.next(&r,&mut f,&[],&Script) else { panic!() };
    assert_eq!(scope.layout().rows(),&(0..3));
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Cut(3)));
    let (mut left,mut right) = l.split(&r,f,3);
    assert!(matches!(l.next(&Region { rows:0..3 },&mut left,&[],&Script),Ask::Slots(_)));
    assert!(matches!(l.next(&Region { rows:3..6 },&mut right,&[],&Script),Ask::Enter(_)));
    assert_eq!(trace(&l, |_| {}).1,[0,1,2,3,4,5]);
}

#[test]
fn placement_preserves_root_rows_until_the_entries_edge() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,0]).into_array());
    let dict = Arc::new(ColumnPlan::dict(codes,ints([7,9])).unwrap());
    let g = group(vec![dict]);
    let root = Arc::new(Plan::concat(g.dtype().clone(),vec![g.clone(),g]).unwrap());
    let second = crate::seam::Placed::root(b"test",root,&[]).piece(1).unwrap();
    let field = second.field(0).unwrap();
    let (codes,entries) = field.dictionary().unwrap();
    assert_eq!((field.start,codes.start,entries.start),(3,3,0));
    assert_ne!(entries.own(),codes.own());
    assert_eq!(field.own(),second.field(0).unwrap().own());
}

#[test]
fn a_projection_offer_cannot_price_a_forced_guard() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,1,0]).into_array());
    let d = Arc::new(ColumnPlan::dict(codes,ints([5,6])).unwrap());
    let p = group(vec![d,ints(0..4)]);
    let expr = vortex_expr::pack([("hit",lt("a",5))],Nullability::NonNullable).bind(p.dtype()).unwrap();
    let scan = ScanQuery { rows:None,filter:Some(lt("b",0).bind(p.dtype()).unwrap()),
        emit:scandal::plan::Emit::Project(expr),ordered:true,wanted:Wanted::All };
    let l = Lattice::new(b"test",p,scan,SESSION.clone()).unwrap();
    super::super::work::take();
    assert!(trace(&l, |_| {}).1.is_empty());
    let log = super::super::work::take();
    assert!(log.iter().all(|t| t.prices == 0),"{log:?}");
}

#[test]
fn no_repeated_union_price_in_a_decision() {
    let p = group(vec![ints(0..8),ints(0..8)]);
    let l = lattice(p,Some(and(lt("a",5),lt("b",2))),&[],Wanted::All,None);
    super::super::work::take();
    let (rows,mut f) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut f,&[],&Script),Ask::Enter(_)));
    let log = super::super::work::take();
    assert_eq!(log[0].prices,0,"all inputs are resident");
}

#[test]
fn a_complete_mask_never_builds_its_complement() {
    let mut rows = crate::region::Rows::new(0..65536);
    let pass = RowSet::from_indices((0..65536).step_by(3).collect()).unwrap();
    scandal::kernel::row_set::SET_OPS.set(0);
    rows.settle(0..65536,Some(ConditionId(0)),&RowSet::from_range(0..65536),&pass);
    let ops = scandal::kernel::row_set::SET_OPS.get();
    assert_eq!(rows.selected(None),pass);
    assert!(rows.selected(Some(ConditionId(0))).is_empty());
    assert_eq!(ops,0,"whole selection can be adopted");
}

#[test]
fn one_changed_page_does_not_revisit_its_packed_siblings() {
    let n = 128;
    let pages = Plan::lazy(ints([1]).dtype().clone(),(1..=n).collect::<Vec<_>>().into(),|i| {
        let span = crate::plan::Span {object:0,offset:8192*i as u64,len:4};
        Ok(Arc::new(Plan::packed(1,ints([1]).dtype().clone(),Cell::read(span,
            move |_| Ok(crate::plan::Step::Ready(ints([i as i64]),0))))))
    }).unwrap();
    let mut l = lattice(group(vec![Arc::new(pages)]),None,&[0],Wanted::All,None);
    l.sources.push(super::super::Object {name:vec![0],revision:vec![]});
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,|| 0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(reads.len(),n as usize);
    super::super::work::take();
    reads.remove(64).take(0).complete(Ok(super::super::Bytes(vec![0;4].into())),0);
    while core.turn(&mut reads).unwrap() {}
    let log = super::super::work::take();
    assert_eq!(log.iter().map(|t| t.leaves).sum::<usize>(),1);
    assert!(log.iter().all(|t| t.visits <= 4),"{log:?}");
}

#[test]
fn reversed_guards_share_the_same_union_quote() {
    let data = |offset| Arc::new(Plan::array(8,ints([1]).dtype().clone(),
        crate::plan::Span {object:0,offset,len:4096},|_| unreachable!()));
    let p = group(vec![data(0),data(8192)]);
    let mut l = lattice(p,Some(and(lt("a",5),lt("b",2))),&[],Wanted::All,None);
    l.sources.push(super::super::Object {name:vec![0],revision:vec![]});
    super::super::work::take();
    let (rows,mut f) = l.open();
    assert!(matches!(l.next(&Region { rows },&mut f,&[],&Script),Ask::Enter(_)));
    assert!(matches!(l.next(&Region { rows:0..8 },&mut f,&[],&Script),Ask::Enter(_)));
    let log = super::super::work::take();
    assert_eq!(log[1].prices,3,"a, b and their union");
}

#[test]
fn forced_filter_visit_count_is_independent_of_projection_width() {
    let first = |out:&[usize]| {
        let p = group(vec![ints(0..8),ints(0..8),ints(0..8)]);
        let l = lattice(p,Some(lt("a",0)),out,Wanted::All,None);
        super::super::work::take();
        let (rows,mut f) = l.open();
        assert!(matches!(l.next(&Region { rows },&mut f,&[],&Script),Ask::Enter(_)));
        let turn = super::super::work::take()[0];
        (turn.leaves,turn.visits)
    };
    assert_eq!(first(&[1,2]),first(&[]));
}

#[test]
fn an_entry_test_with_no_possible_cpu_saving_does_not_trigger_quotes() {
    let span = crate::plan::Span {object:0,offset:0,len:128};
    let codes = Arc::new(Plan::array(4,PrimitiveArray::from_iter([0u32]).into_array().dtype().clone(),
        span,|_| unreachable!()));
    let dict = Arc::new(ColumnPlan::dict(codes,ints(0..10)).unwrap());
    let mut l = lattice(group(vec![dict]),Some(lt("a",4)),&[],Wanted::All,None);
    l.sources.push(super::super::Object {name:vec![0],revision:vec![]});
    let (rows,mut f) = l.open();
    let r = Region { rows };
    super::super::work::take();
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_)));
    assert!(matches!(l.next(&r,&mut f,&[],&Script),Ask::Enter(_)));
    assert!(super::super::work::take().iter().all(|t| t.prices == 0));
}

#[test]
fn a_proved_prefix_needs_no_new_set_when_the_batch_moves() {
    let mut rows = crate::region::Rows::new(0..1024);
    let proved = RowSet::from_range(0..768);
    rows.settle(0..1024,Some(ConditionId(0)),&proved,&proved);
    scandal::kernel::row_set::SET_OPS.set(0);
    for i in 0..12 {
        assert!(rows.selected_in(64*i..64*(i+1),Some(ConditionId(0))).is_empty());
    }
    assert_eq!(scandal::kernel::row_set::SET_OPS.get(),0);
    assert_eq!(rows.selected_in(700..800,Some(ConditionId(0))),RowSet::from_range(768..800));
}
