use std::collections::HashSet;
use std::sync::{Arc,LazyLock};
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};

use scandal::FieldOrdinal;
use scandal::kernel::RowSet;
use scandal_next_core::seam::{Ask, Frontier, Region, Selection, Standing, Standings};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_expr::{Expression, and, binary, col, compare_with_mode, gt, lit, or};
use vortex_array::scalar::NumericOperator;
use vortex_functions::expr::dynamic;

use super::{Lattice};
use crate::condition::{Advice, ConditionId, Zone, ZoneTable};
use crate::fields::Path;
use crate::plan::{Cell, Children, ColumnPlan, Evidence, Plan};
pub(super) use crate::scan::{Query as ScanQuery, Wanted};
use crate::selection::Rows;

struct Script;
impl Standings for Script {
    fn link(&self) -> scandal_next_core::Estimate { scandal_next_core::Estimate { latency_ns: 100_000, bytes_per_s: 3_000_000_000 } }
    fn cost(&self, spans: &[scandal_next_core::seam::Span]) -> i128 {
        spans.iter().map(|s| i128::from(s.len())).sum()
    }
    fn standing(&self, _: u16, _: u32) -> Option<Standing> { Some(Standing::Made) }
}

static SESSION: LazyLock<vortex_session::VortexSession> = LazyLock::new(scandal::session::new_scan_session);

pub(super) fn ints(values: impl IntoIterator<Item = i64>) -> Arc<ColumnPlan> {
    ColumnPlan::resident(PrimitiveArray::from_iter(values).into_array())
}

pub(super) fn group(columns: Vec<Arc<ColumnPlan>>) -> Arc<Plan> {
    let names = ["a", "b", "c"].into_iter().take(columns.len()).collect();
    let dtype = DType::Struct(StructFields::new(names, columns.iter().map(|c| c.dtype().clone()).collect()), Nullability::NonNullable);
    Arc::new(Plan::group(columns[0].rows(), dtype, Children::resident(columns)).unwrap())
}

fn lt(field: &'static str, n: i64) -> Expression {
    compare_with_mode(CompareOperator::Lt, CompareMode::TOTAL_ORDER, col(field), lit(n))
}

pub(super) fn lattice(plan: Arc<Plan>, filter: Option<Expression>, out: &[usize], wanted: Wanted, rows: Option<Rows>) -> Lattice {
    let scan = ScanQuery {
        rows: rows.map(|r| r.as_set().clone()),
        emit: Path::project(plan.dtype(), out.iter().map(|&i| Path::from(FieldOrdinal(i))).collect()).unwrap(),
        filter: filter.map(|e| e.bind(plan.dtype()).unwrap()), ordered: true, wanted,
    };
    Lattice::new(&b"test"[..], plan, scan, SESSION.clone()).unwrap()
}

mod trace;
use trace::{trace, Event};

#[test]
fn rounds_follow_survivors_and_narrow_for_emit() {
    let p = group(vec![ints(0..6), ints((0..6).rev()), ints(0..6)]);
    let l = lattice(p, Some(and(lt("a",5),lt("b",3))), &[1,2], Wanted::All, None);
    l.ledger.filtered((ConditionId(1).into(),0), 100, 90, 100);
    let (events, out) = trace(&l, |_| {});
    assert_eq!(out, [3,4]);
    assert_eq!(events.into_iter().filter(|e| !matches!(e,Event::Cell | Event::Open(_) | Event::Eval(..))).collect::<Vec<_>>(), [
        Event::Decode(vec![1], (0..6).collect()), Event::Decode(vec![0],vec![3,4,5]),
        Event::Narrow(vec![1],vec![3,4]), Event::Decode(vec![2],vec![3,4]),
        Event::Emit(vec![3,4]), Event::Close(vec![3,4]),
    ]);
}

#[test]
fn sparse_limit_across_cuts_and_empty_suffix() {
    let p = group(vec![ints(0..4),ints(4..8)]);
    let plan = Arc::new(Plan::concat(p.dtype().clone(), vec![p.clone(),p.clone(),p]).unwrap());
    let list = Rows::from(RowSet::from_indices(vec![3,4,5,9]).unwrap());
    let l = lattice(plan, Some(lt("a",2)), &[1], Wanted::First(1), Some(list));
    let (events, out) = trace(&l, |_| {});
    assert_eq!(out, [4]);
    assert!(events.contains(&Event::Cut(4)) && events.contains(&Event::Cut(8)));
    assert!(events.ends_with(&[Event::Close(vec![])]));
    assert_eq!(trace(&lattice(group(vec![ints(0..4)]), None, &[0], Wanted::First(0), None), |_| {}).0,
        [Event::Close(vec![])]);
}

fn zoned() -> Arc<ColumnPlan> {
    let a = ints(7..15);
    let zones = ZoneTable::from_zones(a.dtype().clone(), vec![8].into(),
        &[Zone { min: Some(7i64.into()), ..Zone::default() }],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    Arc::new(Plan::array(8, a.dtype().clone(), Cell::ready(0u8), |_| {
        Ok(PrimitiveArray::from_iter(7i64..15).into_array())
    }).with_evidence(Evidence::zones(Cell::ready(zones))))
}

#[test]
fn tightening_rejudges_a_kept_fact() {
    let p = group(vec![zoned(),ints(0..8)]);
    let bound = Arc::new(AtomicI64::new(10));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lt, move || Some(read.load(Relaxed).into()), ints(0..1).dtype().clone(), true, col("a"));
    let advice = Advice::new(expr.bind(p.dtype()).unwrap()).unwrap();
    let l = lattice(p, Some(lt("b",5)), &[0], Wanted::Candidates(vec![advice]), None);
    let (events, out) = trace(&l, |e| if matches!(e, Event::Decode(..)) { bound.store(5,Relaxed) });
    assert!(out.is_empty() && !events.iter().any(|e| matches!(e,Event::Emit(..))), "{events:?}");
}

#[test]
fn dictionary_ranges_are_shared_and_codes_are_not_evidence_inputs() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter((0..12).map(|x| x % 2u32)).into_array());
    let d = Arc::new(ColumnPlan::dict(codes, ints([3,7])).unwrap());
    for (bound, count) in [(2,0),(5,6)] {
        let mut l = lattice(group(vec![d.clone()]), Some(lt("a",bound)), &[0], Wanted::All, None);
        l.batch = 4;
        let (events,out) = trace(&l, |_| {});
        assert_eq!(out.len(),count);
        assert_eq!(events.iter().filter(|e| **e == Event::Eval(vec![0,1],vec![0,1])).count(), 1, "{events:?}");
        assert_eq!(events.iter().any(|e| matches!(e,Event::Decode(p,_) if p == &[0,0])),count > 0);
    }
}

#[test]
fn prices_include_row_mapping_and_list_length() {
    assert!(!Lattice::share(101,100,3.,1.));
    assert!(Lattice::share(200,100,3.,1.));
    assert!(!Lattice::share(200,100,1.,1.));
    assert!(!Lattice::select_elements(100,50,100,50,1.,8.));
    assert!(Lattice::select_elements(100,50,6400,3200,1.,8.));
}

#[test]
fn one_return_threshold_even_for_resident_evidence() {
    for (pay, expect) in [(false,true),(true,false)] {
        let l = lattice(group(vec![zoned()]), Some(lt("a",4)), &[0], Wanted::All, None);
        if pay {
            for _ in 0..2 { l.ledger.observed((ConditionId(0).into(),0), &Path::from(FieldOrdinal(0)), crate::ledger::Kind::ColumnZones,8,0); }
        }
        let (events,out) = trace(&l, |_| {});
        assert!(out.is_empty());
        assert_eq!(!events.iter().any(|e| matches!(e, Event::Decode(..))),expect);
    }
}

#[test]
fn page_evidence_and_sparse_proofs() {
    let pages = Arc::new(Plan::concat(ints(0..1).dtype().clone(), vec![zoned(),ints([0,1,8])]).unwrap());
    let l = lattice(group(vec![pages]), Some(lt("a",5)), &[0], Wanted::All, None);
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out,[8,9]);
    assert!(events.iter().all(|e| !matches!(e,Event::Decode(path,_) if path == &[0,0])), "{events:?}");
}

#[test]
fn partial_coverage_does_not_decode_a_filter_row_twice() {
    let a = ints(0..8);
    let zones = ZoneTable::from_zones(a.dtype().clone(), vec![3,8].into(), &[
        Zone { upper: Some(crate::condition::InclusiveUpper(2i64.into())), ..Default::default() },Zone::default()
    ], &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let a = Arc::new(Arc::try_unwrap(a).ok().unwrap().with_evidence(Evidence::zones(Cell::ready(zones))));
    let l = lattice(group(vec![a]), Some(lt("a",5)), &[0], Wanted::All, None);
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out,[0,1,2,3,4]);
    let mut seen = HashSet::new();
    for event in &events {
        if let Event::Decode(path,rows) = event && path == &[0] {
            assert!(rows.iter().all(|r| seen.insert(*r)), "{events:?}");
        }
    }
}

#[test]
fn range_and_spend() {
    let n = 110000;
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter((0..n).map(|x| x % 2u32)).into_array());
    let d = Arc::new(ColumnPlan::dict(codes, ints(0..65537)).unwrap());
    let mut l = lattice(group(vec![d]), Some(lt("a",1)), &[0], Wanted::All, None);
    l.batch = 50000;
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out.len(),55000);
    let sizes: Vec<_> = events.iter().filter_map(|e| match e {
        Event::Eval(p,rows) if p == &[0,1] => Some(rows.len()), _ => None,
    }).collect();
    assert_eq!(sizes,[65536,1]);
    assert!(!events.iter().any(|e| matches!(e, Event::Decode(p,rows) if p == &[0] && rows.len() == 10000)));
}

#[test]
fn bytes_in_an_earlier_ask_are_spent() {
    let a = ints(7..15);
    let zones = ZoneTable::from_zones(a.dtype().clone(), vec![8].into(),
        &[Zone { min: Some(7i64.into()), ..Zone::default() }],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let bytes = crate::plan::Span { object: 0, offset: 0, len: 1024 };
    let cell = Cell::read(bytes, move |_| Ok(crate::plan::Step::Ready(zones.clone(),0)));
    let a = Arc::new(Arc::try_unwrap(a).ok().unwrap().with_evidence(Evidence::zones(cell)));
    let g = group(vec![a.clone()]);
    for paid in [false,true] {
        // A description is mandatory. An infallible predicate may now skip deletes.
        let p = if paid {
            let child = g.clone();
            Arc::new(Plan::unopened(8,g.dtype().clone(),Cell::read(bytes, move |_| Ok(crate::plan::Step::Ready(child.clone(),0)))))
        } else { g.clone() };
        let mut l = lattice(p,Some(lt("a",5)),&[0],Wanted::All,None);
        l.sources = vec![super::Object { name: vec![1], revision: vec![2] }];
        let result = super::Serial { clock: &|| 0, pick: None, fetch: &mut |_,_| Ok(super::Bytes(vec![0;1024].into())) }.run(&l).unwrap();
        assert!(result.batches.is_empty());
        assert_eq!(result.counts.reads, u64::from(paid));
        if paid { assert_eq!(result.counts.asked,2); }
    }
}

#[test]
fn shared_table_across_groups_has_one_entry_key() {
    let values = ints([0,1]);
    let g = || {
        let codes = ColumnPlan::resident(PrimitiveArray::from_iter((0..12).map(|x| x % 2u32)).into_array());
        group(vec![Arc::new(ColumnPlan::dict(codes,values.clone()).unwrap())])
    };
    let first = g();
    let plan = Plan::concat(first.dtype().clone(), vec![first.clone(),g()]).unwrap().holding_column(&values).unwrap();
    let l = lattice(Arc::new(plan),Some(lt("a",1)),&[0],Wanted::All,None);
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out.len(),12);
    assert_eq!(events.iter().filter(|e| matches!(e, Event::Eval(_,rows) if rows == &[0,1])).count(),1,"{events:?}");
}

#[test]
fn a_deferred_output_is_only_described_after_cover() {
    let hidden = ColumnPlan::unopened(8,ints(0..1).dtype().clone(),Cell::ready(ints(0..8)));
    let plan = group(vec![ints(0..8),Arc::new(hidden)]);
    let l = lattice(plan,Some(lt("a",0)),&[1],Wanted::All,None);
    let (events,out) = trace(&l, |_| {});
    assert!(out.is_empty());
    assert!(events.iter().all(|e| !matches!(e,Event::Cell | Event::Emit(_))));
}

#[test]
fn sparse_refinement_competes_with_coarse_filter() {
    let dtype = ints(0..1).dtype().clone();
    let pages = Arc::new(Plan::concat(dtype.clone(), vec![ints(0..4),ints(4..8)]).unwrap());
    let a = Plan::array(8,dtype,crate::plan::Span { object: 0, offset: 0, len: 4096 },|_| panic!("unnecessary coarse read"))
        .with_refine(Cell::ready(pages)).unwrap();
    let mut l = lattice(group(vec![Arc::new(a)]),Some(lt("a",6)),&[0],Wanted::All,Some(Rows::all(4..5)));
    l.sources = vec![super::Object { name: vec![1], revision: vec![2] }];
    let result = super::Serial { clock: &|| 0,pick: None,fetch: &mut |_,_| panic!("coarse read") }.run(&l).unwrap();
    assert_eq!(result.batches[0].as_ref().unwrap().rows,Rows::all(4..5));
    assert_eq!(result.counts.reads,0);
}

#[test]
fn each_open_has_the_same_declarations() {
    let l = lattice(group(vec![ints(0..3)]),None,&[0],Wanted::All,None);
    let declarations = || {
        let (rows,mut facts) = l.open();
        let Ask::Enter(s) = l.next(&Region { rows },&mut facts,&[], &Script) else { panic!() };
        (0..s.layout().len() as u32).map(|i| s.layout().get(i).unwrap().work).collect::<Vec<_>>()
    };
    assert_eq!(declarations(),declarations());

}

#[test]
fn resident_deletes_can_close_before_any_data_purchase() {
    let plan = group(vec![zoned()]);
    let deleted = Plan::deleting(plan,Cell::ready(RowSet::from_range(2..6))).unwrap();
    let l = lattice(Arc::new(deleted),Some(lt("a",10)),&[0],Wanted::All,Some(Rows::all(2..6)));
    assert_eq!(trace(&l, |_| {}).0, [
        Event::Cell, Event::Open(vec![1]), Event::Decode(vec![1],vec![2,3,4,5]), Event::Close(vec![]),
    ]);
}

#[test]
fn deferred_table_is_priced_at_its_actual_length() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter((0..32).map(|x| x % 2u32)).into_array());
    let table = PrimitiveArray::from_iter([1i64,3]).into_array();
    let values = ColumnPlan::deferred_array(table.dtype().clone(),Cell::ready(table));
    let d = Arc::new(ColumnPlan::dict(codes, values).unwrap());
    let l = lattice(group(vec![d]),Some(lt("a",0)),&[0],Wanted::All,None);
    let (events,out) = trace(&l, |_| {});
    assert!(out.is_empty());
    assert!(events.contains(&Event::Eval(vec![0,1],vec![0,1])), "{events:?}");
    assert!(!events.iter().any(|e| matches!(e, Event::Open(_))));
}

#[test]
fn page_sources_compete_individually_on_their_own_rows() {
    let slow: Cell<ZoneTable> = Cell::read(crate::plan::Span { object: 0,offset: 0,len: 1<<20 }, |_| { panic!("unprofitable zone") });
    let second = Arc::new(Arc::try_unwrap(ints(0..8)).ok().unwrap().with_evidence(Evidence::zones(slow)));
    let pages = Arc::new(Plan::concat(second.dtype().clone(), vec![zoned(),second]).unwrap());
    let l = lattice(group(vec![pages]), Some(lt("a",5)), &[0], Wanted::All, None);
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out,[8,9,10,11,12]);
    assert!(!events.iter().any(|e| matches!(e,Event::Open(p) if p == &[0,0])), "{events:?}");
}

#[test]
fn failed_layout_never_asks_an_unentered_prefix() {
    let a = ints(0..4);
    let b = Plan::array(4,a.dtype().clone(),crate::plan::Span { object: 9,offset: 0,len: 8 },|_| unreachable!());
    let l = lattice(group(vec![a,Arc::new(b)]),None,&[0,1],Wanted::All,None);
    let out = super::Serial { clock: &|| 0,pick: None,fetch: &mut |_,_| unreachable!() }.run(&l).unwrap();
    assert_eq!(out.batches.len(),1);
    assert_eq!(out.counts.laid, 0, "description errors must fail directly");
    assert!(matches!(&out.batches[0], Err(scandal_next_core::seam::Failure::Format(_))));
}

#[test]
fn a_failed_optional_table_is_not_a_failed_filter() {
    let a = ints(0..8);
    let cell: Cell<ZoneTable> = Cell::read(Cell::ready(()), |_| Err(vortex_error::vortex_err!("optional failure")));
    let a = Arc::new(Arc::try_unwrap(a).ok().unwrap().with_evidence(Evidence::zones(cell)));
    let l = lattice(group(vec![a]),Some(lt("a",3)),&[0],Wanted::All,None);
    let out = super::Serial { clock: &|| 0,pick: None,fetch: &mut |_,_| unreachable!() }.run(&l).unwrap();
    assert_eq!(out.batches[0].as_ref().unwrap().rows,Rows::all(0..3));
}

#[test]
fn a_sibling_field_can_guard_a_fallible_part() {
    let p = group(vec![ints([1,0,0]),ints([0,3,9])]);
    let ratio = binary(NumericOperator::Div,lit(12i64),col("b"));
    let l = lattice(p,Some(or(gt(col("a"),lit(0i64)),gt(ratio,lit(1i64)))),&[0],Wanted::All,None);
    let out = super::Serial { clock: &|| 0,pick: None,fetch: &mut |_,_| unreachable!() }.run(&l).unwrap();
    assert_eq!(out.batches[0].as_ref().unwrap().rows,Rows::all(0..2));
}

#[test]
fn complementary_zone_tables_teach_one_joint_observation() {
    let a = ints(0..8);
    let dtype = a.dtype().clone();
    let zone = |z| Evidence::zones(Cell::ready(ZoneTable::from_zones(dtype.clone(),vec![8].into(),&[z],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap()));
    let a = Arc::try_unwrap(a).ok().unwrap()
        .with_evidence(zone(Zone { upper: Some(crate::condition::InclusiveUpper(7i64.into())), ..Default::default() }))
        .with_evidence(zone(Zone { min: Some(0i64.into()), ..Default::default() }));
    let l = lattice(group(vec![Arc::new(a)]),Some(lt("a",10)),&[0],Wanted::All,None);
    trace(&l, |_| {});
    assert_eq!(l.ledger.expected(ConditionId(0),crate::ledger::Kind::Joint),0.625);
}

#[test]
fn dictionary_page_can_prove_false_before_codes() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32;8]).into_array());
    let d = Arc::new(ColumnPlan::dict(codes,ints([5,9])).unwrap());
    let pages = Arc::new(Plan::concat(d.dtype().clone(),vec![d.clone(),ints(0..3)]).unwrap());
    let l = lattice(group(vec![pages]),Some(lt("a",2)),&[0],Wanted::All,None);
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out,[8,9]);
    assert!(!events.iter().any(|e| matches!(e, Event::Open(p) if p == &[0,0,0])), "{events:?}");
}

#[test]
fn a_cold_map_cannot_hide_a_profitable_resident_proof() {
    let slow: Cell<ZoneTable> = Cell::read(crate::plan::Span { object: 0,offset: 0,len: 1<<20 }, |_| unreachable!());
    let a = Arc::try_unwrap(zoned()).ok().unwrap().with_evidence(Evidence::zones(slow));
    let l = lattice(group(vec![Arc::new(a)]),Some(lt("a",4)),&[0],Wanted::All,None);
    let (events,out) = trace(&l, |_| {});
    assert!(out.is_empty());
    assert_eq!(events,[Event::Cell,Event::Close(vec![])]);
}

#[test]
fn deferred_pages_open_only_under_their_surviving_selection() {
    let hidden = |a: Arc<ColumnPlan>| Arc::new(ColumnPlan::unopened(a.rows(),a.dtype().clone(),Cell::ready(a)));
    let pages = |offset| Arc::new(Plan::concat(ints(0..1).dtype().clone(),vec![
        hidden(ints(offset..offset+4)),hidden(ints(offset+4..offset+8))
    ]).unwrap());
    let l = lattice(group(vec![pages(0),pages(10)]),Some(lt("a",3)),&[1],Wanted::All,None);
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out,[0,1,2]);
    assert_eq!(events.iter().filter(|e| **e == Event::Cell).count(),3);
}

#[test]
fn probable_inputs_change_order_without_issuing_a_read() {
    let a = ints(0..8);
    let crate::plan::Shape::Leaf(leaf) = a.shape() else { unreachable!() };
    let expensive = leaf.clone().likely(crate::plan::Span { object: 0,offset: 0,len: 1<<20 });
    let p = group(vec![Arc::new(ColumnPlan::leaf(8,expensive)),ints(0..8)]);
    let l = lattice(p,Some(and(lt("a",7),lt("b",0))),&[0],Wanted::All,None);
    let (events,out) = trace(&l, |_| {});
    assert!(out.is_empty());
    assert!(!events.iter().any(|e| matches!(e, Event::Open(p) if p == &[0])), "{events:?}");
}

#[test]
fn a_batch_cut_cannot_start_a_half_covered_projection_leaf() {
    let a = Arc::new(Plan::concat(ints([0]).dtype().clone(),vec![ints(0..3),ints(3..6)]).unwrap());
    let mut l = lattice(group(vec![a,ints(0..6)]),Some(lt("a",4)),&[1],Wanted::All,None);
    l.batch = 3;
    let (events,out) = trace(&l, |_| {});
    assert_eq!(out,[0,1,2,3]);
    let mut tested = vec![];
    for e in &events {
        match e {
            Event::Eval(path,rows) if path.is_empty() => tested.extend_from_slice(rows),
            Event::Open(path) if path == &[1] => assert_eq!(tested,[0,1,2,3,4,5],"{events:?}"),
            _ => {}
        }
    }
}

#[test]
fn codes_are_described_after_the_table_fails_to_exclude() {
    for packed in [false,true] {
        let codes = ColumnPlan::resident(PrimitiveArray::from_iter([1u32,0,1,0,1,0,1,0]).into_array());
        let dtype = codes.dtype().clone();
        let cell = Cell::ready(codes);
        let plan = if packed { Plan::packed(8,dtype,cell) } else { Plan::unopened(8,dtype,cell) };
        let d = Arc::new(ColumnPlan::dict(Arc::new(plan),ints([3,7])).unwrap());
        for (bound,want) in [(2,vec![]),(5,vec![1,3,5,7])] {
            let l = lattice(group(vec![d.clone()]),Some(lt("a",bound)),&[0],Wanted::All,None);
            let (events,got) = trace(&l, |_| {});
            assert_eq!(got,want);
            assert_eq!(events.iter().filter(|e| **e == Event::Cell).count(),1+usize::from(bound == 5));
        }
    }
}

#[test]
fn a_finer_dictionary_replaces_the_coarse_code_tree() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32,1,0,1]).into_array());
    let packed = Plan::packed(4,codes.dtype().clone(),Cell::read(crate::plan::Span { object:0,offset:0,len:4096 },move |_| Ok(crate::plan::Step::Ready(codes.clone(),0))));
    let coarse = ColumnPlan::dict(Arc::new(packed),ints([2,9])).unwrap();
    let fine = Arc::new(Plan::concat(coarse.dtype().clone(),vec![ints([2,9]),ints([2,9])]).unwrap());
    let a = Arc::new(coarse.with_refine(Cell::ready(fine)).unwrap());
    let l = lattice(group(vec![a]),Some(lt("a",5)),&[0],Wanted::All,Some(Rows::all(0..1)));
    let (events,rows) = trace(&l, |_| {});
    assert_eq!(rows,[0]);
    assert!(events.iter().any(|e| matches!(e,Event::Decode(p,_) if p == &[0,0,0])),"{events:?}");
}
mod topn;
mod aggregate;
mod lists;
mod nested;

mod runs;

#[test]
fn every_wrapper_guards_a_fallible_condition() {
    let p = group(vec![ints([0,1,2,0])]);
    let outer = |p, rows| Arc::new(Plan::deletes(p, Arc::new(ColumnPlan::flags(4,Cell::ready(rows)))).unwrap());
    let p = outer(outer(p,RowSet::from_range(0..1)),RowSet::from_range(3..4));
    let ratio = binary(NumericOperator::Div,lit(12i64),col("a"));
    let l = lattice(p,Some(gt(ratio,lit(1i64))),&[0],Wanted::All,None);
    assert_eq!(trace(&l, |_| {}).1,[1,2]);
}
mod planner;
mod pricing;

#[cfg(feature = "counters")]
#[test]
fn count_codec_runs_separately_from_recipes() {
    let l = lattice(group(vec![ints([1,2,3]),ints([2,3,4])]), None, &[0,1], Wanted::All, None);
    static TICK: AtomicI64 = AtomicI64::new(0);
    crate::counters::start(|| TICK.fetch_add(1,Relaxed) as u64);
    let out = super::Serial { fetch: &mut |_,_| unreachable!(), pick: None, clock: &|| 0 }.run(&l).unwrap();
    assert!(out.batches[0].is_ok());
    let counts = crate::counters::take();
    crate::counters::start(|| 0);
    assert_eq!(counts.decodes,2);
    // Charge the enclosing decode recipes as well as the codec runs.
    assert!(counts.ns[crate::counters::Phase::Decode as usize] > counts.decodes);
    assert_eq!(counts.recipes,out.counts.recipes);
}

mod division;
mod cpu;

mod roundsreview;
