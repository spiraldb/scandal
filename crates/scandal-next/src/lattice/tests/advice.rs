use super::*;
use crate::lattice::{Bytes,Goal,Object,Serial};
use super::planner::data;
use super::aggregate::run;
use vortex_functions::expr::is_null;
use vortex_array::ArrayRef;
use vortex_array::arrays::{Dict,StructArray};
use vortex_array::arrays::struct_::StructArrayExt;

fn advised(p:&Plan, expr:Expression) -> Wanted {
    Wanted::Candidates(vec![Advice::new(expr.bind(p.dtype()).unwrap()).unwrap()])
}

#[test]
fn a_projected_key_is_tested_once_and_only_survivors_need_the_payload() {
    let p = group(vec![ints(0..8),ints(8..16)]);
    let wanted = advised(&p,lt("a",2));
    let l = lattice(p,None,&[0,1],wanted,None);
    let (events,rows) = trace(&l, |_| {});
    assert_eq!(rows,[0,1]);
    assert!(events.contains(&Event::Decode(vec![1],vec![0,1])), "{events:?}");
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Decode(p,_) if p == &[0])).count(),1);
}

#[test]
fn a_row_trial_shares_the_projection_read_and_still_filters_before_emit() {
    let p = group(vec![Arc::new(data(128,0)),Arc::new(data(128,4096))]);
    let wanted = advised(&p,lt("a",32));
    let mut l = lattice(p,None,&[0,1],wanted,None);
    l.sources.push(Object { name:b"file".to_vec(),revision:vec![] });
    let mut core = scandal_next_core::seam::serial::Stepped::start(&l,||0).with_link(Script.link());
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let mut spans = reads.iter().map(|r| r.span().bytes.clone()).collect::<Vec<_>>();
    spans.sort_by_key(|s| s.start);
    assert_eq!(spans,[0..4096,4096..8192]);

    for read in reads.drain(..) {
        let len = read.span().len();
        read.take(0).complete(Ok(Bytes(vec![0;len as usize].into())),0);
    }
    while core.turn(&mut reads).unwrap() {}
    assert_eq!(core.next().unwrap().unwrap().rows,Rows::all(0..32));
    assert!(reads.is_empty() && core.done() && core.next().is_none());
}

#[test]
fn skipping_an_unprofitable_test_preserves_every_host_match() {
    let p = group(vec![ints(0..16),ints(16..32)]);
    let wanted = advised(&p,lt("a",15));
    let l = lattice(p,Some(lt("b",29)),&[0,1],wanted,None);
    l.ledger.filtered((Goal::Advice(ConditionId(1)),0),1000,1,10000);
    let (events,rows) = trace(&l, |_| {});
    assert_eq!(rows,(0..13).collect::<Vec<_>>());
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Eval(p,_) if p.is_empty())).count(),1);
}

#[test]
fn advice_does_not_buy_an_expensive_unprojected_key() {
    let p = group(vec![Arc::new(data(8,0)),ints(0..8)]);
    let wanted = advised(&p,lt("a",3));
    let emit = Path::project(p.dtype(),vec![FieldOrdinal(1).into()]).unwrap();
    let (out,reads) = run(p,emit,None,wanted);
    assert!(reads.is_empty());
    assert_eq!(out.len(),8);
}

#[test]
fn late_advice_and_a_tighter_generation_each_get_a_fresh_price() {
    let g = group(vec![ints(0..8),ints(8..16)]);
    let p = Arc::new(Plan::concat(g.dtype().clone(),vec![g.clone(),g.clone(),g]).unwrap());
    let bound = Arc::new(AtomicI64::new(-1));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lt,move || {
        let n = read.load(Relaxed);
        (n >= 0).then(|| n.into())
    },ints([1]).dtype().clone(),true,col("a"));
    let wanted = advised(&p,expr);
    let l = lattice(p,None,&[0,1],wanted,None);
    let (events,rows) = trace(&l, |e| if let Event::Emit(rows) = e {
        bound.store(if rows[0] == 0 { 8 } else { 2 },Relaxed);
    });
    assert_eq!(rows,(0..18).collect::<Vec<_>>(),"{events:?}");
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Eval(p,_) if p.len()==1)).count(),2);
}

#[test]
fn a_bound_published_during_the_projection_read_precedes_decode() {
    let p = group(vec![ints(0..8),Arc::new(data(8,0))]);
    let bound = Arc::new(AtomicI64::new(-1));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lt,move || {
        let n = read.load(Relaxed);
        (n >= 0).then(|| n.into())
    },ints([1]).dtype().clone(),true,col("b"));
    let wanted = advised(&p,expr);
    let mut l = lattice(p,None,&[0,1],wanted,None);
    l.sources.push(Object { name:b"file".to_vec(),revision:vec![] });
    let out = Serial { clock:&|| 0,pick:None,fetch:&mut |_,span| {
        bound.store(3,Relaxed);
        Ok(Bytes(vec![0;span.len() as usize].into()))
    }}.run(&l).unwrap();
    assert_eq!(out.batches.len(),1);
    assert_eq!(out.batches[0].as_ref().unwrap().rows,Rows::all(0..3));
}

#[test]
fn an_unselective_sample_retires_only_its_own_row_test() {
    let g = group(vec![ints(0..16),ints(16..32)]);
    let p = Arc::new(Plan::concat(g.dtype().clone(),vec![g.clone(),g]).unwrap());
    let wanted = advised(&p,and(lt("a",16),lt("b",20)));
    let l = lattice(p,None,&[0,1],wanted,None);
    let (events,rows) = trace(&l, |_| {});
    assert_eq!(rows,[0,1,2,3,16,17,18,19]);
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Eval(p,_) if p.len()==1)).count(),3);
}

#[test]
fn host_recheck_is_exact_after_sparse_filters_and_multicolumn_advice() {
    let p = group(vec![ints(0..64),ints((0..64).rev()),ints(100..164)]);
    let test = or(lt("a",7),lt("b",15));
    for rejected in [0,999] {
        let wanted = advised(&p,test.clone());
        let rows = Rows::from(RowSet::from_indices((0..64).filter(|i| i%3!=1).collect()).unwrap());
        let l = lattice(p.clone(),Some(lt("c",158)),&[0,1,2],wanted,Some(rows));
        l.ledger.filtered((Goal::Advice(ConditionId(1)),0),1000,rejected,3000);
        let (_,out) = trace(&l, |_| {});
        let passes = |i:&u64| *i < 7 || *i > 48;
        let expected:Vec<_> = (0..58).filter(|i| i%3!=1).filter(passes).collect();
        if rejected > 0 { assert_eq!(out,expected); }
        assert_eq!(out.into_iter().filter(passes).collect::<Vec<_>>(),expected);
    }
}

#[test]
fn an_in_flight_pass_cannot_certify_the_next_generation() {
    let p = group(vec![ints(0..8),ints(8..16)]);
    let bound = Arc::new(AtomicI64::new(6));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lt,move || Some(read.load(Relaxed).into()),
        ints([1]).dtype().clone(),true,col("a"));
    let wanted = advised(&p,expr);
    let l = lattice(p,None,&[0,1],wanted,None);
    let (events,rows) = trace(&l, |e| if matches!(e,Event::Eval(p,_) if p.is_empty()) {
        bound.store(2,Relaxed);
    });
    assert_eq!(rows,[0,1]);
    let probes:Vec<_> = events.iter().filter_map(|e| match e {
        Event::Eval(p,rows) if p.is_empty() => Some(rows.len()),
        _ => None,
    }).collect();
    assert_eq!(probes,[8,6]);
}

#[test]
fn a_single_projected_join_key_can_earn_a_second_probe() {
    let g = group(vec![ints(0..64)]);
    let p = Arc::new(Plan::concat(g.dtype().clone(),vec![g.clone(),g]).unwrap());
    let wanted = advised(&p,lt("a",2));
    let l = lattice(p,None,&[0],wanted,None);
    let (_,rows) = trace(&l, |_| {});
    assert_eq!(rows,[0,1,64,65]);
}

#[test]
fn inclusive_heap_bound_preserves_ties_and_null_placement() {
    let codes = PrimitiveArray::from_option_iter((0..64).map(|i| match i % 4 {
        0 => None,
        1 => Some(0u32),
        2 => Some(1),
        _ => Some(2),
    }));
    let key = ColumnPlan::dict(ColumnPlan::resident(codes.into_array()),ints([4,5,6])).unwrap();
    let p = group(vec![Arc::new(key),ints(0..64)]);
    for nulls_first in [false,true] {
        for (op,excluded) in [(CompareOperator::Lte,3),(CompareOperator::Gte,1)] {
            let cmp = dynamic(op,|| Some(5i64.into()),ints([5]).dtype().clone(),true,col("a"));
            let expr = if nulls_first { or(is_null(col("a")),cmp) } else { cmp };
            let l = lattice(p.clone(),None,&[0,1],advised(&p,expr),None);
            let (events,rows) = trace(&l, |_| {});
            let expected = (0..64).filter(|i| i%4 != excluded && (nulls_first || i%4 != 0));
            assert_eq!(rows,expected.collect::<Vec<_>>(),"{events:?}");
        }
    }
}

#[test]
fn a_closed_batch_stays_frozen_while_the_next_key_is_opened_and_decoded() {
    let group = group(vec![ints(0..8),ints(0..8)]);
    let p = Arc::new(Plan::concat(group.dtype().clone(),vec![group.clone(),group]).unwrap());
    let bound = Arc::new(AtomicI64::new(7));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lte,move || Some(read.load(Relaxed).into()),
        ints([1]).dtype().clone(),true,col("a"));
    let l = lattice(p.clone(),None,&[0,1],advised(&p,expr),None);
    let (events,rows) = trace(&l, |e| match e {
        Event::Close(rows) if rows.last() == Some(&7) => bound.store(6,Relaxed),
        Event::Open(path) if path == &[1,0] => bound.store(4,Relaxed),
        Event::Decode(path,_) if path == &[1,0] => bound.store(2,Relaxed),
        _ => {}
    });
    assert_eq!(bound.load(Relaxed),2,"{events:?}");
    assert_eq!(rows,(0..11).collect::<Vec<_>>(),"{events:?}");
}

#[test]
fn the_heap_gets_a_prefix_then_the_tightened_bound_filters_the_covered_tail() {
    let p = group(vec![ints(0..64),ints(0..64)]);
    let bound = Arc::new(AtomicI64::new(-1));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lte, move || {
        let value = read.load(Relaxed);
        (value >= 0).then(|| value.into())
    },ints([1]).dtype().clone(),true,col("a"));
    let mut l = lattice(p.clone(),Some(lt("b",60)),&[0],advised(&p,expr),None);
    l.top_k(crate::scan::TopK { field: FieldOrdinal(0), descending: false, fetch: 3 });
    assert!(l.bound_sensitive());
    let (events,rows) = trace(&l, |e| if let Event::Close(rows) = e && !rows.is_empty() {
        bound.store(2,Relaxed);
    });
    assert_eq!(rows,[0,1,2],"{events:?}");
}

#[test]
fn a_tighter_heap_during_an_entry_test_reprices_the_surviving_codes() {
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter((0..64).map(|i| i%4u32)).into_array());
    let d = Arc::new(ColumnPlan::dict(codes,ints(0..4)).unwrap());
    let p = group(vec![d,ints(0..64)]);
    let bound = Arc::new(AtomicI64::new(2));
    let read = bound.clone();
    let expr = dynamic(CompareOperator::Lte,move || Some(read.load(Relaxed).into()),
        ints([1]).dtype().clone(),true,col("a"));
    let l = lattice(p.clone(),None,&[0,1],advised(&p,expr),None);
    let mut entries = 0;
    let (events,rows) = trace(&l, |e| if let Event::Eval(path,values) = e && path == &[0,1] {
        assert_eq!(values,&[0,1,2,3]);
        entries += 1;
        bound.store(1,Relaxed);
    });
    assert_eq!(entries,2,"{events:?}");
    assert_eq!(rows,(0..64).filter(|i| i%4 <= 1).collect::<Vec<_>>());
}

#[test]
fn a_late_heap_can_tighten_after_more_than_one_delivery() {
    for publish in [false,true] {
        let p = group(vec![ints(0..128),ints(0..128)]);
        let bound = Arc::new(AtomicI64::new(-1));
        let read = bound.clone();
        let expr = dynamic(CompareOperator::Lte,move || {
            let n = read.load(Relaxed);
            (n >= 0).then(|| n.into())
        },ints([1]).dtype().clone(),true,col("a"));
        let mut l = lattice(p.clone(),Some(lt("b",120)),&[0],advised(&p,expr),None);
        l.top_k(crate::scan::TopK { field:FieldOrdinal(0),descending:false,fetch:3 });
        let mut delivered = vec![];
        let (events,rows) = trace(&l,|e| if let Event::Close(batch) = e && !batch.is_empty() {
            delivered.push(batch.len());
            if publish && delivered.len() == 2 { bound.store(2,Relaxed); }
        });
        let end = if publish { 6 } else { 120 };
        assert_eq!(rows,(0..end).collect::<Vec<_>>(),"{events:?}");
        assert_eq!(&delivered[..2],&[3,3]);
        if !publish { assert!(delivered.len() <= 7,"{delivered:?}"); }
        assert_eq!(events.iter().filter(|e| matches!(e,Event::Decode(p,_) if p == &[1])).count(),1);
    }
}

#[test]
fn a_small_empty_sample_does_not_retire_a_stable_heap_probe() {
    let p = group(vec![ints(0..1024)]);
    let mut l = lattice(p.clone(),None,&[0],advised(&p,lt("a",2)),None);
    l.top_k(crate::scan::TopK { field:FieldOrdinal(0),descending:false,fetch:3 });
    l.ledger.filtered((Goal::Advice(ConditionId(0)),0),3,3,30_000);
    let (events,rows) = trace(&l, |_| {});
    assert_eq!(rows,[0,1],"{events:?}");
}

#[test]
fn covered_heap_deliveries_share_the_decoded_guard_column() {
    let p = group(vec![ints(0..128)]);
    let expr = dynamic(CompareOperator::Lte,|| None,ints([1]).dtype().clone(),true,col("a"));
    let mut l = lattice(p.clone(),Some(lt("a",120)),&[0],advised(&p,expr),None);
    l.top_k(crate::scan::TopK { field:FieldOrdinal(0),descending:false,fetch:3 });
    let (events,rows) = trace(&l, |_| {});
    assert_eq!(rows,(0..120).collect::<Vec<_>>());
    assert_eq!(events.iter().filter(|e| matches!(e,Event::Decode(p,_) if p == &[0])).count(),1,"{events:?}");
}

#[test]
fn short_ranked_deliveries_preserve_nullable_codes_without_exporting_the_table() {
    let codes = PrimitiveArray::from_option_iter([Some(37u32),None,Some(4),Some(37)]);
    let key = ColumnPlan::dict(ColumnPlan::resident(codes.into_array()),ints(0..128)).unwrap();
    let p = group(vec![Arc::new(key)]);
    let expr = dynamic(CompareOperator::Lte,|| None,ints([1]).dtype().clone(),true,col("a"));
    let mut l = lattice(p.clone(),None,&[0],advised(&p,expr),None);
    l.top_k(crate::scan::TopK { field:FieldOrdinal(0),descending:false,fetch:2 });
    let output = Serial { fetch:&mut |_,_| unreachable!(),clock:&|| 0,pick:None }.run(&l).unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut values = vec![];
    for batch in output.batches {
        let array = batch.unwrap().value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx).unwrap();
        let field = array.unmasked_field(0);
        assert!(!field.is::<Dict>());
        for i in 0..field.len() {
            values.push(field.execute_scalar(i,&mut ctx).unwrap().as_primitive().typed_value::<i64>());
        }
    }
    assert_eq!(values,[Some(37),None,Some(4),Some(37)]);
}
