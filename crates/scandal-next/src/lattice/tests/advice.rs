use super::*;
use crate::lattice::Goal;
use super::planner::data;
use super::aggregate::run;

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
