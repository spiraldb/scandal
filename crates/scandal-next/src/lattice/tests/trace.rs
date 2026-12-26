use vortex_array::aggregate_fn::{AggregateFnVTableExt,fns::count::Count};
use super::*;
use std::collections::{HashMap, HashSet};
use scandal_next_core::seam::{Made, Selection, Step, Value, Work, Inputs};

#[derive(Debug, PartialEq)]
pub(super) enum Event {
    Cut(u64), Decode(Vec<u32>, Vec<u64>), Narrow(Vec<u32>, Vec<u64>),
    Eval(Vec<u32>, Vec<u64>), Emit(Vec<u64>), Close(Vec<u64>), Cell, Open(Vec<u32>),
}

fn path(id: scandal_next_core::seam::NodeId) -> Vec<u32> {
    let root = scandal_next_core::seam::Node::root(b"test");
    if root.id() == id { return vec![] }
    for a in 0..4 {
        let child = root.child(a);
        if child.id() == id { return vec![a] }
        for b in 0..4 {
            let field = child.child(b);
            if field.id() == id { return vec![a,b] }
            for c in 0..4 {
                if field.child(c).id() == id { return vec![a,b,c] }
            }
        }
    }
    panic!("unknown test node {id:?}")
}

fn ids(rows: &Rows) -> Vec<u64> { rows.as_set().to_runs_vec().into_iter().flatten().collect() }

// Interpret an ask with made values only. No registry or clock.
pub(super) fn trace(l: &Lattice, mut on: impl FnMut(&Event)) -> (Vec<Event>, Vec<u64>) {
    let (rows, facts) = l.open();
    let mut todo = vec![(Region { rows }, facts, HashMap::new(), HashMap::new())];
    let mut keys = HashSet::new();
    let mut events = vec![];
    let mut out = vec![];
    while let Some((r, mut f, mut scopes, mut values)) = todo.pop() {
        scopes.retain(|_,s: &mut Arc<scandal_next_core::seam::Scope<crate::recipes::Engine>>|
            s.layout().rows().start < r.rows.end && r.rows.start < s.layout().rows().end);
        values.retain(|(s,_),_| scopes.contains_key(s));
        let mut ready = vec![];
        loop {
            let made: Vec<_> = ready.drain(..).map(|(scope, slot)| Made {
                scope, slot, value: Ok(&values[&(scope, slot)]), ns: 0,
            }).collect();
            match l.next(&r, &mut f, &made, &Script) {
                Ask::Enter(s) => { assert!(scopes.insert(s.layout().at(), Arc::new(s)).is_none()); }
                Ask::Cut(at) | Ask::Divide(at) => {
                    assert!(r.rows.start < at && at < r.rows.end);
                    events.push(Event::Cut(at));
                    let (a,b) = l.split(&r, f, at);
                    todo.push((Region { rows: at..r.rows.end }, b, scopes.clone(), values.clone()));
                    todo.push((Region { rows: r.rows.start..at }, a, scopes, values));
                    break
                }
                Ask::Close(rows, emit) => {
                    l.closed(&mut f);
                    assert_eq!(rows.count() > 0, emit.is_some());
                    out.extend(ids(&rows));
                    let event = Event::Close(ids(&rows));
                    on(&event);
                    events.push(event);
                    break
                }
                Ask::Fail(e) => panic!("{e}"),
                Ask::Wait => panic!("no outstanding ask"),
                Ask::Slots(list) => {
                    assert!(!list.is_empty());
                    for (s,i,under) in list {
                        let spec = scopes[&s].layout().get(i).unwrap();
                        assert!(keys.insert((spec.work,spec.rows.clone(),under.clone())), "{:?}", spec.work);
                        let rows = ids(&under);
                        let event = match &spec.work {
                            Work::Decode(d) => Event::Decode(path(d.node()), rows),
                            Work::Narrow(d) => Event::Narrow(path(d.node()), rows),
                            Work::Eval(n, key, g) => {
                                if g.0 != 0 {
                                    assert!(l.query.conditions.iter().any(|c| c.is_advice() && l.tests[c.id().0 as usize].0 == *key));
                                }
                                Event::Eval(path(*n), rows)
                            },
                            Work::Emit => Event::Emit(rows),
                            Work::Cell(_) => Event::Cell,
                            Work::Open(d) => Event::Open(path(d.node())),
                        };
                        on(&event);
                        events.push(event);
                        let input = Inputs { scratch: &mut Default::default(), rows: spec.rows.clone(), under: &under,
                            values: &spec.inputs.iter().map(|a| Some(&values[&(a.scope,a.slot)])).collect::<Vec<_>>(),
                            bytes: &[] };
                        let Step::Ready(value, _) = scopes[&s].run(i,input).unwrap_or_else(|e| panic!("{e}, rows {:?} trace {events:?}",spec.rows)) else { panic!("unexpected read") };
                        assert!(values.insert((s,i),value).is_none());
                        ready.push((s,i));
                    }
                }
            }
        }
    }
    (events, out)
}

#[test]
fn random_descriptions() {
    let mut state = 721u64;
    let mut draw = |n| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
        (state >> 32) % n
    };
    for case in 0..2000 {
        let groups = 1 + draw(4);
        let mut plans = vec![];
        let mut table = vec![];
        for _ in 0..groups {
            let n = 1 + draw(12);
            let a: Vec<_> = (0..n).map(|_| draw(10) as i64).collect();
            let b: Vec<_> = (0..n).map(|_| draw(10) as i64).collect();
            let start = table.len() as i64;
            let page = draw(n) as usize;
            let mut first = if page == 0 { ints(a.clone()) } else {
                Arc::new(Plan::concat(ints([1]).dtype().clone(), vec![
                    ints(a[..page].iter().copied()), ints(a[page..].iter().copied()),
                ]).unwrap())
            };
            if draw(2) == 1 {
                let table = ZoneTable::from_zones(first.dtype().clone(), vec![n].into(),
                    &[Zone { min: Some((*a.iter().min().unwrap()).into()), ..Default::default() }],
                    &mut ExecutionCtx::new(SESSION.clone())).unwrap();
                first = Arc::new(Arc::try_unwrap(first).ok().unwrap().with_evidence(Evidence::zones(Cell::ready(table))));
            }
            plans.push(group(vec![first,ints(b.clone()),ints(start..start+n as i64)]));
            table.extend(a.into_iter().zip(b));
        }
        let (x,y) = (draw(11) as i64,draw(11) as i64);
        let limit = if draw(4) == 0 { u64::MAX } else { draw(30) };
        let rate = [0,1,500,999,1000][case % 5];
        let wanted: Vec<_> = (0..table.len() as u64).filter(|_| draw(1000) < rate).collect();
        let pass = |&i: &u64| table[i as usize].0 < x && table[i as usize].1 < y;
        let expected: Vec<_> = wanted.iter().copied().filter(pass).take(limit as usize).collect();
        let root = Arc::new(Plan::concat(plans[0].dtype().clone(), plans).unwrap());
        let rows = Rows::from(RowSet::from_indices(wanted.clone()).unwrap());
        let mut l = lattice(root, Some(and(lt("a",x),lt("b",y))), &[2], Wanted::First(limit), Some(rows));
        l.batch = 1 + draw(10);
        let (trace,actual) = trace(&l, |_| {});
        let mut closed = HashSet::new();
        let mut covered = vec![0;table.len()];
        let mut field = None;
        for e in &trace {
            match e {
                Event::Decode(p,rows) => {
                    assert!(rows.iter().all(|r| wanted.contains(r) && !closed.contains(r)), "{trace:?}");
                    if p[1] == 2 {
                        assert!(rows.iter().all(|r| covered[*r as usize] == 3 && expected.contains(r)), "{trace:?}");
                    } else { field = Some(p[1]); }
                }
                Event::Eval(p,rows) if p.len() == 1 => {
                    let i = field.take().unwrap();
                    for &row in rows {
                        assert!(!closed.contains(&row), "{trace:?}");
                        let (a,b) = table[row as usize];
                        if if i == 0 { a < x } else { b < y } {
                            covered[row as usize] |= 1 << i;
                        } else { closed.insert(row); }
                    }
                }
                Event::Open(p) if p[1] == 2 => assert!(expected.iter().any(|r|
                    covered[*r as usize] == 3 && !closed.contains(r)), "{trace:?}"),
                Event::Close(rows) => closed.extend(rows),
                _ => {}
            }
        }
        assert_eq!(actual, expected, "case {case} {trace:?}");
    }
}

/// Script Made without running any of the laid recipes. Two partial
/// deliveries exercise the boundary between Wait and the next decision.
#[test]
fn table_of_rounds() {
    for (wanted, pass, expected) in [
        (Rows::empty(),Rows::empty(),"close"),
        (Rows::all(0..4),Rows::empty(),"enter ask wait close"),
        (Rows::all(0..4),Rows::all(1..3),"enter ask wait enter ask wait close"),
        (Rows::all(2..4),Rows::all(2..4),"enter ask wait enter ask wait close"),
    ] {
        let l = lattice(group(vec![ints(0..4),ints(4..8)]),Some(lt("a",3)),&[1],Wanted::All,Some(wanted.clone()));
        let (rows,mut facts) = l.open();
        let region = Region { rows };
        let result = Value::new(pass.clone());
        let mut got = vec![];
        let mut made = vec![];
        let mut delayed = vec![];
        for _ in 0..10 {
            let ask = l.next(&region,&mut facts,&made, &Script);
            made.clear();
            match ask {
                Ask::Enter(_) => got.push("enter"),
                Ask::Slots(list) => {
                    let first = !got.contains(&"ask");
                    got.push("ask");
                    for (scope,slot,under) in list {
                        let row = Made { scope,slot,value: Ok(&result),ns: 0 };
                        delayed.push(row);
                        if first && slot > 0 { assert_eq!(under,wanted); }
                        else if slot > 0 { assert_eq!(under,pass); }
                    }
                    made.push(delayed.remove(0));
                }
                Ask::Fail(e) => panic!("{e}"),
                Ask::Wait => { got.push("wait"); made.append(&mut delayed); }
                Ask::Close(rows,id) => {
                    l.closed(&mut facts);
                    got.push("close");
                    assert_eq!(rows,pass);
                    assert_eq!(id.is_some(),pass.count() > 0);
                    break
                }
                Ask::Cut(_) | Ask::Divide(_) => panic!("single batch"),
            }
        }
        assert_eq!(got.join(" "),expected);
    }
}

#[test]
fn cut_while_a_projection_is_outstanding() {
    let mut l = lattice(group(vec![ints(0..6)]),None,&[0],Wanted::First(4),None);
    l.batch = 3;
    let (rows,mut f) = l.open();
    let r = Region { rows };
    let Ask::Enter(scope) = l.next(&r,&mut f,&[], &Script) else { panic!() };
    let Ask::Slots(asks) = l.next(&r,&mut f,&[], &Script) else { panic!() };
    let v = Value::new(());
    let made = |&(scope,slot,_)| Made { scope,slot,value: Ok(&v),ns: 0 };
    let first = made(&asks[0]);
    assert!(matches!(l.next(&r,&mut f,&[first], &Script),Ask::Cut(3)));
    let (mut left,mut right) = l.split(&r,f,3);
    let rest = asks[1..].iter().map(made).collect::<Vec<_>>();
    let Ask::Close(rows,Some(_)) = l.next(&Region { rows: 0..3 },&mut left,&rest, &Script) else { panic!() };
    assert_eq!(rows,Rows::all(0..3));
    let r = Region { rows: 3..6 };
    let inherited = if scope.layout().rows().end > 3 { &rest[..] } else { &[] };
    assert!(matches!(l.next(&r,&mut right,inherited, &Script),Ask::Enter(_)));
    let Ask::Slots(list) = l.next(&r,&mut right,&[], &Script) else { panic!() };
    assert_eq!(list.last().unwrap().2,Rows::all(3..4));
}

#[test]
fn aggregate_and_predicate_over_the_same_expression_have_distinct_keys_at_generation_zero() {
    let p = group(vec![ints(0..4)]);
    let filter = lt("a",10).bind(p.dtype()).unwrap();
    let count = scandal::plan::AggRequest::expr(filter.clone(),Count.bind(Default::default()));
    let scan = ScanQuery { rows:None,filter:Some(filter),emit:scandal::plan::Emit::scalar_aggregate(vec![count]),ordered:true,wanted:Wanted::All };
    let l = Lattice::new(b"test",p,scan,SESSION.clone()).unwrap();
    let (_,out) = trace(&l, |_| {});
    assert_eq!(out,[0,1,2,3]);
}
