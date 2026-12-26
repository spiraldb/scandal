//! Review of 104a3a49. Synthetic plans only, with the serial core.
use std::sync::{Arc, LazyLock};
use scandal::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::lattice::{Lattice, Serial};
use scandal_next::plan::{Cell, Children, ColumnPlan, Plan, Step};
use scandal_next::scan::{Query, Wanted};
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use scandal::kernel::RowSet;
use scandal::plan::{AggRequest, Emit};
use scandal_next::condition::{Conditions, Advice, InclusiveUpper, Zone, ZoneTable};
use scandal_next::plan::{Evidence, Span};
use scandal_next::lattice::{Bytes, Object};
use scandal_next_core::seam::serial::Stepped;
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::{min::Min, max::Max, sum::Sum}};
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_expr::{and, binary, col, get_item, gt, lit, lt, or};
use vortex_functions::expr::{dynamic, is_null};

static SESSION: LazyLock<vortex_session::VortexSession> = LazyLock::new(scandal::session::new_scan_session);

fn schema(names: &[&'static str], cols: &[Arc<ColumnPlan>], nulls: Nullability) -> DType {
    DType::Struct(StructFields::new(names.iter().copied().collect(),
        cols.iter().map(|p| p.dtype().clone()).collect()), nulls)
}

fn group(names: &[&'static str], cols: Vec<Arc<ColumnPlan>>) -> Arc<Plan> {
    let dtype = schema(names, &cols, Nullability::NonNullable);
    Arc::new(Plan::group(cols[0].rows(), dtype, Children::resident(cols)).unwrap())
}

fn nested(x: Arc<ColumnPlan>, valid: Vec<bool>) -> Arc<ColumnPlan> {
    let dtype = schema(&["x"], std::slice::from_ref(&x), Nullability::Nullable);
    let bits = ColumnPlan::resident(BoolArray::from_iter(valid).into_array());
    Arc::new(ColumnPlan::structure(x.rows(), dtype, Children::resident(vec![x]), Some(bits)).unwrap())
}

#[test]
fn project_whole_nullable_struct() {
    let x = ColumnPlan::resident(PrimitiveArray::from_iter([3i64, 9]).into_array());
    let p = group(&["s"], vec![nested(x, vec![true, false])]);
    let emit = Path::project(p.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let q = Query { rows: None, filter: None, emit, ordered: true, wanted: Wanted::All };
    let l = Lattice::new(b"s", p, q, SESSION.clone()).unwrap();
    let out = Serial { fetch: &mut |_,_| unreachable!(), clock: &|| 0, pick: None }.run(&l).unwrap();
    let batch = out.batches[0].as_ref().unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let a = batch.value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx).unwrap();
    let s = a.unmasked_field(0);
    assert!(!s.execute_scalar(0, &mut ctx).unwrap().is_null());
    assert!(s.execute_scalar(1, &mut ctx).unwrap().is_null());
}

#[test]
#[ignore = "known failure on 104a3a49"]
fn dictionary_with_packed_values() {
    let values = ColumnPlan::resident(PrimitiveArray::from_iter([3i64, 9]).into_array());
    let packed = ColumnPlan::packed(2, values.dtype().clone(), Cell::ready(values));
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([1u32, 0]).into_array());
    let p = group(&["d"], vec![Arc::new(ColumnPlan::dict(codes, Arc::new(packed)).unwrap())]);
    let emit = Path::project(p.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let q = Query { rows: None, filter: None, emit, ordered: true, wanted: Wanted::All };
    let l = Lattice::new(b"d", p, q, SESSION.clone()).unwrap();
    let out = Serial { fetch: &mut |_,_| unreachable!(), clock: &|| 0, pick: None }.run(&l).unwrap();
    let batch = out.batches[0].as_ref().unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let a = batch.value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx).unwrap();
    assert_eq!(a.unmasked_field(0).execute_scalar(0, &mut ctx).unwrap().as_primitive().as_::<i64>(), Some(9));
}

#[test]
#[ignore = "empty root emits no state on 104a3a49"]
fn empty_root_scalar() {
    let p = group(&["a"], vec![ColumnPlan::resident(PrimitiveArray::from_iter([] as [i64;0]).into_array())]);
    let emit = Emit::scalar_aggregate(vec![AggRequest::row_count()]);
    let q = Query { rows:None, filter:None, emit, ordered:true, wanted:Wanted::All };
    let l = Lattice::new(b"empty",p,q,SESSION.clone()).unwrap();
    let out = Serial { fetch:&mut |_,_| unreachable!(),clock:&|| 0,pick:None }.run(&l).unwrap();
    assert_eq!(out.batches.len(),1,"COUNT(*) should emit its zero state");
}

#[test]
#[ignore = "the initial price misses More on 104a3a49"]
fn one_survivor_cold_index() {
    let a = PrimitiveArray::from_iter(0..8i64).into_array();
    let t = ZoneTable::from_zones(a.dtype().clone(),[8].into(),
        &[Zone { min:Some(0i64.into()), ..Default::default() }],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let map = Cell::read(None::<Span>, move |part| Ok(match part {
        None => Step::More(Span { object:0,offset:1024,len:65536 }),
        Some(_) => Step::Ready(t.clone(),0),
    }));
    let leaf = ColumnPlan::array(8,a.dtype().clone(),Span { object:0,offset:0,len:64 },move |_| Ok(a.clone()));
    let p = group(&["a"],vec![Arc::new(leaf.with_evidence(Evidence::zones(map)))]);
    let emit = Path::project(p.dtype(),vec![FieldOrdinal(0).into()]).unwrap();
    let filter = Some(lt(col("a"),lit(3i64)).bind(p.dtype()).unwrap());
    let q = Query { rows:Some(RowSet::from_range(1..2)),filter,emit,ordered:true,wanted:Wanted::All };
    let mut l = Lattice::new(b"cost",p,q,SESSION.clone()).unwrap();
    l.sources.push(Object { name:b"data".to_vec(),revision:vec![] });
    let out = Serial { fetch:&mut |_,s| Ok(Bytes(vec![0;s.len() as usize].into())),clock:&|| 0,pick:None }.run(&l).unwrap();
    assert_eq!(out.batches[0].as_ref().unwrap().rows.as_set(),&RowSet::from_range(1..2));
    assert_eq!(out.counts.bytes,64);
}

#[test]
#[ignore = "the common boundary delays a covered leaf on 104a3a49"]
fn covered_prefix_can_start() {
    let leaf = |offset, n| Arc::new(ColumnPlan::array(n, DType::Primitive(vortex_array::dtype::PType::I64,Nullability::NonNullable),
        Span {object:0,offset,len:64}, move |_| Ok(PrimitiveArray::from_iter(0..n as i64).into_array())));
    let a = leaf(0,4);
    let projection = ColumnPlan::concat(a.dtype().clone(),vec![a.clone(),leaf(100,4)]).unwrap();
    let t = ZoneTable::from_zones(a.dtype().clone(),[4,8].into(), &[
        Zone { upper:Some(InclusiveUpper(3i64.into())), ..Default::default() }, Zone::default(),
    ], &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    let filter = Arc::try_unwrap(leaf(300,8)).ok().unwrap().with_evidence(Evidence::zones(Cell::ready(t.clone())));
    let p = group(&["a","b","c"],vec![Arc::new(projection),leaf(200,8),Arc::new(filter)]);
    let emit = Path::project(p.dtype(),vec![FieldOrdinal(0).into(),FieldOrdinal(1).into()]).unwrap();
    let filter = Some(lt(col("c"),lit(4i64)).bind(p.dtype()).unwrap());
    let conditions = Conditions::compile(p.dtype(),filter.as_ref(),&[],&SESSION).unwrap();
    let proof = conditions.iter().next().unwrap().prove(0..8, &[(&FieldOrdinal(2).into(), &t)],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    assert!((0..4).all(|i| !proof.permits(i,false)));
    assert!((4..8).all(|i| proof.permits(i,false) && proof.permits(i,true)));
    let q = Query { rows:None,filter,emit,ordered:true,wanted:Wanted::All };
    let mut l = Lattice::new(b"prefix",p,q,SESSION.clone()).unwrap();
    l.batch = 4;
    l.sources.push(Object { name:b"data".to_vec(),revision:vec![] });
    let mut core = Stepped::start(&l,|| 0);
    let mut reads = vec![];
    while core.turn(&mut reads).unwrap() {}
    let offsets: Vec<_> = reads.iter().map(|r|r.span.bytes.start).collect();
    assert!(offsets.contains(&0) && !offsets.contains(&200), "pending {offsets:?}");
}

struct Random(u64);
impl Random {
    fn draw(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 32) as usize) % n
    }
    fn yes(&mut self) -> bool { self.draw(2) == 0 }

    // Bounds enclose physical non-null payloads. Sometimes omit counts.
    fn stats(&mut self, p: &ColumnPlan, vals: &[Option<i64>]) -> ZoneTable {
        let mut ends = vec![];
        let mut zones = vec![];
        let mut i = 0;
        let width = 1 + self.draw(vals.len());
        for part in vals.chunks(width) {
            i += part.len();
            ends.push(i as u64);
            let lo = part.iter().copied().flatten().min();
            let hi = part.iter().copied().flatten().max();
            let a = self.draw(3) as i64;
            let b = self.draw(3) as i64;
            zones.push(Zone {
                min: lo.map(|x| (x-a).into()), upper: hi.map(|x| InclusiveUpper((x+b).into())),
                min_exact: lo.is_some() && a == 0, max_exact: hi.is_some() && b == 0,
                null_count: self.yes().then_some(part.iter().filter(|x| x.is_none()).count() as u64),
                ..Zone::default()
            });
        }
        ZoneTable::from_zones(p.dtype().clone(), ends.into(), &zones,
            &mut ExecutionCtx::new(SESSION.clone())).unwrap()
    }
    fn annotate(&mut self, p: Arc<ColumnPlan>, vals: &[Option<i64>]) -> Arc<ColumnPlan> {
        if self.draw(4) == 0 { return p }
        let t = self.stats(&p, vals);
        Arc::new(Arc::try_unwrap(p).ok().unwrap().with_evidence(Evidence::zones(Cell::ready(t))))
    }

    fn block(&mut self, rows: &mut Vec<Row>) -> Arc<Plan> {
        let n = 2 + self.draw(15);
        let start = rows.len();
        let values: Vec<Option<i64>> = (0..1+self.draw(6)).map(|_| {
            (self.draw(6) != 0).then(|| self.draw(7) as i64-2)
        }).collect();
        let codes: Vec<Option<u32>> = (0..n).map(|_| (self.draw(7) != 0).then(|| self.draw(values.len()) as u32)).collect();
        let d: Vec<_> = codes.iter().map(|c| c.and_then(|i| values[i as usize])).collect();
        let x: Vec<_> = (0..n).map(|_| (self.draw(6) != 0).then(|| self.draw(6) as i64)).collect();
        let valid: Vec<_> = (0..n).map(|_| self.draw(4) != 0).collect();
        let k: Vec<_> = (0..n).map(|_| self.draw(30) as i64).collect();
        let deletes = self.draw(3);
        let mut gone = vec![];
        for i in 0..n {
            let dead = deletes > 0 && self.draw(4) == 0;
            if dead { gone.push(i as u64) }
            rows.push(Row { d: d[i], x: if valid[i] { x[i] } else { None }, k:k[i], dead });
        }
        let paged = std::env::var_os("PAGES").is_some();
        let c = ColumnPlan::resident(PrimitiveArray::from_option_iter(codes.clone()).into_array());
        let v = ColumnPlan::resident(PrimitiveArray::from_option_iter(values).into_array());
        let dict = if paged {
            let width = 1+self.draw(5);
            let mut pages = vec![];
            for (indices, data) in codes.chunks(width).zip(d.chunks(width)) {
                let leaf = if self.yes() {
                    let c = ColumnPlan::resident(PrimitiveArray::from_option_iter(indices.iter().copied()).into_array());
                    Arc::new(ColumnPlan::dict(c,v.clone()).unwrap())
                } else {
                    ColumnPlan::resident(PrimitiveArray::from_option_iter(data.iter().copied()).into_array())
                };
                let leaf = self.annotate(leaf,data);
                pages.push(if self.yes() {
                    Arc::new(ColumnPlan::packed(leaf.rows(),leaf.dtype().clone(),Cell::ready(leaf)))
                } else { leaf });
            }
            Arc::new(ColumnPlan::concat(pages[0].dtype().clone(),pages).unwrap().holding_column(&v).unwrap())
        } else if self.yes() { Arc::new(ColumnPlan::dict(c,v).unwrap()) }
            else { ColumnPlan::resident(PrimitiveArray::from_option_iter(d.clone()).into_array()) };
        let dict = self.annotate(dict, &d);
        let child = ColumnPlan::resident(PrimitiveArray::from_option_iter(x.clone()).into_array());
        let child = if paged {
            let pages: Vec<_> = x.chunks(1+self.draw(5)).map(|part| {
                let p = ColumnPlan::resident(PrimitiveArray::from_option_iter(part.iter().copied()).into_array());
                self.annotate(p,part)
            }).collect();
            Arc::new(ColumnPlan::concat(child.dtype().clone(),pages).unwrap())
        } else { child };
        let s = nested(self.annotate(child,&x), valid);
        let a = PrimitiveArray::from_iter(k.clone()).into_array();
        let key = Arc::new(ColumnPlan::array(n as u64, a.dtype().clone(),
            Span { object:0, offset:start as u64*128, len:64 }, move |_| Ok(a.clone())));
        let key = self.annotate(key, &k.into_iter().map(Some).collect::<Vec<_>>());
        let p = group(&["d","s","k"], vec![dict,s,key]);
        if deletes == 0 { p } else {
            Arc::new(Plan::deleting(p, Cell::ready(RowSet::from_indices(gone).unwrap())).unwrap())
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Row { d:Option<i64>, x:Option<i64>, k:i64, dead:bool }
type State = (i64,i64,Option<i64>,Option<i64>);
type Groups = BTreeMap<Option<i64>, State>;

fn merge(g: &mut Groups, key: Option<i64>, (count,sum,min,max): State) {
    let s = g.entry(key).or_default();
    s.0 += count;
    s.1 += sum;
    s.2 = s.2.into_iter().chain(min).min();
    s.3 = s.3.into_iter().chain(max).max();
}

fn case(seed: u64) -> Result<(),String> {
    let mut rng = Random(seed ^ 0x31355ac2);
    let mut rows = vec![];
    let groups: Vec<_> = (0..1+rng.draw(4)).map(|_| rng.block(&mut rows)).collect();
    let p = Arc::new(Plan::concat(groups[0].dtype().clone(),groups).unwrap());
    let schema = p.dtype();
    let mode = rng.draw(6);
    let grouped = mode == 4;
    let aggregate = mode >= 4;
    let top = mode == 3;
    let limit = if mode == 2 { rng.draw(9) } else { usize::MAX };
    let k = 1+rng.draw(4);
    let threshold = rng.draw(9) as i64-2;
    let pred = rng.draw(10);
    let x = || get_item("x",col("s"));
    let div = || gt(binary(NumericOperator::Div,lit(12i64),x()),lit(3i64));
    let pos = || gt(x(),lit(0i64));
    let small = || lt(col("d"),lit(threshold));
    let filter = match pred {
        0 => None,
        1 => Some(small()),
        2 => Some(and(small(),pos())),
        3 => Some(or(is_null(x()),small())),
        4 => Some(is_null(col("d"))),
        5 => Some(and(pos(),div())),
        6 => Some(and(and(small(),pos()),div())),
        7 => Some(or(lt(x(),lit(1i64)),div())),
        8 if !top && mode != 2 => Some(div()),
        _ => Some(is_null(x())),
    };
    let emit = if aggregate {
        let requests = vec![AggRequest::row_count(),
            AggRequest::top_field(schema,FieldOrdinal(2),Sum.bind(Default::default())).unwrap(),
            AggRequest::top_field(schema,FieldOrdinal(0),Min.bind(Default::default())).unwrap(),
            AggRequest::top_field(schema,FieldOrdinal(0),Max.bind(Default::default())).unwrap()];
        if grouped { Emit::grouped_aggregate(vec![col("d").bind(schema).unwrap()],requests).unwrap() }
        else { Emit::scalar_aggregate(requests) }
    } else {
        Path::project(schema, vec![FieldOrdinal(0).into(), Path::from(&[FieldOrdinal(1),FieldOrdinal(0)][..]), FieldOrdinal(2).into()]).unwrap()
    };
    let bound = Arc::new(AtomicI64::new(i64::MAX));
    let wanted = if top {
        let b = bound.clone();
        let expr = dynamic(CompareOperator::Lte, move || Some(b.load(Relaxed).into()),
            schema.as_struct_fields().field("k").unwrap(),true,col("k"));
        Wanted::Candidates(vec![Advice::new(expr.bind(schema).unwrap()).unwrap()])
    } else if mode == 2 { Wanted::First(limit as u64) } else { Wanted::All };
    let keep = rng.draw(5);
    let mask: Vec<_> = (0..rows.len()).map(|_| rng.draw(5) >= keep).collect();
    let selected = RowSet::from_ranges((0..rows.len() as u64).filter(|&i| mask[i as usize]).map(|i| i..i+1));
    let query = Query { rows:Some(selected), filter:filter.map(|e| e.bind(schema).unwrap()), emit, ordered:!top, wanted };
    let mut l = Lattice::new(b"mixed",p,query,SESSION.clone()).unwrap();
    l.sources.push(Object { name:b"keys".to_vec(),revision:vec![] });
    if rng.yes() { l.batch = 1+rng.draw(8) as u64 }
    if top { l.best_first(FieldOrdinal(2).into(),false) }
    let mut expect = vec![];
    let mut expected_groups = Groups::new();
    if aggregate && !grouped { expected_groups.insert(None,State::default()); }
    let mut fault = false;
    for (i,r) in rows.iter().enumerate() {
        if !mask[i] || r.dead { continue }
        let small = r.d.is_some_and(|d| d < threshold);
        let positive = r.x.is_some_and(|x| x > 0);
        let passes = r.x.is_some_and(|x| x != 0 && 12/x > 3);
        if !match pred {
            0 => true, 1 => small, 2 => small && positive, 3 => r.x.is_none() || small,
            4 => r.d.is_none(), 5 => positive && passes, 6 => small && positive && passes,
            7 => r.x == Some(0) || passes,
            8 if !top && mode != 2 => { fault |= r.x == Some(0); passes }
            _ => r.x.is_none()
        } { continue }
        expect.push((r.k,i));
        merge(&mut expected_groups, if grouped { r.d } else { None }, (1,r.k,r.d,r.d));
    }
    let eligible = expect.clone();
    if top { expect.sort(); expect.truncate(k) }
    expect.truncate(limit);
    let mut got = vec![];
    let mut actual = Groups::new();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut core = Stepped::start(&l,|| 0);
    if top { core = core.by_rank(1); }
    let detail = || format!("seed {seed} mode {mode} pred {pred} threshold {threshold} batch {}",l.batch);
    let mut reads = vec![];
    for _ in 0..3000 {
        if core.done() { break }
        let step = core.turn(&mut reads).map_err(|e| format!("broken {e:?} {}",detail()))?;
        if !reads.is_empty() && (!step || rng.yes()) {
            let read = reads.swap_remove(rng.draw(reads.len()));
            core.land(read, Ok(Bytes(vec![0;64].into())));
        }
        while let Some(b) = core.next() {
            let batch = match b {
                Ok(b) => b,
                Err(e) => {
                    let msg = format!("{e:?}");
                    if fault && msg.to_lowercase().contains("zero") { return Ok(()) }
                    return Err(format!("error {} {}",msg.lines().next().unwrap(),detail()))
                }
            };
            let a = batch.value.downcast_ref::<ArrayRef>().unwrap().clone().execute::<StructArray>(&mut ctx).unwrap();
            let ids: Vec<_> = batch.rows.as_set().to_runs_vec().into_iter().flatten().collect();
            if !aggregate && a.len() != ids.len() { return Err(format!("width {}",detail())) }
            for i in 0..a.len() {
                let mut field = |j| a.unmasked_field(j).execute_scalar(i,&mut ctx).unwrap().as_primitive().as_::<i64>();
                if aggregate {
                    let n = usize::from(grouped);
                    let key = if grouped { field(0) } else { None };
                    merge(&mut actual,key,(field(n).unwrap(),field(n+1).unwrap_or(0),field(n+2),field(n+3)));
                } else {
                    let id = ids[i] as usize;
                    let r = rows[id];
                    let vals = (field(0),field(1),field(2));
                    if vals != (r.d,r.x,Some(r.k)) { return Err(format!("value {} row {id}: {vals:?} vs {r:?}",detail())) }
                    got.push((r.k,id));
                }
            }
            if top && got.len() >= k { got.sort(); bound.store(got[k-1].0,Relaxed); }
        }
    }
    if !core.done() { return Err(format!("stalled {}", detail())) }
    if fault { return Err(format!("missed error {}",detail())) }
    if top {
        if got.iter().any(|v| !eligible.contains(v)) || got.windows(2).any(|w| w[0] == w[1]) { return Err(format!("visibility {}",detail())) }
        got.sort(); got.truncate(k);
    }
    if aggregate {
        if actual != expected_groups { return Err(format!("aggregate {} {actual:?} vs {expected_groups:?}",detail())) }
    } else if got != expect { return Err(format!("rows {} {got:?} vs {expect:?}",detail())) }
    Ok(())
}

#[test]
#[ignore = "20k differential review, set START and CASES to replay"]
fn mixed() {
    let var = |name, default| std::env::var(name).ok().map(|s| s.parse::<u64>().unwrap()).unwrap_or(default);
    let start = var("START",0);
    let n = var("CASES",20000);
    let mut failed = 0;
    for seed in start..start+n {
        if seed % 1000 == 0 { eprintln!("starting {seed}") }
        match std::panic::catch_unwind(|| case(seed)) {
            Ok(Ok(())) => continue,
            Ok(Err(e)) => eprintln!("DIFF {e}"),
            Err(_) => eprintln!("DIFF panic seed {seed}"),
        }
        failed += 1;
    }
    assert_eq!(failed,0,"of {n} cases");
}
