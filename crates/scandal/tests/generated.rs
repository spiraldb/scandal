//! Generated plans, queries and orders of landing against a model.
#[path = "support/image.rs"]
mod image;
use scandal::FieldOrdinal;
use scandal::fields::Path;
use scandal::plan::{Cell, Children, ColumnPlan, Plan, Step};
use scandal::scan::{Batch, Query, Wanted};
use std::sync::{Arc, LazyLock};
use vortex_array::arrays::StructArray;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::{ExecutionCtx, IntoArray};

use scandal::condition::{Advice, InclusiveUpper, Zone, ZoneTable};
use scandal::kernel::RowSet;
use scandal::plan::{AggRequest, Emit};
use scandal::plan::{Evidence, Span};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, Ordering::Relaxed};
use vortex_array::aggregate_fn::{
    AggregateFnVTableExt,
    fns::{count::Count, max::Max, min::Min, sum::Sum},
};
use vortex_array::scalar::NumericOperator;
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_expr::{and, binary, col, get_item, gt, lit, lt, or};
use vortex_functions::expr::{case_when, dynamic, is_null};

static SESSION: LazyLock<vortex_session::VortexSession> =
    LazyLock::new(scandal::session::new_scan_session);

fn schema(names: &[&'static str], cols: &[Arc<ColumnPlan>], nulls: Nullability) -> DType {
    DType::Struct(
        StructFields::new(
            names.iter().copied().collect(),
            cols.iter().map(|p| p.dtype().clone()).collect(),
        ),
        nulls,
    )
}

fn group(names: &[&'static str], cols: Vec<Arc<ColumnPlan>>) -> Arc<Plan> {
    let dtype = schema(names, &cols, Nullability::NonNullable);
    Arc::new(Plan::group(cols[0].rows(), dtype, Children::resident(cols)).unwrap())
}

fn nested(x: Arc<ColumnPlan>, valid: Vec<bool>) -> Arc<ColumnPlan> {
    let dtype = schema(&["x"], std::slice::from_ref(&x), Nullability::Nullable);
    let bits = ColumnPlan::resident(BoolArray::from_iter(valid).into_array());
    Arc::new(
        ColumnPlan::structure(x.rows(), dtype, Children::resident(vec![x]), Some(bits)).unwrap(),
    )
}

#[test]
fn project_whole_nullable_struct() {
    let x = ColumnPlan::resident(PrimitiveArray::from_iter([3i64, 9]).into_array());
    let p = group(&["s"], vec![nested(x, vec![true, false])]);
    let emit = Path::project(p.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let q = Query {
        rows: None,
        filter: None,
        emit,
        ordered: true,
        wanted: Wanted::All,
    };
    let out = image::scan(p, q, &SESSION, Default::default(), |_, _| unreachable!()).unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let a = out.batches[0]
        .array
        .clone()
        .execute::<StructArray>(&mut ctx)
        .unwrap();
    let s = a.unmasked_field(0);
    assert!(!s.execute_scalar(0, &mut ctx).unwrap().is_null());
    assert!(s.execute_scalar(1, &mut ctx).unwrap().is_null());
}

#[test]
fn dictionary_with_packed_values() {
    let values = ColumnPlan::resident(PrimitiveArray::from_iter([3i64, 9]).into_array());
    let packed = ColumnPlan::packed(2, values.dtype().clone(), Cell::ready(values));
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([1u32, 0]).into_array());
    let p = group(
        &["d"],
        vec![Arc::new(ColumnPlan::dict(codes, Arc::new(packed)).unwrap())],
    );
    let emit = Path::project(p.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let q = Query {
        rows: None,
        filter: None,
        emit,
        ordered: true,
        wanted: Wanted::All,
    };
    let out = image::scan(p, q, &SESSION, Default::default(), |_, _| unreachable!()).unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let a = out.batches[0]
        .array
        .clone()
        .execute::<StructArray>(&mut ctx)
        .unwrap();
    assert_eq!(
        a.unmasked_field(0)
            .execute_scalar(0, &mut ctx)
            .unwrap()
            .as_primitive()
            .as_::<i64>(),
        Some(9)
    );
}

#[test]
fn empty_root_scalar() {
    let p = group(
        &["a"],
        vec![ColumnPlan::resident(
            PrimitiveArray::from_iter([] as [i64; 0]).into_array(),
        )],
    );
    let emit = Emit::scalar_aggregate(vec![AggRequest::row_count()]);
    let q = Query {
        rows: None,
        filter: None,
        emit,
        ordered: true,
        wanted: Wanted::All,
    };
    let out = image::scan(p, q, &SESSION, Default::default(), |_, _| unreachable!()).unwrap();
    assert_eq!(out.batches.len(), 1, "COUNT(*) should emit its zero state");
}

#[test]
fn one_survivor_cold_index() {
    let a = PrimitiveArray::from_iter(0..8i64).into_array();
    let t = ZoneTable::from_zones(
        a.dtype().clone(),
        [8].into(),
        &[Zone {
            min: Some(0i64.into()),
            ..Default::default()
        }],
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let map = Cell::read(None::<Span>, move |part| {
        Ok(match part {
            None => Step::More(Span {
                object: 0,
                offset: 1024,
                len: 65536,
            }),
            Some(_) => Step::Ready(t.clone(), 0),
        })
    });
    let leaf = ColumnPlan::array(
        8,
        a.dtype().clone(),
        Span {
            object: 0,
            offset: 0,
            len: 64,
        },
        move |_| Ok(a.clone()),
    );
    let p = group(
        &["a"],
        vec![Arc::new(leaf.with_evidence(Evidence::zones(map)))],
    );
    let emit = Path::project(p.dtype(), vec![FieldOrdinal(0).into()]).unwrap();
    let filter = Some(lt(col("a"), lit(3i64)).bind(p.dtype()).unwrap());
    let q = Query {
        rows: Some(RowSet::from_range(1..2)),
        filter,
        emit,
        ordered: true,
        wanted: Wanted::All,
    };
    let setup = image::Setup {
        sources: image::one(b"data"),
        ..Default::default()
    };
    let out = image::scan(p, q, &SESSION, setup, |_, s| {
        Ok(vec![0; (s.end - s.start) as usize].into())
    })
    .unwrap();
    assert_eq!(out.batches[0].positions(), [1]);
    assert_eq!(out.bytes, 64);
}

struct Random(u64);
impl Random {
    fn draw(&mut self, n: usize) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        ((self.0 >> 32) as usize) % n
    }
    fn yes(&mut self) -> bool {
        self.draw(2) == 0
    }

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
                min: lo.map(|x| (x - a).into()),
                upper: hi.map(|x| InclusiveUpper((x + b).into())),
                min_exact: lo.is_some() && a == 0,
                max_exact: hi.is_some() && b == 0,
                null_count: self
                    .yes()
                    .then_some(part.iter().filter(|x| x.is_none()).count() as u64),
                ..Zone::default()
            });
        }
        ZoneTable::from_zones(
            p.dtype().clone(),
            ends.into(),
            &zones,
            &mut ExecutionCtx::new(SESSION.clone()),
        )
        .unwrap()
    }
    fn annotate(&mut self, p: Arc<ColumnPlan>, vals: &[Option<i64>]) -> Arc<ColumnPlan> {
        if self.draw(4) == 0 {
            return p;
        }
        let t = self.stats(&p, vals);
        Arc::new(
            Arc::try_unwrap(p)
                .ok()
                .unwrap()
                .with_evidence(Evidence::zones(Cell::ready(t))),
        )
    }

    fn block(&mut self, rows: &mut Vec<Row>, paged: bool) -> Arc<Plan> {
        let n = 2 + self.draw(15);
        let start = rows.len();
        let values: Vec<Option<i64>> = (0..1 + self.draw(6))
            .map(|_| (self.draw(6) != 0).then(|| self.draw(7) as i64 - 2))
            .collect();
        let codes: Vec<Option<u32>> = (0..n)
            .map(|_| (self.draw(7) != 0).then(|| self.draw(values.len()) as u32))
            .collect();
        let d: Vec<_> = codes
            .iter()
            .map(|c| c.and_then(|i| values[i as usize]))
            .collect();
        let x: Vec<_> = (0..n)
            .map(|_| (self.draw(6) != 0).then(|| self.draw(6) as i64))
            .collect();
        let valid: Vec<_> = (0..n).map(|_| self.draw(4) != 0).collect();
        let k: Vec<_> = (0..n).map(|_| self.draw(30) as i64).collect();
        let deletes = self.draw(3);
        let mut gone = vec![];
        for i in 0..n {
            let dead = deletes > 0 && self.draw(4) == 0;
            if dead {
                gone.push(i as u64)
            }
            rows.push(Row {
                d: d[i],
                x: if valid[i] { x[i] } else { None },
                k: k[i],
                dead,
            });
        }
        let c = ColumnPlan::resident(PrimitiveArray::from_option_iter(codes.clone()).into_array());
        let v = ColumnPlan::resident(PrimitiveArray::from_option_iter(values).into_array());
        let dict = if paged {
            let width = 1 + self.draw(5);
            let mut pages = vec![];
            for (indices, data) in codes.chunks(width).zip(d.chunks(width)) {
                let leaf = if self.yes() {
                    let c = ColumnPlan::resident(
                        PrimitiveArray::from_option_iter(indices.iter().copied()).into_array(),
                    );
                    Arc::new(ColumnPlan::dict(c, v.clone()).unwrap())
                } else {
                    ColumnPlan::resident(
                        PrimitiveArray::from_option_iter(data.iter().copied()).into_array(),
                    )
                };
                let leaf = self.annotate(leaf, data);
                pages.push(if self.yes() {
                    Arc::new(ColumnPlan::packed(
                        leaf.rows(),
                        leaf.dtype().clone(),
                        Cell::ready(leaf),
                    ))
                } else {
                    leaf
                });
            }
            Arc::new(
                ColumnPlan::concat(pages[0].dtype().clone(), pages)
                    .unwrap()
                    .holding_column(&v)
                    .unwrap(),
            )
        } else if self.yes() {
            Arc::new(ColumnPlan::dict(c, v).unwrap())
        } else {
            ColumnPlan::resident(PrimitiveArray::from_option_iter(d.clone()).into_array())
        };
        let dict = self.annotate(dict, &d);
        let child = ColumnPlan::resident(PrimitiveArray::from_option_iter(x.clone()).into_array());
        let child = if paged {
            let pages: Vec<_> = x
                .chunks(1 + self.draw(5))
                .map(|part| {
                    let p = ColumnPlan::resident(
                        PrimitiveArray::from_option_iter(part.iter().copied()).into_array(),
                    );
                    self.annotate(p, part)
                })
                .collect();
            Arc::new(ColumnPlan::concat(child.dtype().clone(), pages).unwrap())
        } else {
            child
        };
        let s = nested(self.annotate(child, &x), valid);
        let a = PrimitiveArray::from_iter(k.clone()).into_array();
        // Local handles can overlap across arbitrary pieces of a concat.
        let local = start % 3 != 1;
        let span = Span {
            object: 0,
            offset: if local { 0 } else { start as u64 * 128 },
            len: 64,
        };
        let ty = a.dtype().clone();
        let cell =
            Cell::read(span, move |_| Ok(Step::Ready(a.clone(), 0))).keyed_range::<()>(span, 0);
        let key = Arc::new(ColumnPlan::array(n as u64, ty, cell.clone(), |v| {
            Ok(v.as_ref().clone())
        }));
        let key = self.annotate(key, &k.into_iter().map(Some).collect::<Vec<_>>());
        let p = group(&["d", "s", "k"], vec![dict, s, key]);
        let p = if deletes == 0 {
            p
        } else if deletes == 1 {
            Arc::new(Plan::deleting(p, Cell::ready(RowSet::from_indices(gone).unwrap())).unwrap())
        } else {
            let deleted = gone.len() as u64;
            let rows_n = n as u64;
            let mut flags =
                ColumnPlan::flags(rows_n, Cell::ready(RowSet::from_indices(gone).unwrap()));
            if rows_n > 0 {
                let z = Zone {
                    min: Some((deleted == rows_n).into()),
                    upper: Some(InclusiveUpper((deleted > 0).into())),
                    min_exact: true,
                    max_exact: true,
                    null_count: Some(0),
                    sum: Some(deleted.into()),
                    ..Zone::default()
                };
                let t = ZoneTable::from_zones(
                    DType::Bool(Nullability::NonNullable),
                    [rows_n].into(),
                    &[z],
                    &mut ExecutionCtx::new(SESSION.clone()),
                )
                .unwrap();
                flags = flags.with_evidence(Evidence::zones(Cell::ready(t)));
            }
            Arc::new(Plan::deletes(p, Arc::new(flags)).unwrap())
        };
        if local {
            let node = Arc::into_inner(p).unwrap().holding(&cell);
            Arc::new(node.with_objects((0..).zip(image::one(b"live"))).unwrap())
        } else {
            p
        }
    }
}

#[derive(Debug, Clone, Copy)]
struct Row {
    d: Option<i64>,
    x: Option<i64>,
    k: i64,
    dead: bool,
}
type State = (i64, i64, Option<i64>, Option<i64>, i64, Option<i64>);
type Groups = BTreeMap<Option<i64>, State>;

fn merge(g: &mut Groups, key: Option<i64>, (count, sum, min, max, valid, amount): State) {
    let s = g.entry(key).or_default();
    s.0 += count;
    s.1 += sum;
    s.2 = s.2.into_iter().chain(min).min();
    s.3 = s.3.into_iter().chain(max).max();
    s.4 += valid;
    s.5 = s.5.into_iter().chain(amount).reduce(|a, b| a + b);
}

#[expect(
    clippy::needless_range_loop,
    reason = "Compare corresponding rows across the fixture arrays."
)]
fn case(seed: u64, paged: bool) -> Result<(), String> {
    evolution::case(seed).map_err(|e| format!("evolution seed {seed}: {e}"))?;
    validity_cases::case(seed).map_err(|e| format!("validity seed {seed}: {e}"))?;
    evidence_cases::case(seed).map_err(|e| format!("evidence seed {seed}: {e}"))?;
    aggregate_cases::case(seed).map_err(|e| format!("aggregate seed {seed}: {e}"))?;
    list_cases::case(seed).map_err(|e| format!("list seed {seed}: {e}"))?;
    dynamic_cases::shared(seed).map_err(|e| format!("shared seed {seed}: {e}"))?;
    dynamic_cases::case(seed).map_err(|e| format!("dynamic seed {seed}: {e}"))?;
    let mut rng = Random(seed ^ 0x31355ac2);
    let mut rows = vec![];
    let groups: Vec<_> = (0..1 + rng.draw(4))
        .map(|_| rng.block(&mut rows, paged))
        .collect();
    let dtype = groups[0].dtype().clone();
    let join = |parts| Arc::new(Plan::concat(dtype.clone(), parts).unwrap());
    let mut tree = Random(seed);
    let mut groups = groups;
    for _ in 0..tree.draw(5) {
        let from = tree.draw(groups.len());
        let to = from + 1 + tree.draw(groups.len() - from);
        let part = join(groups.drain(from..to).collect());
        groups.insert(from, part);
    }
    let p = join(groups);
    let schema = p.dtype();
    let mode = rng.draw(6);
    let grouped = mode == 4;
    let aggregate = mode >= 4;
    let top = mode == 3;
    let limit = if mode == 2 { rng.draw(9) } else { usize::MAX };
    let k = 1 + rng.draw(4);
    let threshold = rng.draw(9) as i64 - 2;
    let pred = rng.draw(10);
    let x = || get_item("x", col("s"));
    let div = || gt(binary(NumericOperator::Div, lit(12i64), x()), lit(3i64));
    let pos = || gt(x(), lit(0i64));
    let small = || lt(col("d"), lit(threshold));
    let filter = match pred {
        0 => None,
        1 => Some(small()),
        2 => Some(and(small(), pos())),
        3 => Some(or(is_null(x()), small())),
        4 => Some(is_null(col("d"))),
        5 => Some(and(pos(), div())),
        6 => Some(and(and(small(), pos()), div())),
        7 => Some(or(lt(x(), lit(1i64)), div())),
        8 if !top && mode != 2 => Some(div()),
        _ => Some(is_null(x())),
    };
    let count_only = aggregate && !grouped && seed.is_multiple_of(4);
    let guarded = aggregate && !grouped && seed % 2 == 1;
    let else_zero = seed.is_multiple_of(2);
    let test_key = seed.is_multiple_of(3);
    let emit = if aggregate {
        let requests = if count_only {
            vec![AggRequest::row_count()]
        } else if guarded {
            let count = case_when(pos(), col("d"), lit(None::<i64>));
            let sum = case_when(
                if test_key { small() } else { pos() },
                x(),
                lit(None::<i64>),
            );
            vec![
                AggRequest::expr(count.bind(schema).unwrap(), Count.bind(Default::default())),
                AggRequest::expr(
                    sum.bind(schema).unwrap(),
                    scandal::plan::NullableSum.bind(Default::default()),
                ),
            ]
        } else {
            let conditional = |other| {
                let (test, value) = if test_key {
                    (small(), x())
                } else {
                    (pos(), col("d"))
                };
                case_when(test, value, lit(other)).bind(schema).unwrap()
            };
            let selected = conditional(None::<i64>);
            let amount = conditional(else_zero.then_some(0i64));
            vec![
                AggRequest::row_count(),
                AggRequest::top_field(
                    schema,
                    FieldOrdinal(2),
                    if grouped && seed.is_multiple_of(2) {
                        scandal::plan::NullableSum.bind(Default::default())
                    } else {
                        Sum.bind(Default::default())
                    },
                )
                .unwrap(),
                AggRequest::top_field(schema, FieldOrdinal(0), Min.bind(Default::default()))
                    .unwrap(),
                AggRequest::top_field(schema, FieldOrdinal(0), Max.bind(Default::default()))
                    .unwrap(),
                AggRequest::expr(selected, Count.bind(Default::default())),
                AggRequest::expr(amount, scandal::plan::NullableSum.bind(Default::default())),
            ]
        };
        if grouped {
            Emit::grouped_aggregate(vec![col("d").bind(schema).unwrap()], requests).unwrap()
        } else {
            Emit::scalar_aggregate(requests)
        }
    } else {
        Path::project(
            schema,
            vec![
                FieldOrdinal(0).into(),
                Path::from(&[FieldOrdinal(1), FieldOrdinal(0)][..]),
                FieldOrdinal(2).into(),
            ],
        )
        .unwrap()
    };
    let bound = Arc::new(AtomicI64::new(i64::MAX));
    let wanted = if top {
        let b = bound.clone();
        let expr = dynamic(
            CompareOperator::Lte,
            move || Some(b.load(Relaxed).into()),
            schema.as_struct_fields().field("k").unwrap(),
            true,
            col("k"),
        );
        Wanted::Candidates(vec![Advice::new(expr.bind(schema).unwrap()).unwrap()])
    } else if mode == 2 {
        Wanted::First(limit as u64)
    } else {
        Wanted::All
    };
    let keep = rng.draw(5);
    let mask: Vec<_> = (0..rows.len()).map(|_| rng.draw(5) >= keep).collect();
    let selected = if keep == 0 && seed.is_multiple_of(2) {
        None
    } else {
        Some(RowSet::from_ranges(
            (0..rows.len() as u64)
                .filter(|&i| mask[i as usize])
                .map(|i| i..i + 1),
        ))
    };
    let query = Query {
        rows: selected,
        filter: filter.map(|e| e.bind(schema).unwrap()),
        emit,
        ordered: !top,
        wanted,
    };
    let batch = if rng.yes() { 1 + rng.draw(8) } else { 0 };
    let mut expect = vec![];
    let mut expected_groups = Groups::new();
    if aggregate && !grouped {
        expected_groups.insert(None, State::default());
    }
    let mut fault = false;
    for (i, r) in rows.iter().enumerate() {
        if !mask[i] || r.dead {
            continue;
        }
        let small = r.d.is_some_and(|d| d < threshold);
        let positive = r.x.is_some_and(|x| x > 0);
        let passes = r.x.is_some_and(|x| x != 0 && 12 / x > 3);
        if !match pred {
            0 => true,
            1 => small,
            2 => small && positive,
            3 => r.x.is_none() || small,
            4 => r.d.is_none(),
            5 => positive && passes,
            6 => small && positive && passes,
            7 => r.x == Some(0) || passes,
            8 if !top && mode != 2 => {
                fault |= r.x == Some(0);
                passes
            }
            _ => r.x.is_none(),
        } {
            continue;
        }
        expect.push((r.k, i));
        merge(
            &mut expected_groups,
            if grouped { r.d } else { None },
            if count_only {
                (1, 0, None, None, 0, None)
            } else if guarded {
                let count = i64::from(positive && r.d.is_some());
                let amount = r.x.filter(|_| if test_key { small } else { positive });
                (0, 0, None, None, count, amount)
            } else {
                let (test, value) = if test_key {
                    (small, r.x)
                } else {
                    (positive, r.d)
                };
                let amount = if test { value } else { else_zero.then_some(0) };
                (1, r.k, r.d, r.d, i64::from(test && value.is_some()), amount)
            },
        );
    }
    let eligible = expect.clone();
    if top {
        expect.sort();
        expect.truncate(k)
    }
    expect.truncate(limit);
    let mut got = vec![];
    let mut actual = Groups::new();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let detail =
        || format!("seed {seed} mode {mode} pred {pred} threshold {threshold} batch {batch}");
    let mut wrong = None;
    let mut seen = |batch: &Batch| {
        let a = batch
            .array
            .clone()
            .execute::<StructArray>(&mut ctx)
            .unwrap();
        let ids = batch.positions();
        if !aggregate && a.len() != ids.len() {
            wrong.get_or_insert_with(|| format!("width {}", detail()));
            return;
        }
        for i in 0..a.len() {
            let mut field = |j| {
                a.unmasked_field(j)
                    .execute_scalar(i, &mut ctx)
                    .unwrap()
                    .as_primitive()
                    .as_::<i64>()
            };
            if aggregate {
                let n = usize::from(grouped);
                let key = if grouped { field(0) } else { None };
                merge(
                    &mut actual,
                    key,
                    if count_only {
                        (field(n).unwrap(), 0, None, None, 0, None)
                    } else if guarded {
                        (0, 0, None, None, field(0).unwrap(), field(1))
                    } else {
                        (
                            field(n).unwrap(),
                            field(n + 1).unwrap_or(0),
                            field(n + 2),
                            field(n + 3),
                            field(n + 4).unwrap(),
                            field(n + 5),
                        )
                    },
                );
            } else {
                let id = ids[i] as usize;
                let r = rows[id];
                let vals = (field(0), field(1), field(2));
                if vals != (r.d, r.x, Some(r.k)) {
                    wrong.get_or_insert_with(|| {
                        format!("value {} row {id}: {vals:?} vs {r:?}", detail())
                    });
                }
                got.push((r.k, id));
            }
        }
        if top && got.len() >= k {
            got.sort();
            bound.store(got[k - 1].0, Relaxed);
        }
    };
    let mut pick = |n| rng.draw(n);
    let setup = image::Setup {
        sources: image::one(b"keys"),
        batch,
        pick: Some(&mut pick),
        seen: Some(&mut seen),
        ..Default::default()
    };
    if let Err(e) = image::scan(p, query, &SESSION, setup, |_, _| Ok(vec![0; 64].into())) {
        let msg = format!("{e:?}");
        if fault && msg.to_lowercase().contains("zero") {
            return Ok(());
        }
        return Err(format!(
            "error {} {}",
            msg.lines().next().unwrap(),
            detail()
        ));
    }
    if let Some(wrong) = wrong {
        return Err(wrong);
    }
    if fault {
        return Err(format!("missed error {}", detail()));
    }
    if top {
        if got.iter().any(|v| !eligible.contains(v)) || got.windows(2).any(|w| w[0] == w[1]) {
            return Err(format!("visibility {}", detail()));
        }
        got.sort();
        got.truncate(k);
    }
    if aggregate {
        if actual != expected_groups {
            return Err(format!(
                "aggregate {} {actual:?} vs {expected_groups:?}",
                detail()
            ));
        }
    } else if got != expect {
        return Err(format!("rows {} {got:?} vs {expect:?}", detail()));
    }
    Ok(())
}

#[test]
fn reuse_a_finished_input_with_other_pages_in_flight() {
    for seed in [9342, 13841] {
        case(seed, true).unwrap();
    }
}

#[test]
fn mixed() {
    let var = |name, default| {
        std::env::var(name)
            .ok()
            .map(|s| s.parse::<u64>().unwrap())
            .unwrap_or(default)
    };
    let start = var("START", 0);
    let n = var("CASES", var("SCANDAL_CASE_COUNT", 100));
    let mut failed = 0;
    for seed in start..start + n {
        if seed % 1000 == 0 {
            eprintln!("starting {seed}")
        }
        match std::panic::catch_unwind(|| case(seed, std::env::var_os("PAGES").is_some())) {
            Ok(Ok(())) => continue,
            Ok(Err(e)) => eprintln!("DIFF {e}"),
            Err(_) => eprintln!("DIFF panic seed {seed}"),
        }
        failed += 1;
    }
    assert_eq!(failed, 0, "of {n} cases");
}

#[test]
fn rejected_groups_never_describe_columns() {
    let a = Arc::new(ColumnPlan::constant(1, 1i64.into()));
    let dtype = schema(&["a"], std::slice::from_ref(&a), Nullability::NonNullable);
    let zones = [8, 7, 1, 9].map(|v| Zone {
        min: Some(i64::from(v).into()),
        ..Zone::default()
    });
    let ends: Arc<[u64]> = [1, 2, 3, 4].into();
    let table = ZoneTable::from_zones(
        a.dtype().clone(),
        ends.clone(),
        &zones,
        &mut ExecutionCtx::new(SESSION.clone()),
    )
    .unwrap();
    let child = dtype.clone();
    let file = Plan::lazy(dtype.clone(), ends, move |i| {
        let a = a.clone();
        Ok(Arc::new(Plan::group(
            1,
            child.clone(),
            Children::new(move |_| {
                assert_eq!(i, 2);
                Ok(a.clone())
            }),
        )?))
    })
    .unwrap()
    .with_evidence(Evidence::Zones(Arc::new(move |_| {
        Some(Cell::ready(table.clone()))
    })));
    let file = Arc::new(file);
    let root = scandal::plan::Directory::lazy(dtype.clone(), 1, move |_| Cell::ready(file.clone()));
    let q = Query {
        rows: None,
        filter: Some(lt(col("a"), lit(3i64)).bind(&dtype).unwrap()),
        emit: Path::project(&dtype, vec![FieldOrdinal(0).into()]).unwrap(),
        ordered: true,
        wanted: Wanted::All,
    };
    let out = image::scan(
        Arc::new(root),
        q,
        &SESSION,
        Default::default(),
        |_, _| unreachable!(),
    )
    .unwrap();
    assert_eq!(out.batches[0].positions(), [2]);
}

#[path = "generated/aggregate_cases.rs"]
mod aggregate_cases;

#[path = "generated/list_cases.rs"]
mod list_cases;

#[path = "generated/dynamic_cases.rs"]
mod dynamic_cases;

#[path = "generated/evidence_cases.rs"]
mod evidence_cases;

#[path = "generated/evolution.rs"]
mod evolution;
#[path = "generated/validity_cases.rs"]
mod validity_cases;
