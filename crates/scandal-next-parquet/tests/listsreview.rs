#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::clone_on_ref_ptr,
        clippy::expect_used,
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Independent Arrow oracle for lists with physical cuts and deleted rows.
#[path = "../../scandal-next/tests/support/image.rs"]
mod image;
use arrow_array::{Array, Int64Array, ListArray};
use arrow_buffer::{NullBuffer, OffsetBuffer};
use arrow_schema::{DataType, Field};
use scandal_next::counters;
use scandal_next::plan::{AggRequest, Emit, UnnestNullHandling as Policy, UnnestSpec};
use scandal_next::plan::{Children, ColumnPlan as C, Plan, Span};
use scandal_next::scan::{Query, Wanted};
use std::sync::{Arc, LazyLock, Mutex};
use vortex_array::aggregate_fn::{AggregateFnVTableExt, fns::sum::Sum};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
use vortex_array::dtype::FieldPath;
use vortex_array::dtype::{
    DType,
    Nullability::{NonNullable as N, Nullable as Y},
    StructFields,
};
use vortex_array::scalar::Scalar;
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_expr::{Lambda, col, get_item, gt, lit, pack, root, var};
use vortex_functions::expr::{in_list, list_length, list_sum, list_transform};
use vortex_session::VortexSession;
static S: LazyLock<VortexSession> = LazyLock::new(scandal_next::session::new_scan_session);

fn ints(v: impl IntoIterator<Item = i64>) -> Arc<C> {
    C::resident(PrimitiveArray::from_iter(v).into_array())
}
fn bools(v: impl IntoIterator<Item = bool>) -> Arc<C> {
    C::resident(BoolArray::from_iter(v).into_array())
}
fn concat(cols: Vec<Arc<C>>) -> Arc<C> {
    Arc::new(C::concat(cols[0].dtype().clone(), cols).unwrap())
}
fn list(e: Arc<C>, o: impl IntoIterator<Item = i64>) -> Arc<C> {
    Arc::new(
        C::list(
            DType::List(Arc::new(e.dtype().clone()), N),
            ints(o),
            e,
            None,
        )
        .unwrap(),
    )
}
fn masked(c: Arc<C>, v: Arc<C>) -> Arc<C> {
    Arc::new(C::nullable(c, v).unwrap())
}
fn schema(names: &[&'static str], cs: &[Arc<C>], null: bool) -> DType {
    DType::Struct(
        StructFields::new(
            names.iter().copied().collect(),
            cs.iter().map(|c| c.dtype().clone()).collect(),
        ),
        if null { Y } else { N },
    )
}
fn group(names: &[&'static str], cs: Vec<Arc<C>>) -> Arc<Plan> {
    Arc::new(
        Plan::group(
            cs[0].rows(),
            schema(names, &cs, false),
            Children::resident(cs),
        )
        .unwrap(),
    )
}
fn run(p: Arc<Plan>, q: Query, batch: usize, measure: bool) -> Vec<Vec<Scalar>> {
    let mut reads = vec![];
    counters::take();
    let setup = image::Setup {
        sources: image::one(b"file"),
        batch,
        ..Default::default()
    };
    let out = image::scan(p, q, &S, setup, |_, s| {
        reads.push(s.start / 65536);
        Ok(vec![0; (s.end - s.start) as usize].into())
    })
    .unwrap();
    let counts = counters::take();
    if measure {
        eprintln!(
            "read {reads:?} bytes {} decodes {}",
            out.bytes, counts.decodes
        );
    }
    let mut ctx = ExecutionCtx::new(S.clone());
    let mut values = vec![];
    for b in out.batches {
        let a = b.array.execute::<StructArray>(&mut ctx).unwrap();
        for i in 0..a.len() {
            values.push(
                (0..a.dtype().as_struct_fields().nfields())
                    .map(|j| a.unmasked_field(j).execute_scalar(i, &mut ctx).unwrap())
                    .collect(),
            );
        }
    }
    values
}
fn number(s: &Scalar) -> Option<i64> {
    s.as_primitive().as_::<i64>()
}
fn length(s: &Scalar) -> Option<u64> {
    s.as_primitive().as_::<u64>()
}
fn case(seed: u64) {
    let mut state = seed + 7;
    let mut draw = |n: usize| {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(17);
        (state >> 32) as usize % n
    };
    let n = 5 + draw(13);
    let sizes: Vec<_> = (0..n + 2)
        .map(|i| if i == 0 { 2 } else { draw(8) })
        .collect();
    let data = Int64Array::from_iter(
        (0..sizes.iter().sum::<usize>()).map(|_| (draw(5) > 0).then(|| draw(20) as i64 - 5)),
    );
    let a = ListArray::new(
        Arc::new(Field::new("item", DataType::Int64, true)),
        OffsetBuffer::from_lengths(sizes),
        Arc::new(data.clone()),
        Some(NullBuffer::from(
            (0..n + 2).map(|_| draw(5) > 0).collect::<Vec<_>>(),
        )),
    )
    .slice(1, n);
    let page = 2 + draw(8);
    let children = concat(
        data.iter()
            .collect::<Vec<_>>()
            .chunks(page)
            .map(|chunk| {
                C::resident(PrimitiveArray::from_option_iter(chunk.iter().copied()).into_array())
            })
            .collect(),
    );
    let lists = masked(
        list(children, a.value_offsets().iter().copied().map(i64::from)),
        bools((0..n).map(|i| a.is_valid(i))),
    );
    let ids = ints(0..n as i64);
    let p = group(&["id", "l"], vec![ids, lists]);
    let deleted: Vec<_> = (0..n)
        .map(|i| (seed.is_multiple_of(3) && i < 3) || draw(5) == 0)
        .collect();
    let p = Arc::new(
        Plan::deletes(
            p,
            concat(
                deleted
                    .chunks(3)
                    .map(|x| bools(x.iter().copied()))
                    .collect(),
            ),
        )
        .unwrap(),
    );
    let dt = p.dtype();
    let after = draw(n / 2) as i64 - 1;
    let k = draw(10) as i64;
    let cap = draw(18);
    let size = 1 + draw(7);
    let mode = seed % 8;
    let path = FieldPath::from_name("l");
    let policy = match mode {
        2 => Policy::PreserveNulls,
        3 => Policy::PreserveNullsAndEmpty,
        _ => Policy::Drop,
    };
    let row = UnnestSpec::virtual_row_dtype(dt, &path, policy).unwrap();
    let elem = UnnestSpec::elem_dtype(dt, &path).unwrap();
    let test = gt(root(), lit(k)).bind(&elem).unwrap();
    let any = in_list(
        lit(true),
        list_transform(col("l"), Lambda::new(["x"], gt(var("x"), lit(k))).unwrap()),
    );
    let emit = match mode {
        0..=4 => {
            let mut fields = vec![("v", col("l"))];
            if mode != 0 {
                fields.push(("p", col("id")));
            }
            let mut spec = UnnestSpec::new(path, pack(fields, N).bind(&row).unwrap())
                .with_null_handling(policy);
            if policy.is_drop() {
                spec = spec.with_element_filter(test);
            }
            if mode == 4 {
                spec = spec.with_post_filter(gt(col("l"), col("id")).bind(&row).unwrap());
            }
            Emit::unnest(spec)
        }
        5 => Emit::Project(
            pack(
                [("n", list_length(col("l"))), ("a", any), ("v", col("l"))],
                N,
            )
            .bind(dt)
            .unwrap(),
        ),
        6 => Emit::scalar_aggregate(vec![
            AggRequest::row_count(),
            AggRequest::expr(
                list_length(col("l")).bind(dt).unwrap(),
                Sum.bind(Default::default()),
            ),
            AggRequest::expr(
                list_sum(col("l")).bind(dt).unwrap(),
                Sum.bind(Default::default()),
            ),
        ]),
        _ => Emit::Project(
            pack([("id", col("id")), ("v", col("l"))], N)
                .bind(dt)
                .unwrap(),
        ),
    };
    let mut pred = gt(col("id"), lit(after));
    if mode == 7 {
        pred = vortex_expr::and(
            pred,
            in_list(
                lit(true),
                list_transform(col("l"), Lambda::new(["x"], gt(var("x"), lit(k))).unwrap()),
            ),
        );
    }
    let q = Query {
        rows: None,
        filter: Some(pred.bind(dt).unwrap()),
        emit,
        ordered: true,
        wanted: Wanted::First(cap as u64),
    };
    let mut want = vec![];
    for (i, xs) in a.iter().enumerate() {
        if deleted[i] || i as i64 <= after {
            continue;
        }
        let xs = xs.map(|x| {
            x.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        });
        if mode == 7 && !xs.iter().flatten().flatten().any(|&x| x > k) {
            continue;
        }
        want.push((i as i64, xs));
    }
    let detail =
        format!("seed {seed} page {page} batch {size} after {after} k {k} cap {cap} {want:?}");
    if std::env::var_os("DETAIL").is_some() {
        eprintln!("{detail} deleted {deleted:?} n {n}");
    }
    let got = run(p, q, size, false);
    if mode <= 4 {
        let mut expected = vec![];
        for (i, xs) in want {
            if (xs.is_none() && policy.preserves_nulls())
                || (xs.as_ref().is_some_and(Vec::is_empty) && policy.expands_empty())
            {
                expected.push((None, i));
            }
            for v in xs.into_iter().flatten() {
                if policy.is_drop() && !v.is_some_and(|x| x > k && (mode != 4 || x > i)) {
                    continue;
                }
                expected.push((v, i));
            }
        }
        expected.truncate(cap);
        assert_eq!(
            got.iter().map(|r| number(&r[0])).collect::<Vec<_>>(),
            expected.iter().map(|r| r.0).collect::<Vec<_>>(),
            "{detail}"
        );
        if mode != 0 {
            assert_eq!(
                got.iter()
                    .map(|r| number(&r[1]).unwrap())
                    .collect::<Vec<_>>(),
                expected.iter().map(|r| r.1).collect::<Vec<_>>(),
                "{detail}"
            );
        }
    } else {
        want.truncate(cap);
        if mode == 6 {
            assert!(!got.is_empty());
            let vals: Vec<_> = want
                .iter()
                .flat_map(|(_, xs)| xs.iter().flatten())
                .collect();
            assert_eq!(
                got.iter().map(|r| length(&r[0]).unwrap()).sum::<u64>(),
                want.len() as u64,
                "{detail}"
            );
            assert_eq!(
                got.iter().map(|r| length(&r[1]).unwrap_or(0)).sum::<u64>(),
                vals.len() as u64,
                "{detail}"
            );
            assert_eq!(
                got.iter().map(|r| number(&r[2]).unwrap_or(0)).sum::<i64>(),
                vals.into_iter().flatten().sum::<i64>(),
                "{detail}"
            );
            return;
        }
        assert_eq!(got.len(), want.len(), "{detail}");
        for (r, (i, xs)) in got.iter().zip(&want) {
            if mode == 5 {
                assert_eq!(
                    length(&r[0]),
                    xs.as_ref().map(|x| x.len() as u64),
                    "{detail}"
                );
                let truth = xs.as_ref().and_then(|x| {
                    if x.iter().flatten().any(|&v| v > k) {
                        Some(true)
                    } else if x.contains(&None) {
                        None
                    } else {
                        Some(false)
                    }
                });
                assert_eq!(r[1].as_bool().value(), truth, "{detail}");
            } else {
                assert_eq!(number(&r[0]), Some(*i), "{detail}");
            }
            assert_eq!(
                r.last()
                    .unwrap()
                    .as_list()
                    .elements()
                    .map(|x| x.iter().map(number).collect::<Vec<_>>()),
                *xs,
                "{detail}"
            );
        }
    }
}
#[test]
fn arrow_differential() {
    let mut failures = [0usize; 8];
    let n = std::env::var("N")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4096);
    let start = std::env::var("START")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    for seed in start..start + n {
        if std::panic::catch_unwind(|| case(seed)).is_err() {
            failures[seed as usize % 8] += 1;
            eprintln!("DIFF {seed}");
        }
    }
    eprintln!("failures {failures:?} in {n}");
    assert_eq!(failures, [0; 8]);
}

use vortex_array::arrays::VarBinArray;
fn query(p: &Plan, e: vortex_expr::Expression) -> Query {
    Query {
        rows: None,
        filter: None,
        emit: Emit::Project(pack([("x", e)], N).bind(p.dtype()).unwrap()),
        ordered: true,
        wanted: Wanted::All,
    }
}
fn structure(ns: &[&'static str], cs: Vec<Arc<C>>, valid: Option<Arc<C>>) -> Arc<C> {
    Arc::new(
        C::structure(
            cs[0].rows(),
            schema(ns, &cs, valid.is_some()),
            Children::resident(cs),
            valid,
        )
        .unwrap(),
    )
}
#[test]
fn nested_lists() {
    let inner = masked(
        list(ints([99, 1, 2, 3, 4]), [1, 1, 2, 4, 5]),
        bools([true, false, true, true]),
    );
    let outer = list(inner, [0, 2, 2, 4]);
    let p = group(&["l"], vec![outer]);
    let v = run(p.clone(), query(&p, col("l")), 1, true);
    let got: Vec<_> = v
        .iter()
        .map(|r| {
            r[0].as_list()
                .elements()
                .unwrap()
                .iter()
                .map(|xs| {
                    xs.as_list()
                        .elements()
                        .map(|a| a.iter().map(|x| number(x).unwrap()).collect::<Vec<_>>())
                })
                .collect::<Vec<_>>()
        })
        .collect();
    assert_eq!(
        got,
        vec![
            vec![Some(vec![]), None],
            vec![],
            vec![Some(vec![2, 3]), Some(vec![4])]
        ]
    );
}
#[test]
fn nullable_struct_of_lists() {
    let s = structure(
        &["l"],
        vec![list(ints([10, 11, 12]), [0, 2, 2, 3])],
        Some(bools([false, true, true])),
    );
    let p = group(&["s"], vec![s]);
    let v = run(
        p.clone(),
        query(&p, list_length(get_item("l", col("s")))),
        2,
        true,
    );
    assert_eq!(
        v.iter().map(|r| length(&r[0])).collect::<Vec<_>>(),
        [None, Some(0), Some(1)]
    );
}
#[test]
fn list_of_nullable_structs() {
    let s = structure(
        &["x", "y"],
        vec![ints([10, 20, 30]), ints([1, 2, 3])],
        Some(bools([false, true, true])),
    );
    let p = group(&["l"], vec![list(s, [0, 2, 3])]);
    let e = list_transform(
        col("l"),
        Lambda::new(["v"], get_item("x", var("v"))).unwrap(),
    );
    let v = run(p.clone(), query(&p, e), 1, true);
    assert_eq!(
        v[0][0]
            .as_list()
            .elements()
            .unwrap()
            .iter()
            .map(number)
            .collect::<Vec<_>>(),
        [None, Some(20)]
    );
}
#[test]
fn dictionary_strings() {
    let codes = C::resident(
        PrimitiveArray::from_option_iter([Some(0u32), None, Some(1), Some(1), Some(0)])
            .into_array(),
    );
    let dict = C::dict(
        codes,
        C::resident(VarBinArray::from_strs(vec!["a", "b"]).into_array()),
    )
    .unwrap();
    let p = group(&["l"], vec![list(Arc::new(dict), [0, 2, 2, 5])]);
    let v = run(p.clone(), query(&p, in_list(lit("b"), col("l"))), 1, true);
    assert_eq!(
        v.iter().map(|r| r[0].as_bool().value()).collect::<Vec<_>>(),
        [None, Some(false), Some(true)]
    );
}
#[test]
#[expect(
    clippy::disallowed_types,
    reason = "Preserve poison detection in the threaded test harness."
)]
fn work() {
    let calls = Arc::new(Mutex::new(vec![]));
    let page = |i: u64, start: i64| {
        let log = calls.clone();
        Arc::new(C::array(
            4,
            ints([0]).dtype().clone(),
            Span {
                object: 0,
                offset: i * 65536,
                len: 32,
            },
            move |_| {
                log.lock().unwrap().push(i);
                Ok(PrimitiveArray::from_iter(start..start + 4).into_array())
            },
        ))
    };
    let points = structure(
        &["x", "y"],
        vec![
            concat(vec![page(1, 1), page(2, 5)]),
            concat(vec![page(3, 11), page(4, 15)]),
        ],
        None,
    );
    let p = group(
        &["id", "l"],
        vec![page(0, 0), list(points, [0, 2, 4, 6, 8])],
    );
    for kind in [
        "all",
        "none",
        "last",
        "length",
        "any",
        "element",
        "parent",
        "parent_limit",
    ] {
        let mut q = query(&p, col("l"));
        let dt = p.dtype();
        match kind {
            "none" | "last" => {
                q.filter = Some(
                    gt(col("id"), lit(if kind == "last" { 2i64 } else { 4i64 }))
                        .bind(dt)
                        .unwrap(),
                )
            }
            "length" => q = query(&p, list_length(col("l"))),
            "any" => {
                q = query(
                    &p,
                    in_list(
                        lit(true),
                        list_transform(
                            col("l"),
                            Lambda::new(["v"], gt(get_item("x", var("v")), lit(4i64))).unwrap(),
                        ),
                    ),
                )
            }
            "element" | "parent" | "parent_limit" => {
                let path = FieldPath::from_name("l");
                let row = UnnestSpec::virtual_row_dtype(dt, &path, Policy::Drop).unwrap();
                let e = UnnestSpec::elem_dtype(dt, &path).unwrap();
                let mut cols = vec![("out", get_item("y", col("l")))];
                if kind != "element" {
                    cols.push(("p", col("id")));
                }
                q.emit = Emit::unnest(
                    UnnestSpec::new(path, pack(cols, N).bind(&row).unwrap())
                        .with_element_filter(gt(col("x"), lit(4i64)).bind(&e).unwrap()),
                );
                if kind == "parent_limit" {
                    q.wanted = Wanted::First(1);
                }
            }
            _ => {}
        }
        eprintln!("mode {kind}");
        let v = run(p.clone(), q, 100, true);
        if matches!(kind, "parent" | "parent_limit" | "element") {
            assert!(
                !calls.lock().unwrap().contains(&3),
                "projected rejected y page"
            );
        }
        eprintln!(
            "{} outputs, page calls {:?}",
            v.len(),
            std::mem::take(&mut *calls.lock().unwrap())
        );
        assert_eq!(
            v.len(),
            match kind {
                "none" => 0,
                "last" | "parent_limit" => 1,
                _ => 4,
            }
        );
    }
}

use scandal_next::condition::{Zone, ZoneTable};
use scandal_next::kernel::RowSet;
use scandal_next::plan::{Cell, Evidence};
#[test]
fn sparse_delete() {
    let p = group(&["id"], vec![ints([10, 11])]);
    let p = Arc::new(Plan::deletes(p, concat(vec![bools([true]), bools([false])])).unwrap());
    let mut q = query(&p, col("id"));
    q.rows = Some(RowSet::from_range(1..2));
    let got = run(p, q, 100, true);
    assert_eq!(number(&got[0][0]), Some(11));
}
#[test]
fn masked_element_proof() {
    let x = ints([1, 1]);
    let z = Zone {
        min: Some(1i64.into()),
        null_count: Some(0),
        ..Default::default()
    };
    let t = ZoneTable::from_zones(
        x.dtype().clone(),
        vec![2].into(),
        &[z],
        &mut ExecutionCtx::new(S.clone()),
    )
    .unwrap();
    let x = Arc::new(
        Arc::try_unwrap(x)
            .ok()
            .unwrap()
            .with_evidence(Evidence::zones(Cell::ready(t))),
    );
    let s = structure(&["x"], vec![x], Some(bools([false, true])));
    let p = group(&["l"], vec![list(s, [0, 1, 2])]);
    let test = gt(get_item("x", var("v")), lit(0i64));
    let e = in_list(
        lit(true),
        list_transform(col("l"), Lambda::new(["v"], test).unwrap()),
    );
    let v = run(p.clone(), query(&p, e), 10, true);
    assert_eq!(
        v.iter().map(|r| r[0].as_bool().value()).collect::<Vec<_>>(),
        [None, Some(true)]
    );
}
#[test]
fn nullable_dictionary_values() {
    let values = masked(
        C::resident(VarBinArray::from_strs(vec!["a", "b"]).into_array()),
        bools([true, false]),
    );
    let codes = C::resident(PrimitiveArray::from_iter([1u32, 0]).into_array());
    let dict = Arc::new(C::dict(codes, values).unwrap());
    let p = group(&["l"], vec![list(dict, [0, 1, 2])]);
    let v = run(p.clone(), query(&p, in_list(lit("a"), col("l"))), 1, true);
    assert_eq!(
        v.iter().map(|r| r[0].as_bool().value()).collect::<Vec<_>>(),
        [None, Some(true)]
    );
}
#[test]
fn view_expansion() {
    let child = ints([1, 2, 3, 4, 5]);
    let l = C::list(
        DType::List(Arc::new(child.dtype().clone()), N),
        ints([3, 0, 2]),
        child,
        Some(ints([2, 4, 3])),
    )
    .unwrap();
    let p = group(&["l"], vec![Arc::new(l)]);
    let path = FieldPath::from_name("l");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, Policy::Drop).unwrap();
    let e = UnnestSpec::elem_dtype(p.dtype(), &path).unwrap();
    let emit = Emit::unnest(
        UnnestSpec::new(path, pack([("x", col("l"))], N).bind(&row).unwrap())
            .with_element_filter(gt(root(), lit(2i64)).bind(&e).unwrap()),
    );
    let q = Query {
        rows: None,
        filter: None,
        emit,
        ordered: true,
        wanted: Wanted::First(6),
    };
    let v = run(p, q, 2, true);
    assert_eq!(
        v.iter().map(|r| number(&r[0]).unwrap()).collect::<Vec<_>>(),
        [4, 5, 3, 4, 3, 4]
    );
}

use vortex_array::dtype::Field as VField;
#[test]
fn unnest_struct_of_lists() {
    let other = Arc::new(
        C::lazy(ints([0]).dtype().clone(), vec![3].into(), |_| {
            panic!("unused sibling")
        })
        .unwrap(),
    );
    let s = structure(
        &["l", "other"],
        vec![list(ints([10, 11, 12]), [0, 2, 2, 3]), other],
        Some(bools([false, true, true])),
    );
    let p = group(&["s"], vec![s]);
    let path = FieldPath::from(vec![VField::Name("s".into()), VField::Name("l".into())]);
    for (policy, want) in [
        (Policy::Drop, vec![Some(12)]),
        (Policy::PreserveNulls, vec![None, Some(12)]),
        (Policy::PreserveNullsAndEmpty, vec![None, None, Some(12)]),
    ] {
        let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, policy).unwrap();
        let emit = Emit::unnest(
            UnnestSpec::new(
                path.clone(),
                pack([("x", get_item("l", col("s")))], N)
                    .bind(&row)
                    .unwrap(),
            )
            .with_null_handling(policy),
        );
        let v = run(
            p.clone(),
            Query {
                rows: None,
                filter: None,
                emit,
                ordered: true,
                wanted: Wanted::All,
            },
            10,
            true,
        );
        assert_eq!(v.iter().map(|r| number(&r[0])).collect::<Vec<_>>(), want);
    }
}
#[test]
fn list_of_struct_parent_field() {
    let s = structure(&["x", "y"], vec![ints([1, 2, 3]), ints([4, 5, 6])], None);
    let p = group(&["l", "id"], vec![list(s, [0, 2, 3]), ints([1, 2])]);
    let path = FieldPath::from_name("l");
    let row = UnnestSpec::virtual_row_dtype(p.dtype(), &path, Policy::Drop).unwrap();
    let emit = Emit::unnest(UnnestSpec::new(
        path,
        pack([("x", get_item("x", col("l"))), ("id", col("id"))], N)
            .bind(&row)
            .unwrap(),
    ));
    let v = run(
        p,
        Query {
            rows: None,
            filter: None,
            emit,
            ordered: true,
            wanted: Wanted::All,
        },
        10,
        true,
    );
    assert_eq!(
        v.iter().map(|r| number(&r[0])).collect::<Vec<_>>(),
        [Some(1), Some(2), Some(3)]
    );
}
#[test]
fn chunked_list_validity() {
    let l = masked(
        concat(vec![
            list(ints([1, 2]), [0, 2, 2]),
            list(ints([3, 4]), [0, 1, 2]),
        ]),
        bools([false, true, true, true]),
    );
    let p = group(&["l"], vec![l]);
    let v = run(p.clone(), query(&p, list_length(col("l"))), 10, true);
    assert_eq!(
        v.iter().map(|r| length(&r[0])).collect::<Vec<_>>(),
        [None, Some(0), Some(1), Some(1)]
    );
}
#[test]
fn masked_list_views() {
    let e = ints([1, 2, 3, 4]);
    let l = C::list(
        DType::List(Arc::new(e.dtype().clone()), N),
        ints([3, 0, 1]),
        e,
        Some(ints([1, 2, 3])),
    )
    .unwrap();
    let p = group(
        &["l"],
        vec![masked(Arc::new(l), bools([false, true, true]))],
    );
    let q = query(&p, list_length(col("l")));
    let v = run(p, q, 1, true);
    assert_eq!(
        v.iter().map(|r| length(&r[0])).collect::<Vec<_>>(),
        [None, Some(2), Some(3)]
    );
}

use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use vortex_functions::expr::is_null;

#[test]
fn lazy_delete_work() {
    let visits = Arc::new(AtomicUsize::new(0));
    let hit = visits.clone();
    let flags = C::lazy(DType::Bool(N), (1..=128).collect(), move |_| {
        hit.fetch_add(1, Relaxed);
        Ok(bools([false]))
    })
    .unwrap();
    let p = group(&["id"], vec![ints(0..128)]);
    let p = Arc::new(Plan::deletes(p, Arc::new(flags)).unwrap());
    let before = visits.load(Relaxed);
    let mut q = query(&p, col("id"));
    q.wanted = Wanted::First(1);
    let v = run(p, q, 128, true);
    assert_eq!(number(&v[0][0]), Some(0));
    assert_eq!((before, visits.load(Relaxed)), (0, 1));
    eprintln!(
        "128 flag pages. Construct {before}, scan {} visits",
        visits.load(Relaxed) - before
    );
}
#[test]
fn lazy_element_work() {
    for n in [8u64, 16, 32] {
        for needle in [0i64, -1] {
            let visits = Arc::new(AtomicUsize::new(0));
            let hit = visits.clone();
            let pages = C::lazy(ints([0]).dtype().clone(), (1..=n).collect(), move |i| {
                hit.fetch_add(1, Relaxed);
                Ok(ints([i as i64]))
            })
            .unwrap();
            let p = group(&["l"], vec![list(Arc::new(pages), [0, n as i64])]);
            let q = query(&p, in_list(lit(needle), col("l")));
            let v = run(p, q, 128, true);
            assert_eq!(v[0][0].as_bool().value(), Some(needle == 0));
            assert_eq!(
                visits.load(Relaxed),
                if needle == 0 { 1 } else { n as usize }
            );
            eprintln!("{n} pages needle {needle} visits {}", visits.load(Relaxed));
        }
    }
}
#[test]
fn lazy_dictionary_null_work() {
    let values = VarBinArray::from_strs(vec!["a", "b"]).into_array();
    let v = Arc::new(C::array(
        2,
        values.dtype().clone(),
        Span {
            object: 0,
            offset: 65536,
            len: 5000,
        },
        |_| panic!("non-null entries cannot affect validity"),
    ));
    let c = C::resident(PrimitiveArray::from_option_iter([Some(0u32), None, Some(1)]).into_array());
    let p = group(
        &["l"],
        vec![list(Arc::new(C::dict(c, v).unwrap()), [0, 2, 3])],
    );
    let e = list_transform(col("l"), Lambda::new(["x"], is_null(var("x"))).unwrap());
    let rows = run(p.clone(), query(&p, e), 10, true);
    assert_eq!(
        rows[0][0]
            .as_list()
            .elements()
            .unwrap()
            .iter()
            .map(|s| s.as_bool().value())
            .collect::<Vec<_>>(),
        [Some(false), Some(true)]
    );
}

#[test]
fn validity_over_struct_chunks() {
    let page = |x| structure(&["x"], vec![ints([x])], None);
    let s = masked(concat(vec![page(10), page(20)]), bools([true, false]));
    let p = group(&["s"], vec![s]);
    let v = run(p.clone(), query(&p, get_item("x", col("s"))), 10, true);
    assert_eq!(
        v.iter().map(|r| number(&r[0])).collect::<Vec<_>>(),
        [Some(10), None]
    );
}
