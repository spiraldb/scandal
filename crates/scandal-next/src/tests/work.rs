//! Fixed page contents, increasing numbers of pages. Count sequential
//! work on the actual scan path, including operations inside RowSet.

use super::*;
use scandal::kernel::row_set::RUN_WORK;

thread_local! {
    pub(crate) static SELECTIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static COUNTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static FACTS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static PROOFS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
    pub(crate) static ENTRIES: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

pub(crate) fn examine(facts: usize, proofs: usize) {
    FACTS.set(FACTS.get() + facts);
    PROOFS.set(PROOFS.get() + proofs);
}

fn work() -> [usize; 4] {
    [RUN_WORK.take(), FACTS.take(), PROOFS.take(), ENTRIES.take()]
}

#[derive(Debug, Clone, Copy)]
enum Shape { Pending, Disjoint, Project, Wait }

fn scan(shape: Shape, pages: u64) -> [usize; 4] {
    let mut ctx = ExecutionCtx::new(session());
    let pending = matches!(shape, Shape::Pending);
    let ty = if pending { int().as_nullable() } else { int() };
    let width = if matches!(shape, Shape::Project | Shape::Wait) { 5 } else { 1 };
    // Every page holds 1,2,3,4. Page counts discharge alternating
    // positive bounds. Otherwise the page rules out its last two rows.
    let (ends, stats) = if pending {
        (vec![3, 4], vec![Zone { null_count: Some(0), ..Default::default() }, zone(4, 4)])
    } else {
        (vec![2, 4], vec![Zone::default(), zone(3, 4)])
    };
    let table = ZoneTable::from_zones(ty.clone(), ends.into(), &stats, &mut ctx).unwrap();
    let codec: Arc<dyn ErasedCodec> = Arc::new(Plain { null_zero: pending, ..Default::default() });
    let fields = (0..width).map(|field| {
        let (codec, table, dtype) = (codec.clone(), table.clone(), ty.clone());
        let children = Children::new(move |i| {
            let page = Plan::leaf(4, dtype.clone(), Leaf {
                layout: 0, part: 0, inputs: smallvec![Need::Bytes(span(1, 10 * (field as u64 * pages + i as u64) + 1, 4))],
                likely: smallvec![], codec: codec.clone(),
            });
            Ok(Arc::new(page.with_evidence(Evidence::zones(Cell::ready(table.clone())))))
        });
        Arc::new(Plan::concat(ty.clone(), (1..=pages).map(|i| 4*i).collect(), children))
    }).collect();
    let dtype = if pending {
        DType::Struct(StructFields::new(["a"].into_iter().collect(), vec![ty.clone()]), Nullability::NonNullable)
    } else { root(width) };
    let n = 4 * pages;
    let mut plan = Plan::structure(n, dtype, Children::resident(fields), None, None);
    if pending {
        let zones: Vec<_> = (0..n).map(|i| Zone { min: (i % 2 == 0).then(|| 1_i64.into()), ..Default::default() }).collect();
        let bounds = ZoneTable::from_zones(ty, (1..=n).collect(), &zones, &mut ctx).unwrap();
        plan.evidence = evidence(vec![(0, Cell::ready(bounds))]);
        plan = deleting(plan, Cell::ready(RowSet::from_ranges((0..pages).map(|p| 4*p+1..4*p+2))));
    }
    let filter = Some(if pending { gte(col("a"), 1) } else { lt(col("a"), 2) });
    // Hold the number of I/O waves fixed as the projection grows past
    // the local disk speculation threshold. Exercise both schedules.
    let link = match shape {
        Shape::Project => LinkEstimate::OBJECT_STORE,
        Shape::Wait => LinkEstimate { latency_ns: 0, ..LinkEstimate::LOCAL_DISK },
        _ => LinkEstimate::LOCAL_DISK,
    };
    let rig = open(plan, Setup { filter, link, projection: (0..width).collect(), frozen: true, ..Default::default() });
    work();
    let rows = run(&rig);
    let total = work();
    assert_eq!(rows.len(), pages as usize * if pending { 3 } else { 1 });
    println!("{shape:?} pages={pages} runs/facts/proofs/entries {total:?}");
    total
}

#[test]
fn work_per_page() {
    let mut growth = vec![];
    for shape in [Shape::Pending, Shape::Disjoint, Shape::Project, Shape::Wait] {
        let base = scan(shape, 100);
        for pages in [1_000, 10_000] {
            let total = scan(shape, pages);
            for (i, n) in total.into_iter().enumerate() {
                // A single table adds fixed setup. Allow 0.05 operations per page.
                if n.abs_diff(base[i] * (pages / 100) as usize) > (pages / 100) as usize * 5 {
                    growth.push((shape, pages, i, base[i], n));
                }
            }
        }
    }
    assert!(growth.is_empty(), "{growth:?}");
}

#[test]
fn review_selection_independent_of_width() {
    let selections = |projection: Vec<usize>| {
        let plan = flat(0, 100, [10; 3], false);
        let scan = open(plan, Setup { filter: Some(lt(col("b"), 2)), projection, frozen: true, ..Default::default() });
        SELECTIONS.set(0);
        assert_eq!(run(&scan).len(), 20);
        SELECTIONS.get()
    };
    assert_eq!(selections(vec![0, 1, 2]), selections(vec![1]));
}

#[test]
fn review_counts_belong_to_the_table() {
    let mut ctx = ExecutionCtx::new(session());
    let ty = int().as_nullable();
    let dtype = DType::Struct(StructFields::new(["a"].into_iter().collect(), vec![ty.clone()]), Nullability::NonNullable);
    let filter = lt(col("a"), 1000).bind(&dtype).unwrap();
    let conditions = crate::condition::Conditions::compile(&dtype, Some(&filter), &[], &session()).unwrap();
    let c = conditions.iter().next().unwrap();
    let table = ZoneTable::from_zones(ty, (1..=1000).collect(), &vec![zone(0, 1); 1000], &mut ctx).unwrap();
    COUNTS.set(0);
    for _ in 0..2 { c.prove(0..1000, &[(&c.fields()[0], &table)], &mut ctx).unwrap(); }
    assert_eq!(COUNTS.get(), 0, "rebuilding validity at proof time");
}
