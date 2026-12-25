//! Complete metadata one read at a time, leaving other requests queued or in flight.

use super::*;
use super::pruning::traced;

fn table(field: usize, object: u32) -> Cell<ZoneTable> {
    let need = Need::Bytes(Span { object, offset: 0, len: 8 });
    Cell::new(vec![need], move |_| Ok(Step::Ready(zones(field, 0, 100, 50), 8)))
}

fn scan_with(filter: Expression, tables: Vec<(usize, Cell<ZoneTable>)>) -> Scan {
    let mut plan = flat(0, 100, [50; 3], false);
    plan.evidence = evidence(tables);
    open(plan, Setup { filter: Some(filter), projection: vec![2], ..Default::default() })
}

/// Run until blocked or finished. No data should be produced during these steps.
fn finished(scan: &Scan) -> bool {
    let mut ctx = ExecutionCtx::new(session());
    for _ in 0..100 {
        match scan.step(&mut ctx).unwrap() {
            Progress::Continue => {}
            Progress::Done => return true,
            Progress::Idle => return false,
            Progress::Batch(_) => panic!("unexpected output"),
        }
    }
    panic!("no end")
}

fn complete(scan: &Scan, reads: &[Read], object: u32) {
    let read = *reads.iter().find(|read| read.span.object == object).unwrap();
    scan.complete(read.id, Ok(answer(read)));
}

#[test]
fn rejection_ends_scan_while_another_table_stalls() {
    let scan = scan_with(and(lt(col("a"), 0), lt(col("b"), 5)),
        vec![(0, table(0, METADATA)), (1, table(1, METADATA + 1))]);
    assert!(!finished(&scan));
    let reads = scan.take_reads(2);
    assert_eq!(reads.len(), 2);
    complete(&scan, &reads, METADATA);
    assert!(finished(&scan));
}

#[test]
fn proven_filter_withdraws_queued_page_table_and_skips_all_its_pages() {
    let mut plan = flat(0, 100, [50; 3], false);
    plan.evidence = evidence(vec![(0, table(0, METADATA))]);
    plan.evidence.extend(evidence(vec![(0, table(0, METADATA + 1))]));
    let scan = open(plan, Setup { filter: Some(gte(col("a"), 0)), projection: vec![2], ..Default::default() });
    assert!(!finished(&scan));
    assert_eq!(scan.stats().queued_bytes, 16);
    let first = scan.take_reads(1)[0];
    scan.complete(first.id, Ok(answer(first)));
    let (rows, reads) = traced(&scan);
    same(rows, expect(100, &[2], |_| true));
    assert_eq!(reads, [span(2, 0, 100)]);
    assert_eq!(scan.stats().needs_withdrawn, 1);
}

#[test]
fn late_table_prunes_unread_pages_and_supersedes_a_stalled_table() {
    let mut plan = flat(0, 100, [50; 3], false);
    plan.evidence = evidence(vec![(0, table(0, METADATA)), (1, table(1, METADATA + 1))]);
    plan.evidence.extend(evidence(vec![(0, table(0, METADATA + 2))]));
    let filter = Some(and(lt(col("a"), 50), gte(col("b"), 0)));
    let scan = open(plan, Setup { filter, projection: vec![2], ..Default::default() });
    assert!(!finished(&scan));
    let reads = scan.take_reads(3);
    assert_eq!(reads.len(), 3);
    complete(&scan, &reads, METADATA + 1);
    assert!(!finished(&scan));
    complete(&scan, &reads, METADATA);
    let (rows, reads) = traced(&scan);
    same(rows, expect(50, &[2], |_| true));
    assert_eq!(reads, [span(2, 0, 50)]);
}

#[test]
fn two_tables_decide_together_before_the_third_arrives() {
    let filter = and(compare(CompareOperator::Lt, col("a"), col("c")), lt(col("b"), 5));
    let scan = scan_with(filter, (0..3).map(|i| (i, table(i, METADATA + i as u32))).collect());
    assert!(!finished(&scan));
    let reads = scan.take_reads(3);
    assert_eq!(reads.len(), 3);
    complete(&scan, &reads, METADATA + 2);
    assert!(!finished(&scan));
    complete(&scan, &reads, METADATA);
    assert!(finished(&scan));
}

#[test]
fn late_null_count_strengthens_resident_values() {
    let mut plan = flat(0, 100, [50; 3], false);
    plan.dtype = DType::Struct(StructFields::new(FieldNames::from(["a", "b", "c"]),
        vec![int().as_nullable(), int(), int()]), Nullability::NonNullable);
    let values = Cell::ready(PrimitiveArray::from_option_iter((0..100_i64).map(Some)).into_array());
    let counts = Cell::new(vec![Need::Bytes(span(METADATA as usize, 0, 1))], |_| {
        let zone = Zone { null_count: Some(0), ..Default::default() };
        let table = ZoneTable::from_zones(int(), vec![100].into(), &[zone], &mut ExecutionCtx::new(session()))?;
        Ok(Step::Ready(table, 8))
    });
    plan.evidence = evidence(vec![(0, counts)]);
    plan.evidence.push(Evidence::Values(Arc::new(move |path| (path == [FieldOrdinal(0)]).then(|| values.clone()))));
    let scan = open(plan, Setup { filter: Some(gte(col("a"), 0)), projection: vec![2], ..Default::default() });
    let (rows, reads) = traced(&scan);
    same(rows, expect(100, &[2], |_| true));
    assert_eq!(reads, [span(METADATA as usize, 0, 1), span(2, 0, 100)]);
}

/// Retention is for reuse after a read. It must not force a queued index read to issue.
#[test]
fn holding_an_index_does_not_keep_its_request_alive() {
    let index = Cell::new(vec![Need::Bytes(span(METADATA as usize + 1, 0, 1))], |_| Ok(Step::Ready((), 8)));
    let pages = Cell::new(vec![Need::Value(index.erase())], |_| Ok(Step::Ready(zones(0, 0, 100, 50), 8)));
    let mut plan = flat(0, 100, [50; 3], false).holding(&index);
    plan.evidence = evidence(vec![(0, table(0, METADATA))]);
    plan.evidence.extend(evidence(vec![(0, pages)]));
    let scan = open(plan, Setup { filter: Some(gte(col("a"), 0)), projection: vec![2], ..Default::default() });
    assert!(!finished(&scan));
    assert_eq!(scan.stats().queued_bytes, 16);
    complete(&scan, &scan.take_reads(1), METADATA);
    let (rows, reads) = traced(&scan);
    same(rows, expect(100, &[2], |_| true));
    assert_eq!(reads, [span(2, 0, 100)]);
    assert_eq!(scan.stats().needs_withdrawn, 1);
}

fn metadata(object: u32) -> Need { Need::Bytes(span(object as usize, 0, 1)) }

#[test]
fn footer_failure_precedes_outstanding_evidence() {
    let footer = Cell::new(vec![metadata(METADATA)], |_| unreachable!());
    let mut plan = Plan::unopened(100, root(3), footer);
    plan.evidence = evidence(vec![(0, table(0, METADATA + 1))]);
    let scan = open(plan, Setup { filter: Some(lt(col("a"), 50)), ..Default::default() });
    assert!(!finished(&scan));
    let reads = scan.take_reads(2);
    assert_eq!(reads.len(), 2);
    let footer = reads.iter().find(|r| r.span.object == METADATA).unwrap();
    scan.complete(footer.id, Err(vortex_err!("bad footer")));
    let mut ctx = ExecutionCtx::new(session());
    loop {
        match scan.step(&mut ctx) {
            Ok(Progress::Continue) => {}
            Err(error) => { assert!(error.to_string().contains("bad footer")); break }
            _ => panic!("did not report the failed footer"),
        }
    }
}

#[test]
fn later_column_releases_earlier_wait() {
    let mut a = leaf(&plain(), 0, 0, 100);
    // Loose bounds leave A undecided on the second page.
    a.evidence = own(Cell::new(vec![metadata(METADATA)], |_| {
        let stats = [zone(0, 49), zone(0, 99)];
        let table = ZoneTable::from_zones(int(), vec![50, 100].into(), &stats, &mut ExecutionCtx::new(session()))?;
        Ok(Step::Ready(table, 8))
    }));
    a.evidence.extend(own(table(0, METADATA + 1)));
    let mut c = leaf(&plain(), 2, 0, 100);
    c.evidence = own(table(2, METADATA + 2));
    let plan = structure(vec![concat(vec![a]), pages(&plain(), 1, 0, 100, 50, false), concat(vec![c])]);
    let filter = Some(and(lt(col("a"), 50), gte(col("c"), -49)));
    let scan = open(plan, Setup { filter, projection: vec![1], ..Default::default() });
    assert!(!finished(&scan));
    let reads = scan.take_reads(3);
    assert_eq!(reads.len(), 3);
    complete(&scan, &reads, METADATA);
    assert!(!finished(&scan));
    complete(&scan, &reads, METADATA + 2);
    let (rows, reads) = traced(&scan);
    same(rows, expect(50, &[1], |_| true));
    assert_eq!(reads, [span(1, 0, 50)]);
}

#[test]
fn exclusion_strengthens_values() {
    let mut plan = flat(0, 100, [50; 3], false);
    plan.dtype = DType::Struct(StructFields::new(FieldNames::from(["a", "b", "c"]),
        vec![int(), int().as_nullable(), int()]), Nullability::NonNullable);
    let values = Cell::ready(PrimitiveArray::from_option_iter((0..10_i64).map(Some)).into_array());
    let counts = ZoneTable::from_zones(int(), vec![50, 100].into(),
        &[Zone { null_count: Some(0), ..Default::default() }, Zone::default()], &mut ExecutionCtx::new(session())).unwrap();
    plan.evidence = evidence(vec![(1, Cell::ready(counts))]);
    plan.evidence.extend(evidence(vec![(0, table(0, METADATA)), (1, table(1, METADATA + 1))]));
    plan.evidence.push(Evidence::Values(Arc::new(move |path| (path == [FieldOrdinal(1)]).then(|| values.clone()))));
    let filter = Some(and(lt(col("a"), 50), gte(col("b"), 0)));
    let scan = open(plan, Setup { filter, projection: vec![2], ..Default::default() });
    assert!(!finished(&scan));
    let reads = scan.take_reads(2);
    assert_eq!(reads.len(), 2);
    complete(&scan, &reads, METADATA);
    let (rows, reads) = traced(&scan);
    same(rows, expect(50, &[2], |_| true));
    assert_eq!(reads, [span(2, 0, 50)]);
}

#[test]
fn advice_does_not_retain_unrelated_prefixes() {
    let first = Cell::ready(zones(0, 0, 100, 50));
    let value = first.erase().ready().unwrap();
    let bound = |name| dynamic(CompareOperator::Lt, || Some(100_i64.into()), int(), true, col(name));
    let scan = scan_with(and(bound("a"), and(bound("b"), bound("c"))),
        vec![(0, first), (1, table(1, METADATA)), (2, table(2, METADATA + 1))]);
    assert!(!finished(&scan));
    let before = Arc::strong_count(&value);
    let reads = scan.take_reads(2);
    assert_eq!(reads.len(), 2);
    complete(&scan, &reads, METADATA);
    assert!(!finished(&scan));
    assert_eq!(Arc::strong_count(&value), before);
}

#[test]
fn issued_input_does_not_keep_siblings_wanted() {
    let index = Cell::new(vec![metadata(METADATA + 3)], |_| Ok(Step::Ready((), 8)));
    let pages = Cell::new(vec![metadata(METADATA + 1), metadata(METADATA + 2), Need::Value(index.erase())],
        |_| Ok(Step::Ready(zones(0, 0, 100, 50), 8)));
    let mut plan = flat(0, 100, [50; 3], false).holding(&index);
    plan.evidence = evidence(vec![(0, table(0, METADATA))]);
    plan.evidence.extend(evidence(vec![(0, pages)]));
    let scan = open(plan, Setup { filter: Some(gte(col("a"), 0)), projection: vec![2], ..Default::default() });
    assert!(!finished(&scan));
    let reads = scan.take_reads(2);
    complete(&scan, &reads, METADATA);
    assert!(!finished(&scan));
    let next = scan.take_reads(10);
    assert_eq!(next.iter().map(|r| r.span).collect::<Vec<_>>(), [span(2, 0, 100)]);
    assert_eq!(scan.stats().unread_bytes, 808);
    complete(&scan, &reads, METADATA + 1);
    assert_eq!(scan.stats().unread_bytes, 800);
}

#[test]
fn withdrawn_dictionary_arrives_before_projection() {
    let dictionary = Cell::new(vec![metadata(METADATA + 2)], |_| {
        Ok(Step::Ready(PrimitiveArray::from_iter(0..100_i64).into_array(), 800))
    });
    let mut a = leaf(&plain(), 0, 0, 100);
    let Some(Shape::Leaf(data)) = &mut a.shape else { unreachable!() };
    data.inputs.push(Need::Value(dictionary.erase()));
    let mut plan = structure(vec![a.holding(&dictionary), leaf(&plain(), 1, 0, 100)]);
    plan.evidence = evidence(vec![(0, table(0, METADATA)), (1, table(1, METADATA + 1))]);
    plan.evidence.push(Evidence::Values(Arc::new(move |path| (path == [FieldOrdinal(0)]).then(|| dictionary.clone()))));
    let filter = Some(and(gte(col("a"), 0), gte(col("b"), 0)));
    let scan = open(plan, Setup { filter, projection: vec![0], ..Default::default() });
    assert!(!finished(&scan));
    let reads = scan.take_reads(3);
    assert_eq!(reads.len(), 3);
    complete(&scan, &reads, METADATA);
    assert!(!finished(&scan));
    complete(&scan, &reads, METADATA + 2);
    complete(&scan, &reads, METADATA + 1);
    let (rows, reads) = traced(&scan);
    same(rows, expect(100, &[0], |_| true));
    assert_eq!(reads, [span(0, 0, 100)]);
}

#[test]
fn advice_keeps_the_charge_of_an_unprojected_field() {
    let mut a = leaf(&plain(), 0, 0, 100);
    a.evidence = own(Cell::new(vec![metadata(METADATA)], |_| Ok(Step::Ready(zones(0, 0, 100, 50), 10_000))));
    let plan = structure(vec![a, leaf(&plain(), 1, 0, 100)]);
    let filter = dynamic(CompareOperator::Lt, || Some(100_i64.into()), int(), true, col("a"));
    let scan = open(plan, Setup { filter: Some(filter), projection: vec![1], ..Default::default() });
    let (rows, reads) = traced(&scan);
    same(rows, expect(100, &[1], |_| true));
    assert_eq!(reads, [span(METADATA as usize, 0, 1), span(1, 0, 100)]);
    assert_eq!(scan.stats().peak_bytes, 10_800);
}

#[test]
fn a_skipped_refinement_does_not_skip_the_next_chunk() {
    let a = Plan::unopened(50, int(), Cell::new(vec![metadata(METADATA)], |_| unreachable!()))
        .with_evidence(Evidence::zones(Cell::ready(zones(0, 0, 50, 50))));
    let plan = structure(vec![concat(vec![a, leaf(&plain(), 0, 50, 50)]), leaf(&plain(), 1, 0, 100)]);
    let scan = open(plan, Setup { filter: Some(lt(col("a"), 75)), projection: vec![1], ..Default::default() });
    let (rows, reads) = traced(&scan);
    same(rows, expect(75, &[1], |_| true));
    assert_eq!(reads.len(), 2);
    assert!(reads.contains(&span(0, 50, 50)));
    assert!(reads.contains(&span(1, 0, 100)));
}
