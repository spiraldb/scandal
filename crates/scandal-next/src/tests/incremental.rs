//! Complete metadata one read at a time, leaving other requests queued or in flight.

use super::*;
use super::pruning::traced;

fn table(field: usize, object: u32) -> Cell<ZoneTable> {
    let need = Need::Bytes(Span { object, offset: 0, len: 8 });
    Cell::new(vec![need], move |_| Ok(Step::Ready(zones(field, 0, 100, 50), 8)))
}

fn scan_with(filter: Expression, tables: Vec<(usize, Cell<ZoneTable>)>) -> Rig {
    let mut plan = flat(0, 100, [50; 3], false);
    plan.evidence = evidence(tables);
    open(plan, Setup { filter: Some(filter), projection: vec![2], ..Default::default() })
}

/// Run until blocked or finished. No data should be produced during these steps.
fn finished(scan: &Rig) -> bool {
    for _ in 0..100 {
        match scan.step().unwrap() {
            Progress::Continue => {}
            Progress::Done => return true,
            Progress::Idle => return false,
            Progress::Output(_) | Progress::Reads(_) => panic!("unexpected output"),
        }
    }
    panic!("no end")
}

fn complete(scan: &Rig, reads: &mut Vec<Read>, object: u32) {
    let i = reads.iter().position(|read| read.span().object == object).unwrap();
    scan.serve(reads.remove(i));
}

#[test]
fn rejection_ends_scan_while_another_table_stalls() {
    let scan = scan_with(and(lt(col("a"), 0), lt(col("b"), 5)),
        vec![(0, table(0, METADATA)), (1, table(1, METADATA + 1))]);
    assert!(!finished(&scan));
    let mut reads = scan.reads(2);
    assert_eq!(reads.len(), 2);
    complete(&scan, &mut reads, METADATA);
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
    scan.serve(scan.reads(1).pop().unwrap());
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
    let mut reads = scan.reads(3);
    assert_eq!(reads.len(), 3);
    complete(&scan, &mut reads, METADATA + 1);
    assert!(!finished(&scan));
    complete(&scan, &mut reads, METADATA);
    let (rows, reads) = traced(&scan);
    same(rows, expect(50, &[2], |_| true));
    assert_eq!(reads, [span(2, 0, 50)]);
}

#[test]
fn two_tables_decide_together_before_the_third_arrives() {
    let filter = and(compare(CompareOperator::Lt, col("a"), col("c")), lt(col("b"), 5));
    let scan = scan_with(filter, (0..3).map(|i| (i, table(i, METADATA + i as u32))).collect());
    assert!(!finished(&scan));
    let mut reads = scan.reads(3);
    assert_eq!(reads.len(), 3);
    complete(&scan, &mut reads, METADATA + 2);
    assert!(!finished(&scan));
    complete(&scan, &mut reads, METADATA);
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
    complete(&scan, &mut scan.reads(1), METADATA);
    let (rows, reads) = traced(&scan);
    same(rows, expect(100, &[2], |_| true));
    assert_eq!(reads, [span(2, 0, 100)]);
    assert_eq!(scan.stats().needs_withdrawn, 1);
}
