//! Which leaves a nested field needs. Values and nulls are the oracle's business.

use vortex_expr::get_item;

use super::pruning::traced;
use super::*;

fn path(steps: &[usize]) -> Path { Path::from(&steps.iter().map(|step| FieldOrdinal(*step)).collect::<Vec<_>>()[..]) }

/// `{a, s: {a, b, c}}`, where column `field` of `s` is object `field + 1` and `s` may be null as far as
/// its type tells.
fn plan(rows: u64) -> Plan {
    let codec = plain();
    let inner = (1..4).map(|field| Arc::new(pages(&codec, field, 0, rows, 100, field == 1))).collect();
    let DType::Struct(fields, _) = root(3) else { unreachable!() };
    let dtype = DType::Struct(fields, Nullability::Nullable);
    let inner = Plan::structure(rows, dtype.clone(), Children::resident(inner));
    let names: FieldNames = ["a", "s"].into_iter().collect();
    let root = DType::Struct(StructFields::new(names, vec![int(), dtype]), Nullability::NonNullable);
    Plan::structure(rows, root, Children::resident(vec![Arc::new(pages(&codec, 0, 0, rows, 100, false)), Arc::new(inner)]))
}

fn objects(reads: &[Span]) -> Vec<u32> {
    let mut objects: Vec<_> = reads.iter().map(|span| span.object).collect();
    objects.sort_unstable();
    objects.dedup();
    objects
}

#[test]
fn a_nested_field_reads_only_its_own_leaves() {
    let (rows, reads) = traced(&open_paths(plan(1000), Setup::default(), vec![path(&[1, 1])]));
    same(rows, expect(1000, &[2], |_| true));
    assert_eq!(objects(&reads), [2]);
    // Its struct has the same column, which is read once.
    let (rows, reads) = traced(&open_paths(plan(1000), Setup { filter: Some(lt(get_item("b", col("s")), -989)), ..Default::default() }, vec![path(&[1, 1]), path(&[0])]));
    same(rows, expect(1000, &[2, 0], |row| row > 989));
    assert_eq!(objects(&reads), [0, 2]);
    let bytes = |object| reads.iter().filter(|span| span.object == object).map(|span| span.len).sum::<u32>();
    assert_eq!(bytes(2), 8000);
    // A projection of the root needs a path with at least one step.
    let conditions = Arc::new(Conditions::compile(&plan(1).dtype, None, &session()).unwrap());
    let query = Query { conditions, projection: vec![path(&[])], ordered: true, limit: None };
    let config = Config { workers: 1, memory: 1, lookahead: Lookahead::Adaptive, clock: Arc::new(|| 0), link: None };
    assert!(Scan::open(Arc::new(plan(1)), query, config).is_err());
}

/// Zones say that `s.a < 0` is false for all rows, null or not.
#[test]
fn evidence_below_a_nullable_struct_rules_rows_out() {
    let filter = |op| Setup { filter: Some(compare(op, get_item("a", col("s")), lit(0_i64))), ..Default::default() };
    let (rows, reads) = traced(&open_paths(plan(1000), filter(CompareOperator::Lt), vec![path(&[1, 2])]));
    assert_eq!((rows.len(), reads.len()), (0, 0));
    // The other way round they prove nothing, because their null counts leave out the struct's own.
    let (rows, reads) = traced(&open_paths(plan(1000), filter(CompareOperator::Gte), vec![path(&[1, 2])]));
    assert_eq!((rows.len(), objects(&reads)), (1000, vec![1, 3]));
}
