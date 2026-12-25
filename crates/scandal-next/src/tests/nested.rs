//! Which leaves a nested field needs. Values and nulls are the oracle's business.

use vortex_functions::expr::{is_nan, is_null, select};
use vortex_array::arrays::BoolArray;
use vortex_expr::get_item;

use crate::condition::Conditions;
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
    let inner = Plan::structure(rows, dtype.clone(), Children::resident(inner), Some(crate::fields::all_valid(rows))).unwrap();
    let names: FieldNames = ["a", "s"].into_iter().collect();
    let root = DType::Struct(StructFields::new(names, vec![int(), dtype]), Nullability::NonNullable);
    Plan::structure(rows, root, Children::resident(vec![Arc::new(pages(&codec, 0, 0, rows, 100, false)), Arc::new(inner)]), None).unwrap()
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
    let query = Query { filter: None, projection: vec![path(&[])], ordered: true, wanted: Wanted::All };
    assert!(Scan::open(Arc::new(plan(1)), query, Config::new(session())).is_err());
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

fn outer(dtype: DType) -> DType {
    DType::Struct(StructFields::new(["s"].into_iter().collect(), vec![dtype]), Nullability::NonNullable)
}

fn nested(child: ColumnPlan) -> Plan {
    let root = outer(child.dtype().clone());
    Plan::structure(child.rows(), root, Children::resident(vec![Arc::new(child)]), None).unwrap()
}

fn nullable(dtype: DType) -> DType {
    DType::Struct(StructFields::new(["x"].into_iter().collect(), vec![dtype]), Nullability::Nullable)
}

#[test]
fn all_nan_below_nullable() {
    let float = DType::Primitive(PType::F64, Nullability::NonNullable);
    let root = outer(nullable(float.clone()));
    let expr = is_nan(get_item("x", col("s"))).bind(&root).unwrap();
    let conditions = Conditions::compile(&root, Some(&expr), &[], &session()).unwrap();
    let mut ctx = ExecutionCtx::new(session());
    let zone = Zone { nan_count: Some(2), ..Default::default() };
    let table = ZoneTable::from_zones(float, vec![2].into(), &[zone], &mut ctx).unwrap();
    let proof = conditions.iter().next().unwrap().prove(&[(&path(&[0, 0]), &table)], &mut ctx).unwrap();
    assert_eq!(proof.proven_true.len(), 0);
}

struct Alternating;
impl ErasedCodec for Alternating {
    fn output_type(&self) -> DType { DType::Bool(Nullability::NonNullable) }
    fn open_erased(&self, _: u32, _: u32, _: &Inputs) -> VortexResult<Step<Opened>> { Ok(Step::Ready(Arc::new(()), 0)) }
    fn decode_erased(&self, _: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        Ok(BoolArray::from_iter([false, true]).into_array())
    }
}

fn validity(codec: Arc<dyn ErasedCodec>, rows: u64) -> ColumnPlan {
    Plan::leaf(rows, Leaf { layout: 0, part: 0, inputs: smallvec![], likely: smallvec![], codec })
}

fn pair() -> ColumnPlan {
    Plan::structure(2, nullable(int()), Children::resident(vec![Arc::new(leaf(&plain(), 0, 0, 2))]), Some(Arc::new(validity(Arc::new(Alternating), 2)))).unwrap()
}

fn matching(child: ColumnPlan, filter: Expression, fail: bool) -> usize {
    let scan = open(nested(child), Setup { filter: Some(filter), projection: vec![], ..Default::default() });
    drain(&scan, |_| fail).unwrap().len()
}

#[test]
fn selected_struct_nulls() {
    let child = pair();
    assert_eq!(matching(child, is_null(select(["x"], col("s"))), false), 1);
}

#[test]
fn selected_struct_dictionary() {
    let root = outer(nullable(int()));
    let expr = is_null(select(["x"], col("s"))).bind(&root).unwrap();
    let conditions = Conditions::compile(&root, Some(&expr), &[], &session()).unwrap();
    let values = PrimitiveArray::from_iter([1_i64]).into_array();
    let proof = conditions.iter().next().unwrap().prove_values(&values, true, 2, &mut ExecutionCtx::new(session())).unwrap();
    assert_eq!(proof.proven_false.len(), 0);
}

#[test]
fn reject_reordered() {
    let dtype = root(2);
    let expr = lt(col("a"), 0).bind(&dtype).unwrap();
    let plan = Plan::structure(2, DType::Struct(StructFields::new(["b", "a"].into_iter().collect(), vec![int(), int()]), Nullability::NonNullable), Children::new(|_| unreachable!()), None).unwrap();
    let query = Query { filter: Some(expr), projection: vec![], ordered: true, wanted: Wanted::All };
    assert!(Scan::open(Arc::new(plan), query, Config::new(session())).is_err());
}

#[test]
fn concat_validity() {
    let child = concat(vec![pair()]);
    assert_eq!(matching(child, is_null(col("s")), false), 1);
}

#[test]
fn null_test_skips_bad_payload() {
    let child = pair();
    assert_eq!(matching(child, is_null(col("s")), true), 1);
}

#[test]
fn pruned_pages_are_released() {
    check_pruned_pages(0);
}

#[test]
fn pruned_pages_after_a_survivor_are_released() {
    check_pruned_pages(1);
}

struct Valid;

impl ErasedCodec for Valid {
    fn output_type(&self) -> DType { DType::Bool(Nullability::NonNullable) }
    fn open_erased(&self, _: u32, _: u32, _: &Inputs) -> VortexResult<Step<Opened>> { Ok(Step::Ready(Arc::new(()), 0)) }
    fn decode_erased(&self, run: &[Piece], _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        Ok(BoolArray::from_iter(run.iter().flat_map(|piece| piece.mask.iter().filter(|keep| *keep))).into_array())
    }
}

fn check_pruned_pages(keep: i64) {
    let codec: Arc<dyn ErasedCodec> = Arc::new(Valid);
    let pages = Plan::lazy(DType::Bool(Nullability::NonNullable), (1..=100).collect(), move |_| {
        assert!(Arc::strong_count(&codec) < 5, "retained validity pages");
        Ok(Arc::new(validity(codec.clone(), 1)))
    }).unwrap();
    let data = concat((0..100).map(|row| {
        let mut page = leaf(&plain(), 0, row, 1);
        page = page.with_evidence(Evidence::zones(Cell::ready(zones(0, row, 1, 1))));
        page
    }).collect());
    let child = Plan::structure(100, nullable(int()), Children::resident(vec![Arc::new(data)]), Some(Arc::new(pages))).unwrap();
    assert_eq!(matching(child, lt(get_item("x", col("s")), keep), keep == 0), keep as usize);
}

/// The columns of a struct share its chunks, and with them what the chunks are made from.
#[test]
fn a_chunk_of_a_struct_is_built_once() {
    let (built, made) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let (counted, parsed) = (Arc::clone(&built), Arc::clone(&made));
    let chunks = move |chunk| {
        counted.fetch_add(1, Relaxed);
        let parsed = Arc::clone(&parsed);
        let metadata = Need::Bytes(Span { object: METADATA, offset: chunk as u64 * 1000, len: 10 });
        let refine = Cell::new(vec![metadata], move |_| {
            parsed.fetch_add(1, Relaxed);
            Ok(Step::Ready(Arc::new(structure((0..3).map(|field| leaf(&plain(), field, chunk as u64 * 100, 100)).collect())), 8))
        });
        Ok(Arc::new(Plan::unopened(100, root(3), refine)))
    };
    let plan = nested(Plan::lazy(root(3), (1..=20).map(|end| end * 100).collect(), chunks).unwrap());
    let filter = Some(lt(get_item("c", col("s")), -100));
    let scan = open_paths(plan, Setup { filter, ..Default::default() }, vec![path(&[0, 0]), path(&[0, 1])]);
    same(run(&scan), expect(2000, &[0, 1], |row| row > 100));
    assert_eq!((built.load(Relaxed), made.load(Relaxed)), (20, 20));
}

/// One node in place of two fields, at different depths. What one column finds below it is not on the way
/// to what the other looks for.
#[test]
fn a_node_may_stand_for_two_fields() {
    let object = |names: &[&'static str], fields: Vec<Arc<ColumnPlan>>| {
        let names: FieldNames = names.iter().copied().collect();
        let dtype = DType::Struct(StructFields::new(names, fields.iter().map(|field| field.dtype().clone()).collect()), Nullability::NonNullable);
        Arc::new(Plan::structure(100, dtype, Children::resident(fields), None).unwrap())
    };
    let page = |field, zoned| Arc::new(pages(&plain(), field, 0, 100, 10, zoned));
    let x = object(&["z"], vec![page(0, true)]);
    let shared = object(&["y", "x"], vec![page(2, true), x]);
    let b = object(&["c"], vec![Arc::clone(&shared)]);
    let plan = || {
        let root = object(&["a", "b"], vec![Arc::clone(&shared), Arc::clone(&b)]);
        let Shape::Struct { fields, .. } = root.shape() else { unreachable!() };
        Plan::group(100, root.dtype().clone(), fields.clone(), None).unwrap()
    };
    let paths = || vec![path(&[0, 1, 0]), path(&[1, 0, 0])];
    same(run(&open_paths(plan(), Setup::default(), paths())), expect(100, &[0, 2], |_| true));
    // The statistics of `a.x.z` say that nothing of it is negative.
    let filter = lt(get_item("y", get_item("c", col("b"))), -50);
    let filter = and(gte(get_item("z", get_item("x", col("a"))), 5), filter);
    let scan = open_paths(plan(), Setup { filter: Some(filter), ..Default::default() }, paths());
    same(run(&scan), expect(100, &[0, 2], |row| row > 50));
}

/// Each bit controls one level of validity. Rows 7 and 15 have no null ancestor or null value.
#[test]
fn overlapping_projections_and_predicates_agree_at_every_null_depth() -> VortexResult<()> {
    let wrap = |child: ColumnPlan, bit: i64| {
        let validity = Plan::array(16, DType::Bool(Nullability::NonNullable), Vec::<Span>::new(), move |_| {
            Ok(BoolArray::from_iter((0..16).map(|row| row & bit != 0)).into_array())
        });
        Plan::structure(16, nullable(child.dtype().clone()), Children::resident(vec![Arc::new(child)]), Some(Arc::new(validity))).unwrap()
    };
    let mut ctx = ExecutionCtx::new(session());
    for dictionary in [false, true] {
        let mut leaf = Plan::array(16, int().as_nullable(), Vec::<Span>::new(), |_| {
            Ok(PrimitiveArray::from_option_iter((0..16_i64).map(|row| (row & 1 != 0).then_some(row))).into_array())
        });
        if dictionary {
            let values = PrimitiveArray::from_iter((1..16_i64).step_by(2)).into_array();
            let codes = PrimitiveArray::from_option_iter((0..16u32).map(|i| (i % 2 == 1).then_some(i / 2))).into_array();
            leaf = ColumnPlan::dict(ColumnPlan::resident(codes), ColumnPlan::resident(values))?;
        }
        let field = get_item("x", get_item("x", col("s")));
        let filter = or(is_null(field.clone()), lt(field, 10));
        let setup = Setup { filter: Some(filter.clone()), advice: vec![filter], ordered: true, ..Default::default() };
        let scan = open_paths(nested(wrap(wrap(leaf, 2), 4)), setup, vec![path(&[0]), path(&[0, 0, 0])]);
        let mut got = vec![];
        loop {
            match scan.step()? {
                Progress::Continue => {}
                Progress::Done => break,
                Progress::Output(batch) => {
                    let array = batch.array.execute::<StructArray>(&mut ctx)?;
                    let mut columns = array.iter_unmasked_fields();
                    let outer = columns.next().unwrap();
                    let value = columns.next().unwrap();
                    for row in 0..array.len() {
                        got.push((outer.execute_scalar(row, &mut ctx)?.is_null(), value.execute_scalar(row, &mut ctx)?.is_null()));
                    }
                }
                _ => panic!("in-memory plan stalled"),
            }
        }
        let expected: Vec<_> = (0..15).map(|row| (row & 4 == 0, row & 7 != 7)).collect();
        assert_eq!(got, expected);
    }
    Ok(())
}

#[test]
fn review_deletes_count() {
    let group = deleting(structure(vec![leaf(&plain(), 0, 0, 2)]), Cell::ready(RowSet::from_ranges([0..1])));
    let file = concat(vec![group]);
    let table = Plan::unopened(10, file.dtype().clone(), Cell::ready(Arc::new(file)));
    let scan = open(table, Setup { projection: vec![], ..Default::default() });
    assert_eq!(run(&scan).len(), 1);
}

#[test]
fn review_nonnullable_bitmap() {
    let bits = Arc::new(validity(Arc::new(Alternating), 2));
    assert!(ColumnPlan::structure(2, root(1), Children::resident(vec![]), Some(bits)).is_err());
    assert!(ColumnPlan::structure(2, nullable(int()), Children::resident(vec![]), None).is_err());
}

#[test]
fn review_coverage() {
    let groups = (0..2).map(|_| Arc::new(plan(100))).collect();
    let table = Plan::concat(plan(1).dtype().clone(), groups).unwrap();
    assert_eq!(run(&open(table, Setup { projection: vec![], ..Default::default() })).len(), 200);
}

#[test]
fn review_file_comparisons() {
    let table = Plan::concat(plan(1).dtype().clone(), vec![Arc::new(plan(1))]).unwrap();
    for _ in 0..3 { table.get(0).unwrap(); }
    assert_eq!(COMPARISONS.get(), 1);
}

#[test]
fn review_nested_comparisons() {
    let table = Plan::concat(plan(1).dtype().clone(), vec![Arc::new(plan(1))]).unwrap();
    run(&open_paths(table, Setup::default(), vec![path(&[1, 1])]));
    assert_eq!(COMPARISONS.get(), 1);
}

#[test]
fn review_not_null_skips_bad_payload() {
    assert_eq!(matching(pair(), vortex_expr::is_not_null(col("s")), true), 1);
}

#[test]
fn review_prefix_storage() {
    let query = Query { filter: None, projection: (0..1000).map(|i| FieldOrdinal(i).into()).collect(), ordered: true, wanted: Wanted::All };
    let (bound, _) = crate::query::BoundQuery::bind(&root(1000), query, vec![], &session()).unwrap();
    assert_eq!(size_of_val(&bound.projected) + size_of_val(&bound.demanded), 2 * size_of::<usize>());
}

#[test]
fn dictionary_validity_is_not_the_struct_it_describes() {
    let values = ColumnPlan::resident(BoolArray::from_iter([true, false]).into_array());
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u8, 1, 0]).into_array());
    let bits = ColumnPlan::dict(codes, values).unwrap();
    let child = Plan::structure(3, nullable(int()), Children::resident(vec![Arc::new(leaf(&plain(), 0, 0, 3))]), Some(Arc::new(bits))).unwrap();
    let scan = open(structure(vec![child, leaf(&plain(), 0, 0, 3)]), Setup {
        projection: vec![1], filter: Some(is_null(col("a"))), ..Default::default()
    });
    same(run(&scan), vec![vec![1]]);
}
