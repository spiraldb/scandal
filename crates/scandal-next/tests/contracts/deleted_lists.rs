//! Lists stored as offsets and elements. Every part
//! of a list is in a file of its own, so the reads say what was needed.

use std::sync::Arc;

use scandal_next::plan::FieldOrdinal;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, compare, lit};
use vortex_functions::expr::{is_null, list_contains, list_length};

use super::deletes::drive;
use scandal_next::plan::{Children, ColumnPlan, Plan, Span};

/// The files: the keys, which are the rows' numbers, the offsets, the sizes or the validity, and
/// the elements in two pieces.
const KEYS: u32 = 0;
const OFFSETS: u32 = 1;
const MORE: u32 = 2;
const PIECES: [u32; 2] = [3, 4];

type Lists = Vec<Option<Vec<i32>>>;

fn int(ptype: PType) -> DType {
    DType::Primitive(ptype, Nullability::NonNullable)
}

fn bytes_of(values: impl IntoIterator<Item = i32>) -> Vec<u8> {
    values.into_iter().flat_map(i32::to_le_bytes).collect()
}

/// `rows` integers of four bytes each, from the `at`-th of `object`.
fn ints(object: u32, at: u64, rows: u64, ptype: PType) -> Arc<ColumnPlan> {
    let span = Span {
        object,
        offset: at * 4,
        len: u32::try_from(rows * 4).unwrap(),
    };
    Arc::new(Plan::array(rows, int(ptype), span, move |bytes| {
        let values = bytes
            .as_chunks::<4>()
            .0
            .iter()
            .map(|v| i32::from_le_bytes(std::array::from_fn(|i| v[i])));
        Ok(match ptype {
            PType::I32 => PrimitiveArray::from_iter(values).into_array(),
            _ => PrimitiveArray::from_iter(values.map(i32::cast_unsigned)).into_array(),
        })
    }))
}

/// `total` elements, the first `split` of them in one file and the rest in the other.
fn elements(total: u64, split: u64) -> Arc<ColumnPlan> {
    let pieces = [
        (PIECES[0], split.min(total)),
        (PIECES[1], total - split.min(total)),
    ];
    let pieces = pieces
        .into_iter()
        .filter(|(_, rows)| *rows > 0)
        .map(|(object, rows)| ints(object, 0, rows, PType::I32))
        .collect();
    Arc::new(Plan::concat(int(PType::I32), pieces).unwrap())
}

/// A table of the keys and the lists `l`, as one group, and its files.
struct Table {
    group: Arc<Plan>,
    files: Vec<Vec<u8>>,
}

impl Table {
    fn new(rows: u64, list: ColumnPlan, files: [Vec<u8>; 4]) -> Self {
        let fields = vec![int(PType::I32), list.dtype().clone()];
        let dtype = DType::Struct(
            StructFields::new(["k", "l"].into_iter().collect(), fields),
            Nullability::NonNullable,
        );
        let group = Plan::group(
            rows,
            dtype,
            Children::resident(vec![ints(KEYS, 0, rows, PType::I32), Arc::new(list)]),
        )
        .unwrap();
        let keys = bytes_of(0..i32::try_from(rows).unwrap());
        Self {
            group: Arc::new(group),
            files: std::iter::once(keys).chain(files).collect(),
        }
    }

    /// Lists one after the other. The elements count up from 100 and are cut after `split`.
    fn plain(lengths: &[u32], split: u64, valid: Option<&[bool]>) -> (Self, Lists) {
        let (mut offsets, mut lists, mut next) = (vec![0], vec![], 0);
        for (row, &length) in lengths.iter().enumerate() {
            let list = (next..next + length)
                .map(|at| 100 + at.cast_signed())
                .collect();
            lists.push(valid.is_none_or(|valid| valid[row]).then_some(list));
            next += length;
            offsets.push(next.cast_signed());
        }
        let (rows, total) = (lengths.len() as u64, u64::from(next));
        let list = ColumnPlan::list(
            DType::List(Arc::new(int(PType::I32)), Nullability::NonNullable),
            ints(OFFSETS, 0, rows + 1, PType::U32),
            elements(total, split),
            None,
        )
        .unwrap();
        let (list, more) = match valid {
            Some(valid) => {
                let span = Span {
                    object: MORE,
                    offset: 0,
                    len: u32::try_from(rows).unwrap(),
                };
                let flags =
                    Plan::array(rows, DType::Bool(Nullability::NonNullable), span, |bytes| {
                        Ok(BoolArray::from_iter(bytes.iter().map(|&flag| flag != 0)).into_array())
                    });
                (
                    ColumnPlan::nullable(Arc::new(list), Arc::new(flags)).unwrap(),
                    valid.iter().map(|&flag| u8::from(flag)).collect(),
                )
            }
            None => (list, vec![]),
        };
        let all = bytes_of((0..next).map(|at| 100 + at.cast_signed()));
        let cut = usize::try_from(split.min(total) * 4).unwrap();
        (
            Self::new(
                rows,
                list,
                [
                    bytes_of(offsets),
                    more,
                    all[..cut].to_vec(),
                    all[cut..].to_vec(),
                ],
            ),
            lists,
        )
    }

    /// The lists of the selected rows, and the reads of each file. Reads land when they are
    /// issued, or last first.
    fn lists(
        &self,
        filter: Option<Expression>,
        at_once: bool,
    ) -> VortexResult<(Lists, Vec<usize>)> {
        let session = scandal_next::session::new_scan_session();
        let (batches, reads) = self.run(filter, vec![FieldOrdinal(1)], at_once)?;
        let mut ctx = ExecutionCtx::new(session);
        let mut lists = vec![];
        for batch in batches {
            let field = batch
                .execute::<StructArray>(&mut ctx)?
                .iter_unmasked_fields()
                .next()
                .unwrap()
                .clone();
            for row in 0..field.len() {
                let list = field.execute_scalar(row, &mut ctx)?;
                lists.push(list.as_list().elements().map(|elements| {
                    elements
                        .iter()
                        .map(|element| element.as_primitive().as_::<i32>().unwrap())
                        .collect()
                }));
            }
        }
        Ok((lists, reads))
    }

    fn run(
        &self,
        filter: Option<Expression>,
        fields: Vec<FieldOrdinal>,
        at_once: bool,
    ) -> VortexResult<(Vec<ArrayRef>, Vec<usize>)> {
        let names: [&[u8]; 5] = [b"keys", b"offsets", b"more", b"first", b"second"];
        let files: Vec<(&[u8], &[u8])> = names
            .into_iter()
            .zip(&self.files)
            .map(|(name, file)| (name, file.as_slice()))
            .collect();
        let plan = Plan::concat(self.group.dtype().clone(), vec![Arc::clone(&self.group)])?;
        drive(
            plan,
            &files,
            files.len(),
            filter,
            fields.into_iter().map(Into::into).collect(),
            at_once,
            &scandal_next::session::new_scan_session(),
        )
    }
}

fn key(from: i32, to: i32) -> Expression {
    vortex_expr::and(
        compare(CompareOperator::Gte, col("k"), lit(from)),
        compare(CompareOperator::Lt, col("k"), lit(to)),
    )
}

#[test]
fn the_lists_of_the_selected_rows_read_their_elements_only() {
    // Rows 0 to 7 hold the elements 0..2, 2..2, 2..5, 5..5, 5..5, 5..6, 6..10 and 10..12.
    let (table, lists) = Table::plain(&[2, 0, 3, 0, 0, 1, 4, 2], 5, None);
    for at_once in [true, false] {
        assert_eq!(
            table.lists(None, at_once).unwrap(),
            (lists.clone(), vec![0, 1, 0, 1, 1])
        );
        // The lists of the last rows are in the second piece.
        assert_eq!(
            table.lists(Some(key(5, 8)), at_once).unwrap(),
            (lists[5..].to_vec(), vec![1, 1, 0, 0, 1])
        );
        assert_eq!(
            table.lists(Some(key(0, 3)), at_once).unwrap(),
            (lists[..3].to_vec(), vec![1, 1, 0, 1, 0])
        );
        // Lists that hold nothing read no element.
        assert_eq!(
            table.lists(Some(key(3, 5)), at_once).unwrap(),
            (lists[3..5].to_vec(), vec![1, 1, 0, 0, 0])
        );
        // No row, no offset.
        assert_eq!(
            table.lists(Some(key(9, 10)), at_once).unwrap(),
            (vec![], vec![1, 0, 0, 0, 0])
        );
    }
}

#[test]
fn offsets_under_a_null_list_cannot_request_elements() {
    // The first element page belongs entirely to a null list with nonempty offsets.
    let (table, lists) = Table::plain(&[4, 2], 4, Some(&[false, true]));
    assert_eq!(
        table.lists(None, false).unwrap(),
        (lists, vec![0, 1, 1, 0, 1])
    );
}

#[test]
fn a_condition_on_a_list_is_true_of_the_right_rows() {
    let (table, lists) = Table::plain(&[2, 0, 3, 0, 0, 1, 4, 2], 5, None);
    let long = compare(CompareOperator::Gte, list_length(col("l")), lit(2u64));
    let (got, _) = table.lists(Some(long), true).unwrap();
    assert_eq!(
        got,
        lists
            .iter()
            .filter(|list| list.as_ref().is_some_and(|list| list.len() >= 2))
            .cloned()
            .collect::<Vec<_>>()
    );
    let (got, _) = table
        .lists(Some(list_contains(col("l"), lit(105))), true)
        .unwrap();
    assert_eq!(got, vec![lists[5].clone()]);
}

#[test]
fn whether_a_list_is_null_reads_its_validity_alone() {
    let valid = [true, false, true, true, false, true, true, false];
    let (table, lists) = Table::plain(&[2, 0, 3, 0, 0, 1, 4, 2], 5, Some(&valid));
    for at_once in [true, false] {
        assert_eq!(table.lists(None, at_once).unwrap().0, lists);
        // Only the flags are read to count the null lists: no offset and no element.
        let (batches, reads) = table.run(Some(is_null(col("l"))), vec![], at_once).unwrap();
        assert_eq!(
            (
                batches.iter().map(|batch| batch.len()).sum::<usize>(),
                reads
            ),
            (3, vec![0, 0, 1, 0, 0])
        );
        // The keys of the null lists.
        let (batches, reads) = table
            .run(Some(is_null(col("l"))), vec![FieldOrdinal(0)], at_once)
            .unwrap();
        assert_eq!(
            (
                batches.iter().map(|batch| batch.len()).sum::<usize>(),
                reads
            ),
            (3, vec![1, 0, 1, 0, 0])
        );
    }
    // Lists that are never null have no validity to read.
    let (table, _) = Table::plain(&[2, 0, 3], 5, None);
    let (batches, reads) = table.run(Some(is_null(col("l"))), vec![], true).unwrap();
    assert_eq!(
        (
            batches.iter().map(|batch| batch.len()).sum::<usize>(),
            reads
        ),
        (0, vec![0, 0, 0, 0, 0])
    );
}

#[test]
fn lists_with_sizes_may_overlap_and_stand_in_any_order() {
    // Twelve elements. The lists of rows 1 and 2 overlap, row 3 comes before them, row 4 is empty.
    let (offsets, sizes) = ([8, 2, 4, 0, 7, 10], [2, 4, 3, 1, 0, 2]);
    let lists: Lists = offsets
        .iter()
        .zip(sizes)
        .map(|(&first, size)| Some((first..first + size).map(|at| 100 + at).collect()))
        .collect();
    let rows = offsets.len() as u64;
    let list = ColumnPlan::list(
        DType::List(Arc::new(int(PType::I32)), Nullability::NonNullable),
        ints(OFFSETS, 0, rows, PType::U32),
        elements(12, 6),
        Some(ints(MORE, 0, rows, PType::I32)),
    )
    .unwrap();
    let all = bytes_of(100..112);
    let table = Table::new(
        rows,
        list,
        [
            bytes_of(offsets),
            bytes_of(sizes),
            all[..24].to_vec(),
            all[24..].to_vec(),
        ],
    );
    for at_once in [true, false] {
        assert_eq!(table.lists(None, at_once).unwrap().0, lists);
        // Rows 1 to 3 hold element 0 and the elements 2..7, each read once.
        assert_eq!(
            table.lists(Some(key(1, 4)), at_once).unwrap(),
            (lists[1..4].to_vec(), vec![1, 1, 1, 1, 1])
        );
        assert_eq!(
            table.lists(Some(key(3, 5)), at_once).unwrap(),
            (lists[3..5].to_vec(), vec![1, 1, 1, 1, 0])
        );
    }
}

#[test]
fn a_list_says_what_it_takes() {
    let column = |rows: u32| {
        Arc::new(ColumnPlan::array(
            u64::from(rows),
            int(PType::U32),
            Vec::<Span>::new(),
            move |_| Ok(PrimitiveArray::from_iter(0..rows).into_array()),
        ))
    };
    let list = |nullability| DType::List(Arc::new(int(PType::U32)), nullability);
    // Lists are never null themselves, their elements have the type the list says, and there
    // is a size for each offset.
    assert!(ColumnPlan::list(list(Nullability::Nullable), column(3), column(3), None).is_err());
    assert!(ColumnPlan::list(int(PType::U32), column(3), column(3), None).is_err());
    assert!(
        ColumnPlan::list(
            list(Nullability::NonNullable),
            column(3),
            column(3),
            Some(column(2))
        )
        .is_err()
    );
    assert_eq!(
        ColumnPlan::list(list(Nullability::NonNullable), column(3), column(3), None)
            .unwrap()
            .rows(),
        2
    );
    assert_eq!(
        ColumnPlan::list(
            list(Nullability::NonNullable),
            column(3),
            column(3),
            Some(column(3))
        )
        .unwrap()
        .rows(),
        3
    );
}

fn points() -> Table {
    // Four lists of six points. The `x` of every point is in one file and the `y` in another.
    let point = DType::Struct(
        StructFields::new(["x", "y"].into_iter().collect(), vec![int(PType::I32); 2]),
        Nullability::NonNullable,
    );
    let fields = Children::resident(vec![
        ints(PIECES[0], 0, 6, PType::I32),
        ints(PIECES[1], 0, 6, PType::I32),
    ]);
    let points = Arc::new(ColumnPlan::structure(6, point.clone(), fields, None).unwrap());
    let list = ColumnPlan::list(
        DType::List(Arc::new(point), Nullability::NonNullable),
        ints(OFFSETS, 0, 5, PType::U32),
        points,
        None,
    )
    .unwrap();
    Table::new(
        4,
        list,
        [
            bytes_of([0, 2, 2, 5, 6]),
            vec![],
            bytes_of(100..106),
            bytes_of(200..206),
        ],
    )
}

#[test]
fn lists_of_structs_read_both_fields() {
    let table = points();
    for at_once in [true, false] {
        let (batches, reads) = table
            .run(Some(key(2, 4)), vec![FieldOrdinal(1)], at_once)
            .unwrap();
        let mut ctx = ExecutionCtx::new(scandal_next::session::new_scan_session());
        let mut lists = vec![];
        for batch in batches {
            let field = batch
                .execute::<StructArray>(&mut ctx)
                .unwrap()
                .iter_unmasked_fields()
                .next()
                .unwrap()
                .clone();
            for row in 0..field.len() {
                let points = field
                    .execute_scalar(row, &mut ctx)
                    .unwrap()
                    .as_list()
                    .elements()
                    .unwrap();
                let part = |point: &vortex_array::scalar::Scalar, at| {
                    point
                        .as_struct()
                        .field_by_idx(at)
                        .unwrap()
                        .as_primitive()
                        .as_::<i32>()
                        .unwrap()
                };
                lists.push(
                    points
                        .iter()
                        .map(|point| (part(point, 0), part(point, 1)))
                        .collect::<Vec<_>>(),
                );
            }
        }
        assert_eq!(
            (lists, reads),
            (
                vec![vec![(102, 202), (103, 203), (104, 204)], vec![(105, 205)]],
                vec![1, 1, 0, 1, 1]
            )
        );
    }
}
