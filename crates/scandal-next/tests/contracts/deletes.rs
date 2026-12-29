//! Deleted rows, validity, and the files a plan names.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use scandal_next::kernel::RowSet;
use scandal_next::plan::FieldOrdinal;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, ConstantArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, compare, is_not_null, lit};
use vortex_functions::expr::is_null;
use vortex_session::VortexSession;

use super::image::{self, Setup};
use scandal_next::condition::{InclusiveUpper, Zone, ZoneTable};
use scandal_next::fields::Path;
use scandal_next::plan::Evidence;
use scandal_next::plan::{Cell, Children, ColumnPlan, Plan, Shape, Span, Step};
use scandal_next::scan::{LinkEstimate, Query, Wanted};
use scandal_next::seam::Object;

/// The rows of a group, and of the file: two groups of one column `a`, which holds its address.
const GROUP: u64 = 4;
const ROWS: u64 = 2 * GROUP;

fn root() -> DType {
    let int = DType::Primitive(PType::I32, Nullability::NonNullable);
    DType::Struct(
        StructFields::new(["a"].into_iter().collect(), vec![int]),
        Nullability::NonNullable,
    )
}

/// One group, its values four bytes each in object 0.
fn group(index: u64) -> Arc<Plan> {
    group_in(0, index * GROUP * 4)
}

/// One group, its values at `offset` of the object that `object` numbers where the group stands.
fn group_in(object: u32, offset: u64) -> Arc<Plan> {
    let span = Span {
        object,
        offset,
        len: 16,
    };
    let column = Plan::array(
        GROUP,
        root().as_struct_fields().field_by_index(0).unwrap(),
        span,
        |bytes| {
            let values = bytes
                .as_chunks::<4>()
                .0
                .iter()
                .map(|v| i32::from_le_bytes(std::array::from_fn(|i| v[i])));
            Ok(PrimitiveArray::from_iter(values).into_array())
        },
    );
    Arc::new(Plan::group(GROUP, root(), Children::resident(vec![Arc::new(column)])).unwrap())
}

fn file() -> Arc<Plan> {
    Arc::new(Plan::concat(root(), vec![group(0), group(1)]).unwrap())
}

/// A blob of positions, eight bytes each: the bytes `at` of object 1.
fn blob(at: std::ops::Range<u64>) -> Cell<RowSet> {
    Cell::read(
        Span {
            object: 1,
            offset: at.start,
            len: u32::try_from(at.end - at.start).unwrap(),
        },
        |bytes| {
            let rows = bytes
                .as_chunks::<8>()
                .0
                .iter()
                .map(|v| u64::from_le_bytes(std::array::from_fn(|i| v[i])))
                .collect();
            Ok(Step::Ready(RowSet::from_indices(rows)?, 0))
        },
    )
}

fn bytes_of(positions: &[u64]) -> Vec<u8> {
    positions.iter().flat_map(|row| row.to_le_bytes()).collect()
}

/// The values that pass, and how many reads of the data and of the deletes there were. Reads land
/// when they are issued, or last first.
fn scan(
    plan: Plan,
    deletes: &[u8],
    filter: Option<Expression>,
    at_once: bool,
) -> VortexResult<(Vec<i32>, [usize; 2])> {
    let (rows, reads) = nulls(plan, deletes, filter, at_once)?;
    Ok((rows.into_iter().map(Option::unwrap).collect(), reads))
}

/// [`scan`] for a first field that may be null, or is a struct of one field.
fn nulls(
    plan: Plan,
    deletes: &[u8],
    filter: Option<Expression>,
    at_once: bool,
) -> VortexResult<(Vec<Option<i32>>, [usize; 2])> {
    let session = scandal_next::session::new_scan_session();
    let (batches, reads) = batches(
        plan,
        deletes,
        filter,
        vec![FieldOrdinal(0).into()],
        at_once,
        &session,
    )?;
    let mut ctx = ExecutionCtx::new(session);
    let mut values = vec![];
    for array in batches {
        values.extend(leaf(array, &mut ctx)?);
    }
    Ok((values, reads))
}

/// The number of rows that pass, with nothing projected.
fn count(
    plan: Plan,
    deletes: &[u8],
    filter: Expression,
    at_once: bool,
) -> VortexResult<(usize, [usize; 2])> {
    let (batches, reads) = batches(
        plan,
        deletes,
        Some(filter),
        vec![],
        at_once,
        &scandal_next::session::new_scan_session(),
    )?;
    Ok((batches.iter().map(|batch| batch.len()).sum(), reads))
}

fn batches(
    plan: Plan,
    deletes: &[u8],
    filter: Option<Expression>,
    projection: Vec<Path>,
    at_once: bool,
    session: &VortexSession,
) -> VortexResult<(Vec<ArrayRef>, [usize; 2])> {
    let data: Vec<u8> = (0..ROWS as i32).flat_map(i32::to_le_bytes).collect();
    let (arrays, reads) = drive(
        plan,
        &[(b"data", &data), (b"gone", deletes)],
        2,
        filter,
        projection,
        at_once,
        session,
    )?;
    Ok((arrays, [reads[0], reads[1]]))
}

/// The batches, and the reads of each of `files`, which are what the device has by name. The scan
/// is opened with the first `opened` of them; a plan lists the others.
pub(super) fn drive(
    plan: Plan,
    files: &[(&[u8], &[u8])],
    opened: usize,
    filter: Option<Expression>,
    projection: Vec<Path>,
    at_once: bool,
    session: &VortexSession,
) -> VortexResult<(Vec<ArrayRef>, Vec<usize>)> {
    let dtype = plan.dtype().clone();
    let query = Query {
        rows: None,
        filter: filter.map(|filter| filter.bind(&dtype)).transpose()?,
        emit: Path::project(&dtype, projection)?,
        ordered: true,
        wanted: Wanted::All,
    };
    let sources = files[..opened]
        .iter()
        .map(|(name, _)| object(name))
        .collect();
    let mut reads = vec![0; files.len()];
    let mut pick = |flying: usize| flying - 1;
    // Two workers can plan both groups before the first pull.
    let setup = Setup {
        sources,
        workers: 2,
        pick: if at_once { None } else { Some(&mut pick) },
        ..Default::default()
    };
    let answer = image::scan(Arc::new(plan), query, session, setup, |name, span| {
        let at = files
            .iter()
            .position(|(file, _)| *file == name.name.as_slice())
            .ok_or_else(|| vortex_error::vortex_err!("no object {:?}", name.name.as_slice()))?;
        reads[at] += 1;
        Ok(ByteBuffer::copy_from(
            &files[at].1[span.start as usize..span.end as usize],
        ))
    })?;
    Ok((
        answer
            .batches
            .into_iter()
            .map(|batch| batch.array)
            .collect(),
        reads,
    ))
}

fn object(name: &[u8]) -> Object {
    Object {
        name: name.to_vec(),
        revision: b"0".to_vec(),
    }
}

/// The integers at the bottom of structs of one field. A row is None if anything on the way is null.
fn leaf(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<Vec<Option<i32>>> {
    let valid = array.validity()?.execute_mask(array.len(), ctx)?;
    let values = if array.dtype().is_struct() {
        leaf(
            array
                .execute::<StructArray>(ctx)?
                .iter_unmasked_fields()
                .next()
                .unwrap()
                .clone(),
            ctx,
        )?
    } else {
        array
            .execute::<PrimitiveArray>(ctx)?
            .as_slice::<i32>()
            .iter()
            .copied()
            .map(Some)
            .collect()
    };
    Ok(values
        .into_iter()
        .zip(valid.to_bit_buffer().iter())
        .map(|(value, valid)| value.filter(|_| valid))
        .collect())
}

fn at_least(value: i32) -> Expression {
    compare(CompareOperator::Gte, col("a"), lit(value))
}

#[test]
fn two_groups_share_one_blob_of_deletes() {
    let gone = bytes_of(&[1, 5, 6]);
    for at_once in [true, false] {
        let plan = Plan::deleting(file(), blob(0..24)).unwrap();
        // One read of the blob serves both groups, and each group decodes its own rows of it.
        assert_eq!(
            scan(plan, &gone, None, at_once).unwrap(),
            (vec![0, 2, 3, 4, 7], [2, 1])
        );
        let plan = Plan::deleting(file(), blob(0..24)).unwrap();
        // The filter now joins the adjacent data ranges before asking for deletes.
        assert_eq!(
            scan(plan, &gone, Some(at_least(2)), at_once).unwrap(),
            (vec![2, 3, 4, 7], [1, 1])
        );
    }
}

#[test]
fn a_part_of_the_flags_that_is_resident_costs_no_read() {
    let none = || ColumnPlan::resident(ConstantArray::new(false, GROUP as usize).into_array());
    let flags = |gone: Cell<RowSet>| Arc::new(ColumnPlan::flags(GROUP, gone));
    let bool = DType::Bool(Nullability::NonNullable);
    for at_once in [true, false] {
        // The flags have a part for each group. A position is a row of its part.
        let deleted = ColumnPlan::concat(bool.clone(), vec![flags(blob(0..8)), none()]).unwrap();
        let plan = Plan::deletes(file(), Arc::new(deleted)).unwrap();
        assert_eq!(
            scan(plan, &bytes_of(&[1]), None, at_once).unwrap(),
            (vec![0, 2, 3, 4, 5, 6, 7], [2, 1])
        );
        let deleted = ColumnPlan::concat(bool.clone(), vec![none(), flags(blob(0..16))]).unwrap();
        let plan = Plan::deletes(file(), Arc::new(deleted)).unwrap();
        assert_eq!(
            scan(plan, &bytes_of(&[1, 3]), None, at_once).unwrap(),
            (vec![0, 1, 2, 3, 4, 6], [2, 1])
        );
        let deleted = ColumnPlan::concat(bool.clone(), vec![none(), none()]).unwrap();
        let plan = Plan::deletes(file(), Arc::new(deleted)).unwrap();
        assert_eq!(
            scan(plan, &[], None, at_once).unwrap(),
            ((0..8).collect(), [2, 0])
        );
    }
}

#[test]
fn one_source_of_positions_serves_two_files() {
    let gone = bytes_of(&[2, 4, 7]);
    for at_once in [true, false] {
        // The positions of both files are one blob, parsed once and held above them. Each file
        // has a leaf of flags of its own that takes its rows from it.
        let all = blob(0..24);
        let of = |file: u64| {
            Cell::read(all.clone(), move |all| {
                Ok(Step::Ready(
                    all.intersect(&RowSet::from_range(file * GROUP..(file + 1) * GROUP))
                        .shifted_back(file * GROUP),
                    0,
                ))
            })
        };
        let files = vec![0, 1]
            .into_iter()
            .map(|file| Plan::deleting(group(file), of(file)).map(Arc::new))
            .collect::<VortexResult<_>>()
            .unwrap();
        let plan = Plan::concat(root(), files).unwrap().holding(&all);
        assert_eq!(
            scan(plan, &gone, None, at_once).unwrap(),
            (vec![0, 1, 3, 5, 6], [2, 1])
        );
    }
}

#[test]
fn deletes_are_rows_of_the_child() {
    let bool = DType::Bool(Nullability::NonNullable);
    let short = ColumnPlan::resident(ConstantArray::new(false, 3).into_array());
    assert!(Plan::deletes(file(), short).is_err());
    let nullable = ColumnPlan::resident(
        ConstantArray::new(
            vortex_array::scalar::Scalar::null(bool.as_nullable()),
            ROWS as usize,
        )
        .into_array(),
    );
    assert!(Plan::deletes(file(), nullable).is_err());
}

fn int() -> DType {
    DType::Primitive(PType::I32, Nullability::NonNullable)
}

fn of(name: &'static str, dtype: DType) -> DType {
    DType::Struct(
        StructFields::new([name].into_iter().collect(), vec![dtype]),
        Nullability::NonNullable,
    )
}

/// The values of one group as a column without nulls.
fn values(index: u64) -> Arc<ColumnPlan> {
    group(index).field(0).unwrap()
}

/// A byte for each row of a group, in object 1: whether the row is valid.
fn flags(index: u64) -> Arc<ColumnPlan> {
    let span = Span {
        object: 1,
        offset: index * GROUP,
        len: 4,
    };
    Arc::new(Plan::array(
        GROUP,
        DType::Bool(Nullability::NonNullable),
        span,
        |bytes| Ok(BoolArray::from_iter(bytes.iter().map(|&byte| byte != 0)).into_array()),
    ))
}

fn groups(dtype: &DType, column: impl Fn(u64) -> ColumnPlan) -> Plan {
    let group = |index| {
        Arc::new(
            Plan::group(
                GROUP,
                dtype.clone(),
                Children::resident(vec![Arc::new(column(index))]),
            )
            .unwrap(),
        )
    };
    Plan::concat(dtype.clone(), vec![group(0), group(1)]).unwrap()
}

#[test]
fn a_required_struct_of_one_field_keeps_it() {
    let inner = of("x", int());
    let plan = || {
        groups(&of("s", inner.clone()), |index| {
            Plan::structure(
                GROUP,
                inner.clone(),
                Children::resident(vec![values(index)]),
                None,
            )
            .unwrap()
        })
    };
    for at_once in [true, false] {
        assert_eq!(
            scan(plan(), &[], None, at_once).unwrap(),
            ((0..8).collect(), [2, 0])
        );
    }
}

#[test]
fn a_struct_that_can_be_null_is_its_fields_under_a_validity() {
    let inner = of("x", int()).as_nullable();
    let plan = || {
        groups(&of("s", inner.clone()), |index| {
            Plan::structure(
                GROUP,
                inner.clone(),
                Children::resident(vec![values(index)]),
                Some(flags(index)),
            )
            .unwrap()
        })
    };
    let valid = [1, 0, 1, 1, 0, 0, 1, 1];
    let expected: Vec<Option<i32>> = (0..8)
        .map(|row| (valid[row as usize] != 0).then_some(row))
        .collect();
    for at_once in [true, false] {
        assert!(
            matches!(plan().get(0).unwrap().field(0).unwrap().shape(), Shape::Validity { child, valid } if !child.dtype().is_nullable() && valid.dtype().is_boolean())
        );
        assert_eq!(
            nulls(plan(), &valid, None, at_once).unwrap(),
            (expected.clone(), [2, 2])
        );
    }
}

#[test]
fn whether_a_value_is_null_reads_its_validity_alone() {
    let dtype = of("b", int().as_nullable());
    let plan = || {
        groups(&dtype, |index| {
            ColumnPlan::nullable(values(index), flags(index)).unwrap()
        })
    };
    let valid = [1, 0, 1, 1, 0, 0, 0, 0];
    let expected: Vec<Option<i32>> = (0..8)
        .map(|row| (valid[row as usize] != 0).then_some(row))
        .collect();
    let some: Vec<Option<i32>> = expected.iter().copied().filter(Option::is_some).collect();
    for at_once in [true, false] {
        // Values and validity are a read each for a group, as they are with one leaf of two spans.
        assert_eq!(
            nulls(plan(), &valid, None, at_once).unwrap(),
            (expected.clone(), [2, 2])
        );
        assert_eq!(
            nulls(plan(), &valid, Some(is_null(col("b"))), at_once).unwrap(),
            (vec![None; 5], [2, 2])
        );
        // The engine may ask for the values of the second group before its flags are there.
        let (rows, reads) = nulls(plan(), &valid, Some(is_not_null(col("b"))), at_once).unwrap();
        assert!(
            rows == some && reads[0] <= 2 && reads[1] == 2,
            "{rows:?} {reads:?}"
        );
    }
}

#[test]
fn a_count_of_nulls_needs_no_value() {
    let dtype = of("b", int().as_nullable());
    let plan = || {
        groups(&dtype, |index| {
            ColumnPlan::nullable(values(index), flags(index)).unwrap()
        })
    };
    let valid = [1, 0, 1, 1, 0, 0, 0, 0];
    for at_once in [true, false] {
        assert_eq!(
            count(plan(), &valid, is_not_null(col("b")), at_once).unwrap(),
            (3, [0, 2])
        );
        assert_eq!(
            count(plan(), &valid, is_null(col("b")), at_once).unwrap(),
            (5, [0, 2])
        );
    }
}

#[test]
fn zones_or_an_infallible_filter_can_discard_the_blob() {
    let dtype = root().as_struct_fields().field_by_index(0).unwrap();
    let table = ZoneTable::from_zones(
        dtype,
        [ROWS].into(),
        &[Zone {
            upper: Some(InclusiveUpper(7i32.into())),
            ..Default::default()
        }],
        &mut ExecutionCtx::new(scandal_next::session::new_scan_session()),
    )
    .unwrap();
    // A small blob can ride a data read. A blob larger than the
    // bandwidth-delay product should wait for the first filter.
    let large = 2 * LinkEstimate::LOCAL_DISK.round_trip_bytes();
    for (zoned, len, reads) in [(true, 4096, 0), (false, 4096, 1), (false, large, 0)] {
        let plan = Arc::try_unwrap(file()).ok().unwrap();
        let plan = if zoned {
            let cell = Cell::ready(table.clone());
            plan.with_evidence(Evidence::Zones(Arc::new(move |_| Some(cell.clone()))))
        } else {
            plan
        };
        let plan = Plan::deleting(Arc::new(plan), blob(0..len)).unwrap();
        // Both adjacent data ranges join in one read unless the zone excludes them.
        assert_eq!(
            scan(
                plan,
                &vec![0; usize::try_from(len).unwrap()],
                Some(at_least(8)),
                false
            )
            .unwrap(),
            (vec![], [if zoned { 0 } else { 1 }, reads])
        );
    }
}

/// The values of all rows with nothing but the first of `files` given to the scan, and the reads
/// of each file.
fn found(
    plan: Plan,
    files: &[(&[u8], &[u8])],
    opened: usize,
    at_once: bool,
) -> VortexResult<(Vec<i32>, Vec<usize>)> {
    let session = scandal_next::session::new_scan_session();
    let (batches, reads) = drive(
        plan,
        files,
        opened,
        None,
        vec![FieldOrdinal(0).into()],
        at_once,
        &session,
    )?;
    let mut ctx = ExecutionCtx::new(session);
    let mut values = vec![];
    for array in batches {
        values.extend(leaf(array, &mut ctx)?.into_iter().map(Option::unwrap));
    }
    Ok((values, reads))
}

fn ints(rows: std::ops::Range<i32>) -> Vec<u8> {
    rows.flat_map(i32::to_le_bytes).collect()
}

#[test]
fn a_manifest_brings_the_files_it_names() {
    let (a, b) = (ints(0..4), ints(4..8));
    // The manifest is the names of two files, one byte each. The scan knows the manifest only.
    let files: [(&[u8], &[u8]); 3] = [(b"manifest", b"ab"), (b"a", &a), (b"b", &b)];
    for at_once in [true, false] {
        let manifest = Cell::read(
            Span {
                object: 0,
                offset: 0,
                len: 2,
            },
            |names| {
                // The plan numbers its files as it likes: 7 and 9 here.
                let listed = [7, 9]
                    .into_iter()
                    .zip(names.iter().map(|name| object(&[*name])));
                let table = Plan::concat(root(), vec![group_in(7, 0), group_in(9, 0)])?
                    .with_objects(listed)?;
                Ok(Step::Ready(Arc::new(table), 0))
            },
        );
        let plan = Plan::unopened(ROWS, root(), manifest);
        assert_eq!(
            found(plan, &files, 1, at_once).unwrap(),
            ((0..8).collect(), vec![1, 1, 1])
        );
    }
    // A number that nobody lists is an error of the region that reads it, not another object's bytes.
    let plan = Plan::concat(root(), vec![group_in(0, 0), group_in(3, 0)]).unwrap();
    let error = found(plan, &files[1..], 1, true).unwrap_err().to_string();
    assert!(error.contains("object 3 is listed by no node"), "{error}");
}

#[test]
fn the_nearest_listing_says_what_a_number_is() {
    let (a, b, gone) = (ints(0..4), ints(4..8), bytes_of(&[2, 4, 7]));
    let files: [(&[u8], &[u8]); 5] = [
        (b"data", b""),
        (b"gone", &gone),
        (b"a", &a),
        (b"b", &b),
        (b"other", b""),
    ];
    for at_once in [true, false] {
        // The positions of both files are one blob that the node above them holds, so its span
        // numbers the scan's objects. Each file lists 0 as its own data, and 1 as another object.
        let all = blob(0..24);
        let of = |file: u64| {
            Cell::read(all.clone(), move |all| {
                Ok(Step::Ready(
                    all.intersect(&RowSet::from_range(file * GROUP..(file + 1) * GROUP))
                        .shifted_back(file * GROUP),
                    0,
                ))
            })
        };
        let file = |index: u64, name: &[u8]| {
            let plan = Plan::deleting(group_in(0, 0), of(index))?
                .with_objects([(0, object(name)), (1, object(b"other"))])?;
            Ok(Arc::new(plan))
        };
        let pieces = [file(0, b"a"), file(1, b"b")]
            .into_iter()
            .collect::<VortexResult<_>>()
            .unwrap();
        let plan = Plan::concat(root(), pieces).unwrap().holding(&all);
        assert_eq!(
            found(plan, &files, 2, at_once).unwrap(),
            (vec![0, 1, 3, 5, 6], vec![0, 1, 1, 1, 0])
        );
    }
    assert!(
        Plan::concat(root(), vec![group(0)])
            .unwrap()
            .with_objects([(1, object(b"a")), (1, object(b"b"))])
            .is_err()
    );
}

#[test]
fn a_relisted_number_does_not_inherit_another_files_tail() {
    let child = group_in(0, 0);
    let child = Plan::concat(root(), vec![child])
        .unwrap()
        .with_objects([(0, object(b"other"))])
        .unwrap();
    let plan = Plan::concat(root(), vec![Arc::new(child)])
        .unwrap()
        .holding_bytes(0, 0, ints(0..4).into());
    assert_eq!(
        found(plan, &[(b"file", &[]), (b"other", &ints(4..8))], 1, true).unwrap(),
        ((4..8).collect(), vec![0, 1])
    );
}

#[test]
fn a_trailer_supplies_the_suffix_of_a_page_or_the_whole_page() {
    let data = ints(0..4);
    for prefix in [0, 8] {
        let plan = Plan::concat(root(), vec![group(0)]).unwrap().holding_bytes(
            0,
            prefix as u64,
            ByteBuffer::copy_from(&data[prefix..]),
        );
        // Only the prefix is available to the device.
        let (rows, reads) = found(plan, &[(b"file", &data[..prefix])], 1, true).unwrap();
        assert_eq!(rows, [0, 1, 2, 3]);
        assert_eq!(reads, [usize::from(prefix != 0)]);
    }
}

#[test]
fn binding_a_held_cell_cannot_redirect_an_unrelated_leaf() {
    let child = Arc::try_unwrap(group_in(1, 0))
        .ok()
        .unwrap()
        .with_objects([(1, object(b"other"))])
        .unwrap();
    let plan = Plan::concat(root(), vec![Arc::new(child)])
        .unwrap()
        .holding(&blob(0..16));
    let got = found(
        plan,
        &[
            (b"unused", &[]),
            (b"parent", &ints(0..4)),
            (b"other", &ints(4..8)),
        ],
        2,
        true,
    )
    .unwrap();
    assert_eq!(got, (vec![4, 5, 6, 7], vec![0, 0, 1]));
}

#[test]
fn binding_list_elements_does_not_rematerialize_offsets() {
    let int = DType::Primitive(PType::I32, Nullability::NonNullable);
    let list = DType::List(Arc::new(int.clone()), Nullability::NonNullable);
    let ty = DType::Struct(
        StructFields::new(["a"].into(), vec![list.clone()]),
        Nullability::NonNullable,
    );
    let counter = Arc::new(AtomicUsize::new(0));
    let calls = counter.clone();
    let offsets = ColumnPlan::array(
        3,
        int.clone(),
        Span {
            object: 0,
            offset: 0,
            len: 12,
        },
        move |_| {
            calls.fetch_add(1, Ordering::Relaxed);
            Ok(PrimitiveArray::from_iter(0..3i32).into_array())
        },
    );
    let elements = ColumnPlan::array(
        2,
        int,
        Span {
            object: 0,
            offset: 100,
            len: 8,
        },
        |_| Ok(PrimitiveArray::from_iter(0..2i32).into_array()),
    );
    let col = ColumnPlan::list(list, Arc::new(offsets), Arc::new(elements), None).unwrap();
    let plan = Plan::group(2, ty, Children::resident(vec![Arc::new(col)])).unwrap();
    let (batches, reads) = drive(
        plan,
        &[(b"file", &ints(0..27))],
        1,
        None,
        vec![FieldOrdinal(0).into()],
        true,
        &scandal_next::session::new_scan_session(),
    )
    .unwrap();
    assert_eq!(
        (batches[0].len(), reads, counter.load(Ordering::Relaxed)),
        (2, vec![2], 1)
    );
}
