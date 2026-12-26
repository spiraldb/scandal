//! Deleted rows on the serial runner, with the naive frontier.

use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use scandal_next_core::seam::serial::Serial;
use scandal_next_core::seam::{Ask,Frontier,Name, Span as Read,Standings,Standing};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ConstantArray, PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::scalar_fn::builtin::operators::CompareOperator;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{Expression, col, compare, lit};

use super::{Bytes, Engine, Naive, Object};
use crate::fields::Path;
use crate::plan::{Cell, Children, ColumnPlan, Plan, Span, Step};
use crate::scan::{Query, Wanted};

/// The rows of a group, and of the file: two groups of one column `a`, which holds its address.
const GROUP: u64 = 4;
const ROWS: u64 = 2 * GROUP;

fn root() -> DType {
    let int = DType::Primitive(PType::I32, Nullability::NonNullable);
    DType::Struct(StructFields::new(["a"].into_iter().collect(), vec![int]), Nullability::NonNullable)
}

/// One group, its values four bytes each in object 0.
fn group(index: u64) -> Arc<Plan> {
    let span = Span { object: 0, offset: index * GROUP * 4, len: 16 };
    let column = Plan::array(GROUP, root().as_struct_fields().field_by_index(0).unwrap(), span, |bytes| {
        let values = bytes.chunks_exact(4).map(|v| i32::from_le_bytes(std::array::from_fn(|i| v[i])));
        Ok(PrimitiveArray::from_iter(values).into_array())
    });
    Arc::new(Plan::group(GROUP, root(), Children::resident(vec![Arc::new(column)])).unwrap())
}

fn file() -> Arc<Plan> { Arc::new(Plan::concat(root(), vec![group(0), group(1)]).unwrap()) }

/// A blob of positions, eight bytes each: the bytes `at` of object 1.
fn blob(at: std::ops::Range<u64>) -> Cell<RowSet> {
    Cell::read(Span { object: 1, offset: at.start, len: u32::try_from(at.end - at.start).unwrap() }, |bytes| {
        let rows = bytes.chunks_exact(8).map(|v| u64::from_le_bytes(std::array::from_fn(|i| v[i]))).collect();
        Ok(Step::Ready(RowSet::from_indices(rows)?, 0))
    })
}

fn bytes_of(positions: &[u64]) -> Vec<u8> { positions.iter().flat_map(|row| row.to_le_bytes()).collect() }

/// The values that pass, and how many reads of the data and of the deletes there were. Reads land
/// when they are issued, or last first.
fn scan(plan: Plan, deletes: &[u8], filter: Option<Expression>, at_once: bool) -> VortexResult<(Vec<i32>, [usize; 2])> {
    let session = scandal::session::new_scan_session();
    let data: Vec<u8> = (0..ROWS as i32).flat_map(i32::to_le_bytes).collect();
    let query = Query {
        rows: None,
        filter: filter.map(|filter| filter.bind(&root())).transpose()?,
        emit: Path::project(&root(), vec![FieldOrdinal(0).into()])?,
        ordered: true,
        wanted: Wanted::All,
    };
    let objects = [b"data", b"gone"].map(|name| Object { name: name.to_vec(), revision: b"0".to_vec() });
    let frontier = Naive::open(b"table", Arc::new(plan), objects.into(), query, session.clone())?;
    let mut reads = [0, 0];
    let mut fetch = |name: Name<'_>, span: &Read| {
        let (object, bytes) = if name.object == b"data" { (0, &data[..]) } else { (1, deletes) };
        reads[object] += 1;
        Ok(Bytes(ByteBuffer::from(bytes[usize::try_from(span.bytes.start).unwrap()..usize::try_from(span.bytes.end).unwrap()].to_vec())))
    };
    let mut pick = |flying: usize| flying - 1;
    let serial = Serial::<Engine> { fetch: &mut fetch, pick: if at_once { None } else { Some(&mut pick) }, clock: &|| 0 };
    let outcome = serial.run(&frontier).map_err(|broken| vortex_error::vortex_err!("{broken:?}"))?;
    let mut ctx = ExecutionCtx::new(session);
    let mut values = vec![];
    for batch in outcome.batches {
        let batch = batch.map_err(|failure| vortex_error::vortex_err!("{failure:?}"))?;
        let array = batch.value.downcast_ref::<ArrayRef>().unwrap().clone();
        for field in array.execute::<StructArray>(&mut ctx)?.iter_unmasked_fields() {
            values.extend(field.clone().execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i32>());
        }
    }
    Ok((values, reads))
}

struct Empty;
impl Standings for Empty {
    fn standing(&self,_:u16,_:u32) -> Option<Standing> { None }
    fn cost(&self,_:&[Read]) -> i128 { 0 }
    fn link(&self) -> scandal_next_core::Estimate { Default::default() }
}

#[test]
fn only_the_final_group_seals_placement() {
    let session = scandal::session::new_scan_session();
    let query = Query { filter: None, emit: Path::project(&root(),vec![FieldOrdinal(0).into()]).unwrap(),
        rows: None,
        ordered: true, wanted: Wanted::All };
    let object = Object { name: b"file".to_vec(), revision: vec![] };
    let walk = Naive::open(b"table",file(),vec![object],query,session).unwrap();
    let (rows,mut facts) = Frontier::open(&walk);
    let region = super::core::Region { rows };
    let Ask::Enter(scope) = walk.next(&region,&mut facts,&[],&Empty) else { panic!() };
    assert!(!scope.layout().sealed());
    let Ask::Cut(at) = walk.next(&region,&mut facts,&[],&Empty) else { panic!() };
    let (mut left,_) = walk.split(&region,facts,at);
    let group = super::core::Region { rows: 0..at };
    let Ask::Enter(scope) = walk.next(&group,&mut left,&[],&Empty) else { panic!() };
    assert!(scope.layout().sealed());
}

fn at_least(value: i32) -> Expression { compare(CompareOperator::Gte, col("a"), lit(value)) }

#[test]
fn two_groups_share_one_blob_of_deletes() {
    let gone = bytes_of(&[1, 5, 6]);
    for at_once in [true, false] {
        let plan = Plan::deleting(file(), blob(0..24)).unwrap();
        // One read of the blob serves both groups, and each group decodes its own rows of it.
        assert_eq!(scan(plan, &gone, None, at_once).unwrap(), (vec![0, 2, 3, 4, 7], [2, 1]));
        let plan = Plan::deleting(file(), blob(0..24)).unwrap();
        assert_eq!(scan(plan, &gone, Some(at_least(2)), at_once).unwrap(), (vec![2, 3, 4, 7], [2, 1]));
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
        assert_eq!(scan(plan, &bytes_of(&[1]), None, at_once).unwrap(), (vec![0, 2, 3, 4, 5, 6, 7], [2, 1]));
        let deleted = ColumnPlan::concat(bool.clone(), vec![none(), flags(blob(0..16))]).unwrap();
        let plan = Plan::deletes(file(), Arc::new(deleted)).unwrap();
        assert_eq!(scan(plan, &bytes_of(&[1, 3]), None, at_once).unwrap(), (vec![0, 1, 2, 3, 4, 6], [2, 1]));
        let deleted = ColumnPlan::concat(bool.clone(), vec![none(), none()]).unwrap();
        let plan = Plan::deletes(file(), Arc::new(deleted)).unwrap();
        assert_eq!(scan(plan, &[], None, at_once).unwrap(), ((0..8).collect(), [2, 0]));
    }
}

#[test]
fn one_source_of_positions_serves_two_files() {
    let gone = bytes_of(&[2, 4, 7]);
    for at_once in [true, false] {
        // The positions of both files are one blob, parsed once and held above them. Each file
        // has a leaf of flags of its own that takes its rows from it.
        let all = blob(0..24);
        let of = |file: u64| Cell::read(all.clone(), move |all| {
            Ok(Step::Ready(all.intersect(&RowSet::from_range(file * GROUP..(file + 1) * GROUP)).shifted_back(file * GROUP), 0))
        });
        let files = vec![0, 1].into_iter().map(|file| Plan::deleting(group(file), of(file)).map(Arc::new)).collect::<VortexResult<_>>().unwrap();
        let plan = Plan::concat(root(), files).unwrap().holding(&all);
        assert_eq!(scan(plan, &gone, None, at_once).unwrap(), (vec![0, 1, 3, 5, 6], [2, 1]));
    }
}

#[test]
fn deletes_are_rows_of_the_child() {
    let bool = DType::Bool(Nullability::NonNullable);
    let short = ColumnPlan::resident(ConstantArray::new(false, 3).into_array());
    assert!(Plan::deletes(file(), short).is_err());
    let nullable = ColumnPlan::resident(ConstantArray::new(vortex_array::scalar::Scalar::null(bool.as_nullable()), ROWS as usize).into_array());
    assert!(Plan::deletes(file(), nullable).is_err());
}

#[test]
fn mixed_pages_share_one_values_decode() {
    let values = ColumnPlan::resident(PrimitiveArray::from_iter([10_i32,20]).into_array());
    let page = || {
        let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0_u32,1]).into_array());
        Arc::new(ColumnPlan::dict(codes,values.clone()).unwrap())
    };
    let plain = ColumnPlan::resident(PrimitiveArray::from_iter([33_i32,44]).into_array());
    let column = ColumnPlan::concat(values.dtype().clone(),vec![page(),plain,page()]).unwrap();
    let plan = Plan::group(6,root(),Children::resident(vec![Arc::new(column)])).unwrap();
    let query = Query {
        rows: None, filter: None, emit: Path::project(&root(),vec![FieldOrdinal(0).into()]).unwrap(),
        ordered: true, wanted: Wanted::All,
    };
    let object = Object { name: b"file".to_vec(), revision: vec![] };
    let frontier = Naive::open(b"table",Arc::new(plan),vec![object],query,scandal::session::new_scan_session()).unwrap();
    let outcome = Serial::<Engine> { fetch: &mut |_,_| unreachable!(),pick: None,clock: &||0 }.run(&frontier).unwrap();
    assert!(outcome.batches[0].is_ok());
    // Four open/decode pairs, two gathers, concatenation and emit.
    assert_eq!(outcome.counts.recipes,12);
}
