#![cfg_attr(
    test,
    allow(
        clippy::panic,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use scandal_next::audit::audit;
use scandal_next::fields::Path;
use scandal_next::scan::{Progress, Query, Scan, Wanted};
use scandal_next_format::*;
use vortex_array::arrays::{BoolArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability::NonNullable, PType, StructFields};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_expr::{col, eq, lit};

fn ty() -> DType {
    DType::Primitive(PType::U32, NonNullable)
}

fn schema(dtype: DType) -> DType {
    DType::Struct(StructFields::new(["x"].into(), vec![dtype]), NonNullable)
}

fn values(numbers: &[u32]) -> Node {
    Col::array(known(
        PrimitiveArray::from_iter(numbers.iter().copied()).into_array(),
    ))
}

fn check(node: Node, dtype: DType, n: u64) -> VortexResult<ArrayRef> {
    let plan = Rows::new(schema(dtype), Exact(n), structure(vec![node]))?;
    audit(&plan, &[], &scandal::session::new_scan_session())
}

fn fails<T>(result: VortexResult<T>, needle: &str) {
    let Err(err) = result else {
        panic!("accepted {needle}")
    };
    assert!(err.to_string().contains(needle), "{err} missing {needle}");
}

#[test]
#[expect(
    clippy::reversed_empty_ranges,
    reason = "Exercise rejection of an inverted range."
)]
fn invalid_ranges_and_piece_extent() -> VortexResult<()> {
    let file = File { object: 3, len: 64 };
    fails(file.bytes(6..5), "object 3");
    fails(file.bytes(0..65), "object 3");
    fails(Ends::lengths([u64::MAX, 1]), "overflow");
    fails(Ends::new([1, 1]), "increasing");
    fails(Ends::pairs(file, 20, [(3, 12), (9, 45)]), "object 3");
    fails(Ends::new([4])?.stride(file, 0, 0), "stride");
    let parts = concat(Ends::new([1, 3])?, vec![values(&[1]), values(&[2])]);
    fails(check(parts, ty(), 3), "rows.x.part[1]");
    fails(
        check(concat(Ends::new([4])?, vec![values(&[1])]), ty(), 3),
        "expected 3 rows",
    );
    fails(
        check(concat(Ends::new([1, 2])?, vec![values(&[1])]), ty(), 2),
        "expected 2 parts",
    );
    fails(
        Rows::new(schema(ty()), Exact(1), structure(vec![])),
        "expected 1 fields",
    );
    Ok(())
}

fn zones(n: u64) -> VortexResult<Evidence> {
    let table = Ends::new([n])?.zones(ty(), ZoneColumns::default())?;
    Ok(Evidence::Zones(known(table).into()))
}

#[test]
fn logical_evidence_cannot_hide_in_a_physical_child() -> VortexResult<()> {
    let entries = Col::new(ty(), Exact(1), values(&[4]))?;
    let keys = values(&[0]).evidence([], zones(1)?);
    fails(
        check(dict(Integer(ty(), keys), entries), ty(), 1),
        "rows.x.codes",
    );
    let valid = Col::array(known(BoolArray::from_iter([true]).into_array()));
    let col = nullable(values(&[4]).evidence([], zones(1)?), Present(valid));
    fails(check(col, ty().as_nullable(), 1), "rows.x.values");
    fails(
        check(values(&[1]).evidence([], zones(2)?), ty(), 1),
        "partition",
    );
    fails(
        check(values(&[1]).evidence([2], zones(1)?), ty(), 1),
        "no field",
    );
    fails(
        check(values(&[1]).evidence([], zones(1)?), ty().as_nullable(), 1),
        "evidence has",
    );
    Ok(())
}

#[test]
fn exclusive_routes_and_independent_domains() -> VortexResult<()> {
    fails(check(any_of([]), ty(), 1), "empty any_of");
    let routes = any_of([values(&[1]).into(), values(&[2]).into()]);
    let message = check(routes, ty(), 1).unwrap_err().to_string();
    assert!(
        message.contains("rows.x") && message.contains("one payload route"),
        "{message}"
    );
    let tag = parse(known(1u32), |t| Ok(*t == 1)).cell();
    fails(
        check(any_of([when(tag, false, values(&[1]))]), ty(), 1),
        "unmatched tag",
    );
    fails(
        check(
            any_of([
                when(known(true), true, values(&[1])),
                when(known(true), true, values(&[2])),
            ]),
            ty(),
            1,
        ),
        "ambiguous tag",
    );
    let entries = Col::new(ty(), Unknown, values(&[5, 6]))?;
    let bad = dict(Integer(ty(), values(&[2])), entries);
    assert!(check(bad, ty(), 1).is_err());
    let elements = Col::new(ty(), Exact(3), values(&[3, 4, 5]))?;
    let lists = DType::List(Arc::new(ty()), NonNullable);
    let good = list(Integer(ty(), values(&[0, 1, 3])), None, elements.clone());
    check(good, lists.clone(), 2)?;
    let bad = list(Integer(ty(), values(&[0, 1])), None, elements);
    fails(check(bad, lists, 2), "rows.x.offsets");
    Ok(())
}

struct Short;

impl Decoder for Short {
    type Opened = ByteBuffer;
    fn dtype(&self) -> DType {
        ty()
    }
    fn len(&self, b: &ByteBuffer) -> u64 {
        b.len() as u64
    }
    fn decode(&self, _: Run<'_, ByteBuffer>, _: &mut ExecutionCtx) -> VortexResult<ArrayRef> {
        Ok(PrimitiveArray::from_iter([1u32]).into_array())
    }
}

fn sparse(n: usize, cost: Cell<CutCost>) -> VortexResult<()> {
    let bytes = Bytes::from(ByteBuffer::zeroed(n));
    let field = Col::leaf(parse(bytes, Ok), &Short.shared(), cost);
    let plan = Rows::new(schema(ty()), Exact(37), structure(vec![field]))?;
    let query = Query {
        rows: Some(RowSet::from_range(1..3)),
        ordered: true,
        wanted: Wanted::All,
        filter: None,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    let scan = Scan::open(
        Arc::new(plan),
        query,
        File::config(scandal::session::new_scan_session(), &[])?,
    )?;
    let mut worker = scan.worker();
    loop {
        match worker.step(|| 0, 1)? {
            Progress::Continue | Progress::Output(_) => {}
            Progress::Done => return Ok(()),
            _ => panic!("resident inputs cannot wait"),
        }
    }
}

#[test]
fn sparse_selection_checks_full_length_before_selected_length() {
    fails(sparse(36, known(CutCost::Whole)), "rows.x decoder has 36");
    fails(
        sparse(37, known(CutCost::Whole)),
        "rows.x decoder expected 2",
    );
    let cost = parse(known(true), |_| -> VortexResult<CutCost> {
        panic!("cost caused work")
    });
    let message = sparse(37, cost.cell()).unwrap_err().to_string();
    assert!(
        message.contains("rows.x") && message.contains("known(CutCost::Whole)"),
        "{message}"
    );
}

#[test]
fn file_bloom_can_exclude_all_groups_before_describing_them() -> VortexResult<()> {
    let ends = Ends::lengths([10, 20])?;
    let groups = concat(ends, each(|_: Part| panic!("visited an excluded group")));
    let schema = DType::Struct(
        StructFields::new(["id", "x"].into(), vec![ty(), ty()]),
        NonNullable,
    );
    let bloom = known(Bloom::new(|s| s.as_primitive().as_::<u32>() == Some(7)));
    let plan = Rows::new(
        schema,
        Exact(30),
        groups.evidence([1], Evidence::Bloom(bloom)),
    )?;
    let query = Query {
        rows: None,
        ordered: true,
        wanted: Wanted::All,
        filter: Some(eq(col("x"), lit(7u32)).bind(plan.dtype())?),
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()])?,
    };
    let config = File::config(scandal::session::new_scan_session(), &[])?;
    let scan = Scan::open(Arc::new(plan), query, config)?;
    let mut worker = scan.worker();
    loop {
        match worker.step(|| 0, 1)? {
            Progress::Continue => {}
            Progress::Done => return Ok(()),
            _ => panic!("the file-wide exclusion must finish without data"),
        }
    }
}
