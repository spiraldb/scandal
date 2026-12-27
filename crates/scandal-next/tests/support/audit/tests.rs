use std::sync::Arc;

use scandal::kernel::RowSet;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::{IntoArray, VortexSessionExecute};
use vortex_buffer::ByteBuffer;
use vortex_session::VortexSession;

use super::{Audit, audit};
use crate::condition::{InclusiveUpper, Zone, ZoneTable};
use crate::plan::{Cell, Children, ColumnPlan, Directory, Evidence, Plan, Span, Step};

#[test]
fn false_claims_need_no_lucky_predicate() {
    let session = VortexSession::empty();
    let data = PrimitiveArray::from_option_iter([Some(7i32), None, Some(9)]).into_array();
    let zones = |last| {
        let table = ZoneTable::from_zones(
            data.dtype().clone(),
            [1, 1, 3].into(),
            &[Zone::default(), Zone::default(), last],
            &mut session.create_execution_ctx(),
        )
        .unwrap();
        Evidence::zones(Cell::ready(table))
    };
    for (claim, reason) in [
        (
            zones(Zone {
                min: Some(5i32.into()),
                min_exact: true,
                ..Zone::default()
            }),
            "unattained",
        ),
        (
            zones(Zone {
                sum: Some(8i64.into()),
                ..Zone::default()
            }),
            "wrong sum",
        ),
        (
            zones(Zone {
                upper: Some(InclusiveUpper(8i32.into())),
                ..Zone::default()
            }),
            "above maximum",
        ),
        (
            zones(Zone {
                null_count: Some(0),
                ..Zone::default()
            }),
            "decoded 1",
        ),
    ] {
        let values = data.clone();
        let plan = Plan::array(3, data.dtype().clone(), Vec::<Span>::new(), move |_| {
            Ok(values.clone())
        });
        let error = audit(&plan.with_evidence(claim), &[], &session).unwrap_err();
        assert!(error.to_string().contains(reason), "{error}");
    }
    let codes = ColumnPlan::resident(PrimitiveArray::from_iter([0u32, 3]).into_array());
    let dict = ColumnPlan::dict(codes, ColumnPlan::resident(data)).unwrap();
    let error = Audit::new(&[], &session).walk(&dict).err().unwrap();
    assert!(error.to_string().contains("outside 3 entries"), "{error}");
}

#[test]
fn a_continuation_can_share_a_cell_but_not_rename_its_bytes() {
    let session = VortexSession::empty();
    let span = Span {
        object: 2,
        offset: 1,
        len: 2,
    };
    let bytes = Cell::read(span, |input| Ok(Step::Ready(input.clone(), 0)));
    let objects = [(2, &[0u8, 7, 8][..])];
    let make = |second: Cell<ByteBuffer>| {
        let pair = Cell::read((bytes.clone(), None::<Cell<ByteBuffer>>), move |(a, b)| {
            let Some(b) = b else {
                return Ok(Step::More(second.clone()));
            };
            Ok(Step::Ready(
                PrimitiveArray::from_iter([a[0], b[1]]).into_array(),
                0,
            ))
        });
        Plan::array(
            2,
            DType::Primitive(vortex_array::dtype::PType::U8, Nullability::NonNullable),
            pair,
            |values| Ok((*values).clone()),
        )
    };
    let good = make(bytes.clone());
    let rows = audit(&good, &objects, &session).unwrap();
    assert_eq!(
        rows.execute_scalar(1, &mut session.create_execution_ctx())
            .unwrap(),
        8u8.into()
    );
    let other = Cell::read(Span { offset: 0, ..span }, |input| {
        Ok(Step::Ready(input.clone(), 0))
    });
    let error = audit(&make(other), &objects, &session).unwrap_err();
    assert!(error.to_string().contains("overlapping inputs"), "{error}");
    let bad = good.holding_bytes(2, 1, ByteBuffer::from(vec![7, 9]));
    let error = audit(&bad, &objects, &session).unwrap_err();
    assert!(
        error.to_string().contains("retained bytes differ"),
        "{error}"
    );
}

#[test]
fn sparse_files_preserve_delete_coordinates_across_refinement() {
    let session = VortexSession::empty();
    let dtype = DType::Struct(StructFields::empty(), Nullability::NonNullable);
    let group = |row| {
        Plan::deleting(
            Arc::new(Plan::group(2, dtype.clone(), Children::resident(vec![])).unwrap()),
            Cell::ready(RowSet::from_range(row..row + 1)),
        )
        .unwrap()
    };
    let file = |plan| Cell::ready(Arc::new(plan));
    let directory = Directory::plan(dtype.clone(), vec![file(group(0)), file(group(1))]);
    assert_eq!(audit(&directory, &[], &session).unwrap().len(), 2);
    let changed = group(0).with_refine(file(group(1))).unwrap_err();
    assert!(
        changed.to_string().contains("no coarse alternative"),
        "{changed}"
    );
    let values = PrimitiveArray::from_iter([1i32, 2]).into_array();
    let coarse = Plan::array(2, values.dtype().clone(), Vec::<Span>::new(), move |_| {
        Ok(values.clone())
    });
    let values = PrimitiveArray::from_iter([1i32, 3]).into_array();
    let fine = Plan::array(2, values.dtype().clone(), Vec::<Span>::new(), move |_| {
        Ok(values.clone())
    });
    let error = audit(&coarse.with_refine(file(fine)).unwrap(), &[], &session).unwrap_err();
    assert!(error.to_string().contains("changed row"), "{error}");
    let error = audit(&group(2), &[], &session).unwrap_err();
    assert!(error.to_string().contains("outside group"), "{error}");
}
