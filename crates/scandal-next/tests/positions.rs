//! Which rows a scan says it gives, whatever the plan holds them in.
#[path = "support/image.rs"]
mod image;
use std::sync::Arc;

use scandal::kernel::RowSet;
use scandal::plan::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::plan::{Cell, Children, ColumnPlan, Plan, Span, Step};
use scandal_next::scan::{Query, Wanted};
use vortex_array::IntoArray;
use vortex_array::arrays::{ConstantArray, PrimitiveArray};
use vortex_array::dtype::{DType, Nullability, PType, StructFields};

fn group() -> Arc<Plan> {
    let int = DType::Primitive(PType::I32, Nullability::NonNullable);
    let dtype = DType::Struct(
        StructFields::new(["a"].into_iter().collect(), vec![int]),
        Nullability::NonNullable,
    );
    let column = ColumnPlan::resident(PrimitiveArray::from_iter([10_i32, 20]).into_array());
    Arc::new(Plan::group(2, dtype, Children::resident(vec![column])).unwrap())
}

fn run(plan: Arc<Plan>, rows: Option<RowSet>) -> (Vec<u64>, u64) {
    let query = Query {
        rows,
        filter: None,
        emit: Path::project(plan.dtype(), vec![FieldOrdinal(0).into()]).unwrap(),
        ordered: true,
        wanted: Wanted::All,
    };
    let setup = image::Setup {
        sources: image::one(b"file"),
        ..Default::default()
    };
    let answer = image::scan(
        plan,
        query,
        &scandal::session::new_scan_session(),
        setup,
        |_, span| {
            assert_eq!(span, 0..1);
            Ok(vec![0_u8].into())
        },
    )
    .unwrap();
    (
        answer
            .batches
            .iter()
            .flat_map(|batch| batch.positions())
            .collect(),
        answer.reads,
    )
}

// Row 0 was excluded by the host before evaluation. No filter may add it.
#[test]
fn projection_obeys_root_positions() {
    let (runs, _) = run(group(), Some(RowSet::from_range(1..2)));
    assert_eq!(runs, [1]);
}

// One flag page covers both groups. It is read once.
#[test]
fn one_opening_for_a_delete_plan_over_two_groups() {
    let file = Plan::concat(group().dtype().clone(), vec![group(), group()]).unwrap();
    let flags = Cell::read(
        Span {
            object: 0,
            offset: 0,
            len: 1,
        },
        |b| {
            let bits = ConstantArray::new(b[0] != 0, 4).into_array();
            Ok(Step::Ready(ColumnPlan::resident(bits), 0))
        },
    );
    let deleted = ColumnPlan::packed(4, DType::Bool(Nullability::NonNullable), flags);
    let plan = Plan::deletes(Arc::new(file), Arc::new(deleted)).unwrap();
    let (runs, reads) = run(Arc::new(plan), None);
    assert_eq!(runs, [0, 1, 2, 3]);
    assert_eq!(reads, 1);
}
