#![cfg_attr(
    test,
    allow(
        clippy::cast_possible_truncation,
        clippy::expect_used,
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
//! Arrow IPC with a list and an unrelated projected column.
#[path = "../../scandal-next/tests/support/image.rs"]
mod image;
use arrow_array::{ArrayRef, Int32Array, ListArray, RecordBatch, types::Int32Type};
use arrow_ipc::writer::FileWriter;
use scandal_next::FieldOrdinal;
use scandal_next::fields::Path;
use scandal_next::plan::{Directory, Plan};
use scandal_next::scan::{Query, Wanted};
use std::sync::Arc;
use vortex_arrow::ArrowSessionExt;

#[test]
fn ipc_list() {
    let l = ListArray::from_iter_primitive::<Int32Type, _, _>([
        Some(vec![Some(1)]),
        Some(vec![]),
        None,
    ]);
    let b = RecordBatch::try_from_iter([
        (
            "id",
            Arc::new(Int32Array::from(vec![10, 11, 12])) as ArrayRef,
        ),
        ("l", Arc::new(l)),
    ])
    .unwrap();
    let mut w = FileWriter::try_new(Vec::new(), &b.schema()).unwrap();
    w.write(&b).unwrap();
    let bytes = w.into_inner().unwrap();
    let session = scandal_next::session::new_scan_session();
    let dt = session.arrow().from_arrow_schema(&b.schema()).unwrap();
    let q = Query {
        rows: None,
        filter: None,
        emit: Path::project(&dt, vec![FieldOrdinal(0).into()]).unwrap(),
        ordered: true,
        wanted: Wanted::All,
    };
    let file = scandal_next_arrow::open(0, bytes.len() as u64, session.clone()).unwrap();
    let p: Arc<Plan> = Arc::new(Directory::plan(dt, vec![file]));
    let setup = image::Setup {
        sources: image::one(b"ipc"),
        ..Default::default()
    };
    let out = image::scan(p, q, &session, setup, |_, s| {
        Ok(bytes[s.start as usize..s.end as usize].to_vec().into())
    })
    .unwrap();
    assert_eq!(
        out.batches
            .iter()
            .map(|b| b.positions().len())
            .sum::<usize>(),
        3
    );
}
