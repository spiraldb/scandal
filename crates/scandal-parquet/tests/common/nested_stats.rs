//! Hidden values would change all three aggregates if counted.
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int64Type, UInt64Type};
use arrow_array::{ArrayRef, Int64Array, RecordBatch, StructArray};
use arrow_schema::{DataType, Field};
use bytes::Bytes;
use scandal::plan::AggRequest;
use vortex_array::VortexSessionExecute;
use vortex_array::aggregate_fn::{
    AggregateFnVTableExt,
    fns::{count::Count, max::Max, min::Min},
};
use vortex_expr::{col, get_item};
use vortex_session::VortexSession;

use crate::common::{Open, Rng, arrow, resolve};

pub fn batch(nullable: bool) -> RecordBatch {
    let child = Int64Array::from(vec![Some(-10), Some(3), None, Some(7), Some(99)]);
    let hidden = nullable.then(|| vec![false, true, true, true, false].into());
    let parent = StructArray::new(
        vec![Field::new("x", DataType::Int64, true)].into(),
        vec![Arc::new(child)],
        hidden,
    );
    RecordBatch::try_from_iter([("s", Arc::new(parent) as ArrayRef)]).unwrap()
}

pub fn check(open: Open, file: Bytes, session: &VortexSession, nullable: bool, available: bool) {
    crate::common::audit(open, &file, &batch(nullable), session, 0);
    let plan = resolve(
        &open(0, file.len() as u64, session),
        &file,
        &mut Rng(1),
        session,
    )
    .unwrap();
    let input = get_item("x", col("s")).bind(plan.dtype()).unwrap();
    let requests = [
        Count.bind(Default::default()),
        Min.bind(Default::default()),
        Max.bind(Default::default()),
    ]
    .map(|f| AggRequest::expr(input.clone(), f));
    let answer = plan.scalar_partial(&requests, &mut session.create_execution_ctx());
    assert_eq!(answer.is_some(), available);
    if let Some(answer) = answer {
        let answer = arrow(answer, session);
        let s = answer.as_struct();
        let got = (
            s.column(0).as_primitive::<UInt64Type>().value(0),
            s.column(1).as_primitive::<Int64Type>().value(0),
            s.column(2).as_primitive::<Int64Type>().value(0),
        );
        assert_eq!(got, if nullable { (2, 3, 7) } else { (4, -10, 99) });
    }
}
