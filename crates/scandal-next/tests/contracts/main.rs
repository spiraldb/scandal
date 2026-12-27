//! What any engine must answer, and which bytes it may not need for it.
use std::sync::{Arc,LazyLock};

use scandal::FieldOrdinal;
use scandal::kernel::RowSet;
use scandal::plan::Emit;
use scandal_next::condition::{Advice, Zone, ZoneTable};
use scandal_next::fields::Path;
use scandal_next::plan::{Cell, Children, ColumnPlan, Evidence, Plan};
use scandal_next::scan::{Query, Wanted};
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::dtype::{DType, Nullability, StructFields};
use vortex_array::scalar::{NumericOperator, Scalar};
use vortex_array::scalar_fn::builtin::operators::{CompareMode, CompareOperator};
use vortex_array::{ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_expr::{Expression, binary, col, compare_with_mode, gt, lit};
use vortex_functions::expr::dynamic;

#[path = "../support/image.rs"]
mod image;
mod aggregate;
mod guards;
mod validity;
mod deleted_lists;
mod deletes;
mod lists;
mod nested;

static SESSION: LazyLock<vortex_session::VortexSession> = LazyLock::new(scandal::session::new_scan_session);

fn ints(values: impl IntoIterator<Item = i64>) -> Arc<ColumnPlan> {
    ColumnPlan::resident(PrimitiveArray::from_iter(values).into_array())
}

fn group(columns: Vec<Arc<ColumnPlan>>) -> Arc<Plan> {
    let names = ["a", "b", "c"].into_iter().take(columns.len()).collect();
    let dtype = DType::Struct(StructFields::new(names, columns.iter().map(|c| c.dtype().clone()).collect()), Nullability::NonNullable);
    Arc::new(Plan::group(columns[0].rows(), dtype, Children::resident(columns)).unwrap())
}

fn lt(field: &'static str, n: i64) -> Expression {
    compare_with_mode(CompareOperator::Lt, CompareMode::TOTAL_ORDER, col(field), lit(n))
}

fn zoned() -> Arc<ColumnPlan> {
    let a = ints(7..15);
    let zones = ZoneTable::from_zones(a.dtype().clone(), vec![8].into(),
        &[Zone { min: Some(7i64.into()), ..Zone::default() }],
        &mut ExecutionCtx::new(SESSION.clone())).unwrap();
    Arc::new(Plan::array(8, a.dtype().clone(), Cell::ready(0u8), |_| {
        Ok(PrimitiveArray::from_iter(7i64..15).into_array())
    }).with_evidence(Evidence::zones(Cell::ready(zones))))
}

/// The rows of a scan and where each of its reads starts.
fn run(plan: Arc<Plan>, emit: Emit, filter: Option<Expression>, wanted: Wanted) -> (Vec<Vec<Scalar>>, Vec<u64>) {
    let filter = filter.map(|e| e.bind(plan.dtype()).unwrap());
    let query = Query { rows: None, filter, emit, ordered: true, wanted };
    let mut reads = vec![];
    let setup = image::Setup { sources: image::one(b"test"), ..Default::default() };
    let out = image::scan(plan, query, &SESSION, setup, |_, span| {
        reads.push(span.start);
        Ok(ByteBuffer::from(vec![0; (span.end - span.start) as usize]))
    }).unwrap();
    let mut ctx = ExecutionCtx::new(SESSION.clone());
    let mut rows = vec![];
    for batch in out.batches {
        let array = batch.array.execute::<StructArray>(&mut ctx).unwrap();
        for i in 0..array.len() {
            rows.push((0..array.dtype().as_struct_fields().nfields()).map(|j|
                array.unmasked_field(j).execute_scalar(i, &mut ctx).unwrap()).collect());
        }
    }
    (rows, reads)
}
