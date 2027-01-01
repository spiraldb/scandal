use arrow_schema::DataType;
use datafusion::physical_plan::ExecutionPlan;
use std::any::Any;
use std::sync::Arc;

pub mod aggregate;
pub mod fetch;
mod projection;
pub(crate) mod reuse;
pub mod unnest;

pub use aggregate::AggregatePushdownRule;
pub use projection::ScalarInputs;
pub use unnest::ScandalUnnestRule;

pub(crate) fn downcast_plan<T: 'static>(plan: &Arc<dyn ExecutionPlan>) -> Option<&T> {
    (plan.as_ref() as &dyn Any).downcast_ref::<T>()
}

pub(crate) fn is_buffer(plan: &Arc<dyn ExecutionPlan>) -> bool {
    matches!(plan.name(), "CooperativeExec" | "BufferExec")
}

pub(crate) fn peel_coop(plan: &Arc<dyn ExecutionPlan>) -> Arc<dyn ExecutionPlan> {
    let mut cur = Arc::clone(plan);
    while is_buffer(&cur) && cur.children().len() == 1 {
        let next = Arc::clone(cur.children()[0]);
        cur = next;
    }
    cur
}

pub(crate) const fn supports_minmax_or_count_col(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Boolean
            | DataType::Int8
            | DataType::Int16
            | DataType::Int32
            | DataType::Int64
            | DataType::UInt8
            | DataType::UInt16
            | DataType::UInt32
            | DataType::UInt64
            | DataType::Float32
            | DataType::Float64
            | DataType::Decimal32(_, _)
            | DataType::Decimal64(_, _)
            | DataType::Decimal128(_, _)
            | DataType::Date32
            | DataType::Date64
            | DataType::Timestamp(_, _)
            | DataType::Utf8
            | DataType::LargeUtf8
            | DataType::Utf8View
            | DataType::Binary
            | DataType::LargeBinary
            | DataType::BinaryView
    )
}
