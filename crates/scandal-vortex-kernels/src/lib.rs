//! Array computation for upstreaming into Vortex.
//!
//! * Integer and nullable sums and floating extrema supply overflow, empty
//!   input and ordering semantics missing from the built-in reductions.
//!   Integer kernels consume encoded input without first expanding it.
//! * Grouping emits mergeable states over multiple key arrays. Vortex
//!   accumulators alone reduce a single group and do not share expressions.
//! * Decimal, wrapping, minute, prefix and list functions preserve arithmetic
//!   and null semantics that generic scalar expressions cannot express.
//! * Projection and filters retain dictionary and run encodings across
//!   expression evaluation. Histograms reduce codes to bins, changing length.
//! * Field binding and guarded evaluation handle pruned nested schemas and
//!   avoid exposing errors in branches whose values are never used.

use expr::Utf8PrefixIn;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::optimizer::kernels::ArrayKernelsExt;
use vortex_array::session::SessionRegisterExt;
use vortex_session::{SessionExt, VortexSession};
mod agg;
mod aggregate;
mod average;
mod contains_any;
pub mod decimal;
pub mod dict_filter;
mod dict_projection;
pub mod expr;
pub mod fields;
mod float_extremum;
pub mod gallop;
pub mod group_by;
pub mod histogram;
mod integer;
mod integer_sum;
pub mod list_reduce;
pub mod minute;
mod nullable_sum;
pub mod output;
pub mod project;
pub mod recipes;
pub mod wrapping_math;
pub use agg::{AccumulatorSet, Predicate};
pub use aggregate::{AggRequest, NanPolicy, Reduction, SumKind};
pub use contains_any::{ContainsAny, ContainsAnyOptions};
pub use fields::{BoundFieldExt, FieldOrdinal};
use float_extremum::TotalOrderFloatPartial;
pub use float_extremum::{CanonicalFloatExtremum, TotalOrderFloatExtremum, TotalOrderFloatOpts};
pub use integer_sum::{IntegerSum, SumWidth};
pub use nullable_sum::NullableSum;

/// Install the functions and encoding kernels on the caller's session.
pub fn initialize(session: &VortexSession) {
    session.register_scalar_fn(ContainsAny);
    session.register_scalar_fn(decimal::DecimalMath);
    session.register_scalar_fn(list_reduce::ListReduce);
    session.register_scalar_fn(minute::Minute);
    let aggregates = session.get::<AggregateFnSession>();
    aggregates.register(IntegerSum);
    integer_sum::kernels::register(&aggregates);
    aggregates.register(NullableSum);
    aggregates.register(TotalOrderFloatExtremum);
    aggregates.register(CanonicalFloatExtremum);
    session.kernels().register_scalar_fn(Utf8PrefixIn);
}

#[cfg(test)]
fn test_session() -> VortexSession {
    let session = VortexSession::empty()
        .with::<vortex_array::dtype::session::DTypeSession>()
        .with::<vortex_array::session::ArraySession>()
        .with::<vortex_array::optimizer::kernels::KernelSession>()
        .with::<vortex_array::scalar_fn::session::ScalarFnSession>()
        .with::<AggregateFnSession>()
        .with::<vortex_array::memory::MemorySession>()
        .with::<vortex_expr::stats::StatsSession>();
    vortex_expr::initialize(&session);
    vortex_functions::initialize(&session);
    vortex_temporal::initialize(&session);
    initialize(&session);
    session
}
