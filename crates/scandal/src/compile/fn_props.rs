//! Property-driven host `ScalarFn` extensibility contract.
//!
//! Host engines (DuckDB, ClickHouse, DataFusion, Velox) register custom scalar predicates by
//! declaring algebraic properties (`is_null_strict`, `is_infallible`, `stat_falsify`,
//! `stat_satisfy`) rather than hardcoding function IDs inside `scandal`. Custom aggregates use
//! Vortex's open [`vortex_array::aggregate_fn::AggregateFnVTable`] directly via [`crate::plan::AggRequest`].

use std::fmt;

use vortex_array::ArrayRef;
use vortex_error::VortexResult;

use super::stats_expr::ZoneStats;

/// Algebraic property contract for host-defined scalar filter functions.
///
/// `DictPushdownCompiler` inspects [`Self::is_null_strict`] and [`Self::is_infallible`] to push
/// eligible single-column functions onto `Plan::Dict` values (`0..D`) without touching `codes` on
/// `all_false` dictionaries, while rejecting fallible or non-null-strict functions (`R5`).
pub trait ScalarFnProperties: Send + Sync + fmt::Debug + 'static {
    /// Canonical host function name (for diagnostics and `Debug` output).
    fn name(&self) -> &str;

    /// Returns `true` iff any `NULL` input row deterministically produces `NULL` (or `false`).
    fn is_null_strict(&self) -> bool;

    /// Returns `true` iff `eval` can never fail with a data-dependent runtime error (such as
    /// division-by-zero, checked arithmetic overflow, or fallible string parsing) on unreferenced
    /// dictionary values (`R5`).
    fn is_infallible(&self) -> bool;

    /// Optional symbolic zone falsification: returns `Some(true)` iff `stats` prove every row
    /// in the zone evaluates to `false` or `NULL`.
    fn stat_falsify(&self, _stats: &ZoneStats) -> Option<bool> {
        None
    }

    /// Optional symbolic zone satisfaction: returns `Some(true)` iff `stats` prove every row
    /// in the zone evaluates to `true`.
    fn stat_satisfy(&self, _stats: &ZoneStats) -> Option<bool> {
        None
    }

    /// Evaluates this scalar predicate over `cols` of length `len`, returning a boolean `ArrayRef`
    /// (`BoolArray` or boolean `ConstantArray`; SQL `WHERE` semantics treat `NULL` as `false`).
    fn eval(&self, cols: &[ArrayRef], len: usize) -> VortexResult<ArrayRef>;
}

impl PartialEq for dyn ScalarFnProperties {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::addr_eq(self, other)
    }
}

impl Eq for dyn ScalarFnProperties {}
