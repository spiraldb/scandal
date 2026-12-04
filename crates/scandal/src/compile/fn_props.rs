//! Property-driven host `ScalarFn` and `AggregateFn` extensibility contracts.
//!
//! Host engines (DuckDB, ClickHouse, DataFusion, Velox) register custom functions by declaring
//! algebraic properties (`is_null_strict`, `is_infallible`, `stat_falsify`, `stat_satisfy`,
//! `float_order`, `can_answer_from_stats`) rather than hardcoding function IDs inside `scandal`.

use std::any::Any;
use std::fmt;

use vortex_array::ArrayRef;
use vortex_array::scalar::Scalar;
use vortex_error::VortexResult;

use crate::plan::Summary;

use super::blueprint::AggFloatOrder;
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

/// Worker-local stateful accumulator created by [`AggregateFnProperties::create_accumulator`].
pub trait CustomAggAccumulator: Any + Send + Sync + fmt::Debug + 'static {
    /// Clones this accumulator state into a boxed trait object.
    fn clone_box(&self) -> Box<dyn CustomAggAccumulator>;

    /// Type-erased view enabling safe concrete downcasting during cross-worker [`Self::merge`].
    fn as_any(&self) -> &dyn Any;

    /// Returns `true` iff `summary` can be folded in 0 leaf I/O without decoding the zone.
    fn can_fold_summary(&self, summary: &Summary) -> bool {
        !matches!(summary, Summary::Fallback)
    }

    /// Folds a 0-I/O zone `Summary` into this accumulator; returns `false` if leaf decode is needed.
    fn fold_summary(&mut self, summary: &Summary) -> bool;

    /// Folds a decoded column batch (`ArrayRef`) into this accumulator on fallback zones or filtered morsels.
    fn update_batch(&mut self, col: &ArrayRef) -> VortexResult<()>;

    /// Commutatively merges another worker's accumulator into `self`.
    fn merge(&mut self, other: &dyn CustomAggAccumulator);

    /// Finalizes and returns the aggregate output `Scalar`.
    fn evaluate(&self) -> Scalar;
}

impl Clone for Box<dyn CustomAggAccumulator> {
    fn clone(&self) -> Self {
        self.clone_box()
    }
}

/// Algebraic property contract for host-defined aggregate functions.
///
/// `Scan` inspects [`Self::can_answer_from_stats`] per zone to fold 0-I/O summaries when zone
/// metadata is sufficient (e.g. `nan_count == Some(0)` for total-order float `MAX`) and
/// automatically falls back to leaf decoding + [`CustomAggAccumulator::update_batch`] per zone
/// when metadata is incomplete (`Summary::Fallback`).
pub trait AggregateFnProperties: Send + Sync + fmt::Debug + 'static {
    /// Canonical host aggregate name.
    fn name(&self) -> &str;

    /// Floating-point NaN ordering semantics (`SkipNaN` vs `TotalOrderNaNHigh`, `R13`).
    fn float_order(&self) -> AggFloatOrder;

    /// Returns a 0-I/O `Summary` when `stats` and `row_count` suffice to answer this zone
    /// exactly, or [`Summary::Fallback`] when leaf data must be decoded.
    fn can_answer_from_stats(&self, stats: &ZoneStats, row_count: u64) -> Summary;

    /// Creates a fresh worker-local [`CustomAggAccumulator`].
    fn create_accumulator(&self) -> Box<dyn CustomAggAccumulator>;
}

impl PartialEq for dyn AggregateFnProperties {
    fn eq(&self, other: &Self) -> bool {
        std::ptr::addr_eq(self, other)
    }
}

impl Eq for dyn AggregateFnProperties {}
