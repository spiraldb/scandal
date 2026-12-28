// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

mod aggregate;
mod filter;
mod grouped;
mod init;
mod reduction;
mod serde;
#[cfg(test)]
mod tests;
#[cfg(feature = "_extension")]
mod unnest;

pub use self::aggregate::pushdown_projection_aggregates;
pub use self::filter::pushdown_complex_filter;
pub use self::filter::pushdown_projection_expression;
pub use self::grouped::GroupedAggregatePushdown;
pub use self::grouped::GroupedMeasure;
pub use self::grouped::pushdown_grouped_aggregates;
pub use self::init::build_partials;
pub use self::init::convert_result;
pub use self::init::finalize_scan;
pub use self::init::init_scan;
pub(crate) use self::init::{
    accepts_parallel, bind_output, init_scan_with_projection, write_aggregates,
};
pub use self::serde::deserialize;
pub use self::serde::serialize;
#[cfg(feature = "_extension")]
pub use self::unnest::pushdown_unnest;
#[cfg(feature = "_extension")]
pub use self::unnest::pushdown_unnest_filter;
#[cfg(feature = "_extension")]
pub use self::unnest::set_unnest_projected_subfields;

use std::fmt;
use std::fmt::Formatter;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, OnceLock};

use itertools::Itertools;
use num_traits::AsPrimitive;
use parking_lot::Mutex;
pub use scandal::operator::scan::Cardinality;
use scandal::operator::scan::{AccumulatorSet, ScanRequest};
use scandal::operator::scan::{ColumnFacts, ScanEstimate};
use static_assertions::assert_impl_all;
use vortex::aggregate_fn::DynAccumulator;
use vortex::dtype::DType;
use vortex::dtype::Nullability;
use vortex::dtype::StructFields;
use vortex::error::VortexResult;
use vortex::expr::BoundExpression;
use vortex::expr::Expression;
use vortex::session::VortexSession;

use crate::convert::FilterConjuncts;
use crate::convert::PushedAggregate;
use crate::duckdb::BindResultRef;
use crate::duckdb::DuckdbStringMapRef;
use crate::native_io::DuckDbIo;
use crate::projection::DuckdbField;
use crate::projection::Filter;
use crate::projection::extract_schema_from_dtype;

// Duckdb has two state machines for an extension. The outer one is the table
// function state machine which calls the file reader state machine.
//
// First there's bind and plan optimize phase, called by one thread:
//
// `pushdown_complex_filter`-> `pushdown_projection_expression` ->
// `pushdown_projection_aggregates` -> `cardinality` -> `to_string`
//
// Then there's query execute phase:
//
// `init_global` (called once) ->
// `init_local` (called by every thread) ->
// `finish_reading` (called by every thread when it finishes) ->
// `finalize_scan` (called by every thread when scan is over)

// Aggregate projection index for count(*). See cpp/rules/aggregate.cpp
pub const COUNT_STAR_PROJ_IDX: u64 = u64::MAX;
pub(crate) const COUNT_STAR_KIND: &str = "count_star";

#[derive(Clone, Debug)]
pub struct UnnestPushdown {
    pub list_col: String,
    pub storage_idx: usize,
    pub element_filters: Vec<Expression>,
    pub post_filters: Vec<Expression>,
    pub projected_subfields: Option<Vec<String>>,
}

#[derive(Clone)]
pub struct BindState {
    pub dtype: DType,
    pub first_cardinality: Cardinality,
    pub session: VortexSession,
    pub(crate) revision: Vec<u8>,
    pub filters: FilterConjuncts,
    scan_estimate: OnceLock<(Cardinality, Arc<ScanEstimate>)>,
    pub columns: Vec<DuckdbField>,
    reduction: Option<reduction::BoundReduction>,
    // Whether the bound scan targets remote object storage / HTTP URLs.
    pub is_remote: bool,
    // Whether the bound scan spans multiple files (first-file cardinality is then an estimate).
    pub multi_file: bool,
    pub(crate) pinned_reader: bool,
    pub(crate) positions: Option<scandal::kernel::RowSet>,
    // Optional extension-owned executor choice, preserved across bind copies and replay.
    pub extension_mode: Option<u32>,
    // Non-None iff `TryPushdownUnnest` (`v3+opt`) rewrote a `LOGICAL_UNNEST` into this scan.
    pub unnest: Option<UnnestPushdown>,
    pub(crate) top_n: Option<scandal_next::scan::TopN>,
    pub topk_zone_order: Option<(String, bool, bool, u64)>,
}
assert_impl_all!(BindState: Send, Clone);

impl BindState {
    // The join search revisits a binding. Compute selectivity (including
    // normalization of literal sets) only once per set of owned filters.
    fn required_mut(&mut self) -> &mut Vec<Expression> {
        self.scan_estimate.take();
        &mut self.filters.required
    }

    // Both callbacks describe the same relation, after the filters removed
    // from DuckDB's tree. MultiFileReader can ask about another population.
    pub(crate) fn estimate(
        &self,
        input: Cardinality,
        mut facts: impl FnMut(scandal::plan::FieldOrdinal) -> ColumnFacts,
    ) -> Arc<ScanEstimate> {
        let mut estimate =
            || Arc::new(input.estimate(&self.dtype, &self.filters.required, &mut facts));
        let (population, cached) = self.scan_estimate.get_or_init(|| (input, estimate()));
        if *population == input {
            Arc::clone(cached)
        } else {
            estimate()
        }
    }

    pub(crate) fn needs_survivor_limit(&self) -> bool {
        !self.pinned_reader
            || self.positions.is_some()
            || self.first_cardinality.exact_rows().is_none()
            || !self.filters.required.is_empty()
    }

    pub fn empty() -> Self {
        Self {
            dtype: DType::Struct(StructFields::empty(), Nullability::NonNullable),
            first_cardinality: Cardinality::Estimate(1),
            session: crate::SESSION.clone(),
            filters: FilterConjuncts::default(),
            scan_estimate: OnceLock::new(),
            columns: vec![],
            reduction: None,
            is_remote: false,
            multi_file: false,
            revision: Vec::new(),
            pinned_reader: false,
            positions: None,
            extension_mode: None,
            unnest: None,
            topk_zone_order: None,
            top_n: None,
        }
    }

    /// Binds a scan of a table with schema `dtype`, adding its columns to `result`.
    pub fn from_dtype(
        dtype: DType,
        first_cardinality: Cardinality,
        session: VortexSession,
        is_remote: bool,
        result: &mut BindResultRef,
    ) -> VortexResult<Self> {
        let columns = extract_schema_from_dtype(&dtype)?;
        for column in &columns {
            result.add_result_column(&column.name, &column.logical_type);
        }
        Ok(Self {
            dtype,
            first_cardinality,
            session,
            filters: FilterConjuncts::default(),
            scan_estimate: OnceLock::new(),
            columns,
            reduction: None,
            is_remote,
            multi_file: false,
            revision: Vec::new(),
            pinned_reader: false,
            positions: None,
            extension_mode: None,
            unnest: None,
            topk_zone_order: None,
            top_n: None,
        })
    }
}

impl fmt::Debug for BindState {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataSourceBindData")
            .field("columns", &self.columns)
            .field(
                "filters",
                &self
                    .filters
                    .iter()
                    .map(|e| e.to_string())
                    .collect::<Vec<String>>(),
            )
            .field("unnest", &self.unnest)
            .field("grouped_agg", &self.grouped_agg())
            .finish()
    }
}

pub struct GlobalState {
    #[cfg(feature = "_extension")]
    pub projection: BoundExpression,
    pub filter: Filter,
    pub file_row_number_column_pos: Option<usize>,
    /// Query-wide DuckDB FileSystem + async-task I/O driver shared across every file in a V3 scan.
    pub native_io: Option<DuckDbIo>,
    /// The query's projection, filter and emit, compiled once per query in `init_global` and
    /// planned against each file through its format.
    pub base_request: Option<ScanRequest>,
    /// Configured DuckDB worker thread count for this query.
    pub max_threads: usize,
    // Following fields are used only in aggregate scans.
    #[cfg(feature = "_extension")]
    pub aggregate_schema: Option<DType>,
    pub aggregate_state: Mutex<AggregateState>,
    pub aggregates: Vec<ColumnAggregate>,
    #[cfg(feature = "_extension")]
    pub has_count_star: bool,
    pub row_count: AtomicU64,
}

#[derive(Default)]
pub struct AggregateState {
    pub active_threads: usize,
    pub output_row_written: bool,
    pub partials: Vec<Partials>,
    pub v3_accumulators: Option<AccumulatorSet>,
}
assert_impl_all!(GlobalState: Send, Sync);

/// field position, accumulator
pub type Partials = Vec<(usize, Box<dyn DynAccumulator>)>;

#[derive(Clone)]
pub enum ColumnAggregate {
    Real {
        projection_id: u64,
        aggregate: PushedAggregate,
    },
    CountStar,
}

pub fn optimize_and_bind(expr: Expression, dtype: &DType) -> VortexResult<BoundExpression> {
    expr.bind(dtype)?.optimize_recursive()
}

/// DuckDB costs ordinary table filters itself. Only the complex predicates
/// that were removed from its tree belong in the scan estimate.
pub(crate) fn cardinality(
    bind: &BindState,
    files: u64,
    facts: impl FnMut(scandal::plan::FieldOrdinal) -> ColumnFacts,
) -> Cardinality {
    let input = bind.first_cardinality.extrapolate(files);
    if bind.has_reduction() {
        // DuckDB sizes parallel partial aggregation from the input weight.
        return Cardinality::Estimate(input.rows().max(1));
    }
    let rows = bind.estimate(input, facts).cardinality();
    if bind.unnest.is_some() {
        // Parent selectivity is useful for planning but never bounds the
        // number of emitted elements. Element filters have a different domain.
        return Cardinality::Estimate(rows.rows().max(1));
    }
    rows
}

pub fn to_string(bind_data: &BindState, map: &mut DuckdbStringMapRef) {
    if !bind_data.filters.is_empty() {
        let mut filters = bind_data.filters.iter().map(|f| format!("{f}"));
        map.push("Filters", &filters.join("\n"));
    }
    if let Some(unnest) = &bind_data.unnest {
        map.push("Unnest", &unnest.list_col);
        if !unnest.element_filters.is_empty() {
            let ef = unnest
                .element_filters
                .iter()
                .map(|f| format!("{f}"))
                .join("\n");
            map.push("Unnest Element Filters", &ef);
        }
        if !unnest.post_filters.is_empty() {
            let pf = unnest
                .post_filters
                .iter()
                .map(|f| format!("{f}"))
                .join("\n");
            map.push("Unnest Post Filters", &pf);
        }
    }

    if let Some(grouped) = bind_data.grouped_agg() {
        let keys = grouped.keys.iter().map(|k| format!("{k}")).join(", ");
        map.push("Grouped Keys", &keys);
        if !grouped.measures.is_empty() {
            let measures = grouped
                .measures
                .iter()
                .map(|m| match m.expr() {
                    Some(expr) => format!("{}({expr})", m.kind_str()),
                    None => "count(*)".to_string(),
                })
                .join("\n");
            map.push("Grouped Measures", &measures);
        }
        return;
    }

    if !bind_data.aggregates().is_empty() {
        let aggregations = bind_data
            .aggregates()
            .iter()
            .map(|agg| match agg {
                ColumnAggregate::Real {
                    projection_id,
                    aggregate,
                } => {
                    let projection_id: usize = projection_id.as_();
                    let field = &bind_data.columns[projection_id];
                    match &field.projection_expr {
                        Some(expr) => format!("{aggregate}({expr})"),
                        None => format!("{aggregate}({})", field.name),
                    }
                }
                ColumnAggregate::CountStar => "count(*)".to_string(),
            })
            .join("\n");
        if !aggregations.is_empty() {
            map.push("Aggregations", &aggregations);
        }
        return;
    }

    if let Some(top) = &bind_data.top_n {
        map.push(
            "Top N",
            &format!("{} + {}, {} keys", top.limit, top.offset, top.keys.len()),
        );
    }
    if let Some((col, descending, nulls_first, _)) = &bind_data.topk_zone_order {
        let dir = if *descending { "DESC" } else { "ASC" };
        let nulls = if *nulls_first {
            "NULLS FIRST"
        } else {
            "NULLS LAST"
        };
        map.push("Zone Order", &format!("{col} {dir} {nulls}"));
    }
    let projections = bind_data
        .columns
        .iter()
        .filter_map(|field| {
            field
                .projection_expr
                .as_ref()
                .map(|expr| format!("{}: {expr}", field.name))
        })
        .join("\n");
    if !projections.is_empty() {
        map.push("SELECT projections", &projections);
    }
}
