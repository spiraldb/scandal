// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

mod aggregate;
mod extract;
mod filter;
mod grouped;
mod init;
mod reduction;
mod serde;
#[cfg(test)]
mod tests;
mod unnest;

pub use self::aggregate::pushdown_projection_aggregates;
pub use self::filter::pushdown_complex_filter;
pub use self::filter::pushdown_projection_expression;
pub use self::grouped::GroupedAggregatePushdown;
pub use self::grouped::GroupedMeasure;
pub(crate) use self::grouped::duckdb_type_matches;
pub use self::grouped::pushdown_grouped_aggregates;
pub(crate) use self::init::{bind_output, write_aggregates};
pub use self::serde::deserialize;
pub use self::serde::serialize;
pub(crate) use self::serde::{Ranking, SortKey};
pub use self::unnest::pushdown_unnest;
pub use self::unnest::pushdown_unnest_filter;
pub use self::unnest::set_unnest_projected_subfields;

use std::fmt;
use std::fmt::Formatter;
use std::sync::{Arc, OnceLock};

use itertools::Itertools;
use num_traits::AsPrimitive;
pub use scandal::operator::scan::Cardinality;
use scandal::operator::scan::{ColumnFacts, ScanEstimate};
use static_assertions::assert_impl_all;
use vortex::dtype::DType;
#[cfg(test)]
use vortex::dtype::Nullability;
#[cfg(test)]
use vortex::dtype::StructFields;
use vortex::error::VortexResult;
use vortex::expr::BoundExpression;
use vortex::expr::Expression;
use vortex::session::VortexSession;

use crate::convert::FilterConjuncts;
use crate::convert::PushedAggregate;
use crate::duckdb::BindResultRef;
use crate::duckdb::DuckdbStringMapRef;
use crate::projection::DuckdbField;
use crate::projection::extract_schema_from_dtype;

// Aggregate projection index for count(*). See cpp/rules/aggregate.cpp
pub const COUNT_STAR_PROJ_IDX: u64 = u64::MAX;
pub(crate) const COUNT_STAR_KIND: &str = "count_star";

#[derive(Clone, Debug)]
pub struct UnnestPushdown {
    pub list_col: String,
    pub zip_columns: Vec<usize>,
    pub storage_idx: usize,
    pub element_filters: Vec<Expression>,
    pub post_filters: Vec<Expression>,
    /// Paths observed by DuckDB after expansion. A missing column is observed whole.
    output_fields: Vec<serde::OutputField>,
}

#[derive(Clone)]
pub struct BindState {
    pub dtype: DType,
    pub input_cardinality: Cardinality,
    pub session: VortexSession,
    pub(crate) revision: Vec<u8>,
    pub filters: FilterConjuncts,
    scan_estimate: OnceLock<Arc<ScanEstimate>>,
    pub columns: Vec<DuckdbField>,
    reduction: Option<reduction::BoundReduction>,
    pub(crate) positions: Option<scandal::kernel::RowSet>,
    // Non-None iff `TryPushdownUnnest` rewrote a `LOGICAL_UNNEST` into this scan.
    pub unnest: Option<UnnestPushdown>,
    pub(crate) top_n: Option<Ranking>,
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
    // from DuckDB’s tree.
    pub(crate) fn estimate(
        &self,
        mut facts: impl FnMut(scandal::plan::FieldOrdinal) -> ColumnFacts,
    ) -> &ScanEstimate {
        self.scan_estimate.get_or_init(|| {
            Arc::new(self.input_cardinality.estimate(
                &self.dtype,
                &self.filters.required,
                &mut facts,
            ))
        })
    }

    pub(crate) fn needs_survivor_limit(&self) -> bool {
        self.positions.is_some()
            || self.input_cardinality.exact_rows().is_none()
            || !self.filters.required.is_empty()
    }

    #[cfg(test)]
    pub fn empty() -> Self {
        Self {
            dtype: DType::Struct(StructFields::empty(), Nullability::NonNullable),
            input_cardinality: Cardinality::Estimate(1),
            session: crate::SESSION.clone(),
            filters: FilterConjuncts::default(),
            scan_estimate: OnceLock::new(),
            columns: vec![],
            reduction: None,
            revision: Vec::new(),
            positions: None,
            unnest: None,
            top_n: None,
        }
    }

    /// Binds a scan of a table with schema `dtype`, adding its columns to `result`.
    pub fn from_dtype(
        dtype: DType,
        input_cardinality: Cardinality,
        session: VortexSession,
        result: &mut BindResultRef,
    ) -> VortexResult<Self> {
        let columns = extract_schema_from_dtype(&dtype)?;
        for column in &columns {
            result.add_result_column(&column.name, &column.logical_type);
        }
        Ok(Self {
            dtype,
            input_cardinality,
            session,
            filters: FilterConjuncts::default(),
            scan_estimate: OnceLock::new(),
            columns,
            reduction: None,
            revision: Vec::new(),
            positions: None,
            unnest: None,
            top_n: None,
        })
    }
}

impl fmt::Debug for BindState {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("BindState")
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
    facts: impl FnMut(scandal::plan::FieldOrdinal) -> ColumnFacts,
) -> Cardinality {
    if bind.has_reduction() {
        // DuckDB sizes parallel partial aggregation from the input weight.
        return Cardinality::Estimate(bind.input_cardinality.rows().max(1));
    }
    let rows = bind.estimate(facts).cardinality();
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
        let names = std::iter::once(unnest.list_col.as_str())
            .chain(
                unnest
                    .zip_columns
                    .iter()
                    .map(|&idx| bind_data.columns[idx].name.as_str()),
            )
            .collect::<Vec<_>>()
            .join(", ");
        map.push("Unnest", &names);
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

    if let Some(top) = &bind_data.top_n {
        map.push(
            "Top N",
            &format!("{} + {}, {} keys", top.limit, top.offset, top.keys.len()),
        );
    }
    if let Some(grouped) = bind_data.grouped_agg() {
        let keys = grouped.keys.iter().map(|k| format!("{k}")).join(", ");
        map.push("Grouped Keys", &keys);
        if let Some(test) = &grouped.having {
            map.push("Group Having", &test.to_string());
        }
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
