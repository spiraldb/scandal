// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::fmt::Formatter;
use std::fmt::{self};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use itertools::Itertools;
use num_traits::AsPrimitive;
use parking_lot::Mutex;
use prost::Message;
use scandal::ScanSessionExt;
use scandal::format::ZoneRankingHint;
use scandal::io::IoScheduler;
pub use scandal::operator::scan::Cardinality;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{AccumulatorSet, ColumnFacts};
use scandal::plan::AggRequest;
use scandal::plan::BoundFieldExt;
use scandal::plan::Emit;
use scandal::plan::IntegerSum;
use scandal::plan::SumWidth;
use scandal::plan::UnnestNullHandling;
use scandal::plan::UnnestSpec;
use static_assertions::assert_impl_all;
use tracing::debug;
use vortex::aggregate_fn::AggregateFnVTableExt;
use vortex::aggregate_fn::DynAccumulator;
use vortex::aggregate_fn::NumericalAggregateOpts;
use vortex::aggregate_fn::combined::Combined;
use vortex::aggregate_fn::combined::PairOptions;
use vortex::aggregate_fn::fns::count::Count;
use vortex::aggregate_fn::fns::max::Max;
use vortex::aggregate_fn::fns::mean::Mean;
use vortex::aggregate_fn::fns::min::Min;
use vortex::aggregate_fn::fns::sum_v2::SumV2;
use vortex::array::ArrayRef;
use vortex::array::Canonical;
use vortex::array::ExecutionCtx;
use vortex::array::arrays::Struct;
use vortex::array::arrays::StructArray;
use vortex::dtype::DType;
#[cfg(feature = "_extension")]
use vortex::dtype::Field;
use vortex::dtype::FieldPath;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::dtype::StructFields;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_ensure;
use vortex::error::vortex_err;
use vortex::expr::BoundExpression;
use vortex::expr::Expression;
use vortex::expr::and_collect;
#[cfg(feature = "_extension")]
use vortex::expr::col;
use vortex::expr::get_item;
use vortex::expr::lit;
use vortex::expr::pack;
use vortex::expr::proto::ExprSerializeProtoExt;
use vortex::expr::root;
#[cfg(feature = "_extension")]
use vortex::expr::transform::replace;
use vortex::functions::dynamic::DynamicComparison;
use vortex::proto::dtype as dtype_pb;
use vortex::proto::expr as expr_pb;
use vortex::scalar::Scalar;
use vortex::scalar_fn::builtin::operators::CompareOperator;
#[cfg(feature = "_extension")]
use vortex::scan::analysis::referenced_field_paths;
use vortex_utils::aliases::hash_map::HashMap;

use crate::convert::FilterConjuncts;
use crate::convert::PushedAggregate;
use crate::convert::integer_mean::IntegerMean;
use crate::convert::try_from_bound_expression;
use crate::convert::try_from_grouped_expression;
use crate::convert::try_from_projection_aggregate;
use crate::convert::try_from_projection_expression;
use crate::convert::try_from_table_filter;
use crate::cpp::DUCKDB_TYPE;
use crate::duckdb::AggregateExpression;
use crate::duckdb::AggregatePushdownInputRef;
use crate::duckdb::BindResultRef;
use crate::duckdb::DataChunkRef;
use crate::duckdb::DuckdbStringMapRef;
use crate::duckdb::ExpressionRef;
use crate::duckdb::LogicalType;
use crate::duckdb::LogicalTypeRef;
use crate::duckdb::TableFilterSetRef;
use crate::duckdb::TableInitInput;
use crate::duckdb::Value;
use crate::native_io::DuckDbFileSystem;
use crate::native_io::DuckDbIo;
use crate::projection::DuckdbField;
use crate::projection::Filter;
use crate::projection::Projection;
use crate::projection::ProjectionInput;
use crate::projection::extract_schema_from_dtype;
use crate::scan_v3::default_io_limits;
use crate::scan_v3::default_segment_budget;
use vortex::session::VortexSession;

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

// Aggregate projection index for count(*). See cpp/aggregate_fn_pushdown.cpp
pub const COUNT_STAR_PROJ_IDX: u64 = u64::MAX;

#[derive(Clone, Debug)]
pub struct UnnestPushdown {
    pub list_col: String,
    pub storage_idx: usize,
    pub element_filters: Vec<Expression>,
    pub post_filters: Vec<Expression>,
    pub projected_subfields: Option<Vec<String>>,
}

#[derive(Clone, Debug)]
pub struct GroupedAggregatePushdown {
    /// Key expressions emitted as `k0..k(K-1)`.
    pub keys: Vec<Expression>,
    /// Measures emitted as `a0..a(M-1)` after the keys.
    pub measures: Vec<GroupedMeasure>,
}

#[derive(Clone, Debug)]
pub enum GroupedMeasure {
    CountStar,
    Count(Expression),
    Min(Expression),
    Max(Expression),
    /// Emits Vortex `SumV2` partial struct `{sum, is_overflow, is_empty}`.
    Sum(Expression),
    /// Emits Vortex `Mean` partial struct `{sum, count}`.
    Mean(Expression),
    /// Emits Vortex `IntegerSum(SumWidth::Wide)` (`Decimal(39, 0)`, narrowed to
    /// `Decimal(38, 0)` on export) for overflow-free `AVG(BIGINT)`.
    WideSum(Expression),
}

impl GroupedMeasure {
    fn kind_str(&self) -> &'static str {
        match self {
            Self::CountStar => COUNT_STAR_KIND,
            Self::Count(_) => "count",
            Self::Min(_) => "min",
            Self::Max(_) => "max",
            Self::Sum(_) => "sum",
            Self::Mean(_) => "mean",
            Self::WideSum(_) => "wide_sum",
        }
    }

    fn expr(&self) -> Option<&Expression> {
        match self {
            Self::CountStar => None,
            Self::Count(e)
            | Self::Min(e)
            | Self::Max(e)
            | Self::Sum(e)
            | Self::Mean(e)
            | Self::WideSum(e) => Some(e),
        }
    }

    fn to_agg_request(&self, scope: &DType) -> VortexResult<AggRequest> {
        let Some(expr) = self.expr() else {
            return Ok(AggRequest::row_count());
        };
        let bound = optimize_and_bind(expr.clone(), scope)?;
        let opts = if bound.dtype().is_float() {
            NumericalAggregateOpts::include_nans()
        } else {
            NumericalAggregateOpts::default()
        };
        let func = match self {
            Self::CountStar => unreachable!(),
            Self::Count(_) => Count.bind(opts),
            Self::Min(_) => Min.bind(opts),
            Self::Max(_) => Max.bind(opts),
            Self::Sum(_) => SumV2.bind(opts),
            Self::Mean(_) => Mean::combined().bind(PairOptions(opts, opts)),
            Self::WideSum(_) => IntegerSum.bind(SumWidth::Wide),
        };
        Ok(AggRequest::expr(bound, func))
    }
}

#[derive(Clone)]
pub struct BindState {
    pub dtype: DType,
    pub first_cardinality: Cardinality,
    pub session: VortexSession,
    pub filters: FilterConjuncts,
    pub columns: Vec<DuckdbField>,
    // Non-empty iff this scan is scalar aggregate
    pub aggregates: Vec<ColumnAggregate>,
    // Non-None iff this scan emits streaming partial grouped aggregates / DISTINCT.
    pub grouped_agg: Option<GroupedAggregatePushdown>,
    // Whether the bound scan targets remote object storage / HTTP URLs.
    pub is_remote: bool,
    // Whether the bound scan spans multiple files (first-file cardinality is then an estimate).
    pub multi_file: bool,
    // Optional extension-owned executor choice, preserved across bind copies and replay.
    pub extension_mode: Option<u32>,
    // Non-None iff `TryPushdownUnnest` (`v3+opt`) rewrote a `LOGICAL_UNNEST` into this scan.
    pub unnest: Option<UnnestPushdown>,
}
assert_impl_all!(BindState: Send, Clone);

impl BindState {
    pub fn empty() -> Self {
        Self {
            dtype: DType::Struct(StructFields::empty(), Nullability::NonNullable),
            first_cardinality: Cardinality::Estimate(1),
            session: crate::SESSION.clone(),
            filters: FilterConjuncts::default(),
            columns: vec![],
            aggregates: vec![],
            grouped_agg: None,
            is_remote: false,
            multi_file: false,
            extension_mode: None,
            unnest: None,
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
            columns,
            aggregates: vec![],
            grouped_agg: None,
            is_remote,
            multi_file: false,
            extension_mode: None,
            unnest: None,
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
            .field("grouped_agg", &self.grouped_agg)
            .finish()
    }
}

const COUNT_STAR_KIND: &str = "count_star";
#[derive(Clone, PartialEq, prost::Message)]
struct SerializedBindState {
    // Tag 1 retired. The serialized predicates identify scan-owned filters.
    #[prost(message, repeated, tag = "2")]
    filters: Vec<expr_pb::Expr>,
    #[prost(uint64, repeated, tag = "3")]
    aggregate_projection_ids: Vec<u64>,
    #[prost(string, repeated, tag = "4")]
    aggregate_kinds: Vec<String>,
    #[prost(uint64, repeated, tag = "5")]
    projection_columns: Vec<u64>,
    #[prost(message, repeated, tag = "6")]
    projection_exprs: Vec<expr_pb::Expr>,
    #[prost(string, optional, tag = "7")]
    unnest_list_col: Option<String>,
    #[prost(uint64, tag = "8")]
    unnest_storage_idx: u64,
    #[prost(message, repeated, tag = "9")]
    unnest_element_filters: Vec<expr_pb::Expr>,
    #[prost(message, repeated, tag = "10")]
    unnest_post_filters: Vec<expr_pb::Expr>,
    #[prost(bool, tag = "11")]
    has_unnest_projected_subfields: bool,
    #[prost(string, repeated, tag = "12")]
    unnest_projected_subfields: Vec<String>,
    #[prost(uint32, optional, tag = "13")]
    extension_mode: Option<u32>,
    // Aggregate inputs are physical column ordinals. DuckDB restores the saved
    // result types even when a newly bound file has a different schema.
    #[prost(message, optional, tag = "14")]
    aggregate_schema: Option<dtype_pb::DType>,
    #[prost(message, repeated, tag = "15")]
    advisory_filters: Vec<expr_pb::Expr>,
    #[prost(message, repeated, tag = "16")]
    grouped_keys: Vec<expr_pb::Expr>,
    #[prost(string, repeated, tag = "17")]
    grouped_measure_kinds: Vec<String>,
    #[prost(message, repeated, tag = "18")]
    grouped_measure_exprs: Vec<expr_pb::Expr>,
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

/// Called by every thread when all work is done. May be called multiple times
/// by same thread. Caller (us) must synchronize to ensure the final chunk
/// population happens only once. Returns true if any data was appended to
/// "chunk".
pub fn finalize_scan(global: &GlobalState, chunk: &mut DataChunkRef) -> VortexResult<bool> {
    if global.aggregates.is_empty() {
        return Ok(false);
    }
    let mut state = global.aggregate_state.lock();
    if state.active_threads != 0 || state.output_row_written {
        return Ok(false);
    }
    state.output_row_written = true;

    if let Some(mut v3_agg) = state.v3_accumulators.take() {
        let scalars = v3_agg.finish()?;
        for (idx, (aggregate, scalar)) in global.aggregates.iter().zip(scalars).enumerate() {
            let value = match aggregate {
                ColumnAggregate::CountStar => {
                    let count = scalar
                        .as_primitive_opt()
                        .and_then(|p| p.as_::<u64>())
                        .unwrap_or(0) as i64;
                    Value::from(count)
                }
                ColumnAggregate::Real { .. } => {
                    let expected = chunk.get_vector_mut(idx).logical_type();
                    aggregate_output_value(scalar, &expected)?
                }
            };
            chunk.get_vector_mut(idx).reference_value(&value);
        }
        chunk.set_len(1);
        return Ok(true);
    }

    let (base, rest) = state
        .partials
        .split_first_mut()
        .vortex_expect("no local state");
    for other in rest.iter_mut() {
        for ((_, acc), (_, part)) in base.iter_mut().zip(other.iter_mut()) {
            acc.merge_from(part.as_mut())?;
        }
    }

    let row_count = global.row_count.load(Ordering::Acquire) as i64;
    let mut accum_iter = base.iter_mut();
    for (idx, aggregate) in global.aggregates.iter().enumerate() {
        let value = match aggregate {
            ColumnAggregate::Real { .. } => {
                let (_, accum) = accum_iter.next().vortex_expect("no partial for aggregate");
                let expected = chunk.get_vector_mut(idx).logical_type();
                aggregate_output_value(accum.finish()?, &expected)?
            }
            ColumnAggregate::CountStar => Value::from(row_count),
        };
        chunk.get_vector_mut(idx).reference_value(&value);
    }
    chunk.set_len(1);
    Ok(true)
}

fn build_unnest_elem_projection_expr(
    unnest: &UnnestPushdown,
    elem_dtype: &DType,
) -> Option<Expression> {
    let projected = unnest.projected_subfields.as_ref()?;
    let struct_fields = elem_dtype.as_struct_fields_opt()?;
    if projected.len() >= struct_fields.nfields()
        && struct_fields.names().iter().all(|fname| {
            projected
                .iter()
                .any(|u| u.eq_ignore_ascii_case(fname.as_ref()))
        })
    {
        return None;
    }
    let list_col_expr = get_item(unnest.list_col.as_str(), root());
    let mut packed_fields = Vec::with_capacity(struct_fields.nfields());
    for (fname, fdtype) in struct_fields.names().iter().zip(struct_fields.fields()) {
        let is_used = projected
            .iter()
            .any(|u| u.eq_ignore_ascii_case(fname.as_ref()));
        let expr = if is_used {
            get_item(fname.clone(), list_col_expr.clone())
        } else {
            lit(Scalar::null(fdtype.as_nullable()))
        };
        packed_fields.push((fname.clone(), expr));
    }
    Some(pack(packed_fields, elem_dtype.nullability()))
}

pub fn init_scan(
    init_input: &TableInitInput,
    use_scandal: bool,
    reader: Option<Arc<dyn crate::ObjectReader>>,
) -> VortexResult<GlobalState> {
    // DuckDB's MultiFileReader expects a slot for each filter-only column.
    init_scan_with_projection(
        init_input,
        use_scandal,
        reader,
        init_input.column_ids(),
        init_input.projection_ids(),
    )
}

pub(crate) fn init_scan_with_projection(
    init_input: &TableInitInput,
    use_scandal: bool,
    reader: Option<Arc<dyn crate::ObjectReader>>,
    output_columns: &[u64],
    projection_ids: &[u64],
) -> VortexResult<GlobalState> {
    let bind_data = init_input.bind_data();

    if !use_scandal {
        build_partials(&bind_data.aggregates, &bind_data.columns, &bind_data.dtype)?;
    }
    #[cfg(feature = "_extension")]
    let has_count_star = bind_data
        .aggregates
        .iter()
        .any(|a| matches!(a, ColumnAggregate::CountStar));

    let column_ids = init_input.column_ids();

    let unnest_resolved = match bind_data.unnest.as_ref() {
        Some(unnest) => {
            let list_path = FieldPath::from_name(unnest.list_col.as_str());
            let elem_dtype = UnnestSpec::elem_dtype(&bind_data.dtype, &list_path)?;
            let virtual_dtype = UnnestSpec::virtual_row_dtype(
                &bind_data.dtype,
                &list_path,
                UnnestNullHandling::Drop,
            )?;
            let mut cols_override = None;
            if let Some(elem_proj_expr) = build_unnest_elem_projection_expr(unnest, &elem_dtype)
                && unnest.storage_idx < bind_data.columns.len()
            {
                let mut cloned = bind_data.columns.clone();
                cloned[unnest.storage_idx].projection_expr = Some(elem_proj_expr);
                cols_override = Some(cloned);
            }
            Some((unnest, list_path, elem_dtype, virtual_dtype, cols_override))
        }
        None => None,
    };

    let proj_columns = unnest_resolved
        .as_ref()
        .and_then(|(_, _, _, _, cols)| cols.as_deref())
        .unwrap_or(&bind_data.columns);

    let Projection {
        projection,
        file_row_number_column_pos,
    } = if bind_data.aggregates.is_empty() && bind_data.grouped_agg.is_none() {
        let input = ProjectionInput {
            column_ids: output_columns,
            projection_ids,
            column_fields: proj_columns,
        };
        Projection::new(input)
    } else if bind_data.grouped_agg.is_some() {
        Projection {
            projection: root(),
            file_row_number_column_pos: None,
        }
    } else {
        Projection::new_aggregate(&bind_data.aggregates, &bind_data.columns)
    };

    let unnest_filter_col = unnest_resolved
        .as_ref()
        .map(|(unnest, _, elem_dtype, _, _)| (unnest.storage_idx, elem_dtype));
    // Rewritten aggregate/grouped GETs already absorbed all table filters into
    // `bind_data.filters.required` and reindexed `column_ids` to aggregate output slots,
    // so never re-interpret post-rewrite table/dynamic filters against physical columns.
    let raw_table_filters = (bind_data.aggregates.is_empty() && bind_data.grouped_agg.is_none())
        .then(|| init_input.table_filter_set())
        .flatten();
    let (filter, dynamic_elem_filters, advisory) = Filter::new_with_unnest(
        raw_table_filters,
        column_ids,
        &bind_data.columns,
        &bind_data.filters,
        use_scandal
            && unnest_resolved.is_none()
            && bind_data.aggregates.is_empty()
            && bind_data.grouped_agg.is_none(),
        &bind_data.dtype,
        unnest_filter_col,
    )?;
    debug!(
        %projection,
        filter = filter.filter
            .as_ref()
            .map_or_else(|| "true".to_string(), |f| f.to_string()),
        row_selection = ?filter.row_selection,
        row_range = ?filter.row_range,
        "table function scan input"
    );

    let projection = if let Some((_, _, _, virtual_dtype, _)) = &unnest_resolved {
        optimize_and_bind(projection, virtual_dtype)?
    } else {
        optimize_and_bind(projection, &bind_data.dtype)?
    };
    let max_threads = init_input.max_threads();
    let native_io = use_scandal.then(|| {
        // SAFETY: the client context outlives the query's global state, and DuckDB runs or
        // destroys every async task of the query before it ends.
        let reader = reader.unwrap_or_else(|| {
            Arc::new(unsafe {
                DuckDbFileSystem::new(init_input.client_context(), bind_data.session.clone())
            })
        });
        let budget = bind_data
            .session
            .scan_budget()
            .unwrap_or_else(|| default_segment_budget(max_threads));
        let limits = bind_data
            .session
            .scan_io_limits()
            .unwrap_or_else(|| default_io_limits(bind_data.is_remote));
        DuckDbIo::new(Arc::new(IoScheduler::new(limits, Some(budget))), reader)
    });
    let base_request = if use_scandal {
        if let Some((unnest, list_path, elem_dtype, virtual_dtype, _)) = unnest_resolved {
            let elem_filter = and_collect(
                unnest
                    .element_filters
                    .iter()
                    .cloned()
                    .chain(dynamic_elem_filters),
            )
            .map(|expr| optimize_and_bind(expr, &elem_dtype))
            .transpose()?;
            let post_filter = and_collect(unnest.post_filters.clone())
                .map(|expr| optimize_and_bind(expr, &virtual_dtype))
                .transpose()?;
            let spec = UnnestSpec::new(list_path, projection.clone())
                .with_null_handling(UnnestNullHandling::Drop)
                .with_element_filter(elem_filter)
                .with_post_filter(post_filter);
            Some(ScanRequest::new_with_session(
                filter.filter.clone(),
                Emit::unnest(spec),
                &bind_data.session,
            ))
        } else if let Some(grouped) = bind_data.grouped_agg.as_ref() {
            let keys = grouped
                .keys
                .iter()
                .cloned()
                .map(|expr| optimize_and_bind(expr, &bind_data.dtype))
                .collect::<VortexResult<Vec<_>>>()?;
            let measures = grouped
                .measures
                .iter()
                .map(|m| m.to_agg_request(&bind_data.dtype))
                .collect::<VortexResult<Vec<_>>>()?;
            Some(
                ScanRequest::new_with_session(
                    filter.filter.clone(),
                    Emit::grouped_aggregate(keys, measures)?,
                    &bind_data.session,
                )
                .with_reorderable_aggregates(|request| {
                    request.is_floating_sum() || request.input_dtype().is_signed_int()
                }),
            )
        } else if bind_data.aggregates.is_empty() {
            // A tightening upper bound benefits from visiting low values
            // first, and conversely for a lower bound. This is advisory:
            // DuckDB owns the comparison (including ties) and final order.
            let zone_order = advisory.as_ref().and_then(|expr| {
                let descending = match expr.as_opt::<DynamicComparison>()?.operator() {
                    CompareOperator::Lt | CompareOperator::Lte => false,
                    CompareOperator::Gt | CompareOperator::Gte => true,
                    _ => return None,
                };
                Some(ZoneRankingHint {
                    column: expr.child(0).physical_field(&bind_data.dtype)?,
                    descending,
                    nulls_first: false,
                })
            });
            let mut request = ScanRequest::new_with_advisory_filter(
                filter.filter.clone(),
                advisory,
                Emit::Project(projection.clone()),
                &bind_data.session,
            );
            request.hints.zone_order = zone_order;
            Some(request)
        } else {
            let mut agg_reqs = Vec::with_capacity(bind_data.aggregates.len());
            for spec in &bind_data.aggregates {
                match spec {
                    ColumnAggregate::CountStar => agg_reqs.push(AggRequest::row_count()),
                    ColumnAggregate::Real {
                        projection_id,
                        aggregate,
                    } => {
                        let column: usize = projection_id.as_();
                        let field = &bind_data.columns[column];
                        let bound = optimize_and_bind(field.expression(), &bind_data.dtype)?;
                        let func = aggregate.to_vortex_fn(bound.dtype());
                        agg_reqs.push(AggRequest::expr(bound, func));
                    }
                }
            }
            let request = ScanRequest::new_with_session(
                filter.filter.clone(),
                Emit::scalar_aggregate(agg_reqs),
                &bind_data.session,
            )
            .with_reorderable_aggregates(|request| {
                request.is_floating_sum() || request.func().is::<Combined<IntegerMean>>()
            });
            Some(request)
        }
    } else {
        None
    };
    let mut aggregate_state = AggregateState::default();
    if let Some(request) = &base_request
        && request.emit().is_scalar_aggregate()
    {
        aggregate_state.v3_accumulators = Some(AccumulatorSet::new(request.emit().aggregates()));
    }
    Ok(GlobalState {
        #[cfg(feature = "_extension")]
        projection,
        filter,
        aggregates: bind_data.aggregates.clone(),
        #[cfg(feature = "_extension")]
        has_count_star,
        #[cfg(feature = "_extension")]
        aggregate_schema: (!bind_data.aggregates.is_empty()).then(|| bind_data.dtype.clone()),
        aggregate_state: Mutex::new(aggregate_state),
        row_count: AtomicU64::new(0),
        file_row_number_column_pos,
        native_io,
        base_request,
        max_threads,
    })
}

/// Dtype over which we accumulate
fn aggregate_input_dtype(field: &DuckdbField, scope: &DType) -> VortexResult<DType> {
    match &field.projection_expr {
        None => Ok(field.dtype.clone()),
        Some(expr) => expr.return_dtype(scope),
    }
}

pub fn build_partials(
    aggregates: &[ColumnAggregate],
    fields: &[DuckdbField],
    scope: &DType,
) -> VortexResult<Vec<(usize, Box<dyn DynAccumulator>)>> {
    let mut seen: HashMap<u64, usize> = HashMap::with_capacity(aggregates.len());
    let mut partials = Vec::with_capacity(aggregates.len());
    for spec in aggregates {
        let ColumnAggregate::Real {
            projection_id,
            aggregate,
        } = spec
        else {
            continue;
        };
        let next = seen.len();
        let field_pos = *seen.entry(*projection_id).or_insert(next);
        let column: usize = projection_id.as_();
        let dtype = aggregate_input_dtype(&fields[column], scope)?;
        let func = aggregate.to_vortex_fn(&dtype);
        partials.push((field_pos, func.accumulator(&dtype)?));
    }
    Ok(partials)
}

pub fn optimize_and_bind(expr: Expression, dtype: &DType) -> VortexResult<BoundExpression> {
    expr.bind(dtype)?.optimize_recursive()
}

pub fn convert_result(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<StructArray> {
    // By the time we got here, array is fully optimized, don't call
    // optimize_recursive or similar functions here.
    Ok(if let Some(array) = array.as_opt::<Struct>() {
        array.into_owned()
    } else {
        array.execute::<Canonical>(ctx)?.into_struct()
    })
}

fn aggregate_output_value(scalar: Scalar, expected: &LogicalTypeRef) -> VortexResult<Value> {
    let integer = |scalar: &Scalar| -> VortexResult<Option<i128>> {
        if scalar.dtype().is_decimal() {
            return IntegerSum::wide_value(scalar);
        }
        let primitive = scalar.as_primitive();
        Ok(match primitive.ptype() {
            PType::I64 => primitive.typed_value::<i64>().map(i128::from),
            PType::U64 => primitive.typed_value::<u64>().map(i128::from),
            other => {
                vortex_bail!("expected {expected:?} output type, got {other}")
            }
        })
    };
    match expected.as_type_id() {
        DUCKDB_TYPE::DUCKDB_TYPE_HUGEINT => Ok(match integer(&scalar)? {
            Some(value) => Value::new_hugeint(value),
            None => Value::null(expected),
        }),
        DUCKDB_TYPE::DUCKDB_TYPE_BIGINT if scalar.dtype().is_unsigned_int() => {
            Ok(match integer(&scalar)? {
                Some(value) => Value::from(i64::try_from(value)?),
                None => Value::null(expected),
            })
        }
        _ => Value::try_from(scalar),
    }
}

pub fn pushdown_complex_filter(
    bind_data: &mut BindState,
    expr: &ExpressionRef,
) -> VortexResult<bool> {
    let mut filters = FilterConjuncts::default();
    if !filters.collect_bound_filter(expr, None, None, Some(&bind_data.columns))? {
        return Ok(false);
    }
    // Commit only after every conjunct binds. DuckDB retains the whole
    // expression if any part of the pushdown fails.
    for term in filters.iter() {
        if let Err(error) = term.return_dtype(&bind_data.dtype) {
            debug!(%expr, %error, "leaving filter to DuckDB");
            return Ok(false);
        }
    }
    debug!(%expr, "pushed down expression");
    bind_data.filters.required.extend(filters.required);
    bind_data.filters.advisory.extend(filters.advisory);
    Ok(true)
}

pub fn pushdown_projection_expression(
    bind_data: &mut BindState,
    expr: &ExpressionRef,
    projection_id: usize,
) -> VortexResult<bool> {
    // DuckDB may push expression over virtual columns that are absent from
    // schema
    let Some(field) = bind_data.columns.get(projection_id) else {
        return Ok(false);
    };
    debug!(%expr, %projection_id, col_name=field.name, "pushing down projection expression");
    match try_from_projection_expression(expr, field)? {
        None => {
            debug!(%expr, "failed to push down expression");
            Ok(false)
        }
        Some(vx_expr) => {
            debug!(%expr, "pushed down expression");
            let Ok(out_dtype) = vx_expr.return_dtype(&bind_data.dtype) else {
                return Ok(false);
            };
            let field = &mut bind_data.columns[projection_id];
            field.logical_type = expr.return_type().to_owned();
            field.dtype = out_dtype;
            field.projection_expr = Some(vx_expr);
            Ok(true)
        }
    }
}

fn can_push_projection_aggregate(
    aggregate: &PushedAggregate,
    bind_data: &BindState,
    projection_id: u64,
    output: Option<&LogicalTypeRef>,
) -> bool {
    let projection_id_usize: usize = projection_id.as_();
    // DuckDB may aggregate over columns that are absent from schema
    let Some(field) = bind_data.columns.get(projection_id_usize) else {
        return false;
    };
    let Ok(dtype) = aggregate_input_dtype(field, &bind_data.dtype) else {
        return false;
    };

    // duckdb's min() returns nan only when every value is nan.
    // vortex's min() either ignores or counts nans.
    // See slt/duckdb/nan_aggregates.slt.
    if *aggregate == PushedAggregate::Min && dtype.is_float() {
        return false;
    }

    // Match the bound DuckDB overload. Leave unsigned casts, decimal
    // overflow and temporal averages to DuckDB.
    if matches!(aggregate, PushedAggregate::Sum | PushedAggregate::Mean) {
        let expected = match aggregate {
            PushedAggregate::Sum if dtype.is_signed_int() || dtype.is_boolean() => {
                DUCKDB_TYPE::DUCKDB_TYPE_HUGEINT
            }
            PushedAggregate::Mean if dtype.is_signed_int() => DUCKDB_TYPE::DUCKDB_TYPE_DOUBLE,
            _ if dtype.is_float() => DUCKDB_TYPE::DUCKDB_TYPE_DOUBLE,
            _ => return false,
        };
        if output.is_some_and(|ty| ty.as_type_id() != expected) {
            return false;
        }
    }

    // vortex doesn't have list comparison
    if matches!(aggregate, PushedAggregate::Min | PushedAggregate::Max)
        && matches!(dtype, DType::List(..) | DType::FixedSizeList(..))
    {
        return false;
    }

    if matches!(
        aggregate,
        PushedAggregate::Min | PushedAggregate::Max | PushedAggregate::AnyValue
    ) && !crate::convert::supports_scalar_export(&dtype)
    {
        return false;
    }

    let func = aggregate.to_vortex_fn(&dtype);
    func.return_dtype(&dtype).is_some() && func.state_dtype(&dtype).is_some()
}

/// Turn a scan into an aggregate scan. Input is N aggregations, possibly over
/// same columns. If we return true, optimized pass expands output to N columns,
/// e.g. min(x), max(x) turns into min(x0), max(x1), 2 columns in output.
pub fn pushdown_projection_aggregates(
    bind_data: &mut BindState,
    input: &AggregatePushdownInputRef,
) -> VortexResult<bool> {
    if bind_data.unnest.is_some()
        || !bind_data.aggregates.is_empty()
        || bind_data.grouped_agg.is_some()
    {
        return Ok(false);
    }
    let len = input.len();
    let mut aggregates = Vec::with_capacity(len);
    let mut has_non_count_star = false;

    debug!(%len, "pushing down projection aggregates");
    for i in 0..len {
        let expression = input.get(i);
        let Some(aggregate) = try_push_projection_aggregate(bind_data, expression, i)? else {
            return Ok(false);
        };
        has_non_count_star |= matches!(aggregate, ColumnAggregate::Real { .. });
        aggregates.push(aggregate);
    }
    // Single-file scans without a snapshot count (e.g. a remote file with a weak
    // ETag) keep DuckDB's ungrouped count to avoid re-opening for aggregate pushdown.
    // Multi-file scans always bind with an estimated first-file count, yet pushdown
    // answers COUNT(*) in one chunk from cached footers across all files.
    if !has_non_count_star
        && bind_data.first_cardinality.exact_rows().is_none()
        && !bind_data.multi_file
    {
        return Ok(false);
    }
    // TryReplaceAggregate clears table filters, so Vortex evaluates them
    let Some(filters) = aggregate_table_filters(bind_data, input) else {
        return Ok(false);
    };
    bind_data.filters.required.extend(filters);
    bind_data.aggregates = aggregates;
    Ok(true)
}

// None if a filter is on a column absent from the files or doesn't convert
fn aggregate_table_filters(
    bind_data: &BindState,
    input: &AggregatePushdownInputRef,
) -> Option<Vec<Expression>> {
    convert_table_filters(bind_data, input.table_filters(), |scan_index| {
        input.column_id(scan_index).as_()
    })
}

fn convert_table_filters(
    bind_data: &BindState,
    table_filters: &TableFilterSetRef,
    column_id_at: impl Fn(u64) -> usize,
) -> Option<Vec<Expression>> {
    let mut filters = Vec::new();
    for (scan_index, filter) in table_filters {
        let column_id = column_id_at(scan_index);
        let field = bind_data.columns.get(column_id)?;
        let column = field.expression();
        let expr = try_from_table_filter(filter, &column, &bind_data.dtype)
            .ok()
            .flatten()?;
        filters.push(expr);
    }
    Some(filters)
}

/// Returns true when DuckDB's logical type matches the physical type Scandal emits for `vortex_ty`.
/// Guards against DuckDB's `compressed_materialization` narrowing integer/string columns before
/// our optimizer extension runs (e.g. `INTEGER` -> `TINYINT` or `VARCHAR` -> `UBIGINT`).
fn duckdb_type_matches(duckdb_ty: &LogicalTypeRef, vortex_ty: &DType) -> bool {
    let Ok(expected) = LogicalType::try_from(vortex_ty) else {
        return false;
    };
    if duckdb_ty.as_type_id() != expected.as_type_id() {
        return false;
    }
    if let DType::Decimal(dec, _) = vortex_ty {
        let (width, scale) = duckdb_ty.as_decimal();
        return width == dec.precision() && scale as i8 == dec.scale();
    }
    true
}

/// Configures a scan to emit streaming partial grouped aggregates / DISTINCT batches
/// `[k0..k(K-1), a0..a(M-1)]` via `Emit::grouped_aggregate`.
pub fn pushdown_grouped_aggregates(
    bind_data: &mut BindState,
    key_exprs: &[&ExpressionRef],
    measures_in: &[(&str, Option<&ExpressionRef>)],
    table_filters: &TableFilterSetRef,
    column_ids: &[u64],
) -> VortexResult<bool> {
    if bind_data.unnest.is_some()
        || !bind_data.aggregates.is_empty()
        || bind_data.grouped_agg.is_some()
        || key_exprs.is_empty()
    {
        return Ok(false);
    }

    let mut keys = Vec::with_capacity(key_exprs.len());
    for expr in key_exprs {
        let Some(vx_expr) = try_from_grouped_expression(expr, &bind_data.columns)? else {
            debug!(%expr, "grouped aggregate key failed to convert");
            return Ok(false);
        };
        let Ok(dtype) = vx_expr.return_dtype(&bind_data.dtype) else {
            debug!(%expr, "grouped aggregate key failed to bind");
            return Ok(false);
        };
        if !crate::convert::supports_scalar_export(&dtype)
            || !duckdb_type_matches(expr.return_type(), &dtype)
        {
            return Ok(false);
        }
        keys.push(vx_expr);
    }

    let mut measures = Vec::with_capacity(measures_in.len());
    for &(kind, expr_opt) in measures_in {
        if kind == COUNT_STAR_KIND {
            measures.push(GroupedMeasure::CountStar);
            continue;
        }
        let Some(expr) = expr_opt else {
            return Ok(false);
        };
        let Some(vx_expr) = try_from_grouped_expression(expr, &bind_data.columns)? else {
            debug!(%expr, %kind, "grouped aggregate measure failed to convert");
            return Ok(false);
        };
        let Ok(dtype) = vx_expr.return_dtype(&bind_data.dtype) else {
            debug!(%expr, %kind, "grouped aggregate measure failed to bind");
            return Ok(false);
        };
        if !duckdb_type_matches(expr.return_type(), &dtype) {
            return Ok(false);
        }
        let measure = match kind {
            "count" => GroupedMeasure::Count(vx_expr),
            "min" => {
                if dtype.is_float()
                    || matches!(dtype, DType::List(..) | DType::FixedSizeList(..))
                    || !crate::convert::supports_scalar_export(&dtype)
                {
                    return Ok(false);
                }
                GroupedMeasure::Min(vx_expr)
            }
            "max" => {
                if matches!(dtype, DType::List(..) | DType::FixedSizeList(..))
                    || !crate::convert::supports_scalar_export(&dtype)
                {
                    return Ok(false);
                }
                GroupedMeasure::Max(vx_expr)
            }
            // SumV2 emits {sum, is_overflow, is_empty}; restrict to widths that
            // cannot overflow i64 within a single batch (plus f32/f64), and skip
            // multi-key group-bys where Scandal falls back to singleton partials.
            "sum" => {
                if keys.len() > 1
                    || !matches!(
                        dtype,
                        DType::Primitive(
                            PType::I8 | PType::I16 | PType::I32 | PType::F32 | PType::F64,
                            _
                        )
                    )
                {
                    return Ok(false);
                }
                GroupedMeasure::Sum(vx_expr)
            }
            "mean" => {
                if keys.len() > 1
                    || !matches!(
                        dtype,
                        DType::Primitive(
                            PType::I8 | PType::I16 | PType::I32 | PType::F32 | PType::F64,
                            _
                        )
                    )
                {
                    return Ok(false);
                }
                GroupedMeasure::Mean(vx_expr)
            }
            // Overflow-free i128 sum for grouped AVG(BIGINT).
            "wide_sum" => {
                if keys.len() > 1 || !matches!(dtype, DType::Primitive(PType::I64, _)) {
                    return Ok(false);
                }
                GroupedMeasure::WideSum(vx_expr)
            }
            _ => return Ok(false),
        };
        let req = measure.to_agg_request(&bind_data.dtype)?;
        if req.partial_dtype().is_none() {
            return Ok(false);
        }
        measures.push(measure);
    }

    let Some(filters) = convert_table_filters(bind_data, table_filters, |scan_index| {
        usize::try_from(scan_index)
            .ok()
            .and_then(|idx| column_ids.get(idx))
            .copied()
            .and_then(|id| usize::try_from(id).ok())
            .unwrap_or(usize::MAX)
    }) else {
        return Ok(false);
    };

    bind_data.filters.required.extend(filters);
    bind_data.grouped_agg = Some(GroupedAggregatePushdown { keys, measures });
    Ok(true)
}

fn try_push_projection_aggregate(
    bind_data: &BindState,
    aggregate: AggregateExpression<'_>,
    i: usize,
) -> VortexResult<Option<ColumnAggregate>> {
    let AggregateExpression {
        expr,
        projection_id,
    } = aggregate;
    if projection_id == COUNT_STAR_PROJ_IDX {
        return Ok(Some(ColumnAggregate::CountStar));
    }
    let Some(aggregate) = try_from_projection_aggregate(expr)? else {
        debug!(%expr, %i, "failed to push down projection aggregate");
        return Ok(None);
    };
    if !can_push_projection_aggregate(
        &aggregate,
        bind_data,
        projection_id,
        Some(expr.return_type()),
    ) {
        debug!(%expr, %i, "failed to push down projection aggregate");
        return Ok(None);
    }
    debug!(%expr, %projection_id, %i, "pushed down projection aggregate");
    Ok(Some(ColumnAggregate::Real {
        projection_id,
        aggregate,
    }))
}

/// DuckDB costs ordinary table filters itself. Only the complex predicates
/// that were removed from its tree belong in the scan estimate.
pub(crate) fn cardinality(
    bind: &BindState,
    files: u64,
    facts: impl FnMut(scandal::plan::FieldOrdinal) -> ColumnFacts,
) -> Cardinality {
    let input = bind.first_cardinality.extrapolate(files);
    if !bind.aggregates.is_empty() || bind.grouped_agg.is_some() {
        // DuckDB sizes parallel partial aggregation from the input weight.
        return Cardinality::Estimate(input.rows().max(1));
    }
    let rows = input.filtered(&bind.dtype, &bind.filters.required, facts);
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

    if let Some(grouped) = &bind_data.grouped_agg {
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

    if !bind_data.aggregates.is_empty() {
        let aggregations = bind_data
            .aggregates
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

pub fn serialize(bind_data: &BindState) -> VortexResult<Vec<u8>> {
    let mut state = SerializedBindState {
        extension_mode: bind_data.extension_mode,
        ..Default::default()
    };
    for expr in &bind_data.filters.advisory {
        state.advisory_filters.push(expr.serialize_proto()?);
    }
    for expr in &bind_data.filters.required {
        state.filters.push(expr.serialize_proto()?);
    }
    if !bind_data.aggregates.is_empty() || bind_data.grouped_agg.is_some() {
        state.aggregate_schema = Some(dtype_pb::DType::try_from(&bind_data.dtype)?);
    }
    for aggregate in &bind_data.aggregates {
        let (projection_id, kind) = match aggregate {
            ColumnAggregate::Real {
                projection_id,
                aggregate,
            } => (*projection_id, aggregate.to_string()),
            ColumnAggregate::CountStar => (COUNT_STAR_PROJ_IDX, COUNT_STAR_KIND.to_string()),
        };
        state.aggregate_projection_ids.push(projection_id);
        state.aggregate_kinds.push(kind);
    }
    for (column, field) in bind_data.columns.iter().enumerate() {
        if let Some(expr) = &field.projection_expr {
            state.projection_columns.push(column.as_());
            state.projection_exprs.push(expr.serialize_proto()?);
        }
    }
    if let Some(unnest) = &bind_data.unnest {
        state.unnest_list_col = Some(unnest.list_col.clone());
        state.unnest_storage_idx = unnest.storage_idx.as_();
        for expr in &unnest.element_filters {
            state.unnest_element_filters.push(expr.serialize_proto()?);
        }
        for expr in &unnest.post_filters {
            state.unnest_post_filters.push(expr.serialize_proto()?);
        }
        if let Some(subfields) = &unnest.projected_subfields {
            state.has_unnest_projected_subfields = true;
            state.unnest_projected_subfields = subfields.clone();
        }
    }
    if let Some(grouped) = &bind_data.grouped_agg {
        for key in &grouped.keys {
            state.grouped_keys.push(key.serialize_proto()?);
        }
        for measure in &grouped.measures {
            state
                .grouped_measure_kinds
                .push(measure.kind_str().to_string());
            if let Some(expr) = measure.expr() {
                state.grouped_measure_exprs.push(expr.serialize_proto()?);
            }
        }
    }
    Ok(state.encode_to_vec())
}

pub fn deserialize(
    bind_data: &mut BindState,
    bytes: &[u8],
    types: &[&LogicalTypeRef],
) -> VortexResult<()> {
    let state = SerializedBindState::decode(bytes)
        .map_err(|e| vortex_err!("failed to decode bind state: {e}"))?;
    vortex_ensure!(
        state.aggregate_projection_ids.len() == state.aggregate_kinds.len()
            && state.projection_columns.len() == state.projection_exprs.len(),
        "bind state length mismatch"
    );
    if !state.aggregate_kinds.is_empty() || !state.grouped_keys.is_empty() {
        // A removed aggregate cannot be rebound to a new overload or column.
        // Reject older aggregate plans without a schema as well.
        vortex_ensure!(
            state.aggregate_schema == Some(dtype_pb::DType::try_from(&bind_data.dtype)?),
            "cannot restore pushed aggregates without a matching physical schema, replan the query"
        );
    }

    bind_data.extension_mode = state.extension_mode.or(bind_data.extension_mode);
    bind_data.filters.advisory = state
        .advisory_filters
        .iter()
        .map(|expr| Expression::from_proto(expr, &bind_data.session))
        .collect::<VortexResult<Vec<_>>>()?;
    bind_data.filters.required = state
        .filters
        .iter()
        .map(|expr| Expression::from_proto(expr, &bind_data.session))
        .collect::<VortexResult<Vec<_>>>()?;
    bind_data.aggregates = state
        .aggregate_projection_ids
        .iter()
        .zip(&state.aggregate_kinds)
        .map(|(projection_id, kind)| {
            Ok(if kind == COUNT_STAR_KIND {
                ColumnAggregate::CountStar
            } else {
                ColumnAggregate::Real {
                    projection_id: *projection_id,
                    aggregate: kind.parse()?,
                }
            })
        })
        .collect::<VortexResult<Vec<_>>>()?;

    for (column, expr) in state.projection_columns.iter().zip(&state.projection_exprs) {
        let column: usize = column.as_();
        let expr = Expression::from_proto(expr, &bind_data.session)?;
        let dtype = expr.return_dtype(&bind_data.dtype)?;
        let Some(field) = bind_data.columns.get_mut(column) else {
            vortex_bail!("pushed projection {column} is out of range");
        };
        field.logical_type = match types.get(column).copied() {
            Some(lt) => lt.to_owned(),
            None if types.is_empty() => LogicalType::try_from(&dtype)?,
            None => vortex_bail!("pushed projection {column} is out of range"),
        };
        field.dtype = dtype;
        field.projection_expr = Some(expr);
    }

    if let Some(list_col) = state.unnest_list_col {
        let storage_idx: usize = state.unnest_storage_idx.as_();
        let list_path = FieldPath::from_name(list_col.as_str());
        let elem_dtype = UnnestSpec::elem_dtype(&bind_data.dtype, &list_path)?;
        let Some(field) = bind_data.columns.get_mut(storage_idx) else {
            vortex_bail!("unnest storage_idx {storage_idx} is out of range");
        };
        field.logical_type = match types.get(storage_idx).copied() {
            Some(lt) => lt.to_owned(),
            None => LogicalType::try_from(&elem_dtype)?,
        };
        field.dtype = elem_dtype;
        let element_filters = state
            .unnest_element_filters
            .iter()
            .map(|expr| Expression::from_proto(expr, &bind_data.session))
            .collect::<VortexResult<Vec<_>>>()?;
        let post_filters = state
            .unnest_post_filters
            .iter()
            .map(|expr| Expression::from_proto(expr, &bind_data.session))
            .collect::<VortexResult<Vec<_>>>()?;
        let projected_subfields = state
            .has_unnest_projected_subfields
            .then_some(state.unnest_projected_subfields);
        bind_data.unnest = Some(UnnestPushdown {
            list_col,
            storage_idx,
            element_filters,
            post_filters,
            projected_subfields,
        });
    }
    if !state.grouped_keys.is_empty() {
        let keys = state
            .grouped_keys
            .iter()
            .map(|expr| {
                let key = Expression::from_proto(expr, &bind_data.session)?;
                let dtype = key.return_dtype(&bind_data.dtype)?;
                vortex_ensure!(
                    crate::convert::supports_scalar_export(&dtype),
                    "grouped key dtype {dtype} is not exportable"
                );
                Ok(key)
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let mut expr_iter = state.grouped_measure_exprs.iter();
        let mut measures = Vec::with_capacity(state.grouped_measure_kinds.len());
        for kind in &state.grouped_measure_kinds {
            let measure = match kind.as_str() {
                COUNT_STAR_KIND => GroupedMeasure::CountStar,
                other => {
                    let expr_pb = expr_iter
                        .next()
                        .ok_or_else(|| vortex_err!("missing grouped measure expr for {other}"))?;
                    let expr = Expression::from_proto(expr_pb, &bind_data.session)?;
                    drop(expr.return_dtype(&bind_data.dtype)?);
                    match other {
                        "count" => GroupedMeasure::Count(expr),
                        "min" => GroupedMeasure::Min(expr),
                        "max" => GroupedMeasure::Max(expr),
                        "sum" => GroupedMeasure::Sum(expr),
                        "mean" => GroupedMeasure::Mean(expr),
                        "wide_sum" => GroupedMeasure::WideSum(expr),
                        _ => vortex_bail!("unknown grouped measure kind: {other}"),
                    }
                }
            };
            let req = measure.to_agg_request(&bind_data.dtype)?;
            vortex_ensure!(
                req.partial_dtype().is_some(),
                "cannot restore grouped measure {kind} for the rebound scan"
            );
            measures.push(measure);
        }
        vortex_ensure!(
            expr_iter.next().is_none(),
            "extra grouped measure expressions in bind state"
        );
        bind_data.grouped_agg = Some(GroupedAggregatePushdown { keys, measures });
    }
    // A serialized rewrite has already removed DuckDB's aggregate. Recheck
    // against the freshly bound files and restored input expressions.
    for spec in &bind_data.aggregates {
        if let ColumnAggregate::Real {
            projection_id,
            aggregate: aggregate @ (PushedAggregate::Sum | PushedAggregate::Mean),
        } = spec
        {
            vortex_ensure!(
                bind_data.unnest.is_none()
                    && can_push_projection_aggregate(aggregate, bind_data, *projection_id, None),
                "cannot restore {aggregate} pushdown for the rebound scan"
            );
        }
    }
    Ok(())
}

#[cfg(feature = "_extension")]
pub fn pushdown_unnest(
    bind_data: &mut BindState,
    storage_idx: usize,
    list_col_name: &str,
    elem_type: LogicalType,
) -> bool {
    if !bind_data.aggregates.is_empty()
        || bind_data.grouped_agg.is_some()
        || bind_data.unnest.is_some()
    {
        return false;
    }
    let Some(col_meta) = bind_data.columns.get(storage_idx) else {
        return false;
    };
    if col_meta.projection_expr.is_some() || col_meta.name != list_col_name {
        return false;
    }
    let list_path = FieldPath::from_name(list_col_name);
    let Ok(elem_dtype) = UnnestSpec::elem_dtype(&bind_data.dtype, &list_path) else {
        return false;
    };
    if UnnestSpec::virtual_row_dtype(&bind_data.dtype, &list_path, UnnestNullHandling::Drop)
        .is_err()
    {
        return false;
    }
    let col_meta = &mut bind_data.columns[storage_idx];
    col_meta.dtype = elem_dtype;
    col_meta.logical_type = elem_type;
    bind_data.unnest = Some(UnnestPushdown {
        list_col: list_col_name.to_owned(),
        storage_idx,
        element_filters: Vec::new(),
        post_filters: Vec::new(),
        projected_subfields: None,
    });
    true
}

#[cfg(feature = "_extension")]
pub fn pushdown_unnest_filter(
    bind_data: &mut BindState,
    expr: &ExpressionRef,
) -> VortexResult<bool> {
    let Some(list_col) = bind_data.unnest.as_ref().map(|u| u.list_col.clone()) else {
        return Ok(false);
    };
    let Some(vx_expr) = try_from_bound_expression(expr, &bind_data.columns)? else {
        return Ok(false);
    };
    let list_path = FieldPath::from_name(list_col.as_str());
    let elem_dtype = UnnestSpec::elem_dtype(&bind_data.dtype, &list_path)?;
    let virtual_dtype =
        UnnestSpec::virtual_row_dtype(&bind_data.dtype, &list_path, UnnestNullHandling::Drop)?;
    let Ok(bound_virt) = vx_expr.bind(&virtual_dtype) else {
        debug!(%vx_expr, "leaving unnest filter to DuckDB");
        return Ok(false);
    };
    let paths = referenced_field_paths(&bound_virt)?;
    let mut has_elem = false;
    let mut has_parent = false;
    for fp in paths {
        match fp.parts().first() {
            Some(Field::Name(name)) => {
                // Reject columns that already carry a prior `projection_expression_pushdown`
                // transform so we never bind the filter against raw unprojected storage data.
                if bind_data.columns.iter().any(|col_meta| {
                    col_meta.name == name.as_ref() && col_meta.projection_expr.is_some()
                }) {
                    return Ok(false);
                }
                if name.as_ref() == list_col.as_str() {
                    has_elem = true;
                } else {
                    has_parent = true;
                }
            }
            _ => return Ok(false),
        }
    }

    match (has_elem, has_parent) {
        (true, false) => {
            let elem_expr = replace(vx_expr, &col(list_col.as_str()), root());
            if elem_expr.return_dtype(&elem_dtype).is_err() {
                return Ok(false);
            }
            if let Some(unnest) = bind_data.unnest.as_mut() {
                unnest.element_filters.push(elem_expr);
            }
            Ok(true)
        }
        (false, true) => {
            if vx_expr.return_dtype(&bind_data.dtype).is_err() {
                return Ok(false);
            }
            bind_data.filters.required.push(vx_expr);
            Ok(true)
        }
        (true, true) => {
            if let Some(unnest) = bind_data.unnest.as_mut() {
                unnest.post_filters.push(vx_expr);
            }
            Ok(true)
        }
        (false, false) => Ok(false),
    }
}

#[cfg(feature = "_extension")]
pub fn set_unnest_projected_subfields(bind_data: &mut BindState, subfields: Vec<String>) {
    if let Some(unnest) = bind_data.unnest.as_mut() {
        unnest.projected_subfields = Some(subfields);
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use vortex::dtype::DType;
    use vortex::dtype::Nullability;
    use vortex::dtype::PType;
    use vortex::dtype::StructFields;
    use vortex::error::VortexResult;
    use vortex::error::vortex_err;
    use vortex::expr::col;
    use vortex::expr::gt;
    use vortex::expr::lit;

    use super::BindState;
    use super::ColumnAggregate;
    use super::PushedAggregate;
    use super::SerializedBindState;
    use super::deserialize;
    use super::extract_schema_from_dtype;
    use super::serialize;

    #[test]
    fn pushed_sum_requires_the_original_physical_schema() -> VortexResult<()> {
        let bind = |names: [&str; 2], ptype: PType| -> VortexResult<BindState> {
            let fields = StructFields::from_iter(
                names.map(|name| (name, DType::Primitive(ptype, Nullability::Nullable))),
            );
            let mut bind = BindState::empty();
            bind.dtype = DType::Struct(fields, Nullability::NonNullable);
            bind.columns = extract_schema_from_dtype(&bind.dtype)?;
            Ok(bind)
        };

        for (original, replacement) in [(PType::I64, PType::F64), (PType::F64, PType::I64)] {
            let mut source = bind(["a", "b"], original)?;
            source.aggregates.push(ColumnAggregate::Real {
                projection_id: 0,
                aggregate: PushedAggregate::Sum,
            });
            let bytes = serialize(&source)?;
            deserialize(&mut bind(["a", "b"], original)?, &bytes, &[])?;

            // Each replacement independently supports SUM at ordinal zero.
            // Neither preserves the original aggregate's binding.
            for mut changed in [bind(["a", "b"], replacement)?, bind(["b", "a"], original)?] {
                assert!(deserialize(&mut changed, &bytes, &[]).is_err());
                assert!(changed.aggregates.is_empty());
            }
            let mut legacy = SerializedBindState::decode(bytes.as_slice())
                .map_err(|e| vortex_err!("failed to decode test bind state: {e}"))?;
            legacy.aggregate_schema = None;
            let mut same = bind(["a", "b"], original)?;
            assert!(deserialize(&mut same, &legacy.encode_to_vec(), &[]).is_err());
        }
        Ok(())
    }

    #[test]
    fn test_bind_state_clone_preserves_filters_and_mode() -> VortexResult<()> {
        let mut state = BindState::empty();
        state.filters.required = vec![gt(col("a"), lit(10i32))];
        state.filters.advisory = vec![gt(col("a"), lit(20i32))];
        state.extension_mode = Some(4);

        let cloned = state.clone();
        assert_eq!(cloned.filters.required, state.filters.required);
        assert_eq!(cloned.filters.advisory, state.filters.advisory);
        assert_eq!(cloned.extension_mode, Some(4));

        let bytes = serialize(&state)?;
        let mut decoded = BindState::empty();
        decoded.extension_mode = None;
        deserialize(&mut decoded, &bytes, &[])?;
        assert_eq!(decoded.extension_mode, Some(4));
        assert_eq!(decoded.filters.required, state.filters.required);
        assert_eq!(decoded.filters.advisory, state.filters.advisory);
        Ok(())
    }
}
