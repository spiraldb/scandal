// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::cmp::max;
use std::fmt::Formatter;
use std::fmt::{self};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

#[cfg(target_os = "linux")]
use custom_labels::CURRENT_LABELSET;
use futures::future::BoxFuture;
use itertools::Itertools;
use num_traits::AsPrimitive;
use parking_lot::Mutex;
use prost::Message;
use scandal::ScanEngineMode;
use scandal::ScanSessionExt;
use scandal::io::IoScheduler;
use scandal::operator::scan::AccumulatorSet;
use scandal::operator::scan::ScanRequest;
use scandal::plan::AggRequest;
use scandal::plan::Emit;
use scandal::plan::IntegerSum;
use scandal::plan::UnnestNullHandling;
use scandal::plan::UnnestSpec;
use static_assertions::assert_impl_all;
use tracing::debug;
use vortex::aggregate_fn::DynAccumulator;
use vortex::aggregate_fn::combined::Combined;
use vortex::array::ArrayRef;
use vortex::array::Canonical;
use vortex::array::ExecutionCtx;
use vortex::array::arrays::Struct;
use vortex::array::arrays::StructArray;
use vortex::dtype::DType;
use vortex::dtype::Field;
use vortex::dtype::FieldPath;
use vortex::dtype::Nullability;
use vortex::dtype::PType;
use vortex::dtype::StructFields;
use vortex::encodings::uuid::Uuid;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::error::vortex_bail;
use vortex::error::vortex_ensure;
use vortex::error::vortex_err;
use vortex::expr::BoundExpression;
use vortex::expr::Expression;
use vortex::expr::and_collect;
use vortex::expr::col;
use vortex::expr::get_item;
use vortex::expr::lit;
use vortex::expr::pack;
use vortex::expr::proto::ExprSerializeProtoExt;
use vortex::expr::root;
use vortex::expr::transform::replace;
#[cfg(target_os = "linux")]
use vortex::metrics::tracing::get_global_labels;
use vortex::proto::dtype as dtype_pb;
use vortex::proto::expr as expr_pb;
use vortex::scalar::Scalar;
use vortex::scan::analysis::referenced_field_paths;
use vortex::scan::planning::driver::Run;
use vortex_utils::aliases::hash_map::HashMap;

use crate::SESSION;
use crate::convert::PushedAggregate;
use crate::convert::integer_mean::IntegerMean;
use crate::convert::try_from_bound_expression;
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
use crate::duckdb::TableFilterSet;
use crate::duckdb::TableFilterSetRef;
use crate::duckdb::TableInitInput;
use crate::duckdb::Value;
use crate::exporter::ArrayExporter;
use crate::file_reader::FileScanState;
use crate::native_io::DuckDbFileSystem;
use crate::native_io::DuckDbIo;
use crate::projection::DuckdbField;
use crate::projection::Filter;
use crate::projection::Projection;
use crate::projection::ProjectionInput;
use crate::projection::extract_schema_from_dtype;
use crate::projection::is_optional_table_filter;
use crate::scan_v3::ScandalWorker;
use crate::scan_v3::default_io_limits;
use crate::scan_v3::default_segment_budget;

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
pub(crate) struct UnnestPushdown {
    pub list_col: String,
    pub storage_idx: usize,
    pub element_filters: Vec<Expression>,
    pub post_filters: Vec<Expression>,
    pub projected_subfields: Option<Vec<String>>,
}

pub(crate) struct BindState {
    pub dtype: DType,
    pub first_file_row_count: u64,
    pub filters: Vec<Expression>,
    pub columns: Vec<DuckdbField>,
    // There exists at least one non-optional table filter or at least one
    // complex filter is pushed down.
    pub has_non_optional_filter: AtomicBool,
    // Non-empty iff this scan is aggregate
    pub aggregates: Vec<ColumnAggregate>,
    // Any of files present in scan lack a footer
    pub no_footer_caches: bool,
    // Whether the bound scan targets remote object storage / HTTP URLs.
    pub is_remote: bool,
    // Scan engine mode snapshotted at bind time (prevents mid-query global mode races).
    pub scan_mode: ScanEngineMode,
    // Non-None iff `TryPushdownUnnest` (`v3+opt`) rewrote a `LOGICAL_UNNEST` into this scan.
    pub unnest: Option<UnnestPushdown>,
}
assert_impl_all!(BindState: Send, Clone);

impl BindState {
    pub fn empty() -> Self {
        Self {
            dtype: DType::Struct(StructFields::empty(), Nullability::NonNullable),
            first_file_row_count: 0,
            filters: vec![],
            columns: vec![],
            has_non_optional_filter: AtomicBool::new(false),
            aggregates: vec![],
            no_footer_caches: true,
            is_remote: false,
            scan_mode: crate::scan_mode(),
            unnest: None,
        }
    }

    /// Binds a scan of a table with schema `dtype`, adding its columns to `result`.
    pub fn from_dtype(
        dtype: DType,
        first_file_row_count: u64,
        is_remote: bool,
        result: &mut BindResultRef,
    ) -> VortexResult<Self> {
        let columns = extract_schema_from_dtype(&dtype)?;
        for column in &columns {
            result.add_result_column(&column.name, &column.logical_type);
        }
        Ok(Self {
            dtype,
            first_file_row_count,
            filters: vec![],
            columns,
            has_non_optional_filter: AtomicBool::new(false),
            aggregates: vec![],
            no_footer_caches: false,
            is_remote,
            scan_mode: crate::scan_mode(),
            unnest: None,
        })
    }
}

impl Clone for BindState {
    fn clone(&self) -> Self {
        Self {
            dtype: self.dtype.clone(),
            first_file_row_count: self.first_file_row_count,
            filters: self.filters.clone(),
            columns: self.columns.clone(),
            has_non_optional_filter: AtomicBool::new(
                self.has_non_optional_filter.load(Ordering::Relaxed),
            ),
            aggregates: self.aggregates.clone(),
            no_footer_caches: self.no_footer_caches,
            is_remote: self.is_remote,
            scan_mode: self.scan_mode,
            unnest: self.unnest.clone(),
        }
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
            .finish()
    }
}

const COUNT_STAR_KIND: &str = "count_star";
#[derive(Clone, PartialEq, prost::Message)]
struct SerializedBindState {
    #[prost(bool, tag = "1")]
    has_non_optional_filter: bool,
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
    scan_mode: Option<u32>,
    // Aggregate inputs are physical column ordinals. DuckDB restores the saved
    // result types even when a newly bound file has a different schema.
    #[prost(message, optional, tag = "14")]
    aggregate_schema: Option<dtype_pb::DType>,
}

impl<'a> TableInitInput<'a> {
    pub(crate) fn bind_data(&self) -> &BindState {
        unsafe { &*self.input.bind_data.cast::<BindState>() }
    }

    pub fn filters(&self) -> Option<&TableFilterSetRef> {
        let ptr = self.input.filters;
        if ptr.is_null() {
            None
        } else {
            Some(unsafe { TableFilterSet::borrow(ptr) })
        }
    }
}

pub struct GlobalState {
    pub projection: BoundExpression,
    pub filter: Filter,
    pub file_row_number_column_pos: Option<usize>,
    /// Whether the scan runs on the planner-driven V2 executor.
    pub scan_v2: bool,
    /// Whether the scan runs on the sans-IO V3 executor (`scandal`).
    pub scan_v3: bool,
    /// Query-wide DuckDB FileSystem + async-task I/O driver shared across every file in a V3 scan.
    pub(crate) native_io: Option<DuckDbIo>,
    /// The query's projection, filter and emit, compiled once per query in `init_global` and
    /// planned against each file through its format.
    pub(crate) base_request: Option<ScanRequest>,
    /// Configured DuckDB worker thread count for this query.
    pub(crate) max_threads: usize,
    /// Whether initialization probes the legacy layout pruning path.
    pub layout_pruning: bool,

    // Following fields are used only in aggregate scans.
    pub(crate) aggregate_schema: Option<DType>,
    pub aggregate_state: Mutex<AggregateState>,
    pub aggregates: Vec<ColumnAggregate>,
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

/// A unit of scan work that one thread takes at a time.
pub enum Split {
    /// A V1 scan task yielding one array, or `None` if the filter removed every row.
    V1(BoxFuture<'static, VortexResult<Option<ArrayRef>>>),
    /// Chunks of the file's V2 scan, taken by the thread until the scan has none left.
    V2,
    /// A work-stealing V3 worker attached to the file's V3 scan.
    V3(Box<ScandalWorker>),
}

/// field position, accumulator
pub type Partials = Vec<(usize, Box<dyn DynAccumulator>)>;

/// Per-thread scan state
pub struct LocalState {
    pub exporter: Option<ArrayExporter>,
    pub split: Option<Split>,
    /// The scan state of the file that this thread scans.
    pub(crate) file: Option<Arc<FileScanState>>,
    /// Scan states that this thread no longer uses. They are dropped outside
    /// DuckDB's global multi-file lock; see `OpenFileReader`.
    pub(crate) retired_files: Vec<Arc<FileScanState>>,
    /// The planning run on which this thread runs the chunks of V2 scans.
    pub(crate) run: Run,
    /// Chunks of a V2 batch that this thread has yet to export, in reverse order.
    pub(crate) pending: Vec<ArrayRef>,

    /// Legacy accumulators. V3 workers own and merge their scan state directly.
    pub partials: Partials,
    pub finished: bool,
}

#[derive(Clone)]
pub(crate) enum ColumnAggregate {
    Real {
        projection_id: u64,
        aggregate: PushedAggregate,
    },
    CountStar,
}

#[derive(Debug)]
pub enum Cardinality {
    /// The exact number of rows.
    Exact(u64),
    /// An estimate of the number of rows.
    Estimate(u64),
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

/// Called once per thread when it has no more files to read.
pub fn finish_reading(global: &GlobalState, local: &mut LocalState) {
    if global.aggregates.is_empty() || local.finished {
        return;
    }
    local.finished = true;
    let mut agg = global.aggregate_state.lock();
    if !global.scan_v3 {
        agg.partials.push(std::mem::take(&mut local.partials));
    }
    agg.active_threads -= 1;
}

pub fn init_global(init_input: &TableInitInput) -> VortexResult<GlobalState> {
    let scan_v3 = init_input.bind_data().scan_mode.uses_v3();
    init_global_with_scan_v3(init_input, scan_v3)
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

pub(crate) fn init_global_with_scan_v3(
    init_input: &TableInitInput,
    scan_v3: bool,
) -> VortexResult<GlobalState> {
    let bind_data = init_input.bind_data();
    let scan_v3 = scan_v3 || bind_data.unnest.is_some();

    if !scan_v3 {
        build_partials(&bind_data.aggregates, &bind_data.columns, &bind_data.dtype)?;
    }
    let has_count_star = bind_data
        .aggregates
        .iter()
        .any(|a| matches!(a, ColumnAggregate::CountStar));

    let column_ids = init_input.column_ids();
    let projection_ids = init_input.projection_ids();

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
    } = if bind_data.aggregates.is_empty() {
        let input = ProjectionInput {
            column_ids,
            projection_ids,
            column_fields: proj_columns,
        };
        Projection::new(input)
    } else {
        Projection::new_aggregate(&bind_data.aggregates, &bind_data.columns)
    };

    let unnest_filter_col = unnest_resolved
        .as_ref()
        .map(|(unnest, _, elem_dtype, _, _)| (unnest.storage_idx, elem_dtype));
    let (filter, dynamic_elem_filters) = Filter::new_with_unnest(
        init_input.filters(),
        column_ids,
        &bind_data.columns,
        &bind_data.filters,
        &bind_data.dtype,
        unnest_filter_col,
    )?;
    if filter.has_non_optional_filter {
        bind_data
            .has_non_optional_filter
            .store(true, Ordering::Relaxed);
    }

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
    let scan_v2 = !scan_v3 && bind_data.scan_mode.uses_v2();
    let native_io = scan_v3.then(|| {
        // SAFETY: the client context outlives the query's global state, and DuckDB runs or
        // destroys every async task of the query before it ends.
        let reader = unsafe { DuckDbFileSystem::new(init_input.client_context()) };
        let budget = SESSION
            .scan_budget()
            .unwrap_or_else(|| default_segment_budget(max_threads));
        let limits = SESSION
            .scan_io_limits()
            .unwrap_or_else(|| default_io_limits(bind_data.is_remote));
        DuckDbIo::new(
            Arc::new(IoScheduler::new(limits, Some(budget))),
            Arc::new(reader),
        )
    });
    let base_request = if scan_v3 {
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
                &SESSION,
            ))
        } else if bind_data.aggregates.is_empty() {
            Some(ScanRequest::new_with_session(
                filter.filter.clone(),
                Emit::Project(projection.clone()),
                &SESSION,
            ))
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
                        let expr = field
                            .projection_expr
                            .clone()
                            .unwrap_or_else(|| col(field.name.as_str()));
                        let bound = optimize_and_bind(expr, &bind_data.dtype)?;
                        let func = aggregate.to_vortex_fn(bound.dtype());
                        agg_reqs.push(AggRequest::expr(bound, func));
                    }
                }
            }
            let request = ScanRequest::new_with_session(
                filter.filter.clone(),
                Emit::scalar_aggregate(agg_reqs),
                &SESSION,
            )
            .with_reorderable_aggregates(|request| {
                request.is_floating_sum() || request.func.is::<Combined<IntegerMean>>()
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
    // For projections without input fields, the layout probe starts zone reads before V2
    // planning. Keep that overlap for V1/V2; V3 evaluates and caches zone proofs once per file
    // through DuckDB's own FileSystem.
    let layout_pruning =
        !scan_v3 && (!scan_v2 || referenced_field_paths(&projection)?.iter().next().is_none());
    Ok(GlobalState {
        projection,
        filter,
        aggregates: bind_data.aggregates.clone(),
        has_count_star,
        aggregate_schema: (!bind_data.aggregates.is_empty()).then(|| bind_data.dtype.clone()),
        aggregate_state: Mutex::new(aggregate_state),
        row_count: AtomicU64::new(0),
        file_row_number_column_pos,
        scan_v2,
        scan_v3,
        native_io,
        base_request,
        max_threads,
        layout_pruning,
    })
}

/// Dtype over which we accumulate
fn aggregate_input_dtype(field: &DuckdbField, scope: &DType) -> VortexResult<DType> {
    match &field.projection_expr {
        None => Ok(field.dtype.clone()),
        Some(expr) => expr.return_dtype(scope),
    }
}

fn build_partials(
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

pub fn init_local(bind_data: &BindState, global: &GlobalState) -> LocalState {
    #[cfg(target_os = "linux")]
    {
        unsafe {
            use custom_labels::sys;
            if sys::current().is_null() {
                let ls = sys::new(0);
                sys::replace(ls);
            };
        }

        let global_labels = get_global_labels();

        for (key, value) in global_labels {
            CURRENT_LABELSET.set(key, value);
        }
    }

    let partials = if global.scan_v3 {
        Vec::new()
    } else {
        // The same inputs were validated by init_global.
        build_partials(&global.aggregates, &bind_data.columns, &bind_data.dtype)
            .vortex_expect("local state aggregate initialization failed")
    };

    if !global.aggregates.is_empty() {
        global.aggregate_state.lock().active_threads += 1;
    }

    LocalState {
        exporter: None,
        partials,
        split: None,
        file: None,
        retired_files: Vec::new(),
        run: Run::new(),
        pending: Vec::new(),
        finished: false,
    }
}

pub(crate) fn optimize_and_bind(expr: Expression, dtype: &DType) -> VortexResult<BoundExpression> {
    expr.bind(dtype)?.optimize_recursive()
}

pub(crate) fn convert_result(array: ArrayRef, ctx: &mut ExecutionCtx) -> VortexResult<StructArray> {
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
    let Some(expr) = try_from_bound_expression(expr, &bind_data.columns)? else {
        return Ok(false);
    };

    // DuckDB must keep evaluating the filter if Vortex cannot bind it to the scan dtype.
    if let Err(error) = expr.return_dtype(&bind_data.dtype) {
        debug!(%expr, %error, "leaving filter to DuckDB");
        return Ok(false);
    }

    // Only table filters may be optional, any complex filter is
    // non-optional by definition.
    bind_data
        .has_non_optional_filter
        .store(true, Ordering::Relaxed);

    debug!(%expr, "pushed down expression");
    bind_data.filters.push(expr);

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

    // UUID is backed by FixedSizeList which aggregations can't compute over
    if dtype.as_extension_opt().is_some_and(|ext| ext.is::<Uuid>())
        && !matches!(aggregate, PushedAggregate::Count)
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
    if bind_data.unnest.is_some() {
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
    // DuckDB computes just count(*) faster than us
    if !has_non_count_star {
        return Ok(false);
    }
    // TryReplaceAggregate clears table filters, so Vortex evaluates them
    let Some((filters, has_non_optional_filter)) = aggregate_table_filters(bind_data, input) else {
        return Ok(false);
    };
    if has_non_optional_filter {
        bind_data
            .has_non_optional_filter
            .store(true, Ordering::Relaxed);
    }
    bind_data.filters.extend(filters);
    bind_data.aggregates = aggregates;
    Ok(true)
}

// None if a filter is on a column absent from the files or doesn't convert
fn aggregate_table_filters(
    bind_data: &BindState,
    input: &AggregatePushdownInputRef,
) -> Option<(Vec<Expression>, bool)> {
    let mut filters = Vec::new();
    let mut has_non_optional_filter = false;
    for (scan_index, filter) in input.table_filters() {
        let column_id: usize = input.column_id(scan_index).as_();
        let field = bind_data.columns.get(column_id)?;
        let column = col(field.name.as_str());
        let expr = try_from_table_filter(filter, &column, &bind_data.dtype)
            .ok()
            .flatten()?;
        has_non_optional_filter |= !is_optional_table_filter(filter);
        filters.push(expr);
    }
    Some((filters, has_non_optional_filter))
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

/// Duckdb requires post-filter cardinality estimates, otherwise join planner
/// may flip join sides which is a huge regression for some queries i.e. 1000x
/// for tpcds 85.
///
/// See duckdb/src/optimizer/join_order/relation_statistics_helper.cpp
///
/// As we don't report distinct values (same as Parquet), the only heuristic
/// duckdb uses is a 0.2 filter if there is any non-optional filter. We mimic it
/// here.
const DEFAULT_SELECTIVITY: f64 = 0.2;
pub fn cardinality(bind_data: &BindState, file_count: u64) -> Cardinality {
    // If we're doing an aggregate scan, we don't change output cardinality to
    // 1 as we want duckdb to do our aggregation in parallel. That may look
    // counterintuitive in the plan, though.
    let has_non_optional_filter = bind_data.has_non_optional_filter.load(Ordering::Relaxed);
    let total = bind_data
        .first_file_row_count
        .saturating_mul(max(file_count, 1));
    // Unnesting expands parent rows into 0..N element rows, so never report
    // `Cardinality::Exact` (`has_max_cardinality = true`) based on parent row count.
    if bind_data.unnest.is_some() {
        let est = if has_non_optional_filter {
            let post_cardinality = total as f64 * DEFAULT_SELECTIVITY;
            post_cardinality.as_()
        } else {
            total
        };
        return Cardinality::Estimate(max(1, est));
    }
    if !has_non_optional_filter {
        return if file_count <= 1 {
            Cardinality::Exact(total)
        } else {
            Cardinality::Estimate(total)
        };
    }
    let post_cardinality = total as f64 * DEFAULT_SELECTIVITY;
    let post_cardinality: u64 = post_cardinality.as_();
    Cardinality::Estimate(max(1, post_cardinality))
}

pub fn to_string(bind_data: &BindState, map: &mut DuckdbStringMapRef) {
    map.push("Function", "Vortex Scan");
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
                    format!("{aggregate}({})", bind_data.columns[projection_id].name)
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
        has_non_optional_filter: bind_data.has_non_optional_filter.load(Ordering::Relaxed),
        scan_mode: Some(u32::from(bind_data.scan_mode as u8)),
        ..Default::default()
    };
    for expr in &bind_data.filters {
        state.filters.push(expr.serialize_proto()?);
    }
    if !bind_data.aggregates.is_empty() {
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
    if !state.aggregate_kinds.is_empty() {
        // A removed aggregate cannot be rebound to a new overload or column.
        // Reject older aggregate plans without a schema as well.
        vortex_ensure!(
            state.aggregate_schema == Some(dtype_pb::DType::try_from(&bind_data.dtype)?),
            "cannot restore pushed aggregates without a matching physical schema, replan the query"
        );
    }

    bind_data
        .has_non_optional_filter
        .store(state.has_non_optional_filter, Ordering::Relaxed);
    if let Some(raw_mode) = state.scan_mode {
        bind_data.scan_mode = ScanEngineMode::from_u8(u8::try_from(raw_mode).unwrap_or(0));
    }
    bind_data.filters = state
        .filters
        .iter()
        .map(|expr| Expression::from_proto(expr, &SESSION))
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
        let expr = Expression::from_proto(expr, &SESSION)?;
        let dtype = expr.return_dtype(&bind_data.dtype)?;
        let (Some(field), Some(logical_type)) = (
            bind_data.columns.get_mut(column),
            types.get(column).copied(),
        ) else {
            vortex_bail!("pushed projection {column} is out of range");
        };
        field.logical_type = logical_type.to_owned();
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
            .map(|expr| Expression::from_proto(expr, &SESSION))
            .collect::<VortexResult<Vec<_>>>()?;
        let post_filters = state
            .unnest_post_filters
            .iter()
            .map(|expr| Expression::from_proto(expr, &SESSION))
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

pub(crate) fn pushdown_unnest(
    bind_data: &mut BindState,
    storage_idx: usize,
    list_col_name: &str,
    elem_type: LogicalType,
) -> bool {
    if !crate::scan_v3_opt() || !bind_data.aggregates.is_empty() || bind_data.unnest.is_some() {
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

pub(crate) fn pushdown_unnest_filter(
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
            bind_data
                .has_non_optional_filter
                .store(true, Ordering::Relaxed);
            if let Some(unnest) = bind_data.unnest.as_mut() {
                unnest.element_filters.push(elem_expr);
            }
            Ok(true)
        }
        (false, true) => {
            if vx_expr.return_dtype(&bind_data.dtype).is_err() {
                return Ok(false);
            }
            bind_data
                .has_non_optional_filter
                .store(true, Ordering::Relaxed);
            bind_data.filters.push(vx_expr);
            Ok(true)
        }
        (true, true) => {
            bind_data
                .has_non_optional_filter
                .store(true, Ordering::Relaxed);
            if let Some(unnest) = bind_data.unnest.as_mut() {
                unnest.post_filters.push(vx_expr);
            }
            Ok(true)
        }
        (false, false) => Ok(false),
    }
}

pub(crate) fn set_unnest_projected_subfields(bind_data: &mut BindState, subfields: Vec<String>) {
    if let Some(unnest) = bind_data.unnest.as_mut() {
        unnest.projected_subfields = Some(subfields);
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use scandal::ScanEngineMode;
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
    fn test_bind_state_clone_preserves_filters_and_cache_flag() -> VortexResult<()> {
        let mut state = BindState::empty();
        state.filters = vec![gt(col("a"), lit(10i32))];
        state.no_footer_caches = true;
        state.scan_mode = ScanEngineMode::V3Opt;

        let cloned = state.clone();
        assert_eq!(cloned.filters, state.filters);
        assert!(cloned.no_footer_caches);
        assert_eq!(cloned.scan_mode, ScanEngineMode::V3Opt);

        let bytes = serialize(&state)?;
        let mut decoded = BindState::empty();
        decoded.scan_mode = ScanEngineMode::V1;
        deserialize(&mut decoded, &bytes, &[])?;
        assert_eq!(decoded.scan_mode, ScanEngineMode::V3Opt);
        Ok(())
    }
}
