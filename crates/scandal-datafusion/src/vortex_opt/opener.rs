// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! [`ScandalVortexOpener`] (`FileOpener`) and file-level expression adaptation helpers for Scan v3.

use std::future::ready;
use std::ops::Range;
use std::sync::Arc;
use std::sync::Weak;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use crate::provider::object_identity_from_meta;
use arrow_array::RecordBatch;
use arrow_array::RecordBatchOptions;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::SchemaRef;
use datafusion_common::DataFusionError;
use datafusion_common::Result as DFResult;
use datafusion_common::ScalarValue;
use datafusion_common::exec_datafusion_err;
use datafusion_common::tree_node::Transformed;
use datafusion_common::tree_node::TreeNode;
use datafusion_datasource::PartitionedFile;
use datafusion_datasource::TableSchema;
use datafusion_datasource::file_stream::FileOpenFuture;
use datafusion_datasource::file_stream::FileOpener;
use datafusion_execution::cache::cache_manager::CachedFileMetadataEntry;
use datafusion_execution::cache::cache_manager::FileMetadataCache;
use datafusion_physical_expr::DynamicFilterTracking;
use datafusion_physical_expr::PhysicalExprRef;
use datafusion_physical_expr::projection::ProjectionExprs;
use datafusion_physical_expr::simplifier::PhysicalExprSimplifier;
use datafusion_physical_expr::split_conjunction;
use datafusion_physical_expr::utils::collect_columns;
use datafusion_physical_expr::utils::conjunction_opt;
use datafusion_physical_expr::utils::reassign_expr_columns;
use datafusion_physical_expr_adapter::PhysicalExprAdapterFactory;
use datafusion_physical_expr_adapter::replace_columns_with_literals;
use datafusion_physical_plan::filter::batch_filter;
use datafusion_physical_plan::limit::LimitStream;
use datafusion_physical_plan::metrics::BaselineMetrics;
use datafusion_physical_plan::metrics::ExecutionPlanMetricsSet;
use datafusion_physical_plan::metrics::MetricBuilder;
use datafusion_physical_plan::metrics::MetricCategory;
use datafusion_physical_plan::stream::RecordBatchStreamAdapter;
use futures::FutureExt;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
use futures::stream::BoxStream;
use object_store::path::Path as ObjectPath;
use scandal::ObjectLatencyProfile;
use scandal::scan::PriorityOrder;
use scandal_vortex::VortexQueryPlanCache;
use scandal_vortex::VortexSharedState;
use tracing::Instrument;
use vortex::dtype::DType;
use vortex::error::VortexError;
use vortex::expr::BoundExpression;
use vortex::expr::Expression;
use vortex::expr::and_collect;
use vortex::expr::get_item;
use vortex::expr::lit;
use vortex::expr::root;
use vortex::expr::transform::replace;
use vortex::file::Footer;
use vortex::file::OpenOptionsSessionExt;
use vortex::io::InstrumentedReadAt;
use vortex::io::VortexReadAt;
use vortex::layout::segments::SegmentSource;
use vortex::metrics::Label;
use vortex::metrics::MetricsRegistry;
use vortex::scalar_fn::builtin::compare::Compare;
use vortex::scalar_fn::builtin::get_item::GetItem;
use vortex::scalar_fn::builtin::literal::Literal;
use vortex::scalar_fn::builtin::operators::CompareOperator;
use vortex::session::VortexSession;
use vortex_arrow::ArrowSessionExt;
use vortex_datafusion::_scan_engine::CacheScope;
use vortex_datafusion::_scan_engine::CachedVortexMetadata;
use vortex_datafusion::_scan_engine::FileCache;
use vortex_datafusion::_scan_engine::FilePruner;
use vortex_datafusion::_scan_engine::FilePruningCache;
use vortex_datafusion::_scan_engine::NaturalSplits;
use vortex_datafusion::_scan_engine::ObjectGeneration;
use vortex_datafusion::_scan_engine::PARTITION_LABEL;
use vortex_datafusion::_scan_engine::PATH_LABEL;
use vortex_datafusion::_scan_engine::PrunableStream;
use vortex_datafusion::_scan_engine::VortexReaderFactory;
use vortex_datafusion::_scan_engine::calculate_physical_schema;
use vortex_datafusion::_scan_engine::convert_dynamic_filter;
use vortex_datafusion::_scan_engine::is_cached_metadata_valid;
use vortex_datafusion::_scan_engine::raw_projection;
use vortex_datafusion::_scan_engine::shared_segment_source;
use vortex_datafusion::_scan_engine::split_aligned_row_range;
use vortex_datafusion::_scan_engine::to_record_batch;
use vortex_datafusion::VortexAccessPlan;
use vortex_datafusion::convert::ExpressionConverter;
use vortex_datafusion::convert::ProcessedProjection;
use vortex_utils::aliases::dash_map::DashMap;
use vortex_utils::aliases::hash_map::HashMap;

use super::file_id::FileIdExpr;
use super::scan_v3::ScanV3Request;
use super::scan_v3::SharedV3FileIo;
use super::scan_v3::SharedV3FileScans;
use super::scan_v3::open_shared_v3_table_worker;
use super::scan_v3::open_v3_stream;
use super::source::natural_splits_for_v3_file;
use super::source::shared_scan_v3_file_io;
use super::source::shared_scan_v3_state;

#[derive(Clone)]
pub(crate) struct ScandalVortexOpener {
    pub(crate) partition: usize,
    pub(crate) session: VortexSession,
    pub(crate) cache_scope: CacheScope,
    pub(crate) vortex_reader_factory: Arc<dyn VortexReaderFactory>,
    pub(crate) projection: ProjectionExprs,
    pub(crate) filter: Option<PhysicalExprRef>,
    pub(crate) file_pruning_predicate: Option<PhysicalExprRef>,
    pub(crate) file_pruning_cache: Arc<FilePruningCache>,
    pub(crate) expr_adapter_factory: Arc<dyn PhysicalExprAdapterFactory>,
    pub(crate) table_schema: TableSchema,
    pub(crate) limit: Option<u64>,
    pub(crate) metrics_registry: Arc<dyn MetricsRegistry>,
    pub(crate) df_metrics: ExecutionPlanMetricsSet,
    pub(crate) segment_sources: Arc<FileCache<Weak<dyn SegmentSource>>>,
    pub(crate) scan_v3_states: Arc<FileCache<Weak<VortexSharedState>>>,
    pub(crate) scan_v3_ios: Arc<FileCache<Weak<SharedV3FileIo>>>,
    /// Storage tier of this scan's object store (see `source::latency_profile_for_store`).
    pub(crate) latency_profile: ObjectLatencyProfile,
    pub(crate) scan_v3_plans: Arc<VortexQueryPlanCache>,
    pub(crate) scan_v3_shared_scans: Option<Arc<SharedV3FileScans>>,
    pub(crate) claimed_table_worker: Arc<AtomicBool>,
    pub(crate) scan_v3_priority_order: Option<(String, bool)>,
    pub(crate) file_id_map: Option<Arc<HashMap<ObjectPath, u32>>>,
    pub(crate) natural_splits: Arc<FileCache<Arc<NaturalSplits>>>,
    pub(crate) file_schemas: Arc<FileCache<SchemaRef>>,
    pub(crate) dynamic_filters: Arc<DashMap<usize, Expression>>,
    pub(crate) has_output_ordering: bool,
    pub(crate) expression_converter: Arc<dyn ExpressionConverter>,
    pub(crate) file_metadata_cache: Option<Arc<FileMetadataCache>>,
    pub(crate) projection_pushdown: bool,
    pub(crate) scan_concurrency: Option<usize>,
}

impl ScandalVortexOpener {
    pub(crate) fn split_dynamic_filters(
        &self,
    ) -> (Option<PhysicalExprRef>, Vec<(Vec<String>, Expression)>) {
        let Some(filter) = &self.filter else {
            return (None, Vec::new());
        };
        let (dynamic, exact): (Vec<_>, Vec<_>) =
            split_conjunction(filter).into_iter().partition(|conjunct| {
                DynamicFilterTracking::classify(conjunct).contains_dynamic_filter()
            });
        if dynamic.is_empty() {
            return (Some(Arc::clone(filter)), Vec::new());
        }
        let dynamic = dynamic
            .into_iter()
            .map(|conjunct| {
                let columns = collect_columns(conjunct)
                    .into_iter()
                    .map(|column| column.name().to_string())
                    .collect();
                let key = Arc::as_ptr(conjunct).cast::<()>().addr();
                let expression = self
                    .dynamic_filters
                    .entry(key)
                    .or_insert_with(|| {
                        convert_dynamic_filter(
                            Arc::clone(conjunct),
                            Arc::clone(self.table_schema.file_schema()),
                            Arc::clone(&self.expression_converter),
                        )
                    })
                    .clone();
                (columns, expression)
            })
            .collect();
        (conjunction_opt(exact.into_iter().cloned()), dynamic)
    }
}

fn fold_filter_equalities(
    projection: Expression,
    filters: &[Expression],
    scope: &DType,
) -> Expression {
    filters.iter().fold(projection, |projection, filter| {
        if filter.as_opt::<Compare>().map(|options| options.operator()) != Some(CompareOperator::Eq)
        {
            return projection;
        }
        let (expr, literal) = match (
            filter.child(0).as_opt::<Literal>(),
            filter.child(1).as_opt::<Literal>(),
        ) {
            (None, Some(literal)) => (filter.child(0), literal),
            (Some(literal), None) => (filter.child(1), literal),
            _ => return projection,
        };
        if literal.is_null() || expr.is::<GetItem>() {
            return projection;
        }
        let Ok(dtype) = expr.return_dtype(scope) else {
            return projection;
        };
        let identical_when_equal = match &dtype {
            DType::Bool(_) | DType::Utf8(_) | DType::Binary(_) => true,
            DType::Primitive(ptype, _) => ptype.is_int(),
            _ => false,
        };
        if !identical_when_equal {
            return projection;
        }
        match literal.cast(&dtype) {
            Ok(value) => replace(projection, expr, lit(value)),
            Err(_) => projection,
        }
    })
}

pub(crate) struct PreparedFileScanPlan {
    pub(crate) native_filter: Option<BoundExpression>,
    pub(crate) scan_projection: BoundExpression,
    pub(crate) scan_dtype: DType,
    pub(crate) stream_schema: SchemaRef,
    pub(crate) residual_filter: Option<PhysicalExprRef>,
    pub(crate) leftover_projection: ProjectionExprs,
}

pub(crate) fn lookup_cached_footer(
    file_metadata_cache: Option<&Arc<FileMetadataCache>>,
    file: &PartitionedFile,
    cache_scope: &CacheScope,
) -> Option<Footer> {
    file_metadata_cache
        .and_then(|cache| cache.get(file.path()))
        .filter(|entry| is_cached_metadata_valid(entry, &file.object_meta))
        .and_then(|entry| {
            entry
                .file_metadata
                .as_any()
                .downcast_ref::<CachedVortexMetadata>()
                .filter(|vortex_metadata| vortex_metadata.matches_scope(cache_scope))
                .map(|vortex_metadata| vortex_metadata.footer().clone())
        })
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn prepare_file_scan_plan(
    file_dtype: &DType,
    file: &PartitionedFile,
    session: &VortexSession,
    unified_file_schema: &SchemaRef,
    output_schema: &SchemaRef,
    file_schemas: &FileCache<SchemaRef>,
    expr_adapter_factory: &Arc<dyn PhysicalExprAdapterFactory>,
    expr_converter: &Arc<dyn ExpressionConverter>,
    projection: ProjectionExprs,
    filter: Option<PhysicalExprRef>,
    dynamic_filters: &[(Vec<String>, Expression)],
    has_literal_partition_col: impl Fn(&str) -> bool,
    projection_pushdown: bool,
) -> DFResult<PreparedFileScanPlan> {
    let this_file_schema = if let Some(entry) = file_schemas.get(&file.object_meta.location)
        && entry.value().0.matches_meta(&file.object_meta)
    {
        Arc::clone(&entry.value().1)
    } else {
        let schema = Arc::new(
            calculate_physical_schema(file_dtype, unified_file_schema, &session.arrow()).map_err(
                |e| {
                    exec_datafusion_err!(
                        "Failed to compute the physical schema of {}: {e}",
                        file.path()
                    )
                },
            )?,
        );
        file_schemas.insert(
            file.object_meta.location.clone(),
            (
                ObjectGeneration::from_meta(&file.object_meta),
                Arc::clone(&schema),
            ),
        );
        schema
    };

    let expr_adapter = expr_adapter_factory.create(
        Arc::clone(unified_file_schema),
        Arc::clone(&this_file_schema),
    )?;
    let simplifier = PhysicalExprSimplifier::new(&this_file_schema);

    let filter = filter
        .map(|filter| simplifier.simplify(expr_adapter.rewrite(filter)?))
        .transpose()
        .map_err(|e| exec_datafusion_err!("Failed to adapt filter in {}: {e}", file.path()))?;
    let projection = projection.try_map_exprs(|p| simplifier.simplify(expr_adapter.rewrite(p)?))?;

    let mut native_filters = Vec::new();
    let mut residual_filters = Vec::new();
    if let Some(filter) = &filter {
        if filter.data_type(&this_file_schema)? != DataType::Boolean {
            return Err(exec_datafusion_err!(
                "Filter must be Boolean in {}: {filter}",
                file.path()
            ));
        }
        for expr in split_conjunction(filter) {
            let converted = expr_converter
                .try_convert(expr, &this_file_schema)
                .map_err(|e| {
                    exec_datafusion_err!("Failed to convert filter {expr} in {}: {e}", file.path())
                })?;
            match converted {
                Some(expr) => native_filters.push(expr),
                None => residual_filters.push(Arc::clone(expr)),
            }
        }
    }
    let exact_filters = native_filters.clone();
    native_filters.extend(
        dynamic_filters
            .iter()
            .filter(|(columns, _)| {
                columns.iter().all(|column| {
                    this_file_schema.field_with_name(column).is_ok()
                        && !has_literal_partition_col(column)
                })
            })
            .map(|(_, expression)| expression.clone()),
    );
    let residual_filter = conjunction_opt(residual_filters);
    let native_filter = and_collect(native_filters)
        .map(|filter| filter.bind(file_dtype)?.optimize_recursive())
        .transpose()
        .map_err(|e| {
            exec_datafusion_err!("Couldn't bind Vortex scan filter in {}: {e}", file.path())
        })?;

    let ProcessedProjection {
        scan_projection,
        scan_reference_schema,
        leftover_projection,
    } = if let Some(residual) = &residual_filter {
        raw_projection(&this_file_schema, projection, Some(residual))?
    } else if projection_pushdown {
        expr_converter.split_projection(projection, &this_file_schema, output_schema.as_ref())?
    } else {
        expr_converter.no_pushdown_projection(projection, &this_file_schema)?
    };

    let scan_projection = fold_filter_equalities(scan_projection, &exact_filters, file_dtype)
        .bind(file_dtype)
        .and_then(|projection| projection.optimize_recursive())
        .map_err(|_e| {
            exec_datafusion_err!("Couldn't get the dtype for the underlying Vortex scan")
        })?;
    let scan_dtype = scan_projection.dtype().clone();

    let stream_schema = Arc::new(calculate_physical_schema(
        &scan_dtype,
        &scan_reference_schema,
        &session.arrow(),
    )?);

    let leftover_projection =
        leftover_projection.try_map_exprs(|expr| reassign_expr_columns(expr, &stream_schema))?;
    let residual_filter = residual_filter
        .map(|expr| reassign_expr_columns(expr, &stream_schema))
        .transpose()?;

    Ok(PreparedFileScanPlan {
        native_filter,
        scan_projection,
        scan_dtype,
        stream_schema,
        residual_filter,
        leftover_projection,
    })
}

#[expect(clippy::too_many_arguments)]
pub(crate) fn wrap_record_batch_stream(
    stream: BoxStream<'static, Result<RecordBatch, VortexError>>,
    error_location: String,
    residual_path: String,
    residual_filter: Option<PhysicalExprRef>,
    leftover_projection: &ProjectionExprs,
    stream_schema: &SchemaRef,
    output_schema: SchemaRef,
    native_limit: Option<(u64, SchemaRef)>,
    file_pruner: Option<FilePruner>,
) -> DFResult<BoxStream<'static, DFResult<RecordBatch>>> {
    let projector = leftover_projection.make_projector(stream_schema)?;
    let stream = stream
        .map_err(move |e: VortexError| {
            DataFusionError::External(Box::new(
                e.with_context(format!("Failed to read Vortex file: {error_location}")),
            ))
        })
        .map(move |batch| -> DFResult<Option<RecordBatch>> {
            let mut batch = batch?;
            if let Some(residual) = &residual_filter {
                batch = batch_filter(&batch, residual).map_err(|e| {
                    exec_datafusion_err!(
                        "Failed to evaluate residual filter {residual} in {residual_path}: {e}"
                    )
                })?;
                if batch.num_rows() == 0 {
                    return Ok(None);
                }
            }
            let batch = projector.project_batch(&batch)?;
            let (_, columns, row_count) = batch.into_parts();
            Ok(Some(RecordBatch::try_new_with_options(
                Arc::clone(&output_schema),
                columns,
                &RecordBatchOptions::new().with_row_count(Some(row_count)),
            )?))
        })
        .filter_map(|batch| ready(batch.transpose()))
        .boxed();

    let stream = if let Some((limit, schema)) = native_limit {
        LimitStream::new(
            Box::pin(RecordBatchStreamAdapter::new(schema, stream)),
            0,
            Some(
                usize::try_from(limit)
                    .map_err(|e| exec_datafusion_err!("Invalid scan limit: {e}"))?,
            ),
            BaselineMetrics::new(&ExecutionPlanMetricsSet::new(), 0),
        )
        .boxed()
    } else {
        stream
    };

    if let Some(file_pruner) = file_pruner
        && file_pruner.is_watching()
    {
        Ok(PrunableStream::new(file_pruner, stream).boxed())
    } else {
        Ok(stream)
    }
}

impl FileOpener for ScandalVortexOpener {
    fn open(&self, file: PartitionedFile) -> DFResult<FileOpenFuture> {
        if let Some(shared_scans) = &self.scan_v3_shared_scans
            && let Some(table_scan) = shared_scans.table_scan()
            && table_scan.contains_path(&file.object_meta.location)
        {
            if self.claimed_table_worker.swap(true, Ordering::AcqRel) {
                return Ok(ready(Ok(stream::empty().boxed())).boxed());
            }
            return Ok(open_shared_v3_table_worker(
                self.clone(),
                Arc::clone(shared_scans),
                Arc::clone(table_scan),
            )
            .in_current_span()
            .boxed());
        }

        let output_schema = Arc::new(
            self.projection
                .project_schema(self.table_schema.table_schema())?,
        );
        let session = self.session.clone();
        let cache_scope = self.cache_scope.clone();
        let metrics_registry = Arc::clone(&self.metrics_registry);
        let labels = vec![
            Label::new(PATH_LABEL, file.path().to_string()),
            Label::new(PARTITION_LABEL, self.partition.to_string()),
        ];

        let mut projection = self.projection.clone();
        let (mut filter, dynamic_filters) = self.split_dynamic_filters();

        let reader = self.vortex_reader_factory.create_reader(&file, &session)?;
        let reader: Arc<dyn VortexReadAt> = Arc::new(InstrumentedReadAt::new_with_labels(
            reader,
            metrics_registry.as_ref(),
            labels.clone(),
        ));

        let mut file_pruning_predicate = self.file_pruning_predicate.as_ref().map(Arc::clone);
        let expr_adapter_factory = Arc::clone(&self.expr_adapter_factory);
        let file_metadata_cache = self.file_metadata_cache.as_ref().map(Arc::clone);
        let unified_file_schema = Arc::clone(self.table_schema.file_schema());
        let limit = self.limit;
        let segment_sources = Arc::clone(&self.segment_sources);
        let scan_v3_states = Arc::clone(&self.scan_v3_states);
        let scan_v3_ios = Arc::clone(&self.scan_v3_ios);
        let latency_profile = self.latency_profile;
        let scan_v3_plans = Arc::clone(&self.scan_v3_plans);
        let scan_v3_shared_scans = self.scan_v3_shared_scans.as_ref().map(Arc::clone);
        let scan_v3_priority_order = self.scan_v3_priority_order.clone();
        let file_id_map = self.file_id_map.as_ref().map(Arc::clone);
        let natural_splits = Arc::clone(&self.natural_splits);
        let file_schemas = Arc::clone(&self.file_schemas);
        let has_output_ordering = self.has_output_ordering;
        let scan_concurrency = self.scan_concurrency;
        let file_pruning_cache = self
            .table_schema
            .table_partition_cols()
            .is_empty()
            .then(|| Arc::clone(&self.file_pruning_cache));

        let expr_converter = Arc::clone(&self.expression_converter);
        let projection_pushdown = self.projection_pushdown;

        let predicate_creation_errors = MetricBuilder::new(&self.df_metrics)
            .with_category(MetricCategory::Rows)
            .global_counter("num_predicate_creation_errors");

        #[allow(clippy::disallowed_types)]
        let literal_value_cols = self
            .table_schema
            .table_partition_cols()
            .iter()
            .map(|f| f.name())
            .cloned()
            .zip(file.partition_values.clone())
            .collect::<std::collections::HashMap<String, ScalarValue>>();

        if !literal_value_cols.is_empty() {
            projection = projection.try_map_exprs(|expr| {
                replace_columns_with_literals(Arc::clone(&expr), &literal_value_cols)
            })?;
            filter = filter
                .map(|p| replace_columns_with_literals(p, &literal_value_cols))
                .transpose()?;
            file_pruning_predicate = file_pruning_predicate
                .map(|p| replace_columns_with_literals(p, &literal_value_cols))
                .transpose()?;
        }

        if let Some(file_id) = file_id_map
            .as_ref()
            .and_then(|map| map.get(&file.object_meta.location).copied())
        {
            let file_id_lit: PhysicalExprRef =
                Arc::new(datafusion_physical_expr::expressions::Literal::new(
                    ScalarValue::UInt32(Some(file_id)),
                ));
            projection = projection.try_map_exprs(|expr| {
                expr.transform(|node| {
                    if node.is::<FileIdExpr>() {
                        Ok(Transformed::yes(Arc::clone(&file_id_lit)))
                    } else {
                        Ok(Transformed::no(node))
                    }
                })
                .map(|t| t.data)
            })?;
        }

        Ok(async move {
            let mut file_pruner = file_pruning_predicate.and_then(|predicate| {
                FilePruner::try_new(
                    predicate,
                    &unified_file_schema,
                    &file,
                    predicate_creation_errors,
                    file_pruning_cache,
                )
            });

            if let Some(file_pruner) = file_pruner.as_mut()
                && file_pruner.should_prune_initial().await?
            {
                return Ok(stream::empty().boxed());
            }

            let mut open_opts = session
                .open_options()
                .with_file_size(file.object_meta.size)
                .with_metrics_registry(Arc::clone(&metrics_registry))
                .with_labels(labels);

            let cached_footer =
                lookup_cached_footer(file_metadata_cache.as_ref(), &file, &cache_scope);
            let footer_cache_hit = cached_footer.is_some();

            if let Some(footer) = cached_footer {
                open_opts = open_opts.with_footer(footer);
            }

            let vxf = open_opts
                .open_read(Arc::clone(&reader))
                .await
                .map_err(|e| exec_datafusion_err!("Failed to open Vortex file {e}"))?;

            if !footer_cache_hit && let Some(cache) = &file_metadata_cache {
                cache.put(
                    file.path(),
                    CachedFileMetadataEntry::new(
                        file.object_meta.clone(),
                        Arc::new(CachedVortexMetadata::new(&vxf, cache_scope.clone())),
                    ),
                );
            }

            if vxf.row_count() == 0 {
                return Ok(stream::empty().boxed());
            }

            let PreparedFileScanPlan {
                native_filter,
                scan_projection,
                scan_dtype,
                stream_schema,
                residual_filter,
                leftover_projection,
            } = prepare_file_scan_plan(
                vxf.dtype(),
                &file,
                &session,
                &unified_file_schema,
                &output_schema,
                &file_schemas,
                &expr_adapter_factory,
                &expr_converter,
                projection,
                filter,
                &dynamic_filters,
                |column| literal_value_cols.contains_key(column),
                projection_pushdown,
            )?;

            let byte_range = file
                .range
                .as_ref()
                .map(|range| -> DFResult<Range<u64>> {
                    Ok(Range {
                        start: u64::try_from(range.start).map_err(|_| {
                            exec_datafusion_err!("Vortex file range start is negative")
                        })?,
                        end: u64::try_from(range.end).map_err(|_| {
                            exec_datafusion_err!("Vortex file range end is negative")
                        })?,
                    })
                })
                .transpose()?;

            let stream_target_field = Field::new_struct("", stream_schema.fields().clone(), false);
            let residual_path = file.path().to_string();
            let native_limit = limit
                .filter(|_| residual_filter.is_none())
                .map(|limit| (limit, Arc::clone(&output_schema)));
            let map_batch = move |chunk| to_record_batch(chunk, &stream_target_field, &session);

            let selection = file
                .extensions
                .get::<VortexAccessPlan>()
                .and_then(VortexAccessPlan::selection)
                .cloned();
            let shared_state = shared_scan_v3_state(&scan_v3_states, &file.object_meta);
            let query_plan = scan_v3_plans.get_or_compile_project_with_session(
                native_filter,
                scan_projection,
                vxf.dtype(),
                vxf.session(),
            );
            let num_partitions = scan_v3_shared_scans
                .as_ref()
                .map_or(1, |s| s.num_partitions());
            let row_range = if let Some(bytes) = byte_range
                && (bytes.start != 0 || bytes.end != file.object_meta.size)
            {
                let splits = natural_splits_for_v3_file(
                    natural_splits.as_ref(),
                    &file.object_meta,
                    vxf.footer().layout(),
                    query_plan.split_cols(),
                    &shared_state,
                )?;
                let Some(rows) = split_aligned_row_range(bytes, splits.as_ref()) else {
                    return Ok(stream::empty().boxed());
                };
                Some(rows)
            } else {
                None
            };
            let segment_source = shared_segment_source(
                &segment_sources,
                &file.object_meta,
                vxf.scan_file().segments,
            );
            let file_io = shared_scan_v3_file_io(
                &scan_v3_ios,
                vxf.session(),
                &file.object_meta,
                reader,
                latency_profile,
            );
            let priority_order = scan_v3_priority_order.as_ref().and_then(|(col, desc)| {
                let bound = get_item(col.as_str(), root()).bind(vxf.dtype()).ok()?;
                Some(if *desc {
                    PriorityOrder::descending(bound)
                } else {
                    PriorityOrder::ascending(bound)
                })
            });

            let stream = open_v3_stream(ScanV3Request {
                vxf,
                file_io,
                object_identity: Some(object_identity_from_meta(&file.object_meta)),
                segment_source,
                shared_state,
                query_plan,
                output_dtype: scan_dtype,
                row_range,
                selection,
                limit: limit.filter(|_| residual_filter.is_none()),
                has_output_ordering,
                priority_order,
                scan_concurrency,
                num_partitions,
                map_batch,
            })
            .map_err(|e| exec_datafusion_err!("Failed to create Vortex stream: {e}"))?;

            wrap_record_batch_stream(
                stream,
                file.object_meta.location.to_string(),
                residual_path,
                residual_filter,
                &leftover_projection,
                &stream_schema,
                output_schema,
                native_limit,
                file_pruner,
            )
        }
        .in_current_span()
        .boxed())
    }
}
