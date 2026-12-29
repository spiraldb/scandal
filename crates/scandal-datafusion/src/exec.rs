//! The leaf of a physical plan.

pub(crate) mod aggregate;
mod group_by;
pub(crate) mod position;
pub(crate) mod probe;
mod project;
mod reduce;
mod stream;
pub(crate) mod topk;
mod unnest;

use std::fmt;
use std::sync::{Arc, OnceLock};

use crate::arrow_export::ArrowBatchExport;
use crate::exec::aggregate::{extract_row_scalars, output_agg_batch};
use crate::expr::{convert_dynamic_filter_to_vortex, dynamic_conjuncts, rebind_columns};
use crate::rules::aggregate::AggregateSource;
use crate::rules::unnest::{UnnestInput, UnnestSource};
use crate::{PushedPredicate, remap_physical_expr_to_table};
use arrow_schema::SchemaRef;
use datafusion::arrow::array::{RecordBatch, UInt64Array};
use datafusion::common::config::ConfigOptions;
use datafusion::common::stats::Precision;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{DataFusionError, Result, Statistics, internal_err};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{
    EquivalenceProperties, Partitioning, PhysicalExpr, split_conjunction,
};
use datafusion::physical_plan::execution_plan::{
    Boundedness, EmissionType, ReplaceChildrenOptions, SchedulingType, apply_expression_roots,
};
use datafusion::physical_plan::filter_pushdown::{
    ChildPushdownResult, FilterPushdownPhase, FilterPushdownPropagation, PushedDown,
};
use datafusion::physical_plan::metrics::{
    BaselineMetrics, Count, ExecutionPlanMetricsSet, Metric, MetricBuilder, MetricValue, MetricsSet,
};
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::statistics::StatisticsArgs;
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties};
use futures::stream::try_unfold;
use scandal::condition::Advice;
use scandal::kernel::RowSet;
use scandal::kernel::group_by::PartialMerger;
use scandal::plan::{Emit, FieldOrdinal};
use scandal::scan::{Query, Scan, Stats, TopN, Wanted};
use vortex_array::VortexSessionExecute;
use vortex_arrow::{ArrowExportOptions, CompactBuffers};
use vortex_session::VortexSession;

use crate::host::{Host, Partition};
use crate::table::ScandalTable;
use crate::to_df;

pub(crate) use aggregate::{AggregateEmit, ScandalAggExpr};
pub(crate) use group_by::{GroupByEmit, convert_raw_group_by_record_batch};
pub(crate) use project::ProjectEmit;
pub(crate) use stream::{build_plan_properties, reconcile_column_array};
pub(crate) use unnest::UnnestEmit;
/// Output mode executed by a leaf [`ScandalExec`].
#[derive(Clone, Debug)]
pub enum ScanEmit {
    /// Ordinary projected table columns.
    Columns,
    /// Fused computed expressions evaluated inside the scan (`Emit::Project`).
    Project(Box<ProjectEmit>),
    /// Fused list unnesting (`Emit::Unnest`).
    Unnest(Box<UnnestEmit>),
    /// Compressed streaming partial `GROUP BY` / `DISTINCT` (`Emit::grouped_aggregate`).
    GroupBy(Box<GroupByEmit>),
    /// Scalar ungrouped aggregates (`Emit::scalar_aggregate`, including streaming `COUNT(DISTINCT)`).
    Aggregate(Box<AggregateEmit>),
}

/// Partitions that share one scan. Any of them may produce any row.
pub struct ScandalExec {
    table: ScandalTable,
    /// Columns of the table.
    projection: Vec<usize>,
    filters: Vec<PushedPredicate>,
    /// Owned by operators above, which check them again. Their columns are positions in `projection`.
    dynamic: Vec<Arc<dyn PhysicalExpr>>,
    top_n: Option<TopN>,
    limit: Option<usize>,
    aggregate_rows: Option<std::ops::Range<u64>>,
    pub(super) addresses: Option<RowSet>,
    // The Arrow output may insert an address absent from the physical projection.
    position_slot: Option<usize>,
    emit: ScanEmit,
    schema: SchemaRef,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
    running: OnceLock<Result<Arc<Host>, Arc<DataFusionError>>>,
}

impl ScandalExec {
    pub(crate) fn try_new(
        mut table: ScandalTable,
        mut projection: Vec<usize>,
        filters: Vec<PushedPredicate>,
        limit: Option<usize>,
        partitions: usize,
    ) -> Result<Self> {
        // Keep the virtual position out of physical columns and their ordinals.
        let mut position_slot = None;
        let mut output = None;
        if let Some(fields) = table.2.take()
            && let Some(slot) = projection
                .iter()
                .position(|&i| i == table.0.schema.fields().len())
        {
            output = Some(Arc::new(fields.project(&projection)?));
            position_slot = Some(slot);
            projection.remove(slot);
        }
        let schema = Arc::new(table.0.schema.project(&projection)?);
        let properties = PlanProperties::new(
            match output {
                Some(output) => EquivalenceProperties::new(output),
                None => table.properties(Arc::clone(&schema), &projection, &filters)?,
            },
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        )
        .with_scheduling_type(SchedulingType::Cooperative);
        Ok(Self {
            table,
            projection,
            filters,
            dynamic: vec![],
            top_n: None,
            emit: ScanEmit::Columns,
            limit,
            aggregate_rows: None,
            addresses: None,
            position_slot,
            schema,
            properties: Arc::new(properties),
            metrics: ExecutionPlanMetricsSet::new(),
            running: OnceLock::new(),
        })
    }

    /// The same scan, not started.
    fn fresh(&self) -> Self {
        Self {
            table: self.table.clone(),
            projection: self.projection.clone(),
            filters: self.filters.clone(),
            dynamic: self.dynamic.clone(),
            top_n: self.top_n.clone(),
            emit: self.emit.clone(),
            limit: self.limit,
            aggregate_rows: self.aggregate_rows.clone(),
            addresses: self.addresses.clone(),
            position_slot: self.position_slot,
            schema: Arc::clone(&self.schema),
            properties: Arc::clone(&self.properties),
            metrics: ExecutionPlanMetricsSet::new(),
            running: OnceLock::new(),
        }
    }

    fn positioned(&self) -> bool {
        self.position_slot.is_some() || self.addresses.is_some()
    }

    fn can_emit(&self) -> bool {
        !self.positioned()
            && self.table.projection_pushdown()
            && matches!(self.emit, ScanEmit::Columns)
            && self.top_n.is_none()
    }

    fn partitions(&self) -> usize {
        self.properties.partitioning.partition_count()
    }

    /// Of the execution, if it has begun.
    pub fn stats(&self) -> Option<Stats> {
        Some(self.running.get()?.as_ref().ok()?.scan.stats())
    }

    fn bind_output(&self) -> Result<Emit> {
        let table = &self.table.0;
        Ok(match &self.emit {
            ScanEmit::Project(output) => Emit::Project(output.expression().clone()),
            ScanEmit::Unnest(output) => output.bind(table.plan.dtype())?,
            ScanEmit::Aggregate(output) => {
                AggregateEmit::bind(table.plan.dtype(), output.aggs(), &[])?
            }
            ScanEmit::GroupBy(output) => output.bind_with_distinct_keys(table.plan.dtype())?,
            ScanEmit::Columns => scandal::fields::Path::project(
                table.plan.dtype(),
                self.projection
                    .iter()
                    .map(|field| FieldOrdinal(*field).into())
                    .collect(),
            )
            .map_err(to_df)?,
        })
    }

    fn query(&self) -> Result<Query> {
        let table = &self.table.0;
        let mut advice = vec![];
        for filter in &self.dynamic {
            let input = match &self.emit {
                ScanEmit::Columns => &self.schema,
                ScanEmit::Project(project) => &project.df_projection().input().schema(),
                _ => &table.schema,
            };
            let bound = convert_dynamic_filter_to_vortex(
                filter,
                &self.projection,
                &table.schema,
                input,
                &table.session,
            );
            if let Some(bound) =
                PushedPredicate::bind_conjunction(bound.as_slice(), table.plan.dtype())
                    .map_err(to_df)?
            {
                // Whoever owns it does without the help if the scan cannot use it safely.
                advice.extend(
                    Advice::new(bound)
                        .ok()
                        .map(|a| a.with_integer_lookup(crate::expr::bitmap)),
                );
            }
        }
        // Directory addresses have gaps. Count the input rows across those
        // gaps instead of treating a LIMIT as an address in the first file.
        let mut limit = self.limit;
        let rows = self.aggregate_rows.clone().map(|range| {
            if table.plan.is_dense() {
                return RowSet::from_range(range);
            }
            limit = Some(usize::try_from(range.end - range.start).unwrap_or(usize::MAX));
            RowSet::from_range(range.start..table.plan.rows())
        });
        let wanted = match (limit, &self.top_n) {
            (Some(_), _) if !advice.is_empty() => {
                return internal_err!("a limit below a dynamic filter");
            }
            (Some(limit), _) => Wanted::First(limit as u64),
            (None, Some(top)) => Wanted::TopN(top.clone()),
            (None, None) if advice.is_empty() => Wanted::All,
            (None, None) => Wanted::Candidates(advice),
        };
        Ok(Query {
            rows: rows.or_else(|| self.addresses.clone()),
            filter: PushedPredicate::bind_conjunction(&self.filters, table.plan.dtype())
                .map_err(to_df)?,
            emit: self.bind_output()?,
            ordered: self.properties.output_ordering().is_some()
                || limit.is_some() && self.aggregate_rows.is_some(),
            wanted,
        })
    }

    fn start(&self, task: &TaskContext) -> Result<Arc<Host>> {
        let table = &self.table.0;
        let query = self.query()?;
        Host::start(
            Arc::clone(&table.files),
            &table.session,
            task,
            self.partitions(),
            |mut config| {
                // Leave every untaken batch on the scan. A partition can
                // be dropped immediately after handing off its first batch.
                config.batch_rows = task.session_config().batch_size();
                Scan::open(Arc::clone(&table.plan), query, config)
            },
        )
        .map_err(to_df)
    }

    fn execution(&self, open: impl FnOnce() -> Result<Arc<Host>>) -> Result<&Arc<Host>> {
        self.running
            .get_or_init(|| open().map_err(Arc::new))
            .as_ref()
            .map_err(|e| DataFusionError::Shared(Arc::clone(e)))
    }

    fn join(&self, partition: usize, task: &TaskContext) -> Result<Partition> {
        if partition >= self.partitions() {
            return internal_err!(
                "partition {partition} is outside ScandalExec with {} partitions",
                self.partitions()
            );
        }
        self.execution(|| self.start(task))?.partition(partition)
    }
}

impl AggregateSource for ScandalExec {
    fn emit(&self) -> &ScanEmit {
        &self.emit
    }
    fn table_schema(&self) -> &SchemaRef {
        &self.table.0.schema
    }
    fn table_slot_projection(&self) -> Option<&[usize]> {
        matches!(self.emit, ScanEmit::Columns).then_some(&self.projection)
    }
    fn vortex_session(&self) -> &VortexSession {
        &self.table.0.session
    }
    fn dynamic_filters(&self) -> &[Arc<dyn PhysicalExpr>] {
        &self.dynamic
    }
    fn without_dynamic_filters(&self) -> Self {
        let mut next = self.fresh();
        next.dynamic.clear();
        next
    }
    fn can_reduce(&self) -> bool {
        !self.positioned()
            && !self.filters.iter().any(PushedPredicate::has_residual)
            && !self.needs_survivor_limit()
    }
    fn aggregate_input(
        self: Arc<Self>,
        rows: Option<std::ops::Range<usize>>,
        filter: Option<&Arc<dyn PhysicalExpr>>,
    ) -> Option<Arc<Self>> {
        self.exact_input(rows, filter)
    }
    fn reduced(&self, output: ScanEmit, properties: PlanProperties) -> Self {
        let mut next = self.fresh();
        // Live expressions are bound to the old projection. Preserve
        // their subscriptions when partial states replace that schema.
        if matches!(output, ScanEmit::GroupBy(_))
            && self.aggregate_rows.is_none()
            && !self.dynamic.is_empty()
        {
            next.dynamic = self
                .dynamic
                .iter()
                .filter_map(|expr| {
                    remap_physical_expr_to_table(expr, &self.projection, &self.table.0.schema)
                })
                .collect();
            next.projection = (0..self.table.0.schema.fields().len()).collect();
        } else {
            next.dynamic.clear();
        }
        next.emit = output;
        next.schema = Arc::clone(properties.eq_properties.schema());
        next.properties = Arc::new(properties);
        next
    }
}

impl UnnestSource for ScandalExec {
    fn unnest_input(&self) -> Option<UnnestInput<'_>> {
        if !self.can_emit()
            || self.limit.is_some()
            || self.filters.iter().any(PushedPredicate::has_residual)
        {
            return None;
        }
        Some(UnnestInput {
            schema: &self.table.0.schema,
            session: &self.table.0.session,
            projection: &self.projection,
            predicates: &self.filters,
            dynamic: &self.dynamic,
        })
    }

    fn with_unnest(
        &self,
        properties: PlanProperties,
        parents: Vec<PushedPredicate>,
        dynamic: Vec<Arc<dyn PhysicalExpr>>,
        output: UnnestEmit,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        let Ok(_) = output.bind(self.table.0.plan.dtype()) else {
            return Ok(None);
        };
        let mut next = self.fresh();
        next.emit = ScanEmit::Unnest(Box::new(output));
        next.properties = Arc::new(properties);
        next.schema = Arc::clone(next.properties.eq_properties.schema());
        next.filters = parents;
        next.dynamic = dynamic;
        next.projection = (0..self.table.0.schema.fields().len()).collect();
        Ok(Some(Arc::new(next)))
    }
}

impl fmt::Debug for ScandalExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_as(DisplayFormatType::Verbose, f)
    }
}

impl DisplayAs for ScandalExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let schema = self.schema();
        let names: Vec<_> = schema
            .fields()
            .iter()
            .map(|field| field.name().as_str())
            .collect();
        write!(
            f,
            "ScandalExec: partitions={}, projection=[{}]",
            self.partitions(),
            names.join(", ")
        )?;
        write!(f, ", files={}", self.table.0.files.len())?;
        if let Ok(stats) = self.statistics_from_inputs(&[], &StatisticsArgs::new())
            && stats.num_rows != Precision::Absent
        {
            write!(f, ", estimated_rows={}", stats.num_rows)?;
        }
        if let ScanEmit::Project(project) = &self.emit {
            write!(f, ", emit=project({})", project.expression())?;
        }
        if let ScanEmit::Aggregate(output) = &self.emit {
            write!(f, ", emit=aggregate({:?})", output.aggs())?;
        }
        if let ScanEmit::GroupBy(output) = &self.emit {
            write!(
                f,
                ", emit=group_by({:?}, {:?})",
                output.key_exprs(),
                output.aggs()
            )?;
        }
        if let ScanEmit::Unnest(output) = &self.emit
            && let Ok(Emit::Unnest(spec)) = output.bind(self.table.0.plan.dtype())
        {
            write!(
                f,
                ", emit=unnest({}), element_filter={:?}, post_filter={:?}",
                spec.list_path, spec.element_filter, spec.post_filter
            )?;
        }
        if !self.filters.is_empty() {
            let filters: Vec<_> = self
                .filters
                .iter()
                .map(|filter| filter.expr().to_string())
                .collect();
            write!(f, ", filters=[{}]", filters.join(", "))?;
        }
        if let Some(top) = &self.top_n {
            write!(
                f,
                ", top_n={}, keys={}, complete={}",
                top.limit,
                top.keys.len(),
                top.complete
            )?;
        }
        if !self.dynamic.is_empty() {
            let dynamic: Vec<_> = self.dynamic.iter().map(ToString::to_string).collect();
            write!(f, ", dynamic=[{}]", dynamic.join(", "))?;
        }
        self.limit
            .map_or(Ok(()), |limit| write!(f, ", limit={limit}"))
    }
}

impl ExecutionPlan for ScandalExec {
    fn name(&self) -> &'static str {
        "ScandalExec"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![]
    }

    /// Lets a join see that somebody reads its dynamic filter.
    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        apply_expression_roots(&self.dynamic, f)
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            internal_err!("ScandalExec has no children")
        }
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if children.is_empty() {
            Ok(self)
        } else {
            internal_err!("ScandalExec has no children")
        }
    }

    fn reset_state(self: Arc<Self>) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(self.fresh()))
    }

    fn repartitioned(
        &self,
        target: usize,
        _: &ConfigOptions,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if matches!(self.emit, ScanEmit::Aggregate(_) | ScanEmit::GroupBy(_)) {
            return Ok(None);
        }
        let partitions = target;
        if partitions == self.partitions() {
            return Ok(None);
        }
        let mut next = self.fresh();
        next.properties = Arc::new(
            PlanProperties::clone(&self.properties)
                .with_partitioning(Partitioning::UnknownPartitioning(partitions)),
        );
        Ok(Some(Arc::new(next)))
    }

    fn try_swapping_with_projection(
        &self,
        projection: &ProjectionExec,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        if !self.can_emit() {
            return Ok(None);
        }
        ProjectEmit::push(
            projection,
            self.table.0.plan.dtype(),
            &self.table.0.session,
            |project, expr| {
                let mut next = self.fresh();
                next.schema = project.schema();
                next.properties = Arc::clone(project.properties());
                next.emit = ScanEmit::Project(Box::new(ProjectEmit::new(project, expr)));
                Ok(Arc::new(next))
            },
        )
    }

    fn supports_limit_pushdown(&self) -> bool {
        false
    }
    fn fetch(&self) -> Option<usize> {
        self.limit.filter(|_| self.partitions() == 1)
    }

    /// A limit over all partitions together. Never below a dynamic filter, which would come first here.
    fn with_fetch(&self, limit: Option<usize>) -> Option<Arc<dyn ExecutionPlan>> {
        if self.partitions() != 1
            || matches!(self.emit, ScanEmit::Aggregate(_) | ScanEmit::GroupBy(_))
            || self.top_n.is_some()
            || !self.dynamic.is_empty()
            || self.filters.iter().any(PushedPredicate::has_residual)
        {
            return None;
        }
        let limit = match (self.limit, limit) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (Some(_), None) => return None,
            (None, b) => b,
        };
        let mut next = self.fresh();
        next.limit = limit;
        Some(Arc::new(next))
    }

    /// Takes dynamic filters as hints. Whoever owns them keeps them.
    fn handle_child_pushdown_result(
        &self,
        phase: FilterPushdownPhase,
        result: ChildPushdownResult,
        _: &ConfigOptions,
    ) -> Result<FilterPushdownPropagation<Arc<dyn ExecutionPlan>>> {
        let answer = vec![PushedDown::No; result.parent_filters.len()];
        let answer = FilterPushdownPropagation::with_parent_pushdown_result(answer);
        // They apply after the limit, and here they would come before it.
        if phase != FilterPushdownPhase::Post
            || self.positioned()
            || self.limit.is_some()
            || self.top_n.is_some()
            || matches!(self.emit, ScanEmit::Aggregate(_) | ScanEmit::GroupBy(_))
        {
            return Ok(answer);
        }
        let table_schema = &self.table.0.schema;
        let mut next = self.fresh();
        let mut extend = |expr: Arc<dyn PhysicalExpr>| {
            if !next.dynamic.contains(&expr) {
                next.dynamic.push(expr);
            }
        };
        let incoming = result
            .parent_filters
            .iter()
            .flat_map(|filter| split_conjunction(&filter.filter))
            .flat_map(dynamic_conjuncts);
        match &self.emit {
            ScanEmit::Columns => {
                for filter in incoming.filter(|filter| {
                    remap_physical_expr_to_table(filter, &self.projection, table_schema).is_some()
                }) {
                    extend(Arc::clone(filter));
                }
            }
            ScanEmit::Project(project) => {
                let proj = project.df_projection();
                let input = proj.input().schema();
                for remapped in incoming.filter_map(|filter| {
                    let remapped = rebind_columns(filter, &input, |slot| {
                        proj.expr()
                            .get(slot)?
                            .expr
                            .downcast_ref::<Column>()
                            .map(Column::index)
                    })
                    .ok()?;
                    remap_physical_expr_to_table(&remapped, &self.projection, table_schema)?;
                    Some(remapped)
                }) {
                    extend(remapped);
                }
            }
            ScanEmit::Unnest(unnest) => {
                for remapped in incoming.filter_map(|filter| {
                    let remapped = rebind_columns(filter, table_schema, |slot| {
                        unnest.parent_table_column(slot)
                    })
                    .ok()?;
                    remap_physical_expr_to_table(&remapped, &self.projection, table_schema)?;
                    Some(remapped)
                }) {
                    extend(remapped);
                }
            }
            ScanEmit::Aggregate(_) | ScanEmit::GroupBy(_) => {}
        }
        Ok(if next.dynamic.len() > self.dynamic.len() {
            answer.with_updated_node(Arc::new(next))
        } else {
            answer
        })
    }

    fn statistics_from_inputs(
        &self,
        _: &[Arc<Statistics>],
        args: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let unknown = || Statistics::new_unknown(&self.schema());
        if let ScanEmit::Aggregate(agg) = &self.emit
            && !agg.streams_partials()
        {
            // Each partition merges its states and emits one row even on empty input.
            let rows = args.partition().map_or(self.partitions(), |_| 1);
            let mut stats = unknown();
            stats.num_rows = Precision::Exact(rows);
            stats.calculate_total_byte_size(&self.schema);
            return Ok(Arc::new(stats));
        }
        // A shared scan assigns batches to partitions only at execution.
        if (args.partition().is_some() && self.partitions() != 1)
            || self.positioned()
            || self.top_n.is_some()
        {
            return Ok(Arc::new(unknown()));
        }
        let input = |schema: &SchemaRef| {
            Arc::new(self.table.scan_statistics(
                &self.projection,
                schema,
                &self.filters,
                !self.dynamic.is_empty(),
                self.limit,
            ))
        };
        match &self.emit {
            ScanEmit::Columns => Ok(input(&self.schema)),
            ScanEmit::Project(project) => {
                let projection = project.df_projection();
                projection.statistics_from_inputs(&[input(&projection.input().schema())], args)
            }
            _ => Ok(Arc::new(unknown())),
        }
    }

    fn metrics(&self) -> Option<MetricsSet> {
        let mut metrics = self.metrics.clone_inner();
        if let Some(stats) = self.stats() {
            for (name, value) in stats.metrics() {
                let count = Count::new();
                count.add(usize::try_from(value).unwrap_or(usize::MAX));
                metrics.push(Arc::new(Metric::new(
                    MetricValue::Count { name, count },
                    None,
                )));
            }
        }
        Some(metrics)
    }

    fn execute(
        &self,
        partition: usize,
        task: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let position = self.position_slot;
        let schema = self.schema();
        let share = self.join(partition, &task)?;
        let session = &self.table.0.session;
        let export = ArrowBatchExport::identity(Arc::clone(&self.schema), session);
        let metrics = BaselineMetrics::new(&self.metrics, partition);
        let bytes = MetricBuilder::new(&self.metrics).counter("encoded_bytes", partition);
        let stream_schema = Arc::clone(&schema);
        let output = self.emit.clone();
        if let ScanEmit::Aggregate(agg) = &output
            && !agg.streams_partials()
        {
            let emit = self.bind_output()?;
            let mut merge = PartialMerger::new(emit.aggregates(), AggregateEmit::accepts_parallel)
                .map_err(to_df)?;
            let agg = agg.clone();
            let mut ctx = session.create_execution_ctx();
            let mut share = share;
            let stream = futures::stream::once(async move {
                while share
                    .next(|batch| {
                        bytes.add(usize::try_from(batch.array.nbytes()).unwrap_or(usize::MAX));
                        merge.merge(&batch.array, &mut ctx).map_err(to_df)
                    })
                    .await?
                    .is_some()
                {}
                let row = share.export(|| {
                    let states = merge.finish().map_err(to_df)?;
                    output_agg_batch(&mut ctx, agg.aggs(), states.into_iter().map(Some), &schema)
                })?;
                metrics.record_output(1);
                Ok(row)
            });
            return Ok(Box::pin(RecordBatchStreamAdapter::new(
                Arc::clone(&self.schema),
                Box::pin(stream),
            )));
        }
        let state = (
            bytes,
            share,
            session.create_execution_ctx(),
            export,
            metrics,
            output,
            schema,
        );
        let options = ArrowExportOptions::default().with(CompactBuffers(false));
        let stream = try_unfold(
            (state, options),
            move |((bytes, mut share, mut ctx, export, metrics, output, schema), options)| async move {
                let Some(batch) = share
                    .next(|batch| {
                        bytes.add(usize::try_from(batch.array.nbytes()).unwrap_or(usize::MAX));
                        let batch = match &output {
                            ScanEmit::GroupBy(group) => export.export_with(
                                batch.array,
                                &options,
                                &mut ctx,
                                to_df,
                                Into::into,
                                |raw, schema, _, _| {
                                    convert_raw_group_by_record_batch(
                                        &raw,
                                        group.key_exprs().len(),
                                        group.aggs(),
                                        schema,
                                    )
                                },
                            )?,
                            ScanEmit::Aggregate(agg) => {
                                let states =
                                    extract_row_scalars(batch.array, &mut ctx, agg.aggs().len())?;
                                output_agg_batch(
                                    &mut ctx,
                                    agg.aggs(),
                                    states.into_iter().map(Some),
                                    &schema,
                                )?
                            }
                            _ => {
                                let ids =
                                    position.map(|i| (i, UInt64Array::from(batch.positions())));
                                let result = export
                                    .export(batch.array, &options, &mut ctx)
                                    .map_err(to_df)?;
                                if let Some((i, ids)) = ids {
                                    let mut columns = result.columns().to_vec();
                                    columns.insert(i, Arc::new(ids));
                                    RecordBatch::try_new(Arc::clone(&schema), columns)?
                                } else {
                                    result
                                }
                            }
                        };
                        Ok(batch)
                    })
                    .await?
                else {
                    return Ok(None);
                };
                metrics.record_output(batch.num_rows());
                Ok(Some((
                    batch,
                    (
                        (bytes, share, ctx, export, metrics, output, schema),
                        options,
                    ),
                )))
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            stream_schema,
            Box::pin(stream),
        )))
    }
}

#[cfg(test)]
#[tokio::test]
async fn a_final_conversion_error_reaches_a_late_partition() {
    let dir = tempfile::tempdir().unwrap();
    let table = crate::tests::export_table(&dir).await;
    let exec = ScandalExec::try_new(table, vec![0], vec![], None, 2).unwrap();
    let task = TaskContext::default();
    let mut first = exec.join(0, &task).unwrap();
    while first.next(|_| Ok(())).await.unwrap().is_some() {}
    let error: Result<()> = first.export(|| internal_err!("bad final state"));
    assert!(error.is_err());
    let mut late = exec.join(1, &task).unwrap();
    let error = late.next(|_| Ok(())).await.unwrap_err();
    assert!(error.to_string().contains("bad final state"));
}

#[cfg(test)]
#[tokio::test]
async fn a_peer_can_drain_everything_while_the_first_export_is_held() {
    let dir = tempfile::tempdir().unwrap();
    let table = crate::tests::export_table(&dir).await;
    let exec = ScandalExec::try_new(table, vec![0], vec![], None, 2).unwrap();
    let config = datafusion::prelude::SessionConfig::new().with_batch_size(256);
    let task = datafusion::prelude::SessionContext::new_with_config(config).task_ctx();
    let mut first = exec.join(0, &task).unwrap();
    let mut peer = exec.join(1, &task).unwrap();
    // Stop between taking the batch and handing one batch to DataFusion.
    let held = first.next(Ok).await.unwrap().unwrap();
    let mut rows = 0;
    while let Some(n) = peer.next(|b| Ok(b.array.len())).await.unwrap() {
        rows += n;
    }
    assert_eq!(rows, 70_000 - 256);
    assert_eq!(held.array.len(), 256);
}

#[cfg(test)]
#[tokio::test]
async fn invalid_partition_does_not_start_an_execution() {
    let dir = tempfile::tempdir().unwrap();
    let table = crate::tests::export_table(&dir).await;
    let exec = ScandalExec::try_new(table, vec![0], vec![], None, 1).unwrap();
    let task = Arc::new(TaskContext::default());
    assert!(exec.execute(1, Arc::clone(&task)).is_err());
    assert!(exec.stats().is_none());
    assert!(exec.execute(0, task).is_ok());
}

#[cfg(test)]
#[tokio::test]
async fn stats_are_available_during_initialization() {
    let dir = tempfile::tempdir().unwrap();
    let table = crate::tests::export_table(&dir).await;
    let exec = ScandalExec::try_new(table, vec![0], vec![], None, 1).unwrap();
    exec.execution(|| {
        assert!(exec.stats().is_none());
        exec.start(&TaskContext::default())
    })
    .unwrap();
    assert!(exec.stats().is_some());
}
