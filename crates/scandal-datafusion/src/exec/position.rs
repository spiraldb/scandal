//! Physical addresses stay in the original directory through selection and deletes.
use super::*;
use arrow_schema::DataType;
use datafusion::arrow::array::{Array, RecordBatch, UInt32Array, UInt64Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{ScalarValue, plan_datafusion_err};
use datafusion::logical_expr::{Expr, JoinType, Operator};
use datafusion::physical_expr::EquivalenceProperties;
use datafusion::physical_expr::equivalence::join_equivalence_properties;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::coop::make_cooperative;
use datafusion::physical_plan::statistics::ChildStats;
use datafusion::physical_plan::{ExecutionPlanProperties, joins::HashJoinExec};
use futures::{TryStreamExt, stream};

type Plan = Arc<dyn ExecutionPlan>;

pub(crate) fn restriction(schema: &SchemaRef, expr: &Expr) -> Option<RowSet> {
    let name = schema.fields().last()?.name();
    let key = |e: &Expr| matches!(e, Expr::Column(c) if c.name == *name);
    let literal = |e: &Expr| match e {
        Expr::Literal(ScalarValue::UInt64(Some(x)), _) => Some(*x),
        Expr::Literal(ScalarValue::Int64(Some(x)), _) => u64::try_from(*x).ok(),
        _ => None,
    };
    let mut ids = match expr {
        Expr::BinaryExpr(b) if b.op == Operator::Eq => {
            if key(&b.left) {
                vec![literal(&b.right)?]
            } else if key(&b.right) {
                vec![literal(&b.left)?]
            } else {
                return None;
            }
        }
        Expr::InList(list) if !list.negated && key(&list.expr) => {
            list.list.iter().map(literal).collect::<Option<Vec<_>>>()?
        }
        _ => return None,
    };
    ids.retain(|i| *i != u64::MAX);
    RowSet::from_indices(ids).ok()
}

#[derive(Debug, Clone)]
struct PositionGather {
    table: ScandalTable,
    fields: Vec<usize>,
    slot: usize,
    input: Plan,
    key: usize,
    left: bool,
    properties: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl PositionGather {
    fn properties_for(input: &Plan, schema: SchemaRef, left: bool) -> Result<Arc<PlanProperties>> {
        let probe = input.equivalence_properties().clone();
        let width = schema.fields().len() - input.schema().fields().len();
        let start = if left {
            0
        } else {
            input.schema().fields().len()
        };
        let payload = EquivalenceProperties::new(Arc::new(
            schema.project(&(start..start + width).collect::<Vec<_>>())?,
        ));
        let (l, r) = if left {
            (payload, probe)
        } else {
            (probe, payload)
        };
        let eq =
            join_equivalence_properties(l, r, &JoinType::Inner, schema, &[!left, left], None, &[])?;
        Ok(Arc::new(
            PlanProperties::new(
                eq,
                Partitioning::UnknownPartitioning(input.output_partitioning().partition_count()),
                EmissionType::Incremental,
                Boundedness::Bounded,
            )
            .with_scheduling_type(SchedulingType::Cooperative),
        ))
    }
}

impl DisplayAs for PositionGather {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for PositionGather {
    fn name(&self) -> &'static str {
        "PositionGather"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Plan> {
        vec![&self.input]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn replace_children(
        self: Arc<Self>,
        children: Vec<Plan>,
        _: ReplaceChildrenOptions,
    ) -> Result<Plan> {
        let [input] = children.as_slice() else {
            return internal_err!("position gather needs one input");
        };
        let mut next = (*self).clone();
        next.input = Arc::clone(input);
        next.properties = Self::properties_for(input, self.schema(), self.left)?;
        next.metrics = ExecutionPlanMetricsSet::new();
        Ok(Arc::new(next))
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(
                datafusion::physical_plan::execution_plan::ChildrenPropertiesMode::Recompute,
            ),
        )
    }
    fn maintains_input_order(&self) -> Vec<bool> {
        vec![true]
    }
    fn child_stats_requests(&self, partition: Option<usize>) -> Vec<ChildStats> {
        vec![ChildStats::At(partition)]
    }
    fn statistics_from_inputs(
        &self,
        inputs: &[Arc<Statistics>],
        _: &StatisticsArgs,
    ) -> Result<Arc<Statistics>> {
        let schema = self.schema();
        let mut stats = Statistics::new_unknown(&schema);
        let Some(input) = inputs.first() else {
            return Ok(Arc::new(stats));
        };
        // At most one match per probe, even if addresses repeat.
        stats.num_rows = match input.num_rows {
            Precision::Exact(0) => Precision::Exact(0),
            n => n.to_inexact(),
        };
        let width = self.fields.len() + 1;
        let (probe, address) = if self.left {
            (width, self.slot)
        } else {
            (0, self.input.schema().fields().len() + self.slot)
        };
        for (target, source) in stats.column_statistics[probe..]
            .iter_mut()
            .zip(&input.column_statistics)
        {
            *target = source.clone().to_inexact();
        }
        stats.column_statistics[probe + self.key].null_count = Precision::Exact(0);
        stats.column_statistics[address] = stats.column_statistics[probe + self.key].clone();
        stats.calculate_total_byte_size(&schema);
        Ok(Arc::new(stats))
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }
    fn execute(
        &self,
        partition: usize,
        task: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let (input, key, left, slot) = (&self.input, self.key, self.left, self.slot);
        let size = task.session_config().batch_size();
        let input =
            input
                .execute(partition, Arc::clone(&task))?
                .map_ok(move |b| {
                    stream::iter((0..b.num_rows()).step_by(size).map(move |i| {
                        Ok::<_, DataFusionError>(b.slice(i, size.min(b.num_rows() - i)))
                    }))
                })
                .try_flatten();
        let table = self.table.clone();
        let fields = self.fields.clone();
        let schema = self.schema();
        let baseline = BaselineMetrics::new(&self.metrics, partition);
        let metrics = self.metrics.clone();
        let stream = try_unfold(
            (input, None, table, fields, task, schema),
            move |(mut input, take, table, fields, task, schema): (
                _,
                Option<crate::Take>,
                ScandalTable,
                Vec<usize>,
                Arc<TaskContext>,
                SchemaRef,
            )| {
                let metrics = metrics.clone();
                async move {
                    let mut take = match take {
                        Some(t) => t,
                        None => {
                            let mut take = table.take(fields.clone(), &task).await?;
                            take.report_to(metrics, partition);
                            take
                        }
                    };
                    let Some(batch) = input.try_next().await? else {
                        take.end();
                        take.next_batch().await?;
                        return Ok(None);
                    };
                    let ids = batch
                        .column(key)
                        .as_any()
                        .downcast_ref::<UInt64Array>()
                        .ok_or_else(|| plan_datafusion_err!("expected UInt64 positions"))?;
                    take.announce(0, ids.iter().map(|i| i.unwrap_or(u64::MAX)).collect())?;
                    let crate::TakeBatch {
                        batch: payload,
                        missing,
                        ..
                    } = take
                        .next_batch()
                        .await?
                        .ok_or_else(|| plan_datafusion_err!("missing delivery"))?;
                    let count = u32::try_from(batch.num_rows())
                        .map_err(|_| plan_datafusion_err!("position batch too large"))?;
                    let mut absent = missing.into_iter().peekable();
                    let keep = UInt32Array::from_iter_values(
                        (0..count).filter(|i| absent.next_if_eq(i).is_none()),
                    );
                    let batch = take_record_batch(&batch, &keep)?;
                    let mut columns = payload.columns().to_vec();
                    columns.insert(slot, Arc::clone(batch.column(key)));
                    if left {
                        columns.extend_from_slice(batch.columns());
                    } else {
                        columns.splice(0..0, batch.columns().iter().cloned());
                    }
                    let out = RecordBatch::try_new(Arc::clone(&schema), columns)?;
                    Ok(Some((
                        out,
                        (input, Some(take), table, fields, task, schema),
                    )))
                }
            },
        )
        .inspect_ok(move |batch| baseline.record_output(batch.num_rows()));
        Ok(make_cooperative(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        ))))
    }
}

/// Recognize a bare position equality before DataFusion inserts exchanges.
#[derive(Debug)]
pub(crate) struct PositionJoin;
impl PhysicalOptimizerRule for PositionJoin {
    fn name(&self) -> &'static str {
        "scandal_position_join"
    }
    fn schema_check(&self) -> bool {
        true
    }
    fn optimize(&self, plan: Plan, _: &ConfigOptions) -> Result<Plan> {
        Ok(plan
            .transform_up(|node| {
                if let Some(j) = node.downcast_ref::<HashJoinExec>()
                    && *j.join_type() == JoinType::Inner
                    && j.dynamic_expressions_produced().is_empty()
                    && j.filter().is_none()
                    && j.fetch().is_none()
                    && !j.contains_projection()
                    && let [(l, r)] = j.on()
                {
                    for (source, addr, input, key, left) in [
                        (j.left(), l, j.right(), r, true),
                        (j.right(), r, j.left(), l, false),
                    ] {
                        if let Some(file) = source.downcast_ref::<ScandalExec>()
                            && let Some(slot) = file.position_slot
                            && file.filters.is_empty()
                            && file.dynamic.is_empty()
                            && file.top_n.is_none()
                            && matches!(file.emit, ScanEmit::Columns)
                            && file.addresses.is_none()
                            && file.limit.is_none()
                            && file.skip == 0
                            && let Some(col) = addr.downcast_ref::<Column>()
                            && col.index() == slot
                            && let Some(col) = key.downcast_ref::<Column>()
                            && input.schema().field(col.index()).data_type() == &DataType::UInt64
                            && matches!(input.boundedness(), Boundedness::Bounded)
                        {
                            return Ok(Transformed::yes(Arc::new(PositionGather {
                                table: file.table.clone(),
                                fields: file.projection.clone(),
                                slot,
                                input: Arc::clone(input),
                                key: col.index(),
                                left,
                                properties: PositionGather::properties_for(
                                    input,
                                    node.schema(),
                                    left,
                                )?,
                                metrics: ExecutionPlanMetricsSet::new(),
                            })));
                        }
                    }
                }
                Ok(Transformed::no(node))
            })?
            .data)
    }
}
