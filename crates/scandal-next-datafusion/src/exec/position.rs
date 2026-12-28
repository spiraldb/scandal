//! Physical addresses stay in the original directory through selection and deletes.
use super::*;
use arrow_schema::DataType;
use datafusion::arrow::array::{Array, RecordBatch, UInt32Array, UInt64Array};
use datafusion::arrow::compute::take_record_batch;
use datafusion::catalog::Session;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{ScalarValue, plan_datafusion_err};
use datafusion::logical_expr::{Expr, JoinType, Operator};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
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

/// A positioned scan, or a Gather driven by the opposite input of an inner join.
#[derive(Debug)]
pub(crate) struct PositionExec {
    base: NextExec,
    slot: Option<usize>,
    // Input, address column and whether the file was the left child.
    input: Option<(Plan, usize, bool)>,
    properties: Arc<PlanProperties>,
}

impl PositionExec {
    pub(crate) fn scan(
        table: NextTable,
        schema: &SchemaRef,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Plan> {
        let pos = schema.fields().len() - 1;
        let mut fields = projection.map_or_else(|| (0..=pos).collect::<Vec<_>>(), |p| p.to_vec());
        let output = Arc::new(schema.project(&fields)?);
        let slot = fields.iter().position(|i| *i == pos);
        if let Some(i) = slot {
            fields.remove(i);
        }
        let mut base = NextExec::try_new(
            table,
            fields,
            vec![],
            limit,
            state.config().target_partitions(),
        )?;
        for filter in filters {
            let Some(ids) = restriction(schema, filter) else {
                let translated = base.table.translate(filter);
                if !translated.is_exact() {
                    base.limit = None;
                }
                if let Some(predicate) = translated.into_predicate() {
                    base.filters.push(predicate);
                }
                continue;
            };
            base.addresses = Some(
                base.addresses
                    .map_or_else(|| ids.clone(), |r| r.intersect(&ids)),
            );
        }
        if slot.is_none() && base.addresses.is_none() {
            return Ok(Arc::new(base));
        }
        Ok(Self::build(base, slot, None, output))
    }

    fn build(
        base: NextExec,
        slot: Option<usize>,
        input: Option<(Plan, usize, bool)>,
        schema: SchemaRef,
    ) -> Plan {
        let partitions = input.as_ref().map_or_else(
            || base.partitions(),
            |(p, _, _)| p.output_partitioning().partition_count(),
        );
        let properties = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(schema),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Arc::new(Self {
            base,
            slot,
            input,
            properties,
        })
    }

    fn gather(
        &self,
        partition: usize,
        task: Arc<TaskContext>,
        input: &Plan,
        key: usize,
        left: bool,
    ) -> Result<SendableRecordBatchStream> {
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
        let table = self.base.table.clone();
        let fields = self.base.projection.clone();
        let schema = self.schema();
        let slot = self
            .slot
            .ok_or_else(|| plan_datafusion_err!("missing address"))?;
        let stream = try_unfold(
            (input, None, table, fields, task, schema),
            move |(mut input, take, table, fields, task, schema): (
                _,
                Option<crate::Take>,
                NextTable,
                Vec<usize>,
                Arc<TaskContext>,
                SchemaRef,
            )| async move {
                let mut take = match take {
                    Some(t) => t,
                    None => table.take(fields.clone(), &task).await?,
                };
                let Some(batch) = input.try_next().await? else {
                    take.end();
                    take.try_next().await?;
                    return Ok(None);
                };
                let ids = batch
                    .column(key)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or_else(|| plan_datafusion_err!("expected UInt64 positions"))?;
                take.announce(0, ids.iter().map(|i| i.unwrap_or(u64::MAX)).collect())?;
                let (_, payload, missing) = take
                    .arrow()
                    .try_next()
                    .await?
                    .ok_or_else(|| plan_datafusion_err!("missing delivery"))?;
                let mut absent = missing.into_iter().peekable();
                let keep = UInt32Array::from_iter_values(
                    (0..batch.num_rows() as u32).filter(|i| absent.next_if_eq(i).is_none()),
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
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}

impl DisplayAs for PositionExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

impl ExecutionPlan for PositionExec {
    fn name(&self) -> &'static str {
        if self.input.is_some() {
            "PositionGather"
        } else {
            "PositionScan"
        }
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }
    fn children(&self) -> Vec<&Plan> {
        self.input.iter().map(|i| &i.0).collect()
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
        let input = match (&self.input, children.as_slice()) {
            (None, []) => None,
            (Some((_, key, left)), [plan]) => Some((Arc::clone(plan), *key, *left)),
            _ => return internal_err!("wrong number of position inputs"),
        };
        Ok(Self::build(
            self.base.fresh(),
            self.slot,
            input,
            self.schema(),
        ))
    }
    fn with_new_children(self: Arc<Self>, children: Vec<Plan>) -> Result<Plan> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(
                datafusion::physical_plan::execution_plan::ChildrenPropertiesMode::Recompute,
            ),
        )
    }
    fn execute(
        &self,
        partition: usize,
        task: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        if let Some((input, key, left)) = &self.input {
            return self.gather(partition, task, input, *key, *left);
        }
        let Some(slot) = self.slot else {
            return self.base.execute(partition, task);
        };
        let share = self.base.join(partition, &task)?;
        let session = &self.base.table.0.session;
        let export = ArrowBatchExport::identity(self.base.schema(), session);
        let state = (share, session.create_execution_ctx(), export, self.schema());
        let stream = try_unfold(
            state,
            move |(mut share, mut ctx, export, schema)| async move {
                let next = share
                    .next(|batch| {
                        let ids = UInt64Array::from(batch.positions());
                        let options = ArrowExportOptions::default().with(CompactBuffers(false));
                        let mut cols = export
                            .export(batch.array, &options, &mut ctx)
                            .map_err(to_df)?
                            .columns()
                            .to_vec();
                        cols.insert(slot, Arc::new(ids));
                        Ok(RecordBatch::try_new(Arc::clone(&schema), cols)?)
                    })
                    .await?;
                Ok(next.map(|batch| (batch, (share, ctx, export, schema))))
            },
        );
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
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
                        if let Some(file) = source.downcast_ref::<PositionExec>()
                            && file.input.is_none()
                            && file.base.filters.is_empty()
                            && file.base.dynamic.is_empty()
                            && file.base.top_n.is_none()
                            && matches!(file.base.emit, ScanEmit::Columns)
                            && file.base.addresses.is_none()
                            && file.base.limit.is_none()
                            && let Some(col) = addr.downcast_ref::<Column>()
                            && Some(col.index()) == file.slot
                            && let Some(col) = key.downcast_ref::<Column>()
                            && input.schema().field(col.index()).data_type() == &DataType::UInt64
                            && matches!(input.boundedness(), Boundedness::Bounded)
                        {
                            return Ok(Transformed::yes(PositionExec::build(
                                file.base.fresh(),
                                file.slot,
                                Some((Arc::clone(input), col.index(), left)),
                                node.schema(),
                            )));
                        }
                    }
                }
                Ok(Transformed::no(node))
            })?
            .data)
    }
}
