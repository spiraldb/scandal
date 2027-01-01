use super::*;
use datafusion::physical_expr::{Partitioning, PhysicalSortExpr};
use datafusion::physical_plan::execution_plan::reset_plan_states;
use datafusion::physical_plan::repartition::RepartitionExec;

#[tokio::test]
async fn physical_filter_and_skip_count_only_survivors() -> datafusion::common::Result<()> {
    let dir = TempDir::new()?;
    let table = export_table(&dir).await;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(4));
    let scan = table.scan(&ctx.state(), None, &[], None).await?;
    let schema = scan.schema();
    let predicate = binary(col("b", &schema)?, Operator::Gt, lit(69995i64), &schema)?;
    let plan = Arc::new(FilterExecBuilder::new(predicate, scan).build()?);
    let pushed = FilterPushdown::new().optimize(plan, &ConfigOptions::default())?;
    assert!(pushed.is::<ScandalExec>(), "{pushed:?}");
    let rows = collect(pushed, ctx.task_ctx()).await?;
    assert_eq!(rows.iter().map(RecordBatch::num_rows).sum::<usize>(), 4);

    ctx.register_table("t", Arc::new(table))?;
    for (sql, expected) in [
        ("select b from t limit 5 offset 69998", 2),
        ("select b from t limit 5 offset 90000", 0),
        ("select b from t where b > 69990 limit 5 offset 7", 2),
    ] {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        let text = displayable(plan.as_ref()).indent(false).to_string();
        if sql.ends_with("69998") {
            assert!(text.contains("skip=69998"), "{text}");
        }
        let batches = collect(plan, ctx.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected,
            "{text}"
        );
    }
    Ok(())
}

#[tokio::test]
async fn filters_stop_at_a_scan_limit_after_repartitioning() -> datafusion::common::Result<()> {
    let dir = TempDir::new()?;
    let table = export_table(&dir).await;
    let ctx = SessionContext::new_with_config(SessionConfig::new().with_target_partitions(1));
    let config = ConfigOptions::default();
    let scan = table.scan(&ctx.state(), None, &[], None).await?;
    let b = col("b", &scan.schema())?;
    let inner = binary(Arc::clone(&b), Operator::Gt, lit(69990i64), &scan.schema())?;
    let outer = binary(Arc::clone(&b), Operator::Gt, lit(69995i64), &scan.schema())?;
    let filtered = FilterExecBuilder::new(inner, scan)
        .with_fetch(Some(3))
        .build()?;
    let filtered: Arc<dyn ExecutionPlan> = Arc::new(filtered);
    let plan = Arc::new(FilterExecBuilder::new(outer, Arc::clone(&filtered)).build()?);
    let pushed = FilterPushdown::new().optimize(plan, &config)?;
    // Only the inner predicate can move. Its fetch follows it into the scan.
    let limited = pushed.children()[0];
    assert!(limited.is::<ScandalExec>());
    assert_eq!(limited.fetch(), Some(3));
    assert!(
        collect(Arc::clone(&pushed), ctx.task_ctx())
            .await?
            .iter()
            .all(|b| b.num_rows() == 0)
    );

    // A global scan limit survives a change in partition count, but can
    // no longer be reported as a per-partition fetch.
    let shared = limited.repartitioned(4, &config)?.unwrap();
    assert_eq!(shared.fetch(), None);
    let top = |input| -> datafusion::common::Result<Arc<dyn ExecutionPlan>> {
        let split = RepartitionExec::try_new(input, Partitioning::RoundRobinBatch(2))?;
        let merged = Arc::new(CoalescePartitionsExec::new(Arc::new(split)));
        let order = [PhysicalSortExpr::new_default(Arc::clone(&b))].into();
        Ok(Arc::new(SortExec::new(order, merged).with_fetch(Some(2))))
    };
    let expected = collect(top(filtered)?, ctx.task_ctx()).await?;
    for input in [reset_plan_states(Arc::clone(limited))?, shared] {
        let plan = FilterPushdown::new_post_optimization().optimize(top(input)?, &config)?;
        let text = displayable(plan.as_ref()).indent(false).to_string();
        assert!(!text.contains("dynamic=["), "{text}");
        assert_eq!(collect(plan, ctx.task_ctx()).await?, expected, "{text}");
    }
    Ok(())
}

fn hint(
    plan: &dyn ExecutionPlan,
    slot: usize,
    value: ScalarValue,
) -> datafusion::common::Result<Option<Arc<dyn ExecutionPlan>>> {
    let schema = plan.schema();
    let key = col(schema.field(slot).name(), &schema)?;
    let filter = Arc::new(DynamicFilterPhysicalExpr::new(
        vec![Arc::clone(&key)],
        binary(key, Operator::Eq, lit(value), &schema)?,
    ));
    Ok(plan
        .handle_child_pushdown_result(
            FilterPushdownPhase::Post,
            ChildPushdownResult {
                parent_filters: vec![ChildFilterPushdownResult {
                    filter,
                    child_results: vec![],
                }],
                self_filters: vec![],
            },
            &ConfigOptions::default(),
        )?
        .updated_node)
}

#[tokio::test]
async fn late_hints_on_projected_inputs_and_group_keys() -> datafusion::common::Result<()> {
    let dir = TempDir::new()?;
    let ctx = SessionContext::new_with_state(
        crate::register_rules(
            SessionStateBuilder::new()
                .with_config(SessionConfig::new().with_target_partitions(1))
                .with_default_features(),
        )
        .build(),
    );
    ctx.register_table("t", Arc::new(export_table(&dir).await))?;
    for (sql, value, expected) in [
        (
            "select b<4 as small from t",
            ScalarValue::Boolean(Some(true)),
            4,
        ),
        (
            "select b,count(*) from t group by b",
            ScalarValue::Int64(Some(7)),
            1,
        ),
    ] {
        let plan = ctx.sql(sql).await?.create_physical_plan().await?;
        let mut leaf = &plan;
        while !leaf.children().is_empty() {
            leaf = leaf.children()[0];
        }
        let text = displayable(plan.as_ref()).indent(false).to_string();
        assert!(text.contains("emit="), "{text}");
        if leaf.schema().fields().len() > 1 {
            assert!(hint(leaf.as_ref(), 1, ScalarValue::Int64(Some(7)))?.is_none());
        }
        let scan = hint(leaf.as_ref(), 0, value)?.unwrap();
        let batches = collect(scan, ctx.task_ctx()).await?;
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected,
            "{text}"
        );
    }
    Ok(())
}
