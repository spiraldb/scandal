// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Parity and plan-shape tests for [`VortexAggregatePushdownRule`], [`VortexTopKOptimizeRule`],
//! and [`VortexUnnestOptimizeRule`].
#![allow(
    clippy::tests_outside_test_module,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::redundant_clone
)]

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

use std::sync::Arc;

use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::datasource::listing::ListingOptions;
use datafusion::datasource::listing::ListingTable;
use datafusion::datasource::listing::ListingTableConfig;
use datafusion::datasource::listing::ListingTableUrl;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_optimizer::optimizer::PhysicalOptimizer;
use datafusion::prelude::SessionConfig;
use datafusion::prelude::SessionContext;
use datafusion_physical_plan::ExecutionPlan;
use datafusion_physical_plan::displayable;
use scandal::host::VortexReadAtDriver;
use scandal::io::IoLimits;
use scandal::io::IoScheduler;
use scandal::plan::Emit;
use scandal::scan::DriveStep;
use scandal::scan::InlineExecutor;
use scandal::scan::OrderMode;
use scandal::scan::Scan;
use scandal_vortex::SelectionDeletes;
use scandal_vortex::SharedIoPoller;
use scandal_vortex::VortexQueryPlan;
use scandal_vortex::VortexSharedState;
use tempfile::TempDir;
use vortex::VortexSessionDefault;
use vortex::array::ExecutionCtx;
use vortex::array::IntoArray;
use vortex::array::arrays::PrimitiveArray;
use vortex::array::arrays::StructArray;
use vortex::array::arrays::VarBinViewArray;
use vortex::array::arrays::struct_::StructArrayExt;
use vortex::buffer::ByteBuffer;
use vortex::dtype::Nullability;
use vortex::expr::get_item;
use vortex::expr::root;
use vortex::file::OpenOptionsSessionExt;
use vortex::file::WriteOptionsSessionExt;
use vortex::io::VortexReadAt;
use vortex::io::runtime::tokio::TokioRuntime;
use vortex::io::session::RuntimeSessionExt;
use vortex::scalar::Scalar;
use vortex::session::VortexSession;

use super::install_vortex_v3_optimizer_rules;
use super::install_vortex_v3_scan_rule;
use vortex_datafusion::VortexFormat;
use vortex_datafusion::VortexTableOptions;

async fn write_multi_file_dataset(dir: &TempDir) -> TestResult<VortexSession> {
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    // Write 4 files with non-monotonic ranges so best-first file ordering and multi-file
    // late materialization are both exercised.
    let offsets = [3_000i64, 1_000, 4_000, 0];
    for (file_idx, &base) in offsets.iter().enumerate() {
        let n = 500usize;
        let ids: Vec<i64> = (0..n).map(|i| base + i as i64).collect();
        let vals: Vec<i64> = (0..n).map(|i| ((base + i as i64) * 3) % 97).collect();
        let opt_vals: Vec<Option<i64>> = (0..n)
            .map(|i| {
                if i % 5 == 0 {
                    None
                } else {
                    Some((base + i as i64) % 41)
                }
            })
            .collect();
        let tags: Vec<String> = (0..n)
            .map(|i| if i % 4 == 0 { "hit" } else { "miss" }.to_owned())
            .collect();
        let urls: Vec<String> = (0..n)
            .map(|i| {
                format!(
                    "https://example.com/file-{file_idx}/row-{}/{}",
                    base + i as i64,
                    "x".repeat(32)
                )
            })
            .collect();
        let titles: Vec<String> = (0..n)
            .map(|i| format!("Title #{}-{}", file_idx, base + i as i64))
            .collect();

        let array = StructArray::try_from_iter([
            ("id", PrimitiveArray::from_iter(ids).into_array()),
            ("val", PrimitiveArray::from_iter(vals).into_array()),
            (
                "opt_val",
                PrimitiveArray::from_option_iter(opt_vals).into_array(),
            ),
            ("tag", VarBinViewArray::from_iter_str(tags).into_array()),
            ("url", VarBinViewArray::from_iter_str(urls).into_array()),
            ("title", VarBinViewArray::from_iter_str(titles).into_array()),
        ])?
        .into_array();
        assert_eq!(array.len(), n);

        let path = dir.path().join(format!("part_{file_idx}.vortex"));
        let mut f = tokio::fs::File::create(&path).await?;
        session
            .write_options()
            .write(&mut f, array.to_array_stream())
            .await?;
    }
    Ok(session)
}

async fn make_ctx(
    dir: &TempDir,
    session: &VortexSession,
    scan_v3: bool,
    with_opt_rules: bool,
) -> TestResult<SessionContext> {
    let mut state_builder = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_default_features();
    if with_opt_rules {
        let mut rules = PhysicalOptimizer::new().rules;
        install_vortex_v3_optimizer_rules(&mut rules);
        state_builder = state_builder.with_physical_optimizer_rules(rules);
    } else if scan_v3 {
        let mut rules = PhysicalOptimizer::new().rules;
        install_vortex_v3_scan_rule(&mut rules);
        state_builder = state_builder.with_physical_optimizer_rules(rules);
    }
    let ctx = SessionContext::new_with_state(state_builder.build());

    let opts = VortexTableOptions::default();
    let format = Arc::new(VortexFormat::new_with_options(session.clone(), opts));
    let url = ListingTableUrl::parse(format!("file://{}/", dir.path().display()))?;
    let listing_options = ListingOptions::new(format);
    let config = ListingTableConfig::new(url)
        .with_listing_options(listing_options)
        .infer_schema(&ctx.state())
        .await?;
    let table = Arc::new(ListingTable::try_new(config)?);
    ctx.register_table("t", table)?;
    Ok(ctx)
}

async fn run_sql_text(ctx: &SessionContext, sql: &str) -> TestResult<(String, String)> {
    let df = ctx.sql(sql).await?;
    let plan = df.create_physical_plan().await?;
    let plan_str = displayable(plan.as_ref()).indent(true).to_string();
    let batches = datafusion_physical_plan::collect(plan, ctx.task_ctx()).await?;
    let text = pretty_format_batches(&batches)?.to_string();
    Ok((plan_str, text))
}

#[tokio::test]
async fn aggregate_pushdown_matches_baseline_across_queries() -> TestResult {
    let dir = TempDir::new()?;
    let session = write_multi_file_dataset(&dir).await?;
    let base_ctx = make_ctx(&dir, &session, true, false).await?;
    let opt_ctx = make_ctx(&dir, &session, true, true).await?;

    let queries = [
        ("SELECT COUNT(*) FROM t", false), // DataFusion AggregateStatistics may fold directly
        (
            "SELECT COUNT(*), COUNT(opt_val), MIN(id), MAX(id), SUM(val), AVG(val) FROM t",
            true,
        ),
        (
            "SELECT COUNT(*), SUM(val), MIN(id), MAX(id) FROM t WHERE id > 1200 AND id < 3400",
            true,
        ),
        (
            "SELECT SUM(val * 2 + 1), COUNT(*) FROM t WHERE tag = 'hit'",
            true,
        ),
        (
            "SELECT COUNT(*), MIN(id), MAX(id), SUM(val), AVG(val) FROM t WHERE id < -100",
            true,
        ),
    ];

    for (sql, expect_pushdown) in queries {
        let (_, expected) = run_sql_text(&base_ctx, sql).await?;
        let (opt_plan, actual) = run_sql_text(&opt_ctx, sql).await?;
        if expect_pushdown {
            assert!(
                opt_plan.contains("VortexAggregateExec"),
                "expected VortexAggregateExec in plan for `{sql}`, got:\n{opt_plan}"
            );
        }
        assert_eq!(actual, expected, "mismatch on `{sql}`");
    }
    Ok(())
}

#[tokio::test]
async fn topk_late_materialize_matches_baseline_across_queries() -> TestResult {
    let dir = TempDir::new()?;
    let session = write_multi_file_dataset(&dir).await?;
    let base_ctx = make_ctx(&dir, &session, true, false).await?;
    let opt_ctx = make_ctx(&dir, &session, true, true).await?;

    let queries = [
        "SELECT * FROM t ORDER BY id ASC LIMIT 10",
        "SELECT * FROM t ORDER BY id DESC LIMIT 12",
        "SELECT * FROM t WHERE tag = 'hit' ORDER BY id ASC LIMIT 15",
        "SELECT url, title, id FROM t WHERE id >= 1100 ORDER BY id DESC LIMIT 8 OFFSET 5",
        "SELECT * FROM t WHERE tag = 'does-not-exist' ORDER BY id ASC LIMIT 10",
    ];

    for sql in queries {
        let (_, expected) = run_sql_text(&base_ctx, sql).await?;
        let (opt_plan, actual) = run_sql_text(&opt_ctx, sql).await?;
        assert!(
            opt_plan.contains("VortexLateMaterializeExec"),
            "expected VortexLateMaterializeExec in plan for `{sql}`, got:\n{opt_plan}"
        );
        assert_eq!(actual, expected, "mismatch on `{sql}`");
    }
    Ok(())
}

#[tokio::test]
async fn group_by_and_distinct_pushdown_matches_baseline_across_queries() -> TestResult {
    let dir = TempDir::new()?;
    let session = write_multi_file_dataset(&dir).await?;
    let base_ctx = make_ctx(&dir, &session, true, false).await?;
    let opt_ctx = make_ctx(&dir, &session, true, true).await?;

    let queries = [
        "SELECT tag, COUNT(*), COUNT(opt_val), SUM(val), MIN(id), MAX(id), AVG(val) FROM t GROUP BY tag ORDER BY tag",
        "SELECT DISTINCT tag FROM t ORDER BY tag",
        "SELECT COUNT(DISTINCT tag) FROM t",
        "SELECT opt_val, COUNT(*), SUM(val), AVG(opt_val) FROM t GROUP BY opt_val ORDER BY opt_val NULLS LAST",
        "SELECT DISTINCT opt_val FROM t ORDER BY opt_val NULLS FIRST",
        "SELECT COUNT(DISTINCT opt_val) FROM t",
        "SELECT tag, COUNT(*), SUM(val * 2 + 1), MIN(id), MAX(id) FROM t WHERE id > 1200 AND id < 3400 GROUP BY tag ORDER BY tag",
        "SELECT val + 10 AS shifted, COUNT(*), SUM(id), AVG(val) FROM t GROUP BY val + 10 ORDER BY shifted",
        "SELECT tag, COUNT(*), SUM(val) FROM t WHERE id < -100 GROUP BY tag ORDER BY tag",
    ];

    for sql in queries {
        let (_, expected) = run_sql_text(&base_ctx, sql).await?;
        let (opt_plan, actual) = run_sql_text(&opt_ctx, sql).await?;
        assert!(
            opt_plan.contains("VortexGroupByExec"),
            "expected VortexGroupByExec in plan for `{sql}`, got:\n{opt_plan}"
        );
        assert_eq!(actual, expected, "mismatch on `{sql}`");
    }
    Ok(())
}

#[tokio::test]
async fn group_by_constant_zones_and_null_zones_match_baseline() -> TestResult {
    let dir = TempDir::new()?;
    let session = VortexSession::default().with_handle(TokioRuntime::current());

    // File 0: 20,000 rows spanning >2 zones (zone_len = 8,192):
    // - Zone 0 (0..8192): constant region='north', opt_region=Some('north'), score=Some(5)
    // - Zone 1 (8192..16384): constant region='south', all-null opt_region=None, all-null score=None
    // - Zone 2 (16384..20000): mixed values + nulls
    {
        let n = 20_000usize;
        let mut regions = Vec::with_capacity(n);
        let mut opt_regions: Vec<Option<&str>> = Vec::with_capacity(n);
        let mut scores: Vec<Option<i64>> = Vec::with_capacity(n);
        let mut ids: Vec<i64> = Vec::with_capacity(n);
        for i in 0..n {
            ids.push(i as i64);
            if i < 8_192 {
                regions.push("north");
                opt_regions.push(Some("north"));
                scores.push(Some(5));
            } else if i < 16_384 {
                regions.push("south");
                opt_regions.push(None);
                scores.push(None);
            } else {
                let r = match i % 3 {
                    0 => "east",
                    1 => "west",
                    _ => "north",
                };
                regions.push(r);
                opt_regions.push(if i % 4 == 0 { None } else { Some(r) });
                scores.push(if i % 5 == 0 {
                    None
                } else {
                    Some((i % 23) as i64)
                });
            }
        }
        let arr = StructArray::try_from_iter([
            ("id", PrimitiveArray::from_iter(ids).into_array()),
            (
                "region",
                VarBinViewArray::from_iter_str(regions).into_array(),
            ),
            (
                "opt_region",
                VarBinViewArray::from_iter_nullable_str(opt_regions).into_array(),
            ),
            (
                "score",
                PrimitiveArray::from_option_iter(scores).into_array(),
            ),
        ])?
        .into_array();
        let mut f = tokio::fs::File::create(dir.path().join("zoned_0.vortex")).await?;
        session
            .write_options()
            .write(&mut f, arr.to_array_stream())
            .await?;
    }

    // File 1: 10,000 rows where the entire file is constant on region='west' and opt_region='west'.
    {
        let n = 10_000usize;
        let ids: Vec<i64> = (0..n).map(|i| 20_000 + i as i64).collect();
        let regions = vec!["west"; n];
        let opt_regions = vec![Some("west"); n];
        let scores: Vec<Option<i64>> = vec![Some(11); n];
        let arr = StructArray::try_from_iter([
            ("id", PrimitiveArray::from_iter(ids).into_array()),
            (
                "region",
                VarBinViewArray::from_iter_str(regions).into_array(),
            ),
            (
                "opt_region",
                VarBinViewArray::from_iter_nullable_str(opt_regions).into_array(),
            ),
            (
                "score",
                PrimitiveArray::from_option_iter(scores).into_array(),
            ),
        ])?
        .into_array();
        let mut f = tokio::fs::File::create(dir.path().join("zoned_1.vortex")).await?;
        session
            .write_options()
            .write(&mut f, arr.to_array_stream())
            .await?;
    }

    let base_ctx = make_ctx(&dir, &session, true, false).await?;
    let opt_ctx = make_ctx(&dir, &session, true, true).await?;

    let queries = [
        "SELECT region, COUNT(*), COUNT(score), SUM(score), MIN(score), MAX(score), AVG(score) FROM t GROUP BY region ORDER BY region",
        "SELECT opt_region, COUNT(*), COUNT(score), SUM(score), AVG(score) FROM t GROUP BY opt_region ORDER BY opt_region NULLS LAST",
        "SELECT DISTINCT region FROM t ORDER BY region",
        "SELECT DISTINCT opt_region FROM t ORDER BY opt_region NULLS FIRST",
        "SELECT COUNT(DISTINCT region) FROM t",
        "SELECT COUNT(DISTINCT opt_region) FROM t",
        "SELECT region, COUNT(*), SUM(score) FROM t WHERE id < 16384 GROUP BY region ORDER BY region",
    ];

    for sql in queries {
        let (_, expected) = run_sql_text(&base_ctx, sql).await?;
        let (opt_plan, actual) = run_sql_text(&opt_ctx, sql).await?;
        assert!(
            opt_plan.contains("VortexGroupByExec"),
            "expected VortexGroupByExec in plan for `{sql}`, got:\n{opt_plan}"
        );
        assert_eq!(actual, expected, "mismatch on `{sql}`");
    }
    Ok(())
}

#[tokio::test]
async fn windowed_dict_layout_distinct_emits_only_in_window_keys() -> TestResult {
    let dir = TempDir::new()?;
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let path = dir.path().join("dict_window.vortex");

    // 1,500 rows with 3 distinct values so Vortex encodes `region` as `DictLayout` with
    // `all_values_referenced = true`, while rows `0..200` only contain `"north"`.
    {
        let mut regions = Vec::with_capacity(1_500);
        regions.extend(std::iter::repeat_n("north", 500));
        regions.extend(std::iter::repeat_n("south", 500));
        regions.extend(std::iter::repeat_n("east", 500));
        let arr = StructArray::try_from_iter([(
            "region",
            VarBinViewArray::from_iter_str(regions).into_array(),
        )])?
        .into_array();
        let mut f = tokio::fs::File::create(&path).await?;
        session
            .write_options()
            .write(&mut f, arr.to_array_stream())
            .await?;
    }

    let vxf = session.open_options().open_path(&path).await?;
    let file_dtype = vxf.dtype();
    let k_expr = get_item("region", root()).bind(file_dtype)?;
    let query_plan = VortexQueryPlan::compile_with_session(
        None,
        Emit::GroupBy {
            keys: vec![k_expr],
            aggs: Vec::new(),
        },
        file_dtype,
        vxf.session(),
    );

    let raw_bytes = std::fs::read(&path)?;
    let file_size = raw_bytes.len() as u64;
    let read_at: Arc<dyn VortexReadAt> = Arc::new(ByteBuffer::from(raw_bytes));
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let driver = Arc::new(VortexReadAtDriver::new());
    let object_id = driver.register_on(&scheduler, "dict_window", read_at, Some(file_size));
    let io_poller = SharedIoPoller::for_scheduler(Arc::clone(&scheduler), driver);
    let shared_state = Arc::new(VortexSharedState::new());

    // Lower a strict sub-window `0..200` (not a full 8,192-row zone, and not the full file!):
    // `DictLowerer` must NOT advertise `all_values_referenced = true` for `0..200`.
    let plan = query_plan.lower_file_with_selection(
        &vxf,
        vxf.session(),
        vxf.scan_file().segments,
        object_id,
        Some(0..200),
        SelectionDeletes::KeepAll,
        Arc::clone(&shared_state),
    )?;
    let scan = Arc::new(
        Scan::open_with_scheduler(
            plan,
            Arc::clone(query_plan.blueprint()),
            scheduler,
            OrderMode::Unordered,
        )
        .with_session(vxf.session().clone())
        .with_canonical_slots(Arc::clone(shared_state.canonical_slots())),
    );

    let mut worker = scan.worker();
    let mut exec_ctx = ExecutionCtx::new(vxf.session().clone());
    let mut distinct_keys = Vec::new();
    loop {
        match worker.drive(&mut exec_ctx, &mut InlineExecutor)? {
            DriveStep::Batch(arr) => {
                let st = arr.execute::<StructArray>(&mut exec_ctx)?;
                let col = st.unmasked_field(0);
                for i in 0..st.len() {
                    distinct_keys.push(col.execute_scalar(i, &mut exec_ctx)?);
                }
            }
            DriveStep::Blocked(waiter) => {
                let poller = Arc::clone(&io_poller);
                futures::future::poll_fn(|cx| {
                    let (progressed, iw) = poller.poll_io();
                    if progressed || waiter.register(cx.waker().clone()) {
                        return std::task::Poll::Ready(());
                    }
                    if let Some(iw) = iw
                        && iw.register(cx.waker().clone())
                    {
                        return std::task::Poll::Ready(());
                    }
                    std::task::Poll::Pending
                })
                .await;
            }
            DriveStep::Done => break,
        }
    }

    assert_eq!(
        distinct_keys,
        vec![Scalar::utf8("north", Nullability::NonNullable)]
    );
    Ok(())
}

async fn write_nested_unnest_dataset(dir: &TempDir) -> TestResult<VortexSession> {
    use arrow_array::Int32Array;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_array::StringArray;
    use arrow_array::StructArray as ArrowStructArray;
    use arrow_array::builder::ArrayBuilder;
    use arrow_array::builder::Int32Builder;
    use arrow_array::builder::Int64Builder;
    use arrow_array::builder::ListBuilder;
    use arrow_array::builder::StringBuilder;
    use arrow_array::builder::StructBuilder;
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Fields;
    use arrow_schema::Schema;
    use vortex_arrow::ArrowSessionExt;

    let session = VortexSession::default().with_handle(TokioRuntime::current());

    let item_fields = Fields::from(vec![
        Field::new("flag", DataType::Utf8, false),
        Field::new("qty", DataType::Int32, false),
        Field::new("price", DataType::Int64, false),
        Field::new("note", DataType::Utf8, true),
    ]);
    let item_struct_type = DataType::Struct(item_fields.clone());

    let tag_field = Arc::new(Field::new("item", DataType::Utf8, false));
    let meta_fields = Fields::from(vec![
        Field::new("region", DataType::Utf8, false),
        Field::new("tags", DataType::List(Arc::clone(&tag_field)), true),
    ]);

    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("orderkey", DataType::Int64, false),
        Field::new("brand", DataType::Utf8, false),
        Field::new("ship_day", DataType::Int32, false),
        Field::new(
            "items",
            DataType::List(Arc::new(Field::new(
                "item",
                item_struct_type.clone(),
                false,
            ))),
            true,
        ),
        Field::new(
            "nums",
            DataType::List(Arc::new(Field::new("item", DataType::Int64, true))),
            true,
        ),
        Field::new("meta", DataType::Struct(meta_fields.clone()), false),
    ]));

    for (file_idx, base) in [(0usize, 0i64), (1, 100), (2, 200)] {
        let n = 60usize;
        let mut orderkeys = Vec::with_capacity(n);
        let mut brands = Vec::with_capacity(n);
        let mut ship_days = Vec::with_capacity(n);

        let mut items_builder = ListBuilder::new(StructBuilder::new(
            item_fields.clone(),
            vec![
                Box::new(StringBuilder::new()) as Box<dyn ArrayBuilder>,
                Box::new(Int32Builder::new()),
                Box::new(Int64Builder::new()),
                Box::new(StringBuilder::new()),
            ],
        ))
        .with_field(Arc::new(Field::new(
            "item",
            item_struct_type.clone(),
            false,
        )));

        let mut nums_builder = ListBuilder::new(Int64Builder::new())
            .with_field(Arc::new(Field::new("item", DataType::Int64, true)));

        let mut meta_regions = Vec::with_capacity(n);
        let mut meta_tags_builder =
            ListBuilder::new(StringBuilder::new()).with_field(Arc::clone(&tag_field));

        for r in 0..n {
            let ok = base + i64::try_from(r)?;
            orderkeys.push(ok);
            brands.push(match r % 3 {
                0 => "B1",
                1 => "B2",
                _ => "B3",
            });
            ship_days.push(i32::try_from(r % 20)?);
            meta_regions.push(if r % 2 == 0 { "ASIA" } else { "EUROPE" });

            if file_idx == 1 {
                items_builder.append(true);
                nums_builder.append(true);
                meta_tags_builder.append(true);
                continue;
            }

            match r % 5 {
                0 => {
                    items_builder.append(false);
                    nums_builder.append(false);
                    meta_tags_builder.append(false);
                }
                1 => {
                    items_builder.append(true);
                    nums_builder.append(true);
                    meta_tags_builder.append(true);
                }
                k => {
                    let count = k - 1;
                    let sb = items_builder.values();
                    for j in 0..count {
                        let flag = if (r + j) % 2 == 0 { "R" } else { "A" };
                        let qty = i32::try_from((r * 3 + j) % 30)?;
                        let price = i64::try_from(100 + r * 10 + j)?;
                        sb.field_builder::<StringBuilder>(0)
                            .ok_or_else(|| std::io::Error::other("missing builder 0"))?
                            .append_value(flag);
                        sb.field_builder::<Int32Builder>(1)
                            .ok_or_else(|| std::io::Error::other("missing builder 1"))?
                            .append_value(qty);
                        sb.field_builder::<Int64Builder>(2)
                            .ok_or_else(|| std::io::Error::other("missing builder 2"))?
                            .append_value(price);
                        let note_builder = sb
                            .field_builder::<StringBuilder>(3)
                            .ok_or_else(|| std::io::Error::other("missing builder 3"))?;
                        if j % 2 == 0 {
                            note_builder.append_value(format!("note-{ok}-{j}"));
                        } else {
                            note_builder.append_null();
                        }
                        sb.append(true);
                    }
                    items_builder.append(true);

                    for j in 0..count {
                        if j == 1 {
                            nums_builder.values().append_null();
                        } else {
                            nums_builder
                                .values()
                                .append_value(ok * 10 + i64::try_from(j)?);
                        }
                    }
                    nums_builder.append(true);

                    for j in 0..count {
                        meta_tags_builder
                            .values()
                            .append_value(format!("tag-{}", (r + j) % 4));
                    }
                    meta_tags_builder.append(true);
                }
            }
        }

        let meta_struct = ArrowStructArray::try_new(
            meta_fields.clone(),
            vec![
                Arc::new(StringArray::from(meta_regions)),
                Arc::new(meta_tags_builder.finish()),
            ],
            None,
        )?;

        let rb = RecordBatch::try_new(
            Arc::clone(&arrow_schema),
            vec![
                Arc::new(Int64Array::from(orderkeys)),
                Arc::new(StringArray::from(brands)),
                Arc::new(Int32Array::from(ship_days)),
                Arc::new(items_builder.finish()),
                Arc::new(nums_builder.finish()),
                Arc::new(meta_struct),
            ],
        )?;

        let vx_arr = session.arrow().from_arrow_record_batch(rb, &arrow_schema)?;
        let path = dir.path().join(format!("nested_{file_idx}.vortex"));
        let mut f = tokio::fs::File::create(&path).await?;
        session
            .write_options()
            .write(&mut f, vx_arr.to_array_stream())
            .await?;
    }

    Ok(session)
}

#[tokio::test]
async fn unnest_pushdown_matches_v1_and_v3_across_all_edge_cases() -> TestResult {
    use datafusion::common::NullHandling;
    use datafusion::common::UnnestOptions;
    use datafusion::logical_expr::LogicalPlanBuilder;
    use datafusion::prelude::col;

    let dir = TempDir::new()?;
    let session = write_nested_unnest_dataset(&dir).await?;
    let v1_ctx = make_ctx(&dir, &session, false, false).await?;
    let v3_ctx = make_ctx(&dir, &session, true, false).await?;
    let opt_ctx = make_ctx(&dir, &session, true, true).await?;

    let queries = [
        // 1. Q1/Q3 shape: parent filter + List<Struct> subfield projection + arithmetic (NonNullable subfields under PreserveNulls!)
        "SELECT orderkey, item.flag, item.price * 2 + item.qty AS score
         FROM (SELECT orderkey, ship_day, unnest(items) AS item FROM t)
         WHERE ship_day < 12
         ORDER BY orderkey, score NULLS LAST",
        // 2. Q6/Q10 shape: parent filter + null-rejecting pure element filter (`PreserveNulls -> Drop`)
        "SELECT orderkey, item.price, item.note
         FROM (SELECT orderkey, ship_day, unnest(items) AS item FROM t)
         WHERE ship_day >= 3 AND item.flag = 'R' AND item.qty >= 5
         ORDER BY orderkey, item.price",
        // 3. Element `IS NULL` filter (must NOT flip `PreserveNulls -> Drop`!)
        "SELECT orderkey, item.flag
         FROM (SELECT orderkey, unnest(items) AS item FROM t)
         WHERE item IS NULL OR item.qty < 4
         ORDER BY orderkey, item.flag NULLS FIRST",
        // 4. Mixed parent+element OR where parent='B1' accepts NULL list rows!
        "SELECT orderkey, brand, item.qty
         FROM (SELECT orderkey, brand, unnest(items) AS item FROM t)
         WHERE brand = 'B1' OR item.qty <= 5
         ORDER BY orderkey, item.qty NULLS FIRST",
        // 5. Q12 shape: mixed parent+element comparison (`ship_day < item.qty`)
        "SELECT orderkey, item.flag, ship_day, item.qty
         FROM (SELECT orderkey, ship_day, unnest(items) AS item FROM t)
         WHERE item.flag = 'A' AND ship_day < item.qty
         ORDER BY orderkey, item.qty",
        // 6. Zero-element morsel + unmatched filter
        "SELECT orderkey, item.price
         FROM (SELECT orderkey, unnest(items) AS item FROM t)
         WHERE orderkey >= 100 AND orderkey < 200
         ORDER BY orderkey",
        // 7. Zero-column projection (`COUNT(*)` over UNNEST)
        "SELECT COUNT(*) FROM (SELECT unnest(items) AS item FROM t)",
        // 8. Scalar `List<Int64>` unnest with element nulls
        "SELECT orderkey, n
         FROM (SELECT orderkey, unnest(nums) AS n FROM t)
         WHERE orderkey < 40
         ORDER BY orderkey, n NULLS FIRST",
        // 9. Nested `Struct -> List<Utf8>` (`list_path = [meta, tags]`) alongside sibling struct field `meta.region`
        "SELECT orderkey, meta_region, tag
         FROM (SELECT orderkey, meta.region AS meta_region, unnest(meta.tags) AS tag FROM t)
         WHERE meta_region = 'ASIA' AND tag = 'tag-2'
         ORDER BY orderkey, tag",
        // 10. Join dynamic filter pushdown + self-join of two unnest scans
        "SELECT a.orderkey, a.p1, b.n
         FROM (
             SELECT orderkey, item.price AS p1
             FROM (SELECT orderkey, unnest(items) AS item FROM t)
             WHERE item.flag = 'R' AND orderkey < 25
         ) a
         INNER JOIN (
             SELECT orderkey, unnest(nums) AS n FROM t
         ) b
         ON a.orderkey = b.orderkey
         ORDER BY a.orderkey, a.p1, b.n NULLS FIRST",
    ];

    for sql in queries {
        let (_, v1_out) = run_sql_text(&v1_ctx, sql).await?;
        let (v3_plan, v3_out) = run_sql_text(&v3_ctx, sql).await?;
        let (opt_plan, opt_out) = run_sql_text(&opt_ctx, sql).await?;

        assert!(
            !v3_plan.contains("VortexUnnestExec"),
            "plain v3 must NOT install VortexUnnestOptimizeRule for `{sql}`, got:\n{v3_plan}"
        );
        assert!(
            opt_plan.contains("VortexUnnestExec"),
            "expected VortexUnnestExec in v3+opt plan for `{sql}`, got:\n{opt_plan}"
        );
        assert_eq!(v3_out, v1_out, "v3 vs v1 mismatch on `{sql}`");
        assert_eq!(opt_out, v1_out, "v3+opt vs v1 mismatch on `{sql}`");
    }

    async fn run_unnest_mode_plan(
        ctx: &SessionContext,
        mode: NullHandling,
    ) -> TestResult<(String, String)> {
        let table = ctx.table("t").await?;
        let lp = LogicalPlanBuilder::from(table.into_optimized_plan()?)
            .project(vec![col("orderkey"), col("items")])?
            .unnest_column_with_options("items", UnnestOptions::new().with_null_handling(mode))?
            .sort_by(vec![col("orderkey")])?
            .build()?;
        let df = datafusion::dataframe::DataFrame::new(ctx.state(), lp);
        let phys = df.create_physical_plan().await?;
        let plan_str = displayable(phys.as_ref()).indent(true).to_string();
        let batches = datafusion_physical_plan::collect(phys, ctx.task_ctx()).await?;
        let text = pretty_format_batches(&batches)?.to_string();
        Ok((plan_str, text))
    }

    for mode in [
        NullHandling::Drop,
        NullHandling::Preserve,
        NullHandling::PreserveAndExpandEmpty,
    ] {
        let (_, expected) = run_unnest_mode_plan(&v3_ctx, mode).await?;
        let (opt_plan, actual) = run_unnest_mode_plan(&opt_ctx, mode).await?;
        assert!(
            opt_plan.contains("VortexUnnestExec"),
            "expected VortexUnnestExec for NullHandling::{mode:?}, got:\n{opt_plan}"
        );
        assert_eq!(actual, expected, "mismatch for NullHandling::{mode:?}");
    }

    Ok(())
}

#[tokio::test]
async fn unnest_shredded_list_layout_bailouts_and_reexecution() -> TestResult {
    use arrow_array::Int32Array;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_array::builder::ArrayBuilder;
    use arrow_array::builder::FixedSizeListBuilder;
    use arrow_array::builder::Int32Builder;
    use arrow_array::builder::Int64Builder;
    use arrow_array::builder::ListBuilder;
    use arrow_array::builder::StringBuilder;
    use arrow_array::builder::StructBuilder;
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Fields;
    use arrow_schema::Schema;
    use vortex::dtype::FieldPath;
    use vortex::file::WriteStrategyBuilder;
    use vortex::layout::LayoutStrategy;
    use vortex::layout::layouts::list::writer::ListLayoutStrategy;
    use vortex_arrow::ArrowSessionExt;

    let dir = TempDir::new()?;
    let session = VortexSession::default().with_handle(TokioRuntime::current());

    let item_fields = Fields::from(vec![
        Field::new("flag", DataType::Utf8, false),
        Field::new("disc", DataType::Int32, false),
        Field::new("price", DataType::Int64, false),
        Field::new("unused_blob", DataType::Utf8, true),
    ]);
    let item_struct_type = DataType::Struct(item_fields.clone());
    let inner_list_field = Arc::new(Field::new("item", DataType::Int32, false));
    let outer_list_field = Arc::new(Field::new(
        "item",
        DataType::List(Arc::clone(&inner_list_field)),
        false,
    ));

    let arrow_schema = Arc::new(Schema::new(vec![
        Field::new("orderkey", DataType::Int64, false),
        Field::new("ship_day", DataType::Int32, false),
        Field::new(
            "items",
            DataType::List(Arc::new(Field::new(
                "item",
                item_struct_type.clone(),
                false,
            ))),
            true,
        ),
        Field::new(
            "fixed_pair",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Int64, false)), 2),
            true,
        ),
        Field::new("matrix", DataType::List(outer_list_field), true),
    ]));

    let n = 600usize;
    let mut orderkeys = Vec::with_capacity(n);
    let mut ship_days = Vec::with_capacity(n);
    let mut items_builder = ListBuilder::new(StructBuilder::new(
        item_fields.clone(),
        vec![
            Box::new(StringBuilder::new()) as Box<dyn ArrayBuilder>,
            Box::new(Int32Builder::new()),
            Box::new(Int64Builder::new()),
            Box::new(StringBuilder::new()),
        ],
    ))
    .with_field(Arc::new(Field::new("item", item_struct_type, false)));
    let mut fixed_builder = FixedSizeListBuilder::new(Int64Builder::new(), 2)
        .with_field(Arc::new(Field::new("item", DataType::Int64, false)));
    let mut matrix_builder = ListBuilder::new(
        ListBuilder::new(Int32Builder::new()).with_field(Arc::clone(&inner_list_field)),
    )
    .with_field(Arc::new(Field::new(
        "item",
        DataType::List(inner_list_field),
        false,
    )));

    for r in 0..n {
        orderkeys.push(i64::try_from(r)?);
        ship_days.push(i32::try_from(r % 30)?);

        if r % 11 == 0 {
            items_builder.append(false);
            fixed_builder.values().append_value(0);
            fixed_builder.values().append_value(0);
            fixed_builder.append(false);
            matrix_builder.append(false);
            continue;
        }
        if r % 7 == 0 {
            items_builder.append(true);
        } else {
            let cnt = (r % 3) + 1;
            let sb = items_builder.values();
            for j in 0..cnt {
                let disc = if r >= 520 {
                    500 + i32::try_from(j)?
                } else {
                    10 + i32::try_from((r + j) % 5)?
                };
                sb.field_builder::<StringBuilder>(0)
                    .ok_or_else(|| std::io::Error::other("missing b0"))?
                    .append_value(if (r + j) % 2 == 0 { "r" } else { "a" });
                sb.field_builder::<Int32Builder>(1)
                    .ok_or_else(|| std::io::Error::other("missing b1"))?
                    .append_value(disc);
                sb.field_builder::<Int64Builder>(2)
                    .ok_or_else(|| std::io::Error::other("missing b2"))?
                    .append_value(i64::try_from(r * 10 + j)?);
                sb.field_builder::<StringBuilder>(3)
                    .ok_or_else(|| std::io::Error::other("missing b3"))?
                    .append_value(format!("payload-{r}-{j}"));
                sb.append(true);
            }
            items_builder.append(true);
        }

        fixed_builder.values().append_value(i64::try_from(r * 2)?);
        fixed_builder
            .values()
            .append_value(i64::try_from(r * 2 + 1)?);
        fixed_builder.append(true);

        matrix_builder
            .values()
            .values()
            .append_value(i32::try_from(r)?);
        matrix_builder.values().append(true);
        matrix_builder.append(true);
    }

    let rb = RecordBatch::try_new(
        Arc::clone(&arrow_schema),
        vec![
            Arc::new(Int64Array::from(orderkeys)),
            Arc::new(Int32Array::from(ship_days)),
            Arc::new(items_builder.finish()),
            Arc::new(fixed_builder.finish()),
            Arc::new(matrix_builder.finish()),
        ],
    )?;
    let vx_arr = session.arrow().from_arrow_record_batch(rb, &arrow_schema)?;

    let elem_strategy = WriteStrategyBuilder::from_session(&session)
        .with_row_block_size(256)
        .with_data_block_target_bytes(None)
        .build();
    let list_writer: Arc<dyn LayoutStrategy> = Arc::new(
        ListLayoutStrategy::default()
            .with_elements(Arc::clone(&elem_strategy))
            .with_offsets(elem_strategy),
    );
    let strategy = WriteStrategyBuilder::from_session(&session)
        .with_row_block_size(256)
        .with_data_block_target_bytes(None)
        .with_field_writer(FieldPath::from_name("items"), list_writer)
        .build();

    let path = dir.path().join("shredded_single.vortex");
    let mut f = tokio::fs::File::create(&path).await?;
    session
        .write_options()
        .disable_editions()
        .with_strategy(strategy)
        .write(&mut f, vx_arr.to_array_stream())
        .await?;

    let make_pushdown_ctx = |scan_v3: bool, with_opt: bool| {
        let session = session.clone();
        let dir_path = dir.path().to_path_buf();
        async move {
            let mut state_builder = SessionStateBuilder::new()
                .with_config(SessionConfig::new().with_target_partitions(8))
                .with_default_features();
            if with_opt {
                let mut rules = PhysicalOptimizer::new().rules;
                install_vortex_v3_optimizer_rules(&mut rules);
                state_builder = state_builder.with_physical_optimizer_rules(rules);
            } else if scan_v3 {
                let mut rules = PhysicalOptimizer::new().rules;
                install_vortex_v3_scan_rule(&mut rules);
                state_builder = state_builder.with_physical_optimizer_rules(rules);
            }
            let ctx = SessionContext::new_with_state(state_builder.build());
            let mut opts = VortexTableOptions::default();
            opts.projection_pushdown = true;
            let format = Arc::new(VortexFormat::new_with_options(session, opts));
            let url = ListingTableUrl::parse(format!("file://{}/", dir_path.display()))?;
            let config = ListingTableConfig::new(url)
                .with_listing_options(ListingOptions::new(format))
                .infer_schema(&ctx.state())
                .await?;
            ctx.register_table("t", Arc::new(ListingTable::try_new(config)?))?;
            Ok::<_, datafusion_common::DataFusionError>(ctx)
        }
    };

    let v1_ctx = make_pushdown_ctx(false, false).await?;
    let opt_ctx = make_pushdown_ctx(true, true).await?;

    let pushed_queries = [
        // Shredded `ListLayout` + `ZonedLayout` element zone pruning + projection_pushdown = true
        "SELECT orderkey, item.price + 1 AS p
         FROM (SELECT orderkey, unnest(items) AS item FROM t)
         WHERE item.disc >= 500
         ORDER BY orderkey, p",
        // Residual DataFusion-only UDF (`initcap`) alongside native element filter + subfield pruning
        "SELECT orderkey, item.price
         FROM (SELECT orderkey, unnest(items) AS item FROM t)
         WHERE item.disc >= 500 AND initcap(item.flag) = 'R'
         ORDER BY orderkey, item.price",
        // FixedSizeList unnest
        "SELECT orderkey, fp
         FROM (SELECT orderkey, unnest(fixed_pair) AS fp FROM t)
         WHERE orderkey < 25 AND fp > 10
         ORDER BY orderkey, fp",
    ];

    for sql in pushed_queries {
        let (_, expected) = run_sql_text(&v1_ctx, sql).await?;
        let (opt_plan, actual) = run_sql_text(&opt_ctx, sql).await?;
        assert!(
            opt_plan.contains("VortexUnnestExec"),
            "expected VortexUnnestExec in `{sql}`, got:\n{opt_plan}"
        );
        assert_eq!(actual, expected, "mismatch on `{sql}`");
    }

    // Unsupported shapes must bail out cleanly without `VortexUnnestExec` and match `v1` 100%:
    let bailout_queries = [
        // Multiple unnest columns in one `UnnestExec`
        "SELECT orderkey, fp, item.price
         FROM (SELECT orderkey, unnest(fixed_pair) AS fp, unnest(items) AS item FROM t)
         WHERE orderkey < 15
         ORDER BY orderkey, fp NULLS FIRST, item.price NULLS FIRST",
        // Raw un-unnested list projected alongside `unnest(list)`
        "SELECT orderkey, fixed_pair IS NOT NULL AS has_pair, fp
         FROM (SELECT orderkey, fixed_pair, unnest(fixed_pair) AS fp FROM t)
         WHERE orderkey < 15
         ORDER BY orderkey, fp NULLS FIRST",
        // Depth-2 nested list unnest
        "SELECT orderkey, unnest(unnest(matrix)) AS cell
         FROM t
         WHERE orderkey < 15
         ORDER BY orderkey, cell NULLS FIRST",
    ];

    for sql in bailout_queries {
        let (_, expected) = run_sql_text(&v1_ctx, sql).await?;
        let (opt_plan, actual) = run_sql_text(&opt_ctx, sql).await?;
        assert!(
            !opt_plan.contains("VortexUnnestExec"),
            "expected clean bail-out without VortexUnnestExec on `{sql}`, got:\n{opt_plan}"
        );
        assert_eq!(actual, expected, "bail-out mismatch on `{sql}`");
    }

    // Verify concurrent & repeated execution of the exact same `Arc<dyn ExecutionPlan>`!
    let reexec_sql = "SELECT orderkey, item.price
                      FROM (SELECT orderkey, unnest(items) AS item FROM t)
                      WHERE item.disc >= 500
                      ORDER BY orderkey, item.price";
    let (_, expected) = run_sql_text(&v1_ctx, reexec_sql).await?;
    let phys_plan = opt_ctx
        .sql(reexec_sql)
        .await?
        .create_physical_plan()
        .await?;
    let (b1, b2) = tokio::try_join!(
        datafusion_physical_plan::collect(Arc::clone(&phys_plan), opt_ctx.task_ctx()),
        datafusion_physical_plan::collect(Arc::clone(&phys_plan), opt_ctx.task_ctx()),
    )?;
    use datafusion_common::Result as DFResult;
    use futures::TryStreamExt;

    let b3 = datafusion_physical_plan::collect(Arc::clone(&phys_plan), opt_ctx.task_ctx()).await?;
    let expected_row_count: usize = b3.iter().map(RecordBatch::num_rows).sum();
    assert!(expected_row_count > 0);
    for batches in [b1, b2, b3] {
        let formatted = pretty_format_batches(&batches)?.to_string();
        assert_eq!(formatted, expected);
    }

    // Regression test (#866 P0): call `execute(0..P)` synchronously, then poll & drop partition 0
    // completely to `None` BEFORE polling partitions `1..P`. Partition 1 must observe the already-
    // finished run (`0` rows) rather than starting a second scan and duplicating rows!
    let unnest_node = find_unnest_exec(&phys_plan)
        .ok_or_else(|| std::io::Error::other("missing VortexUnnestExec in physical plan"))?;
    let part_count = unnest_node
        .properties()
        .output_partitioning()
        .partition_count();
    assert_eq!(part_count, 8);

    for _round in 0..2 {
        let task_ctx = opt_ctx.task_ctx();
        let mut streams: Vec<_> = (0..part_count)
            .map(|p| unnest_node.execute(p, Arc::clone(&task_ctx)))
            .collect::<DFResult<Vec<_>>>()?;

        let s0 = streams.remove(0);
        let p0_batches: Vec<RecordBatch> = s0.try_collect().await?;
        let mut total_rows: usize = p0_batches.iter().map(RecordBatch::num_rows).sum();
        drop(p0_batches);

        for s in streams {
            let batches: Vec<RecordBatch> = s.try_collect().await?;
            total_rows += batches.iter().map(RecordBatch::num_rows).sum::<usize>();
        }
        assert_eq!(total_rows, expected_row_count);
    }

    Ok(())
}

fn find_unnest_exec(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    if plan.name() == "VortexUnnestExec" {
        return Some(Arc::clone(plan));
    }
    for child in plan.children() {
        if let Some(found) = find_unnest_exec(child) {
            return Some(found);
        }
    }
    None
}

#[tokio::test]
async fn unnest_split_collapsing_and_schema_evolution_guards() -> TestResult {
    use arrow_array::Int32Array;
    use arrow_array::Int64Array;
    use arrow_array::RecordBatch;
    use arrow_array::builder::Int64Builder;
    use arrow_array::builder::ListBuilder;
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use datafusion_common::NullHandling;
    use datafusion_common::UnnestOptions;
    use datafusion_common::config::ConfigOptions;
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::TableSchema;
    use datafusion_datasource::file_groups::FileGroup;
    use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
    use datafusion_datasource::source::DataSourceExec;
    use datafusion_execution::object_store::ObjectStoreUrl;
    use datafusion_physical_optimizer::PhysicalOptimizerRule;
    use datafusion_physical_plan::collect;
    use datafusion_physical_plan::unnest::ListUnnest;
    use datafusion_physical_plan::unnest::UnnestExec;
    use vortex_arrow::ArrowSessionExt;

    use super::ScandalVortexSource;
    use super::VortexUnnestOptimizeRule;
    use super::unnest::collapse_full_file_splits;

    // 1. Unit checks for `collapse_full_file_splits` (#866 P1):
    let unsplit = PartitionedFile::new("a.vortex", 100);
    let collapsed = collapse_full_file_splits(&[FileGroup::new(vec![unsplit.clone()])])
        .ok_or_else(|| std::io::Error::other("expected single unsplit file to collapse"))?;
    assert_eq!(collapsed.len(), 1);
    assert!(collapsed[0].range.is_none());

    let s1 = PartitionedFile::new_with_range("a.vortex".to_owned(), 100, 0, 40);
    let s2 = PartitionedFile::new_with_range("a.vortex".to_owned(), 100, 40, 100);
    let tiled = collapse_full_file_splits(&[FileGroup::new(vec![s2]), FileGroup::new(vec![s1])])
        .ok_or_else(|| std::io::Error::other("expected contiguous byte splits to collapse"))?;
    assert_eq!(tiled.len(), 1);
    assert!(tiled[0].range.is_none());

    // Duplicate unsplit files must NOT collapse into one file:
    assert!(
        collapse_full_file_splits(&[FileGroup::new(vec![unsplit.clone(), unsplit.clone()])])
            .is_none()
    );
    // Mixed unsplit + byte range must NOT collapse:
    let full_range = PartitionedFile::new_with_range("a.vortex".to_owned(), 100, 0, 100);
    assert!(collapse_full_file_splits(&[FileGroup::new(vec![unsplit, full_range])]).is_none());
    // Partial byte range must NOT collapse:
    let half = PartitionedFile::new_with_range("a.vortex".to_owned(), 100, 0, 50);
    assert!(collapse_full_file_splits(&[FileGroup::new(vec![half])]).is_none());
    // Zero-size file must NOT collapse:
    let zero = PartitionedFile::new("empty.vortex", 0);
    assert!(collapse_full_file_splits(&[FileGroup::new(vec![zero])]).is_none());
    // Mismatched `ObjectGeneration` (`e_tag`) across splits must NOT collapse:
    let mut g1 = PartitionedFile::new_with_range("a.vortex".to_owned(), 100, 0, 50);
    g1.object_meta.e_tag = Some("v1".to_owned());
    let mut g2 = PartitionedFile::new_with_range("a.vortex".to_owned(), 100, 50, 100);
    g2.object_meta.e_tag = Some("v2".to_owned());
    assert!(
        collapse_full_file_splits(&[FileGroup::new(vec![g1]), FileGroup::new(vec![g2])]).is_none()
    );

    // 2. End-to-end duplicate `PartitionedFile` in `FileScanConfig` preserves 2x rows:
    let dir = TempDir::new()?;
    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let elem_field = Arc::new(Field::new("item", DataType::Int64, false));
    let schema0 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int32, false),
        Field::new("tags", DataType::List(Arc::clone(&elem_field)), false),
    ]));
    let mut lb0 = ListBuilder::new(Int64Builder::new()).with_field(Arc::clone(&elem_field));
    lb0.values().append_value(10);
    lb0.values().append_value(20);
    lb0.append(true);
    lb0.values().append_value(30);
    lb0.append(true);
    let rb0 = RecordBatch::try_new(
        Arc::clone(&schema0),
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int32Array::from(vec![100, 200])),
            Arc::new(lb0.finish()),
        ],
    )?;
    let vx0 = session.arrow().from_arrow_record_batch(rb0, &schema0)?;
    let f0_path = dir.path().join("part0.vortex");
    let mut f0 = tokio::fs::File::create(&f0_path).await?;
    session
        .write_options()
        .write(&mut f0, vx0.to_array_stream())
        .await?;
    let f0_size = tokio::fs::metadata(&f0_path).await?.len();

    let pf = PartitionedFile::new(f0_path.to_string_lossy().to_string(), f0_size);
    let vx_src = ScandalVortexSource::new(TableSchema::from(Arc::clone(&schema0)), session.clone());
    let source = Arc::new(vx_src);
    let fsc = FileScanConfigBuilder::new(ObjectStoreUrl::local_filesystem(), source)
        .with_file_group(FileGroup::new(vec![pf.clone(), pf]))
        .build();
    let ds: Arc<dyn ExecutionPlan> = DataSourceExec::from_data_source(fsc);
    let unnest_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int32, false),
        Field::new("tags", DataType::Int64, false),
    ]));
    let unnest_plan: Arc<dyn ExecutionPlan> = Arc::new(UnnestExec::new(
        ds,
        vec![ListUnnest {
            index_in_input_schema: 2,
            depth: 1,
        }],
        Vec::new(),
        unnest_schema,
        UnnestOptions::new().with_null_handling(NullHandling::Drop),
    )?);

    let ctx = SessionContext::new();
    let baseline_batches = collect(Arc::clone(&unnest_plan), ctx.task_ctx()).await?;
    let baseline_rows: usize = baseline_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(baseline_rows, 6);

    let optimized = VortexUnnestOptimizeRule.optimize(unnest_plan, &ConfigOptions::default())?;
    assert_eq!(optimized.name(), "VortexUnnestExec");
    let opt_batches = collect(optimized, ctx.task_ctx()).await?;
    let opt_rows: usize = opt_batches.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(opt_rows, 6);

    // 3. Schema evolution (#866 P2):
    // 3a. Missing column (`part_no_val` omits `val`, `part_with_val` has `val: Int64`):
    //     `infer_schema` merges to `(id, tags, val: Int64?)` and caches footers in `file_metadata_cache`.
    let evo_dir = TempDir::new()?;
    let schema_no_val = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("tags", DataType::List(Arc::clone(&elem_field)), false),
    ]));
    let mut lb_a = ListBuilder::new(Int64Builder::new()).with_field(Arc::clone(&elem_field));
    lb_a.values().append_value(10);
    lb_a.append(true);
    let rb_a = RecordBatch::try_new(
        Arc::clone(&schema_no_val),
        vec![Arc::new(Int64Array::from(vec![1])), Arc::new(lb_a.finish())],
    )?;
    let vx_a = session
        .arrow()
        .from_arrow_record_batch(rb_a, &schema_no_val)?;
    let mut fa = tokio::fs::File::create(evo_dir.path().join("a.vortex")).await?;
    session
        .write_options()
        .write(&mut fa, vx_a.to_array_stream())
        .await?;

    let schema1 = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, true),
        Field::new("tags", DataType::List(Arc::clone(&elem_field)), false),
    ]));
    let mut lb1 = ListBuilder::new(Int64Builder::new()).with_field(elem_field);
    lb1.values().append_value(40);
    lb1.append(true);
    let rb1 = RecordBatch::try_new(
        Arc::clone(&schema1),
        vec![
            Arc::new(Int64Array::from(vec![3])),
            Arc::new(Int64Array::from(vec![Some(300)])),
            Arc::new(lb1.finish()),
        ],
    )?;
    let vx1 = session.arrow().from_arrow_record_batch(rb1, &schema1)?;
    let mut fb = tokio::fs::File::create(evo_dir.path().join("b.vortex")).await?;
    session
        .write_options()
        .write(&mut fb, vx1.to_array_stream())
        .await?;

    let mut rules = PhysicalOptimizer::new().rules;
    install_vortex_v3_optimizer_rules(&mut rules);
    let opt_state = SessionStateBuilder::new()
        .with_config(SessionConfig::new().with_target_partitions(4))
        .with_default_features()
        .with_physical_optimizer_rules(rules)
        .build();
    let opt_evo_ctx = SessionContext::new_with_state(opt_state);
    let v1_evo_ctx = SessionContext::new();

    for c in [&v1_evo_ctx, &opt_evo_ctx] {
        let opts = VortexTableOptions::default();
        let format = Arc::new(VortexFormat::new_with_options(
            session.clone(),
            opts.clone(),
        ));
        let url = ListingTableUrl::parse(format!("file://{}/", evo_dir.path().display()))?;
        let cfg = ListingTableConfig::new(url)
            .with_listing_options(ListingOptions::new(format))
            .infer_schema(&c.state())
            .await?;
        c.register_table("evo_missing", Arc::new(ListingTable::try_new(cfg)?))?;

        // 3b. Widened column type (`part0.vortex` has `val: Int32`, table schema declares `val: Int64`):
        let cast_format = Arc::new(VortexFormat::new_with_options(session.clone(), opts));
        let cast_url = ListingTableUrl::parse(format!("file://{}/", dir.path().display()))?;
        let cast_cfg = ListingTableConfig::new(cast_url)
            .with_listing_options(ListingOptions::new(cast_format))
            .with_schema(Arc::clone(&schema1));
        c.register_table("evo_cast", Arc::new(ListingTable::try_new(cast_cfg)?))?;
    }

    // Warm `file_metadata_cache` on `evo_cast` via a regular scan first:
    drop(
        opt_evo_ctx
            .sql("SELECT id, val FROM evo_cast")
            .await?
            .collect()
            .await?,
    );
    drop(
        v1_evo_ctx
            .sql("SELECT id, val FROM evo_cast")
            .await?
            .collect()
            .await?,
    );

    for evo_sql in [
        "SELECT id, val, tag
         FROM (SELECT id, val, unnest(tags) AS tag FROM evo_missing)
         ORDER BY id, tag",
        "SELECT id, val + 1 AS v, tag
         FROM (SELECT id, val, unnest(tags) AS tag FROM evo_cast)
         WHERE val >= 100
         ORDER BY id, tag",
    ] {
        let (_, evo_expected) = run_sql_text(&v1_evo_ctx, evo_sql).await?;
        let (evo_plan, evo_actual) = run_sql_text(&opt_evo_ctx, evo_sql).await?;
        assert!(
            !evo_plan.contains("VortexUnnestExec"),
            "expected clean bail-out on schema-evolved query `{evo_sql}`, got:\n{evo_plan}"
        );
        assert_eq!(evo_actual, evo_expected);
    }

    Ok(())
}

#[tokio::test]
async fn concurrent_execution_of_same_plan_has_zero_hijacking() -> TestResult {
    let dir = TempDir::new()?;
    let session = write_nested_unnest_dataset(&dir).await?;
    let ctx = make_ctx(&dir, &session, true, true).await?;
    let df = ctx
        .sql("SELECT orderkey, unnest(nums) AS n FROM t ORDER BY orderkey, n")
        .await?;
    let plan = df.create_physical_plan().await?;
    let task_a = ctx.task_ctx();
    let task_b = ctx.task_ctx();
    let (res_a, res_b) = tokio::join!(
        datafusion::physical_plan::collect(Arc::clone(&plan), task_a),
        datafusion::physical_plan::collect(Arc::clone(&plan), task_b),
    );
    let batches_a = res_a?;
    let batches_b = res_b?;
    let rows_a: usize = batches_a
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum();
    let rows_b: usize = batches_b
        .iter()
        .map(datafusion::arrow::array::RecordBatch::num_rows)
        .sum();
    assert!(rows_a > 0);
    assert_eq!(rows_a, rows_b);
    Ok(())
}

/// A local Vortex file scanned through DataFusion is read by `ObjectStoreReadAt` over
/// `LocalFileSystem`, which reports the same object-storage coalesce preset as S3. The store URL
/// must decide the latency profile, or local files arm the 1-RTT fusion gate as if remote.
#[tokio::test]
async fn store_url_not_reader_preset_sets_scan_v3_latency_profile() -> TestResult<()> {
    use arrow_schema::DataType;
    use arrow_schema::Field;
    use arrow_schema::Schema;
    use datafusion_datasource::PartitionedFile;
    use datafusion_datasource::TableSchema;
    use datafusion_execution::object_store::ObjectStoreUrl;
    use object_store::ObjectStore;
    use object_store::local::LocalFileSystem;
    use scandal::ObjectLatencyProfile;

    use super::source::ScandalVortexSource;
    use super::source::shared_scan_v3_file_io;

    let session = VortexSession::default().with_handle(TokioRuntime::current());
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let source = ScandalVortexSource::new(TableSchema::from(schema), session.clone());
    let store: Arc<dyn ObjectStore> = Arc::new(LocalFileSystem::new());
    let file = PartitionedFile::new("data/part0.vortex".to_owned(), 4096);

    let cases = [
        (
            ObjectStoreUrl::local_filesystem(),
            ObjectLatencyProfile::nvme(),
        ),
        (
            ObjectStoreUrl::parse("s3://bucket")?,
            ObjectLatencyProfile::object_store(),
        ),
        (
            ObjectStoreUrl::parse("memory://")?,
            ObjectLatencyProfile::in_memory(),
        ),
    ];
    for (url, expected) in cases {
        let (factory, _, _, v3_caches) = source.resolve_caches_for_store(&store, &url);
        let reader = factory.create_reader(&file, &session)?;
        let preset = vortex::io::CoalesceConfig::object_storage();
        assert_eq!(
            reader.coalesce_config().map(|c| (c.distance, c.max_size)),
            Some((preset.distance, preset.max_size)),
            "the reader alone cannot tell local from remote",
        );
        let io = shared_scan_v3_file_io(
            &v3_caches.scan_v3_ios,
            &session,
            &file.object_meta,
            reader,
            v3_caches.latency_profile,
        );
        assert_eq!(
            io.scheduler.latency_profile(io.object_id),
            Some(expected),
            "{url:?}"
        );
    }
    Ok(())
}
