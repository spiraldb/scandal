#![cfg_attr(
    test,
    allow(
        clippy::tests_outside_test_module,
        clippy::unwrap_used,
        reason = "Test fixtures use bounded inputs and fail on unexpected results."
    )
)]
#[path = "../../scandal/tests/support/host_aggregates.rs"]
mod cases;
#[path = "../../scandal/tests/support/shards.rs"]
mod shards;

use hashbrown::HashSet;
use std::sync::Arc;

use arrow_array::{Array, Int64Array, RecordBatch};
use datafusion::common::ScalarValue;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use scandal_datafusion::{ScandalTable, register_rules};
use tempfile::tempdir;

async fn query(ctx: &SessionContext, sql: &str, pushed: &mut usize) -> cases::Answer {
    let plan = ctx
        .sql(sql)
        .await
        .map_err(|e| e.to_string())?
        .create_physical_plan()
        .await
        .map_err(|e| e.to_string())?;
    let desc = displayable(plan.as_ref()).indent(false).to_string();
    *pushed += usize::from(desc.contains("emit=aggregate") || desc.contains("emit=group_by"));
    let types = plan
        .schema()
        .fields()
        .iter()
        .map(|f| format!("{:?}", f.data_type()).replace("Utf8View", "Utf8"))
        .collect::<Vec<_>>();
    let mut rows = vec![];
    for batch in collect(plan, ctx.task_ctx())
        .await
        .map_err(|e| e.to_string())?
    {
        for row in 0..batch.num_rows() {
            rows.push(
                batch
                    .columns()
                    .iter()
                    .map(|a| match ScalarValue::try_from_array(a, row).unwrap() {
                        ScalarValue::Float64(Some(x)) => format!("{x:.12e}"),
                        value => format!("{value:?}").replace("Utf8View(", "Utf8("),
                    })
                    .collect::<Vec<_>>(),
            );
        }
    }
    rows.sort();
    Ok((types.join(","), rows))
}

/// Whether an answer over `LIMIT cap OFFSET skip` without an order is one that SQL allows: the right
/// number of rows, all from the table and none twice, and the aggregates of exactly these.
fn legal_slice(
    batch: &RecordBatch,
    seed: usize,
    sql: &str,
    (types, rows): &(String, Vec<Vec<String>>),
) -> Result<(), String> {
    let (cap, skip) = cases::window(seed);
    let taken = batch.num_rows().saturating_sub(skip).min(cap);
    let text = |col: &str, i: usize| {
        format!(
            "{:?}",
            ScalarValue::try_from_array(batch.column_by_name(col).unwrap(), i).unwrap()
        )
    };
    let v = batch
        .column_by_name("v")
        .unwrap()
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let positive = |i: usize| v.is_valid(i) && v.value(i) > 0;
    let filtered = sql.ends_with("where v>0");
    let mut seen = HashSet::new();
    let mut keys = HashSet::new();
    for row in rows {
        let (key, sum, count, named) = match &row[..] {
            [key, sum, count, named] if !filtered => (Some(key), sum, count, named),
            [sum, count, named] if filtered => (None, sum, count, named),
            _ => return Err(format!("{types}: {row:?}")),
        };
        let ids: Vec<usize> = named.split('"').nth(1).map_or(vec![], |ids| {
            ids.split(',').map(|i| i.parse().unwrap()).collect()
        });
        for &i in &ids {
            if i >= batch.num_rows() || !seen.insert(i) {
                return Err(format!("row {i} is not of the table, or comes twice"));
            }
            if key.is_some_and(|key| *key != text("k", i)) || filtered && !positive(i) {
                return Err(format!("row {i} is not of its group"));
            }
        }
        if key.is_some_and(|key| ids.is_empty() || !keys.insert(key)) {
            return Err(format!("group {key:?} is empty or comes twice"));
        }
        let total = (!ids.is_empty()).then(|| ids.iter().sum::<usize>() as i64);
        let expected = [
            ScalarValue::Int64(total),
            ScalarValue::Int64(Some(ids.len() as i64)),
        ]
        .map(|value| format!("{value:?}"));
        if [sum, count] != [&expected[0], &expected[1]] {
            return Err(format!("{row:?} for the rows {ids:?}"));
        }
    }
    // The filter is above the limit. The rows it dropped must exist too.
    let dropped = if filtered {
        (0..batch.num_rows()).filter(|&i| !positive(i)).count()
    } else {
        0
    };
    if seen.len() > taken || seen.len() + dropped < taken {
        return Err(format!(
            "{} rows for {taken}, {dropped} could be dropped",
            seen.len()
        ));
    }
    Ok(())
}

#[test]
fn an_illegal_slice_is_seen() {
    let dir = tempdir().unwrap();
    let (seed, batch) = (100..200)
        .map(|seed| (seed, cases::input(seed, &dir.path().join("t.parquet"))))
        .find(|(seed, batch)| {
            let (cap, skip) = cases::window(*seed);
            cap > 2 && batch.num_rows() > cap + skip
        })
        .unwrap();
    let (cap, skip) = cases::window(seed);
    let keys = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    let answer = |ids: Vec<usize>| {
        let mut groups = std::collections::BTreeMap::<Option<i64>, Vec<usize>>::new();
        for i in ids {
            groups
                .entry(keys.is_valid(i).then(|| keys.value(i)))
                .or_default()
                .push(i);
        }
        (
            String::new(),
            groups
                .into_iter()
                .map(|(key, ids)| {
                    vec![
                        format!("{:?}", ScalarValue::Int64(key)),
                        format!("Int64({})", ids.iter().sum::<usize>()),
                        format!("Int64({})", ids.len()),
                        format!(
                            "Utf8({:?})",
                            ids.iter()
                                .map(ToString::to_string)
                                .collect::<Vec<_>>()
                                .join(",")
                        ),
                    ]
                })
                .collect(),
        )
    };
    let check = |ids| legal_slice(&batch, seed, "", &answer(ids));
    check((skip..skip + cap).collect()).unwrap();
    check((0..cap).rev().collect()).unwrap();
    assert!(check((0..cap - 1).collect()).is_err());
    assert!(check((0..=cap).collect()).is_err());
    assert!(check((0..cap - 1).chain([0]).collect()).is_err());
    let mut wrong = answer((0..cap).collect());
    wrong.1[0][1] = "Int64(-1)".into();
    assert!(legal_slice(&batch, seed, "", &wrong).is_err());
}

shards::tests!(generated_aggregates, super::cases::seeds());

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn generated_aggregates(seeds: std::ops::Range<usize>) {
    let dir = tempdir().unwrap();
    let mut failures = 0;
    let mut errors = 0;
    let mut pushed = 0;
    let comparisons = seeds.len() * (50 + cases::DECIMAL_QUERIES.len());
    for seed in seeds {
        eprintln!("SCANDAL_SEED={seed}");
        let (batch, paths) = cases::files(seed, dir.path());
        let config = SessionConfig::new().with_target_partitions(if seed % 2 == 0 { 1 } else { 4 });
        let native = SessionContext::new_with_config(config.clone());
        let next = SessionContext::new_with_state(
            register_rules(
                SessionStateBuilder::new()
                    .with_config(config)
                    .with_default_features(),
            )
            .build(),
        );
        native
            .register_table(
                "t",
                Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch.clone()]]).unwrap()),
            )
            .unwrap();
        next.register_table(
            "t",
            Arc::new(
                ScandalTable::open(paths, scandal_formats::defaults())
                    .await
                    .unwrap(),
            ),
        )
        .unwrap();
        for (j, sql) in cases::queries(seed, false).iter().enumerate() {
            let expected = query(&native, sql, &mut 0).await;
            let actual = query(&next, sql, &mut pushed).await;
            errors += usize::from(expected.is_err() && actual.is_err());
            if sql.contains("from t limit")
                && let (Ok(expected), Ok(actual)) = (&expected, &actual)
            {
                legal_slice(&batch, seed, sql, expected).unwrap();
                let legal = if expected.0 == actual.0 {
                    legal_slice(&batch, seed, sql, actual)
                } else {
                    Err(actual.0.clone())
                };
                if let Err(why) = legal {
                    eprintln!("FAIL {seed} {sql} | {why} | {:?}", actual.1);
                    failures += 1;
                }
                continue;
            }
            if !cases::compare(seed * 50 + j, sql, expected, actual) {
                eprintln!("failed SCANDAL_SEED={seed}, query {j}");
                failures += 1;
            }
        }
        for sql in cases::DECIMAL_QUERIES {
            let expected = query(&native, sql, &mut 0).await;
            let mut emitted = 0;
            let actual = query(&next, sql, &mut emitted).await;
            assert_eq!(emitted, 1, "seed {seed} {sql}: {actual:?}");
            pushed += emitted;
            if !cases::compare(seed, sql, expected, actual) {
                eprintln!("failed SCANDAL_SEED={seed}");
                failures += 1;
            }
        }
    }
    eprintln!("{comparisons} comparisons, {errors} both errored, {pushed} pushed");
    assert_eq!(failures, 0);
}

#[tokio::test]
async fn in_place_refresh_must_not_mix_snapshots() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("refreshed.parquet");
    cases::replace(&path, 10);
    let next = SessionContext::new_with_state(
        register_rules(SessionStateBuilder::new().with_default_features()).build(),
    );
    next.register_table(
        "t",
        Arc::new(
            ScandalTable::open([&path], scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    cases::replace(&path, 20);
    let err = query(&next, "select max(x),sum(x) from t", &mut 0)
        .await
        .unwrap_err();
    assert!(err.contains("refreshed.parquet"), "{err}");
}

#[cfg(unix)]
#[tokio::test]
async fn shared_files_distinguish_rewrites_with_restored_mtime() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("shared.parquet");
    let ctx = SessionContext::new_with_state(
        register_rules(SessionStateBuilder::new().with_default_features()).build(),
    );
    for (name, value) in [("before_write", 10), ("after_write", 20)] {
        cases::replace(&path, value);
        std::fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH)
            .unwrap();
        ctx.register_table(
            name,
            Arc::new(
                ScandalTable::open([&path], scandal_formats::defaults())
                    .await
                    .unwrap(),
            ),
        )
        .unwrap();
    }
    let error = query(&ctx, "select max(x) from before_write", &mut 0)
        .await
        .unwrap_err();
    assert!(error.contains("shared.parquet"), "{error}");
    let (_, rows) = query(&ctx, "select max(x) from after_write", &mut 0)
        .await
        .unwrap();
    assert_eq!(rows, [vec!["Int64(21)"]]);
}

#[tokio::test]
async fn exact_averages() {
    let dir = tempdir().unwrap();
    for p in 1..=38 {
        let path = dir.path().join(format!("avg{p}.parquet"));
        let (batch, select) = cases::averages(p, &path);
        let native = SessionContext::new();
        let next = SessionContext::new_with_state(
            register_rules(SessionStateBuilder::new().with_default_features()).build(),
        );
        native.register_batch("t", batch).unwrap();
        next.register_table(
            "t",
            Arc::new(
                ScandalTable::open([path], scandal_formats::defaults())
                    .await
                    .unwrap(),
            ),
        )
        .unwrap();
        for group in ["", " group by k"] {
            // Interleave shared states with different host layouts. Group 8 is all null.
            let sql = format!(
                "select count(x), sum(d0), {select}, sum(x), count(d0), count(v), sum(v) from t{group}"
            );
            let mut pushed = 0;
            let expected = query(&native, &sql, &mut 0).await.unwrap();
            let actual = query(&next, &sql, &mut pushed).await.unwrap();
            assert_eq!(actual, expected, "{sql}");
            assert_eq!(pushed, 1, "{sql}");
        }
    }
}

#[tokio::test]
async fn wrapping_sum() {
    let dir = tempdir().unwrap();
    for (seed, sql) in [
        (99, "select count(distinct d),sum(d) from t"),
        (15, "select sum(d*d) from t where i>=2"),
        (29, "select sum(d*(1-d)) from t"),
    ] {
        let path = dir.path().join(format!("sum{seed}.parquet"));
        let native = SessionContext::new();
        native
            .register_batch("t", cases::input(seed, &path))
            .unwrap();
        let next = SessionContext::new_with_state(
            register_rules(SessionStateBuilder::new().with_default_features()).build(),
        );
        next.register_table(
            "t",
            Arc::new(
                ScandalTable::open([path], scandal_formats::defaults())
                    .await
                    .unwrap(),
            ),
        )
        .unwrap();
        let mut pushed = 0;
        let expected = query(&native, sql, &mut 0).await.unwrap();
        let actual = query(&next, sql, &mut pushed).await.unwrap();
        assert_eq!(actual, expected, "{sql}");
        assert_eq!(pushed, 1, "{sql}");
    }
}

shards::tests!(generated_join_counts, super::cases::seeds());

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn generated_join_counts(seeds: std::ops::Range<usize>) {
    let dir = tempdir().unwrap();
    for seed in seeds {
        eprintln!("SCANDAL_SEED={seed}");
        let path = dir.path().join(format!("{seed}.parquet"));
        let batch = cases::input(seed, &path);
        let config = SessionConfig::new().with_target_partitions(2);
        let native = SessionContext::new_with_config(config.clone());
        native
            .register_table(
                "t",
                Arc::new(MemTable::try_new(batch.schema(), vec![vec![batch]]).unwrap()),
            )
            .unwrap();
        let next = SessionContext::new_with_state(
            register_rules(
                SessionStateBuilder::new()
                    .with_config(config)
                    .with_default_features(),
            )
            .build(),
        );
        next.register_table(
            "t",
            Arc::new(
                ScandalTable::open([path], scandal_formats::defaults())
                    .await
                    .unwrap(),
            ),
        )
        .unwrap();
        let join = ["left", "left", "left", "full", "inner"][seed % 5];
        let value = if seed.is_multiple_of(7) {
            "distinct b.v"
        } else {
            "b.v"
        };
        let sql = format!(
            "select a.k, count({value}) from (select k from t where i < {}) a
             {join} join (select k,v from t where i < {}) b on a.k=b.k group by a.k",
            seed % 47,
            seed % 29
        );
        let plan = next.sql(&sql).await.unwrap().into_optimized_plan().unwrap();
        assert_eq!(
            plan.display_indent()
                .to_string()
                .contains("__scandal_counts"),
            join == "left" && value == "b.v",
            "{seed}: {plan:?}"
        );
        let expected = query(&native, &sql, &mut 0).await.unwrap();
        let actual = query(&next, &sql, &mut 0).await.unwrap();
        assert_eq!(expected, actual, "{seed}: {sql}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decimal_totals() {
    for workers in [1, 4] {
        for parts in [1, 2, 4] {
            for scenario in 0..4 {
                let dir = tempdir().unwrap();
                let (batch, paths) = cases::overflow(dir.path(), scenario, parts);
                let config = SessionConfig::new().with_target_partitions(workers);
                let native = SessionContext::new_with_config(config.clone());
                native.register_batch("t", batch).unwrap();
                let next = SessionContext::new_with_state(
                    register_rules(
                        SessionStateBuilder::new()
                            .with_config(config)
                            .with_default_features(),
                    )
                    .build(),
                );
                next.register_table(
                    "t",
                    Arc::new(
                        ScandalTable::open(paths, scandal_formats::defaults())
                            .await
                            .unwrap(),
                    ),
                )
                .unwrap();
                for sql in cases::DECIMAL_QUERIES {
                    let expected = query(&native, sql, &mut 0).await;
                    let mut emitted = 0;
                    let actual = query(&next, sql, &mut emitted).await;
                    assert_eq!(emitted, 1, "{sql} {actual:?}");
                    assert!(
                        cases::compare(scenario, sql, expected, actual),
                        "parts {parts} workers {workers}"
                    );
                }
            }
        }
    }
}

#[tokio::test]
async fn decimal_above_precision_within_i128() {
    let dir = tempdir().unwrap();
    let (batch, paths) = cases::overflow(dir.path(), 4, 1);
    let native = SessionContext::new();
    native.register_batch("t", batch).unwrap();
    let next = SessionContext::new_with_state(
        register_rules(SessionStateBuilder::new().with_default_features()).build(),
    );
    next.register_table(
        "t",
        Arc::new(
            ScandalTable::open(paths, scandal_formats::defaults())
                .await
                .unwrap(),
        ),
    )
    .unwrap();
    for sql in [
        "select count(d+d) from t",
        "select min(d+d) from t",
        "select max(d+d) from t",
        "select d+d, count(*) from t group by d+d",
        "select sum(case when k>0 then d+d else 0 end) from t",
        "select k, min(d+d) from t group by k",
    ] {
        let expected = query(&native, sql, &mut 0).await.unwrap();
        let mut emitted = 0;
        let actual = query(&next, sql, &mut emitted).await;
        assert_eq!(actual.unwrap(), expected, "{sql}");
        if !sql.contains("case") {
            assert_eq!(emitted, 1, "{sql}");
        }
    }
}

#[tokio::test]
async fn filtered_and_distinct_measures_preserve_empty_groups_and_nulls() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("t.parquet");
    let batch = RecordBatch::try_from_iter([
        (
            "k",
            Arc::new(Int64Array::from_iter_values((0..12000).map(|i| i % 3)))
                as arrow_array::ArrayRef,
        ),
        (
            "v",
            Arc::new(Int64Array::from_iter(
                // AVG(DISTINCT) must deduplicate again after casting to Float64.
                (0..12000).map(|i| match i {
                    1 | 2 => Some((1_i64 << 53) + i - 1),
                    _ => (i % 7 != 0).then_some(i % 5),
                }),
            )) as arrow_array::ArrayRef,
        ),
    ])
    .unwrap();
    let mut writer = parquet::arrow::ArrowWriter::try_new(
        std::fs::File::create(&path).unwrap(),
        batch.schema(),
        None,
    )
    .unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    let native = SessionContext::new();
    native.register_batch("t", batch.clone()).unwrap();
    for partitions in [1, 4] {
        let ctx = SessionContext::new_with_state(
            register_rules(
                SessionStateBuilder::new()
                    .with_config(SessionConfig::new().with_target_partitions(partitions))
                    .with_default_features(),
            )
            .build(),
        );
        ctx.register_table(
            "t",
            Arc::new(
                ScandalTable::open([path.clone()], scandal_formats::defaults())
                    .await
                    .unwrap(),
            ),
        )
        .unwrap();
        for (sql, reduces) in [
            (
                "select count(*) filter(where v>2), sum(v) filter(where k=5), avg(v) filter(where k=2) from t",
                true,
            ),
            (
                "select k, count(*) filter(where k=2), min(v) filter(where k=1), max(v) filter(where k=0), sum(v) filter(where k=1) from t group by k",
                true,
            ),
            (
                "select k, sum(case when k=5 then v else 0 end), sum(case when k=5 then v end), count(case when k=5 then v end), sum(case when k=1 then v else 0 end) from t group by k",
                true,
            ),
            (
                "select sum(distinct v), avg(distinct v), min(distinct v), max(distinct v), count(*) from t",
                true,
            ),
            (
                "select k, sum(distinct v) filter(where k=1), avg(distinct v) filter(where v>1), count(distinct v) filter(where k>1) from t group by k",
                false,
            ),
        ] {
            let expected = query(&native, sql, &mut 0).await.unwrap();
            let actual = query(&ctx, sql, &mut 0).await.unwrap();
            assert_eq!(actual, expected, "{sql}");
            let plan = ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let text = displayable(plan.as_ref()).indent(false).to_string();
            collect(Arc::clone(&plan), ctx.task_ctx()).await.unwrap();
            let mut leaf = &plan;
            while !leaf.children().is_empty() {
                leaf = leaf.children()[0];
            }
            let partials = leaf.metrics().unwrap().output_rows().unwrap();
            assert_eq!(
                text.contains("emit=aggregate") || text.contains("emit=group_by"),
                reduces,
                "{text}"
            );
            assert!(
                !reduces || partials < batch.num_rows(),
                "{sql} returned {partials} partials: {text}"
            );
        }
    }
}
