//! A lazy directory must behave like one table even when individual file schemas differ.

#![allow(clippy::tests_outside_test_module, clippy::unwrap_used)]

use std::sync::Arc;

use arrow_array::{
    Array, ArrayRef, Float64Array, Int32Array, Int64Array, RecordBatch, StructArray, UInt64Array,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use arrow_select::concat::concat_batches;
use bytes::Bytes;
use datafusion::datasource::MemTable;
use datafusion::execution::SessionStateBuilder;
use datafusion::physical_plan::{collect, displayable};
use datafusion::prelude::{SessionConfig, SessionContext};
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use parquet::arrow::ArrowWriter;
use scandal_datafusion::{
    ScandalFormat, ScandalObjectEntry, ScandalTableConfig, ScandalTableProvider,
    register_scandal_rules,
};
use vortex::VortexSessionDefault;
use vortex_arrow::ArrowSessionExt;
use vortex_buffer::ByteBufferMut;
use vortex_file::WriteOptionsSessionExt;
use vortex_io::session::RuntimeSessionExt;
use vortex_session::VortexSession;

const FORMATS: [ScandalFormat; 2] = [ScandalFormat::Parquet, ScandalFormat::Vortex];

async fn encode(format: ScandalFormat, batch: &RecordBatch) -> Bytes {
    if format == ScandalFormat::Parquet {
        let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
        writer.write(batch).unwrap();
        return writer.into_inner().unwrap().into();
    }

    let session = VortexSession::default().with_tokio();
    let root = Field::new_struct("root", batch.schema().fields().clone(), false);
    let array: ArrayRef = Arc::new(StructArray::from(batch.clone()));
    let data = session.arrow().from_arrow_array(array, &root).unwrap();
    let mut bytes = ByteBufferMut::empty();
    session
        .write_options()
        .disable_editions()
        .write(&mut bytes, data.to_array_stream())
        .await
        .unwrap();
    Bytes::copy_from_slice(bytes.freeze().as_slice())
}

#[derive(Clone, Copy, Debug)]
enum Registration {
    Registered,
    Reopen,
    Lazy,
}

async fn context(
    format: ScandalFormat,
    schema: SchemaRef,
    files: &[RecordBatch],
    config: ScandalTableConfig,
) -> SessionContext {
    table_context(
        format,
        schema,
        files,
        config,
        Registration::Lazy,
        SessionConfig::new(),
    )
    .await
}

async fn table_context(
    format: ScandalFormat,
    schema: SchemaRef,
    files: &[RecordBatch],
    config: ScandalTableConfig,
    registration: Registration,
    session: SessionConfig,
) -> SessionContext {
    let provider = register(format, schema, files, config, registration)
        .await
        .unwrap();
    let state = register_scandal_rules(
        SessionStateBuilder::new()
            .with_config(session)
            .with_default_features(),
    )
    .build();
    let ctx = SessionContext::new_with_state(state);
    ctx.register_table("t", Arc::new(provider)).unwrap();
    ctx
}

async fn register(
    format: ScandalFormat,
    schema: SchemaRef,
    files: &[RecordBatch],
    config: ScandalTableConfig,
    registration: Registration,
) -> datafusion::common::Result<ScandalTableProvider> {
    let store = Arc::new(InMemory::new());
    let mut entries = Vec::new();
    for (i, batch) in files.iter().enumerate() {
        let path = Path::from(format!("table/{i}.{}", format.extension()));
        let bytes = encode(format, batch).await;
        entries.push(ScandalObjectEntry::with_size(
            path.clone(),
            bytes.len() as u64,
        ));
        store.put(&path, bytes.into()).await.unwrap();
    }
    match registration {
        Registration::Registered | Registration::Reopen => {
            ScandalTableProvider::try_from_object_store(
                format,
                store,
                entries,
                config
                    .with_arrow_schema(schema)
                    .with_cache_metadata(matches!(registration, Registration::Registered)),
            )
            .await
        }
        Registration::Lazy => {
            ScandalTableProvider::try_from_lazy_files(format, schema, store, entries, config)
        }
    }
}

fn declared() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("amount", DataType::Int64, true),
        Field::new("fee", DataType::Int64, true),
    ]))
}

fn legacy() -> RecordBatch {
    RecordBatch::try_from_iter([
        (
            "amount",
            Arc::new(Int32Array::from(vec![i32::MIN, -1, i32::MAX])) as ArrayRef,
        ),
        ("id", Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef),
    ])
    .unwrap()
}

fn xy_file(x: i64, y: i64, nullable_y: bool, reversed: bool) -> RecordBatch {
    let mut fields = vec![
        Field::new("x", DataType::Int64, false),
        Field::new("y", DataType::Int64, nullable_y),
    ];
    let mut columns: Vec<ArrayRef> = vec![
        Arc::new(Int64Array::from(vec![x])),
        Arc::new(Int64Array::from(vec![y])),
    ];
    if reversed {
        fields.reverse();
        columns.reverse();
    }
    RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).unwrap()
}

async fn check_aggregates(files: &[RecordBatch], schema: SchemaRef, expected: [i64; 3]) {
    for workers in [1, 3] {
        for format in FORMATS {
            for registration in [
                Registration::Lazy,
                Registration::Registered,
                Registration::Reopen,
            ] {
                let case = format!("{format:?} {registration:?} workers={workers}");
                let ctx = table_context(
                    format,
                    Arc::clone(&schema),
                    files,
                    ScandalTableConfig::new(),
                    registration,
                    SessionConfig::new().with_target_partitions(workers),
                )
                .await;
                let plan = ctx
                    .sql("SELECT SUM(x), MIN(x), MAX(x) FROM t")
                    .await
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap();
                let explain = displayable(plan.as_ref()).indent(false).to_string();
                assert!(explain.contains("ScandalAggExec"), "{case}\n{explain}");
                let result = collect(plan, ctx.task_ctx()).await;
                assert!(result.is_ok(), "{case}: {result:?}");
                let batches = result.unwrap();
                let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
                assert_eq!(batch.num_rows(), 1, "{case}");
                let actual: [i64; 3] = std::array::from_fn(|i| {
                    let values = batch
                        .column(i)
                        .as_any()
                        .downcast_ref::<Int64Array>()
                        .unwrap();
                    assert!(values.is_valid(0), "{case} aggregate {i} is NULL");
                    values.value(0)
                });
                assert_eq!(actual, expected, "{case}\n{explain}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushed_aggregates_follow_table_field_names() {
    let files = [
        xy_file(10, 100, false, false),
        xy_file(20, 200, false, true),
        xy_file(30, 300, false, false),
    ];
    check_aggregates(&files, files[0].schema(), [60, 10, 30]).await;
    let physical = register(
        ScandalFormat::Parquet,
        files[1].schema(),
        &files[1..2],
        ScandalTableConfig::new(),
        Registration::Registered,
    )
    .await
    .unwrap();
    let result = ScandalTableProvider::try_from_table(
        physical.table().clone(),
        physical.storage().clone(),
        files[0].schema(),
        1,
        physical.total_bytes(),
        ScandalTableConfig::new(),
    );
    assert!(
        result.is_err(),
        "a custom table may not relabel physical ordinals"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn avg_rounds_each_integer_before_summing() {
    // An integer partial overflows in the first case. In the second it
    // sums to 1, whereas rounding the inputs to Float64 gives 0.
    let limit = 1_i64 << 53;
    for (a, b, expected) in [
        (i64::MAX, i64::MAX, i64::MAX as f64),
        (limit + 1, -limit, 0.0),
    ] {
        let x = Arc::new(Int64Array::from(vec![Some(a), None, Some(b)])) as ArrayRef;
        let file = RecordBatch::try_from_iter([("x", x)]).unwrap();
        for format in FORMATS {
            for registration in [Registration::Lazy, Registration::Registered] {
                let ctx = table_context(
                    format,
                    file.schema(),
                    std::slice::from_ref(&file),
                    ScandalTableConfig::new(),
                    registration,
                    SessionConfig::new().with_target_partitions(4),
                )
                .await;
                let plan = ctx
                    .sql("SELECT AVG(x) FROM t")
                    .await
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap();
                let explain = displayable(plan.as_ref()).indent(false).to_string();
                assert!(explain.contains("ScandalAggExec"), "{explain}");
                let batches = collect(plan, ctx.task_ctx()).await.unwrap();
                let batch = concat_batches(&batches[0].schema(), &batches).unwrap();
                assert_eq!(
                    batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<Float64Array>()
                        .unwrap(),
                    &Float64Array::from(vec![expected]),
                    "{format:?} {registration:?}\n{explain}"
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushed_aggregates_wrap_across_schema_changes() {
    // Regrouping A/B/A by physical type must preserve the modular sum.
    for sign in [1, -1] {
        let files = [
            xy_file(i64::MAX, 100, false, false),
            xy_file(sign, 200, true, false),
            xy_file(-sign, 300, false, false),
        ];
        check_aggregates(&files, files[1].schema(), [i64::MAX, -1, i64::MAX]).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pushed_integer_sums_match_datafusion_across_files_and_groups() {
    // Each file fits separately. Group 0 wraps when partials merge, group 1 is all NULL.
    let files = [(i64::MAX, i64::MIN, u64::MAX), (1, -1, 1)].map(|(x, y, z)| {
        RecordBatch::try_from_iter([
            ("k", Arc::new(Int64Array::from(vec![0, 1])) as ArrayRef),
            ("x", Arc::new(Int64Array::from(vec![Some(x), None]))),
            ("y", Arc::new(Int64Array::from(vec![Some(y), None]))),
            ("z", Arc::new(UInt64Array::from(vec![Some(z), None]))),
        ])
        .unwrap()
    });
    let reference = SessionContext::new();
    let oracle = MemTable::try_new(files[0].schema(), vec![files.to_vec()]).unwrap();
    reference.register_table("t", Arc::new(oracle)).unwrap();
    for format in FORMATS {
        let ctx = context(format, files[0].schema(), &files, ScandalTableConfig::new()).await;
        for (sql, operator) in [
            ("SELECT SUM(x), SUM(y), SUM(z) FROM t", "ScandalAggExec"),
            (
                "SELECT SUM(x + 1), AVG(x + 1), MIN(y - 1), MAX(z * arrow_cast(2, 'UInt64')) FROM t",
                "ScandalAggExec",
            ),
            ("SELECT SUM(x) FROM t WHERE x + 1 < 0", "ScandalAggExec"),
            (
                "SELECT x + 1 AS key_x, SUM(y - 1), AVG(x + 1) FROM t GROUP BY x + 1 ORDER BY key_x",
                "ScandalGroupByExec",
            ),
            (
                "SELECT k, SUM(x + 1), AVG(x + 1) FROM t GROUP BY k ORDER BY k",
                "ScandalGroupByExec",
            ),
            (
                "SELECT k, SUM(x), SUM(y), SUM(z) FROM t GROUP BY k ORDER BY k",
                "ScandalGroupByExec",
            ),
        ] {
            let expected = reference.sql(sql).await.unwrap().collect().await.unwrap();
            let plan = ctx
                .sql(sql)
                .await
                .unwrap()
                .create_physical_plan()
                .await
                .unwrap();
            let explain = displayable(plan.as_ref()).indent(false).to_string();
            assert!(explain.contains(operator), "{format:?} {sql}\n{explain}");
            let actual = collect(plan, ctx.task_ctx()).await.unwrap();
            assert_eq!(
                concat_batches(&actual[0].schema(), &actual).unwrap(),
                concat_batches(&expected[0].schema(), &expected).unwrap(),
                "{format:?} {sql}\n{explain}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn evolved_directory_matches_declared_rows() {
    let current = RecordBatch::try_new(
        declared(),
        vec![
            Arc::new(Int64Array::from(vec![4, 5, 6])),
            Arc::new(Int64Array::from(vec![
                None,
                Some(2_147_483_648),
                Some(-2_147_483_649),
            ])),
            Arc::new(Int64Array::from(vec![Some(9), None, Some(7)])),
        ],
    )
    .unwrap();
    // Materialize the expected rows independently of the engine's schema mapping.
    let original = RecordBatch::try_new(
        declared(),
        vec![
            Arc::new(Int64Array::from(vec![1, 2, 3])),
            Arc::new(Int64Array::from(vec![-2_147_483_648, -1, 2_147_483_647])),
            Arc::new(Int64Array::new_null(3)),
        ],
    )
    .unwrap();
    let oracle = MemTable::try_new(declared(), vec![vec![original, current.clone()]]).unwrap();
    let reference = SessionContext::new();
    reference.register_table("t", Arc::new(oracle)).unwrap();
    let files = [legacy(), current];
    for format in FORMATS {
        for registration in [
            Registration::Lazy,
            Registration::Registered,
            Registration::Reopen,
        ] {
            let ctx = table_context(
                format,
                declared(),
                &files,
                ScandalTableConfig::new(),
                registration,
                SessionConfig::new(),
            )
            .await;
            for sql in [
                "SELECT id, amount, fee FROM t ORDER BY id",
                "SELECT id, fee FROM t WHERE amount >= 2147483647 ORDER BY id",
                "SELECT id FROM t WHERE amount < -2147483648 ORDER BY id",
                "SELECT id, amount FROM t WHERE fee IS NULL ORDER BY id",
                "SELECT SUM(amount), COUNT(fee), MIN(amount), MAX(amount) FROM t",
                "SELECT COUNT(DISTINCT amount), COUNT(DISTINCT fee), COUNT(*), MAX(id) FROM t",
                "SELECT fee, COUNT(*), MIN(amount), MAX(amount) FROM t GROUP BY fee ORDER BY fee NULLS FIRST",
                "SELECT SUM(amount), COUNT(*) FROM t WHERE amount < 2147483648",
            ] {
                let expected = reference.sql(sql).await.unwrap().collect().await.unwrap();
                let plan = ctx
                    .sql(sql)
                    .await
                    .unwrap()
                    .create_physical_plan()
                    .await
                    .unwrap();
                if sql.starts_with("SELECT SUM") || sql.contains("DISTINCT") {
                    let explain = displayable(plan.as_ref()).indent(false).to_string();
                    assert!(
                        explain.contains("ScandalAggExec"),
                        "{format:?} {sql}\n{explain}"
                    );
                }
                let actual = collect(plan, ctx.task_ctx()).await.unwrap();
                let expected = concat_batches(&expected[0].schema(), &expected).unwrap();
                let actual = concat_batches(&actual[0].schema(), &actual).unwrap();
                assert_eq!(actual, expected, "{format:?} {registration:?} {sql}");
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn required_fields_and_exact_directories_reject_incompatible_files() {
    // Even an all-valid batch has a nullable physical amount field.
    let physical = Arc::new(Schema::new(vec![Field::new(
        "amount",
        DataType::Int64,
        true,
    )]));
    let files =
        [RecordBatch::try_new(physical, vec![Arc::new(Int64Array::from(vec![2]))]).unwrap()];
    for format in FORMATS {
        for name in ["missing", "amount"] {
            let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Int64, false)]));
            for mode in [Registration::Registered, Registration::Reopen] {
                let result = register(
                    format,
                    Arc::clone(&schema),
                    &files,
                    ScandalTableConfig::new(),
                    mode,
                )
                .await;
                let err = result.unwrap_err();
                assert!(
                    err.to_string().contains(name),
                    "{format:?} {mode:?} {name}: {err}"
                );
            }
            let ctx = context(format, schema, &files, ScandalTableConfig::new()).await;
            let err = ctx
                .sql("SELECT * FROM t")
                .await
                .unwrap()
                .collect()
                .await
                .unwrap_err();
            assert!(err.to_string().contains(name), "{format:?} {name}: {err}");
        }

        let exact = ScandalTableConfig::new().with_exact_lazy_schema(true);
        let ctx = context(format, declared(), &[legacy()], exact).await;
        let err = ctx
            .sql("SELECT id FROM t")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap_err();
        assert!(
            err.to_string().contains("directory's type"),
            "{format:?}: {err}"
        );
    }
}
