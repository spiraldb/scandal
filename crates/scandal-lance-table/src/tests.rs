//! Differential tests against real Lance-written, versioned datasets.
use hashbrown::HashMap;
use std::path::Path;
use std::sync::Arc;

use arrow58::array::{ArrayRef, Int64Array, RecordBatchIterator, StructArray as ArrowStruct};
use arrow58::datatypes::{DataType, Field};
use arrow58::record_batch::RecordBatch;
use futures::TryStreamExt;
use lance::Dataset;
use lance::dataset::{ColumnAlteration, NewColumnTransform, WriteParams};
use lance_file::version::LanceFileVersion;
use lance_table::format::{DeletionFileType, pb};
use scandal::io::{IoLimits, IoScheduler, ObjectSpec};
use scandal::operator::scan::{ScanOrder, ScanRequest};
use scandal::plan::{
    AggRequest, ColumnSelection, Emit, FieldMask, FieldOrdinal, IoContext, Plan, PreloadedDeletes,
    RowSet, col, lit, lt,
};
use scandal_tokio::{ScanArrayStream, ScanRuntime};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_error::vortex_err;

use super::LanceTable;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

// Drive one column up to its first physical read without completing it.
async fn begin_read(plan: &Plan, scheduler: &Arc<IoScheduler>) -> Result<()> {
    let Plan::Concat(parts) = plan else {
        return Err("expected fragments".into());
    };
    let fragment = parts.partition_plan(0, None)?;
    let Plan::Lazy(node) = fragment.as_ref() else {
        return Err("expected lazy fragment".into());
    };
    let request = ScanRequest::new(None, Emit::project_all(plan.dtype()))
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let expanded = node.expand(&request, &mut io).await?;
    let Plan::Struct { fields, .. } = expanded.as_ref() else {
        return Err("expected fields".into());
    };
    let columns = fields.field_plans(&[FieldMask::All])?;
    let Plan::AsyncLeaf(column) = columns[0].1.as_ref() else {
        return Err("expected async column".into());
    };
    column
        .execute(&RowSet::from_range(0..1), &[FieldMask::All], &mut io)
        .await?;
    Ok(())
}

async fn independent_opens(plan: &Plan) {
    let first = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let second = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let mut paused = Box::pin(begin_read(plan, &first));
    assert!(futures::poll!(&mut paused).is_pending());
    let pending = first.issue_reads(None, 1);
    assert_eq!(pending.len(), 1);
    let mut other = Box::pin(begin_read(plan, &second));
    assert!(futures::poll!(&mut other).is_pending());
    assert_eq!(second.issue_reads(None, 1).len(), 1);
}

async fn compare(
    root: &Path,
    dataset: &Dataset,
    version: Option<u64>,
    key_only: bool,
) -> Result<()> {
    let runtime = ScanRuntime::builder().build();
    let mut objects = HashMap::new();
    for dir in ["_versions", "data", "_deletions"] {
        for entry in root.join(dir).read_dir()? {
            let path = entry?.path();
            if path.is_file() {
                let key = path
                    .strip_prefix(root)?
                    .to_str()
                    .ok_or("non-UTF8 path")?
                    .to_owned();
                let (id, _) = runtime.register_local_file(path, 8, None)?;
                objects.insert(
                    key,
                    runtime
                        .scheduler()
                        .object_spec(id)
                        .ok_or("missing object")?,
                );
            }
        }
    }
    let versions = objects
        .keys()
        .filter(|s| s.starts_with("_versions/"))
        .map(String::as_str);
    let manifest = LanceTable::select_manifest(versions, version)?.to_owned();
    let scope = runtime.scheduler().scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    // Point the derived column at an unregistered object. A narrow scan
    // must not even read its footer.
    if key_only {
        for fragment in dataset.manifest().fragments.iter() {
            let path = format!("data/{}", fragment.files[1].path);
            objects.insert(path, ObjectSpec::nvme("unregistered", Some(32)));
        }
    }
    let table = runtime
        .pump()
        .drive_open(LanceTable::open(
            &objects[&manifest],
            |key, _| {
                objects
                    .get(key)
                    .cloned()
                    .ok_or_else(|| vortex_err!("missing {key}"))
            },
            &mut io,
        ))
        .await?;
    assert_eq!(table.version(), dataset.version_id());
    let plan = table.plan();
    let count_req = AggRequest::row_count();
    if version.is_some() {
        assert_eq!(
            plan.exact_summary(&count_req),
            count_req.try_satisfy_from_zone_stats(None, 24_000, None)
        );
        independent_opens(&plan).await;
    } else {
        assert_eq!(plan.exact_summary(&count_req), None);
    }
    if key_only {
        // Even an explicitly projected sibling must stay unopened when the
        // predicate leaves no rows to materialize.
        let rejects_all = ScanRequest::project_columns(
            plan.dtype(),
            Some(lt(col("key_id"), lit(0_i64)).bind(plan.dtype())?),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;
        let scan = runtime
            .scan_builder(Arc::clone(&plan), rejects_all, ScanOrder::RowOrdered)?
            .start();
        let mut stream = ScanArrayStream::try_new(Arc::new(scan), Arc::clone(runtime.pump()))?;
        while let Some(array) = stream.try_next().await? {
            assert!(array.is_empty());
        }
    }
    let request = if key_only {
        ScanRequest::project_columns(
            plan.dtype(),
            Some(lt(col("key_id"), lit(13_000_i64)).bind(plan.dtype())?),
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
        )?
    } else {
        ScanRequest::new(None, Emit::project_all(plan.dtype()))
    };
    let scan = Arc::new(
        runtime
            .scan_builder(plan, request, ScanOrder::RowOrdered)?
            .start(),
    );
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut stream = ScanArrayStream::try_new(scan, Arc::clone(runtime.pump()))?;
    let width = if key_only { 1 } else { 2 };
    let mut actual = vec![Vec::new(); width];
    while let Some(array) = stream.try_next().await? {
        let fields = array.execute::<StructArray>(&mut ctx)?;
        assert_eq!(fields.names().len(), width);
        for (output, field) in actual.iter_mut().zip(fields.iter_unmasked_fields()) {
            let values = if field.dtype().as_struct_fields_opt().is_some() {
                let nested = field.clone().execute::<StructArray>(&mut ctx)?;
                nested
                    .iter_unmasked_fields()
                    .next()
                    .ok_or("empty struct")?
                    .clone()
            } else {
                field.clone()
            };
            let values = values.execute::<PrimitiveArray>(&mut ctx)?;
            assert!(values.all_valid(&mut ctx)?);
            output.extend_from_slice(values.as_slice::<i64>());
        }
    }
    let mut expected = vec![Vec::new(); width];
    let mut scanner = dataset.scan();
    scanner.scan_in_order(true);
    if key_only {
        scanner.project(&["key_id"])?.filter("key_id < 13000")?;
    }
    let mut native = scanner.try_into_stream().await?;
    while let Some(batch) = native.try_next().await? {
        for (output, column) in expected.iter_mut().zip(batch.columns()) {
            let column = column
                .as_any()
                .downcast_ref::<ArrowStruct>()
                .map_or(column, |s| s.column(0));
            output.extend_from_slice(
                column
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .ok_or("expected int64")?
                    .values(),
            );
        }
    }
    for (actual, expected) in actual.iter().zip(&expected) {
        assert_eq!(actual.len(), expected.len());
        assert_eq!(actual.iter().zip(expected).position(|(a, b)| a != b), None);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn versioned_fragments_and_deletes() -> Result<()> {
    for (v2, predicate) in [(false, "key_id % 101 = 0"), (true, "key_id % 2 = 0")] {
        let tmp = tempfile::tempdir()?;
        let root = tmp.path().join("events.lance");
        let batch = RecordBatch::try_from_iter([
            (
                "discard",
                Arc::new(ArrowStruct::from(vec![(
                    Arc::new(Field::new("child", DataType::Int64, false)),
                    Arc::new(Int64Array::from_iter_values(100_000..124_000)) as ArrayRef,
                )])) as ArrayRef,
            ),
            (
                "id",
                Arc::new(Int64Array::from_iter_values(0..24_000)) as ArrayRef,
            ),
        ])?;
        let schema = batch.schema();
        let reader = RecordBatchIterator::new([Ok(batch)], schema);
        let mut dataset = Dataset::write(
            reader,
            root.to_str().ok_or("path")?,
            Some(WriteParams {
                max_rows_per_file: 12_000,
                max_rows_per_group: 12_000,
                enable_v2_manifest_paths: v2,
                data_storage_version: Some(LanceFileVersion::V2_1),
                ..Default::default()
            }),
        )
        .await?;
        dataset.drop_columns(&["discard"]).await?;
        dataset
            .alter_columns(&[ColumnAlteration::new("id".into()).rename("key_id".into())])
            .await?;
        dataset
            .add_columns(
                NewColumnTransform::SqlExpressions(vec![("derived".into(), "key_id * 3".into())]),
                None,
                None,
            )
            .await?;
        dataset.delete(predicate).await?;
        assert_eq!(dataset.manifest().fragments.len(), 2);
        let kind = if v2 {
            DeletionFileType::Bitmap
        } else {
            DeletionFileType::Array
        };
        assert!(dataset.manifest().fragments.iter().all(|f| {
            f.files.len() == 2
                && f.deletion_file
                    .as_ref()
                    .is_some_and(|d| d.file_type == kind)
        }));
        compare(
            &root,
            &dataset.checkout_version(1_u64).await?,
            Some(1),
            false,
        )
        .await?;
        compare(&root, &dataset, None, false).await?;
        compare(&root, &dataset, None, true).await?;

        let mut corrupt = pb::Manifest::from(dataset.manifest());
        let fragment = &mut corrupt.fragments[0];
        fragment
            .deletion_file
            .as_mut()
            .ok_or("expected deletes")?
            .num_deleted_rows = fragment.physical_rows + 1;
        assert!(super::checked_manifest(corrupt).is_err());

        // Verify `BoundFields::object_ids()` exposes the bound fragment file ObjectIds.
        let runtime = ScanRuntime::builder().build();
        let mut objects = HashMap::new();
        for dir in ["_versions", "data", "_deletions"] {
            for entry in root.join(dir).read_dir()? {
                let path = entry?.path();
                if path.is_file() {
                    let key = path
                        .strip_prefix(&root)?
                        .to_str()
                        .ok_or("non-UTF8 path")?
                        .to_owned();
                    let (id, _) = runtime.register_local_file(path, 8, None)?;
                    objects.insert(
                        key,
                        runtime
                            .scheduler()
                            .object_spec(id)
                            .ok_or("missing object")?,
                    );
                }
            }
        }
        let versions = objects
            .keys()
            .filter(|s| s.starts_with("_versions/"))
            .map(String::as_str);
        let manifest = LanceTable::select_manifest(versions, None)?.to_owned();
        let scope = runtime.scheduler().scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let table = runtime
            .pump()
            .drive_open(LanceTable::open(
                &objects[&manifest],
                |key, _| {
                    objects
                        .get(key)
                        .cloned()
                        .ok_or_else(|| vortex_err!("missing {key}"))
                },
                &mut io,
            ))
            .await?;
        let plan = table.plan();
        let Plan::Concat(parts) = plan.as_ref() else {
            return Err("expected fragments".into());
        };
        let frag = parts.partition_plan(0, None)?;
        let Plan::Lazy(node) = frag.as_ref() else {
            return Err("expected lazy fragment".into());
        };
        assert!(!node.proves_all_rows_visible());
        assert_eq!(node.exact_summary(&AggRequest::row_count()), None);

        // Verify two independent schedulers do not share a deletion `OnceCell`.
        let sched_a = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let sched_b = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let req_all = ScanRequest::new(None, Emit::project_all(plan.dtype()))
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        {
            let sa = sched_a.scope();
            let sb = sched_b.scope();
            let mut sessa = sa.session();
            let mut sessb = sb.session();
            let mut io_a = IoContext::new(&sa, &mut sessa);
            let mut io_b = IoContext::new(&sb, &mut sessb);
            let exp_a = node.expand(&req_all, &mut io_a).await?;
            let exp_b = node.expand(&req_all, &mut io_b).await?;
            let (
                Plan::Visibility {
                    visibility: scandal::RowVisibility::Deferred(del_a),
                    ..
                },
                Plan::Visibility {
                    visibility: scandal::RowVisibility::Deferred(del_b),
                    ..
                },
            ) = (exp_a.as_ref(), exp_b.as_ref())
            else {
                return Err("expected deleted fragment expansion".into());
            };
            assert!(matches!(del_a.preloaded(), PreloadedDeletes::Lazy));
            let rows = RowSet::from_range(0..12_000);
            let mut fa = Box::pin(del_a.fetch_deleted(&rows, &mut io_a));
            assert!(futures::poll!(&mut fa).is_pending());
            let mut fb = Box::pin(del_b.fetch_deleted(&rows, &mut io_b));
            assert!(futures::poll!(&mut fb).is_pending());
            assert_eq!(sched_a.issue_reads(None, 4).len(), 1);
            assert_eq!(sched_b.issue_reads(None, 4).len(), 1);
        }

        let expanded_all = node.expand(&req_all, &mut io).await?;
        let Plan::Visibility {
            data: data_all,
            visibility: scandal::RowVisibility::Deferred(deletes_all),
        } = expanded_all.as_ref()
        else {
            return Err("expected deleted fragment expansion".into());
        };
        let Plan::Struct { fields, .. } = data_all.as_ref() else {
            return Err("expected BoundFields".into());
        };
        let ids_all = fields
            .object_ids()
            .ok_or("missing BoundFields::object_ids")?;
        assert_eq!(ids_all.len(), 2, "two physical files in fragment");

        // Concurrent `fetch_deleted` on the same expansion single-flights and populates `preloaded()`.
        let all_rows = RowSet::from_range(0..12_000);
        let (d1, d2) = runtime
            .pump()
            .drive_open(async {
                let s1 = runtime.scheduler().scope();
                let s2 = runtime.scheduler().scope();
                let mut sess1 = s1.session();
                let mut sess2 = s2.session();
                let mut io1 = IoContext::new(&s1, &mut sess1);
                let mut io2 = IoContext::new(&s2, &mut sess2);
                futures::try_join!(
                    deletes_all.fetch_deleted(&all_rows, &mut io1),
                    deletes_all.fetch_deleted(&all_rows, &mut io2),
                )
            })
            .await?;
        assert_eq!(d1, d2);
        assert!(matches!(
            deletes_all.preloaded(),
            PreloadedDeletes::Excluded(_)
        ));

        let req_one = ScanRequest::project_columns(
            plan.dtype(),
            None,
            ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
        )?
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        let expanded_one = node.expand(&req_one, &mut io).await?;
        let Plan::Visibility {
            data: data_one,
            visibility: scandal::RowVisibility::Deferred(deletes_one),
        } = expanded_one.as_ref()
        else {
            return Err("expected deleted fragment expansion".into());
        };
        // Warm second expansion immediately exposes cached deletes with 0 I/O.
        assert!(matches!(
            deletes_one.preloaded(),
            PreloadedDeletes::Excluded(_)
        ));
        let Plan::Struct {
            fields: fields_one, ..
        } = data_one.as_ref()
        else {
            return Err("expected BoundFields".into());
        };
        let ids_one = fields_one
            .object_ids()
            .ok_or("missing narrowed BoundFields::object_ids")?;
        assert_eq!(ids_one.len(), 1, "narrow projection binds only 1 file");
    }
    Ok(())
}
