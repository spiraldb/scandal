use super::*;
use scandal::plan::{SchemaEvolution, TargetField};
use scandal_iceberg::metadata::NameMapping;

#[test]
fn renamed_nullable_column_needs_iceberg_identity() -> VortexResult<()> {
    let bytes = data_file()?;
    let dtype = DType::Struct(
        [("renamed", Scalar::from(0_i64).dtype().as_nullable())]
            .into_iter()
            .collect(),
        Nullability::NonNullable,
    );
    let file = IcebergDataFile::new(data_spec(&bytes), manifest(), dtype.clone(), parquet());
    let mut store = Store::new();
    store.put(data_spec(&bytes), bytes);
    let host = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype));
    let Err(error) = store.plan(&file, &host) else {
        vortex_bail!("missing name incorrectly accepted as a column of nulls");
    };
    assert!(error.to_string().contains("Iceberg field IDs"), "{error}");
    Ok(())
}

#[test]
fn manifest_pruned_file_reads_neither_data_nor_deletes() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter([1_u64, 2]))?);
    let dv_spec = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/dv.puffin", "v1"),
        4,
        None,
        None,
    );
    let location = PuffinDvLocation {
        object: dv_spec.clone(),
        offset: 0,
        length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
    };
    let file = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::PuffinDv(location)),
        dtype.clone(),
        format,
    );

    let mut store = Store::new();
    let data = store.put(data_spec(&bytes), bytes);
    let dv_obj = store.put(dv_spec, dv);
    let req = request(&dtype, ROWS);
    let file: Arc<dyn LazyNode> = Arc::new(file);
    let scan = Scan::open(
        Arc::new(Plan::Lazy(Arc::clone(&file))),
        req.clone(),
        ScanOrder::Unordered,
    )?;
    let mut worker = scan.worker();
    let mut issued = false;
    for _ in 0..32 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                let result = std::thread::spawn(move || work.execute())
                    .join()
                    .map_err(|_| vortex_err!("manifest worker panicked"))?;
                assert!(matches!(
                    worker.step()?,
                    ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
                ));
                issued = true;
                worker.complete(result)?;
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Done => break,
            other => vortex_bail!("manifest rejection after issue={issued} produced {other:?}"),
        }
    }
    assert!(issued && matches!(worker.step()?, ScanWorkerProgress::Done));
    let planned = store.plan(file.as_ref(), &req)?;
    assert!(matches!(planned.plan.as_ref(), Plan::Empty { .. }));
    assert_eq!(
        store.scan_ids(planned.plan, req.clone())?,
        Vec::<i64>::new()
    );
    assert_eq!((store.gets(data), store.gets(dv_obj)), (0, 0));
    Ok(())
}

#[test]
fn summarize_answers_from_the_manifest_and_only_bounds_under_deletes() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let ask = |file: &IcebergDataFile, func| -> VortexResult<Option<Scalar>> {
        Ok(
            (file as &dyn LazyNode).exact_summary(&AggRequest::top_field(
                &dtype,
                FieldOrdinal(0),
                func,
            )?),
        )
    };
    let min = || Min.bind(NumericalAggregateOpts::default());
    let nulls = || NullCount.bind(AggregateEmptyOptions);
    let lower = ValueBound::top_field(&dtype, FieldOrdinal(0), false)?;
    let upper = ValueBound::top_field(&dtype, FieldOrdinal(0), true)?;

    let plain = IcebergDataFile::new(
        data_spec(&bytes),
        manifest(),
        dtype.clone(),
        Arc::clone(&format),
    );
    let rows = Scalar::primitive(ROWS as u64, Nullability::NonNullable);
    let plain_lazy: &dyn LazyNode = &plain;
    assert_eq!(
        plain_lazy.exact_summary(&AggRequest::row_count()),
        Some(rows)
    );
    assert_eq!(
        ask(&plain, min())?,
        Some(Scalar::from(0_i64).into_nullable())
    );
    assert_eq!(
        ask(&plain, nulls())?,
        Some(Scalar::primitive(0_u64, Nullability::NonNullable))
    );
    assert_eq!(
        plain_lazy.value_bound(&upper),
        Some(Scalar::from(ROWS - 1).into_nullable())
    );

    let source = PosDeleteSource::preloaded(scandal::plan::RowSet::from_indices(vec![0])?);
    let deleted = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::Positional(Arc::new(source))),
        dtype.clone(),
        format,
    );
    let deleted_lazy: &dyn LazyNode = &deleted;
    assert_eq!(deleted_lazy.exact_summary(&AggRequest::row_count()), None);
    assert_eq!(ask(&deleted, min())?, None);
    assert_eq!(ask(&deleted, nulls())?, None);
    assert_eq!(
        deleted_lazy.value_bound(&lower),
        Some(Scalar::from(0_i64).into_nullable())
    );
    Ok(())
}

#[derive(Debug)]
struct TransientFormat(DType);

impl FileFormat for TransientFormat {
    fn name(&self) -> &'static str {
        "transient"
    }
    fn extension(&self) -> &'static str {
        ""
    }

    fn open<'a>(
        &'a self,
        _: &'a ObjectSpec,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<scandal::format::OpenedFile>> {
        let node = TransientNode(self.0.clone(), Arc::clone(io.scheduler()));
        Box::pin(async move { scandal::format::OpenedFile::try_new(Arc::new(node)) })
    }
}

#[derive(Debug)]
struct TransientNode(DType, Arc<IoScheduler>);

impl LazyNode for TransientNode {
    fn dtype(&self) -> &DType {
        &self.0
    }
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(1)
    }
    fn expand<'a>(
        &'a self,
        _: &'a scandal::format::ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            if !Arc::ptr_eq(&self.1, io.scheduler()) {
                vortex_bail!("cached a node from a different scheduler");
            }
            Ok(Arc::new(Plan::Empty {
                dtype: self.0.clone(),
            }))
        })
    }
}

#[test]
fn reusable_manifest_reopens_transient_metadata_and_rejects_opaque_deletes() -> VortexResult<()> {
    let dtype = DType::Struct(
        [("id", Scalar::from(0_i64).dtype().clone())]
            .into_iter()
            .collect(),
        Nullability::NonNullable,
    );
    let file = |entry| {
        IcebergDataFile::new(
            ObjectSpec::nvme("physical", None),
            entry,
            dtype.clone(),
            Arc::new(TransientFormat(dtype.clone())),
        )
    };
    let manifest = IcebergManifestEntry::new(1);
    let data = file(manifest.clone());
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype));
    assert!(data.is_reusable_metadata());
    Store::new().plan(&data, &request)?;
    Store::new().plan(&data, &request)?;

    let deletes = IcebergDeletes::Positional(Arc::new(PosDeleteSource::preloaded(
        scandal::plan::RowSet::from_indices(vec![0])?,
    )));
    let bound = file(manifest.with_deletes(deletes));
    assert!(!bound.is_reusable_metadata());
    Ok(())
}

#[test]
fn explicit_identity_is_required_even_when_an_old_name_is_reused() -> VortexResult<()> {
    let bytes = data_file()?;
    let dtype = Scalar::from(0_i64).dtype().clone();
    let evolution = Arc::new(SchemaEvolution::from_fields(
        vec![
            TargetField::new("renamed", dtype.clone()).with_field_id(42),
            TargetField::new("id", dtype)
                .with_field_id(43)
                .with_initial_default(Scalar::from(-1_i64)),
        ],
        Nullability::NonNullable,
    ));
    let table = evolution.table_dtype().clone();
    let file = IcebergDataFile::new(
        data_spec(&bytes),
        IcebergManifestEntry::new(ROWS as u64),
        table.clone(),
        parquet(),
    )
    .with_schema_evolution(evolution);
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(&table));
    let mut store = Store::new();
    store.put(data_spec(&bytes), bytes);
    assert!(store.plan(&file, &request).is_err());
    let file = file.with_name_mapping(Arc::new(NameMapping::parse(
        r#"[{"field-id":42,"names":["id","renamed"]}]"#,
    )?));
    let plan = store.plan(&file, &request)?;
    let [renamed, reused] = store.scan_columns::<2>(plan.plan, request)?;
    assert_eq!(renamed, (0..ROWS).collect::<Vec<_>>());
    assert_eq!(reused, vec![-1_i64; 1000]);
    Ok(())
}
