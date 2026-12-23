use super::*;

/// Physical addresses can jump over entire files and repeated empty extents. Only the
/// distinct files holding winners should incur footer reads, in table order.
#[test]
fn table_expands_only_addressed_files() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let n = ROWS as u64;
    let mut store = Store::new();
    let mut objects = Vec::new();
    let mut files = Vec::new();
    for i in 0..10_000 {
        let count = if matches!(i, 0 | 9996 | 9997 | 9999) {
            0
        } else {
            n
        };
        let spec = ObjectSpec::new(
            ObjectIdentity::immutable(format!("s3://tbl/data/{i}.parquet"), "v1"),
            16,
            None,
            Some(bytes.len() as u64),
        );
        // Unselected files have no transport route. An eager open must fail.
        if matches!(i, 1 | 9998) {
            objects.push(store.put(spec.clone(), bytes.clone()));
        }
        files.push(Arc::new(IcebergDataFile::new(
            spec,
            IcebergManifestEntry::new(count),
            dtype.clone(),
            Arc::clone(&format),
        )));
    }
    let table = IcebergTable::try_new(dtype.clone(), files)?;
    assert!(table.locate_rows(&[0, 9996 * n]).is_none());
    let plan = Arc::new(Plan::Lazy(Arc::new(table)));
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype))
        .with_requirements(ScanRequirements {
            row_address: true,
            ..ScanRequirements::default()
        });
    let scheduler = Arc::clone(&store.scheduler);
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let last = 9995 * n;
    let winners = [
        last,
        n - 1,
        last,
        0,
        last + n - 1,
        1,
        last + 2,
        2,
        last + 3,
        3,
    ];
    let parts = drive(
        &scheduler,
        &mut store.objects,
        plan.expand_addressed_parts(
            &winners,
            &request.for_expansion(scandal::compile::EvidenceEvaluator::default_session()),
            &mut io,
            2,
        )
        .boxed(),
    )??;
    assert_eq!(
        parts
            .into_iter()
            .map(|part| (
                part.parent_row_range,
                part.plan.row_domain().estimated_rows()
            ))
            .collect::<Vec<_>>(),
        [(0..n, n), (last..last + n, n)]
    );
    for object in objects {
        assert!(store.gets(object) > 0);
    }
    Ok(())
}

/// A table expands only the files its manifests keep: a file the manifest prunes costs no reads,
/// neither its data nor its deletes, and is credited as a statically pruned zone; the table's
/// files are its reorderable zones, answered from the manifests alone.
#[test]
fn table_prunes_files_by_manifest_without_reading_them() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter([1_u64]))?);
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
    // The second file's manifest puts every id below zero, so `id >= 500` prunes it.
    let negative = ZoneStats::from_raw_bounds(
        Some(Scalar::from(-2 * ROWS)),
        Some(Scalar::from(-ROWS - 1)),
        Some(0),
        None,
        true,
        &DType::Primitive(vortex_array::dtype::PType::I64, Nullability::NonNullable),
    );
    let pruned_spec = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/data/1.parquet", "v1"),
        16,
        None,
        Some(bytes.len() as u64),
    );
    let kept = IcebergDataFile::new(
        data_spec(&bytes),
        manifest(),
        dtype.clone(),
        Arc::clone(&format),
    );
    let pruned = IcebergDataFile::new(
        pruned_spec.clone(),
        IcebergManifestEntry::new(ROWS as u64)
            .with_column_bounds(FieldOrdinal(0), negative)
            .with_deletes(IcebergDeletes::PuffinDv(location)),
        dtype.clone(),
        format,
    );
    let table = IcebergTable::try_new(dtype.clone(), vec![Arc::new(kept), Arc::new(pruned)])?;

    let mut store = Store::new();
    let kept_obj = store.put(data_spec(&bytes), bytes.clone());
    let pruned_obj = store.put(pruned_spec, bytes);
    let dv_obj = store.put(dv_spec, dv);
    let req = request(&dtype, 500);
    let planned = store.plan(&table, &req)?;
    // Container expansion prunes the rejected file from manifests without opening any file yet.
    assert_eq!(planned.static_zones_pruned, 1);
    assert_eq!(
        (
            store.gets(kept_obj),
            store.gets(pruned_obj),
            store.gets(dv_obj)
        ),
        (0, 0, 0)
    );
    // Scanning expands the surviving file and prunes its two Parquet row groups below 500.
    let (ids, scan_pruned) = store.scan_ids_and_static_pruned(planned.plan, req.clone())?;
    assert_eq!(planned.static_zones_pruned + scan_pruned, 3);
    assert_eq!(ids, (500..ROWS).collect::<Vec<_>>());
    assert!(store.gets(kept_obj) > 0);
    assert_eq!((store.gets(pruned_obj), store.gets(dv_obj)), (0, 0));

    // In parts, each file keeps its place in the table's rows; the pruned one is still unread.
    let rows = ROWS as u64;
    assert_eq!(
        store.parts(&table, &req)?,
        [(0..rows, rows / 2), (rows..2 * rows, 0)]
    );
    assert_eq!((store.gets(pruned_obj), store.gets(dv_obj)), (0, 0));
    Ok(())
}

/// A single admitted file may expand into many row groups, but an Iceberg
/// table is a directory. Its siblings have no route and must stay unopened.
#[test]
fn streaming_table_limit_opens_only_the_admitted_file() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let mut store = Store::new();
    let first = store.put(data_spec(&bytes), bytes.clone());
    let files = (0..32)
        .map(|i| {
            let spec = if i == 0 {
                data_spec(&bytes)
            } else {
                ObjectSpec::new(
                    ObjectIdentity::immutable(format!("s3://unbound/{i}"), "v1"),
                    16,
                    None,
                    Some(bytes.len() as u64),
                )
            };
            Arc::new(IcebergDataFile::new(
                spec,
                IcebergManifestEntry::new(ROWS as u64),
                dtype.clone(),
                Arc::clone(&format),
            ))
        })
        .collect();
    let table = IcebergTable::try_new(dtype.clone(), files)?;
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(table))),
        ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype)),
        Arc::clone(&store.scheduler),
        ScanOrder::Unordered,
    )?
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .with_row_limit(1)
    .start();
    let mut worker = scan.worker();
    let mut rows = 0;
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => rows += batch.len(),
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => store.pump(),
            ScanWorkerProgress::Done => break,
        }
    }
    assert_eq!(rows, 1);
    assert!(store.gets(first) > 0);
    assert_eq!(scan.resource_snapshot().peak_expansion_permits, 1);
    Ok(())
}
