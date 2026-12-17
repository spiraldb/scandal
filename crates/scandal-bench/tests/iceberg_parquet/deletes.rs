use super::*;

#[test]
fn puffin_dv_deletes_match_brute_force_past_pruned_row_groups() -> VortexResult<()> {
    for reordered in [false, true] {
        check_file_relative_deletes(reordered)?;
    }
    Ok(())
}

fn check_file_relative_deletes(reordered: bool) -> VortexResult<()> {
    // In the evolved layout the table's filter column is second on disk. Using the table ordinal
    // for Parquet pruning would reject every group based on negative payloads.
    let schema = Arc::new(Schema::new(vec![
        Field::new("payload", DataType::Int64, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let payload = |id: i64| -1 - id;
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from_iter_values((0..ROWS).map(payload))),
            Arc::new(Int64Array::from_iter_values(0..ROWS)),
        ],
    )
    .map_err(|e| vortex_err!("{e}"))?;
    let batch = if reordered {
        batch
    } else {
        batch.project(&[1, 0]).map_err(|e| vortex_err!("{e}"))?
    };
    let bytes = write_groups(&batch)?;
    let int = Scalar::from(0_i64).dtype().clone();
    let dtype = DType::Struct(
        [("id", int.clone()), ("payload", int)]
            .into_iter()
            .collect(),
        Nullability::NonNullable,
    );
    // Repeat local ordinals in different groups, with asymmetric neighbors
    // so a delete source accidentally rebased after pruning changes the rows.
    let deleted = [1_u64, 249, 250, 251, 499, 500, 502, 749, 750, 751, 998];
    let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter(
        deleted.iter().copied(),
    ))?);
    // The vector sits mid-object, as in a `.puffin` file holding several blobs.
    let mut puffin = vec![0_u8; 32];
    puffin.extend_from_slice(&dv);
    let dv_spec = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/dv.puffin", "v1"),
        4,
        None,
        None,
    );
    let location = PuffinDvLocation {
        object: dv_spec.clone(),
        offset: 32,
        length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
    };
    let file = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::PuffinDv(location)),
        dtype.clone(),
        parquet(),
    );

    let cases = [(500, 2), (251, 3), (999, 1), (0, 4)];
    for (pass, (min_id, groups)) in cases.into_iter().enumerate() {
        let mut store = Store::new();
        // Occupy the cold scheduler's data ID on warm opens.
        let decoy = (pass != 0).then(|| {
            store.put(
                ObjectSpec::nvme("decoy", Some(bytes.len() as u64)),
                bytes.clone(),
            )
        });
        let data = store.put(data_spec(&bytes), bytes.clone());
        let dv_obj = store.put(dv_spec.clone(), Bytes::from(puffin.clone()));
        let req = request(&dtype, min_id);
        let planned = store.plan(&file, &req)?;
        // The name-remapped projection may retain extra groups for
        // residual evaluation. Require a real pruning witness on the
        // identical ordered schema and identical answers on both.
        if !reordered {
            assert_eq!(
                planned.plan.row_domain().estimated_rows(),
                groups * ROW_GROUP_ROWS as u64
            );
        }
        assert_eq!(store.gets(dv_obj), 0, "planning fetched deletes");
        let [ids, payloads] = store.scan_columns::<2>(planned.plan, req.clone())?;
        let expected: Vec<_> = (min_id..ROWS)
            .filter(|&id| !deleted.contains(&(id as u64)))
            .collect();
        assert_eq!(ids, expected, "min_id = {min_id}");
        assert_eq!(
            payloads,
            expected.into_iter().map(payload).collect::<Vec<_>>()
        );
        assert_eq!(store.gets(dv_obj), usize::from(pass == 0));
        assert!(store.gets(data) > 0);
        if let Some(id) = decoy {
            assert_eq!(store.gets(id), 0);
        }
    }
    Ok(())
}

/// Deletes reach the inner format with the request, so it still prunes row groups by their
/// statistics: the plan covers only the row groups the filter keeps, and those are all it reads.
#[test]
fn puffin_dv_file_still_prunes_row_groups() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter([3_u64, 900]))?);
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
    let with_dv = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::PuffinDv(location)),
        dtype.clone(),
        Arc::clone(&format),
    );
    let without_dv = IcebergDataFile::new(data_spec(&bytes), manifest(), dtype.clone(), format);

    let req = request(&dtype, 800);
    let mut data_gets = Vec::new();
    for file in [&with_dv, &without_dv] {
        let mut store = Store::new();
        let data = store.put(data_spec(&bytes), bytes.clone());
        let dv_obj = store.put(dv_spec.clone(), dv.clone());
        let planned = store.plan(file, &req)?;
        // Only the last row group (rows 750..1000) can hold `id >= 800`.
        assert_eq!(
            planned.plan.row_domain().estimated_rows(),
            ROW_GROUP_ROWS as u64
        );
        let got = store.scan_ids(planned.plan, req.clone())?;
        let expected: Vec<i64> = (800..ROWS)
            .filter(|&id| !(std::ptr::eq(file, &with_dv) && id == 900))
            .collect();
        assert_eq!(got, expected);
        assert_eq!(
            store.gets(dv_obj),
            usize::from(std::ptr::eq(file, &with_dv))
        );
        data_gets.push(store.gets(data));
    }
    assert_eq!(data_gets[0], data_gets[1], "the vector costs no data reads");
    Ok(())
}

#[test]
fn count_star_observes_puffin_deletes_under_row_group_evidence() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let deleted = RoaringTreemap::from_iter([1_u64, 2, 250, 499, 500, 750, 999]);
    let dv = Bytes::from(PuffinDv::encode(&deleted)?);
    let object = ObjectSpec::new(
        ObjectIdentity::immutable("s3://tbl/dv.puffin", "v1"),
        4,
        None,
        None,
    );
    let location = PuffinDvLocation {
        object: object.clone(),
        offset: 0,
        length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
    };
    for (lazy, external) in [(true, false), (false, false), (true, true)] {
        let mut store = Store::new();
        store.put(data_spec(&bytes), bytes.clone());
        let dv_obj = store.put(object.clone(), dv.clone());
        let file = IcebergDataFile::new(
            data_spec(&bytes),
            manifest().with_deletes(IcebergDeletes::PuffinDv(location.clone())),
            dtype.clone(),
            Arc::clone(&format),
        );
        let file = Arc::new(file);
        // A second scheduler has the data file but no Puffin object. It can
        // finish only once the original scan has published the validated vector.
        let scan_without_puffin = || -> VortexResult<Vec<i64>> {
            let mut probe = Store::new();
            probe.put(data_spec(&bytes), bytes.clone());
            let req = request(&dtype, 990);
            let plan = probe.plan(file.as_ref(), &req)?;
            probe.scan_ids(plan.plan, req)
        };
        let mut request = ScanRequest::new(
            None,
            scandal::plan::Emit::scalar_aggregate(vec![AggRequest::row_count()]),
        );
        let plan = if external {
            let root = store.open(format.as_ref(), &data_spec(&bytes))?;
            request = request.with_deletes(Arc::new(PosDeleteSource::from_positions(
                deleted.iter().collect(),
                Arc::new(AtomicUsize::new(0)),
            )));
            Arc::new(Plan::Lazy(root))
        } else if lazy {
            Arc::new(Plan::Lazy(Arc::clone(&file) as Arc<dyn LazyNode>))
        } else {
            store.plan(file.as_ref(), &request)?.plan
        };
        let scan = Scan::open_with_scheduler(
            plan,
            request,
            Arc::clone(&store.scheduler),
            ScanOrder::Unordered,
        )?;
        let mut worker = scan.worker();
        let mut accepted_after_read = false;
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    let result = work.execute();
                    if lazy && store.gets(dv_obj) != 0 && !accepted_after_read {
                        // Executing the parse cannot publish into a cache shared by other scans.
                        assert!(scan_without_puffin().is_err());
                        accepted_after_read = true;
                    }
                    worker.complete(result)?;
                }
                ScanWorkerProgress::Done => break,
                ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield => store.pump(),
                ScanWorkerProgress::Batch(_) => vortex_bail!("unexpected batch in aggregate scan"),
            }
        }
        if lazy && !external {
            assert!(accepted_after_read);
            assert_eq!(scan_without_puffin()?, (990..999).collect::<Vec<_>>());
        }
        let count = worker.take_accumulators()?.finish()?;
        assert_eq!(
            count,
            vec![Scalar::from(993_u64)],
            "lazy = {lazy}, external = {external}"
        );
        assert_eq!(store.gets(dv_obj), usize::from(!external));
    }
    Ok(())
}

#[test]
fn positional_deletes_match_brute_force() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let deleted = vec![0_u64, 1, 249, 250, 500, 777, 999];
    let source = PosDeleteSource::from_positions(deleted.clone(), Arc::new(AtomicUsize::new(0)));
    let file = IcebergDataFile::new(
        data_spec(&bytes),
        manifest().with_deletes(IcebergDeletes::Positional(Arc::new(source))),
        dtype.clone(),
        format,
    );

    let mut store = Store::new();
    store.put(data_spec(&bytes), bytes);
    let req = request(&dtype, 300);
    let planned = store.plan(&file, &req)?;
    let got = store.scan_ids(planned.plan, req.clone())?;
    let expected: Vec<i64> = (300..ROWS)
        .filter(|&id| !deleted.contains(&(id as u64)))
        .collect();
    assert_eq!(got, expected);
    Ok(())
}

#[test]
fn malformed_vectors_fail_before_intersection_and_cache_insertion() -> VortexResult<()> {
    let format = parquet();
    let bytes = data_file()?;
    let dtype = table_dtype(&format, &bytes)?;
    let req = request(&dtype, 800);
    for (positions, cardinality, message) in [
        ([3, 900], 1, "cardinality mismatch"),
        ([3, 1000], 2, "outside file"),
    ] {
        let dv = Bytes::from(PuffinDv::encode(&RoaringTreemap::from_iter(positions))?);
        let spec = ObjectSpec::nvme("invalid.puffin", Some(dv.len() as u64));
        let location = PuffinDvLocation {
            object: spec.clone(),
            offset: 0,
            length: u32::try_from(dv.len()).map_err(|e| vortex_err!("{e}"))?,
        };
        let file = IcebergDataFile::new(
            data_spec(&bytes),
            manifest().with_deletes(IcebergDeletes::PuffinDv(location)),
            dtype.clone(),
            Arc::clone(&format),
        )
        .with_dv_cardinality(cardinality);
        for _ in 0..2 {
            let mut store = Store::new();
            store.put(data_spec(&bytes), bytes.clone());
            let blob = store.put(spec.clone(), dv.clone());
            let result = store
                .plan(&file, &req)
                .and_then(|p| store.scan_ids(p.plan, req.clone()));
            assert!(
                result
                    .as_ref()
                    .is_err_and(|e| e.to_string().contains(message)),
                "{result:?}"
            );
            assert_eq!(store.gets(blob), 1, "invalid vector must not be cached");
        }
    }
    Ok(())
}
