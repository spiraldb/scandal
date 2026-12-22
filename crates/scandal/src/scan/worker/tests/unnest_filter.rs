use super::*;

#[test]
fn unnest_post_filter_preserves_run_end_and_respects_row_limit_and_chunking() -> VortexResult<()> {
    let list_dt = DType::List(
        Arc::new(DType::Primitive(PType::I64, Nullability::NonNullable)),
        Nullability::NonNullable,
    );
    let root_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["threshold", "vals"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                list_dt.clone(),
            ],
        ),
        Nullability::NonNullable,
    );

    // 6 parent rows across 3 morsels of 2 rows each:
    // Morsel 0 (rows 0..2): `[]`, `[]` (empty!)
    // Morsel 1 (rows 2..4): `[]`, `[]` (empty!)
    // Morsel 2 (rows 4..6): threshold=15 `vals=[10, 20, 30, 40, 50]`, threshold=5 `vals=[1, 6, 7, 8, 9, 10]`
    let make_morsel = |thresholds: &[i64], offsets: &[u32], elems: &[i64]| {
        let (t_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter(thresholds.iter().copied()).into_array());
        let (o_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter(offsets.iter().copied()).into_array());
        let (e_col, _, _, _) =
            TrackingLeaf::new(PrimitiveArray::from_iter(elems.iter().copied()).into_array());
        let lp = Arc::new(Plan::List {
            row_count: thresholds.len() as u64,
            dtype: list_dt.clone(),
            mapping: ListMapping::Offsets(o_col),
            elements: e_col,
            validity: None,
        });
        Arc::new(Plan::Struct {
            row_count: thresholds.len() as u64,
            fields: Arc::new(VecFieldSource {
                dtype: root_dt.clone(),
                cols: vec![t_col, lp],
            }),
        })
    };

    let build_concat = || {
        Plan::from_partitions(
            root_dt.clone(),
            vec![
                make_morsel(&[100, 100], &[0, 0, 0], &[]),
                make_morsel(&[100, 100], &[0, 0, 0], &[]),
                make_morsel(
                    &[15, 5],
                    &[0, 5, 11],
                    &[10, 20, 30, 40, 50, 1, 6, 7, 8, 9, 10],
                ),
            ],
        )
    };

    let list_path = FieldPath::from_name("vals");
    let vrow_dt = UnnestSpec::virtual_row_dtype(&root_dt, &list_path, UnnestNullHandling::Drop)?;
    // Mixed parent + element `post_filter`: `threshold < vals`
    // Row 4 (threshold=15): keeps `[20, 30, 40, 50]` (4 rows)
    // Row 5 (threshold=5): keeps `[6, 7, 8, 9, 10]` (5 rows) -> total 9 rows!
    let post_filter = lt(col("threshold"), col("vals")).bind(&vrow_dt)?;
    let proj = pack(
        [("threshold", col("threshold")), ("v", col("vals"))],
        Nullability::NonNullable,
    )
    .bind(&vrow_dt)?;
    let spec = UnnestSpec::new(list_path, proj).with_post_filter(post_filter);
    let program = Arc::new(ScanProgram::compile_emit(None, Emit::unnest(spec)));

    // 1. Full scan: `post_filter` preserves `RunEndArray` on parent column `threshold`!
    let (full_batches, _) = collect_all_batches(&Scan::open(
        build_concat(),
        ScanRequest::from_program(Arc::clone(&program)),
        ScanOrder::RowOrdered,
    )?)?;
    assert_eq!(full_batches.len(), 1);
    let st = full_batches[0]
        .as_opt::<vortex_array::arrays::Struct>()
        .unwrap();
    assert!(
        st.unmasked_field(0).is::<RunEnd>(),
        "parent column must remain RunEndArray after post_filter, got {}",
        st.unmasked_field(0).encoding_id()
    );

    // 2. `with_row_limit(3)`: early parent rows `0..4` have empty lists (`0` output rows), so
    //    parent-row speculative cutoff MUST NOT prune Morsel 2 (`delivery_row_start == 4 >= 3`)!
    for mode in [ScanOrder::RowOrdered, ScanOrder::Unordered] {
        let limited_scan = Scan::builder(
            build_concat(),
            ScanRequest::from_program(Arc::clone(&program)),
            mode,
        )?
        .with_row_limit(3)
        .start();
        let (lim_batches, _) = collect_all_batches(&limited_scan)?;
        assert_eq!(lim_batches.len(), 1);
        assert!(lim_batches[0].is::<Slice>());
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut lim_vals = Vec::new();
        for b in lim_batches {
            let bst = b.execute::<StructArray>(&mut ctx)?;
            lim_vals.extend_from_slice(
                bst.unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?
                    .as_slice::<i64>(),
            );
        }
        assert_eq!(lim_vals, vec![20, 30, 40]);
    }

    // 3. `with_unnest_max_rows(4)`: splits 9-row fan-out morsel into `[4, 4, 1]`
    //    sharing the same encoded page across all three views.
    let chunked_scan = Scan::builder(
        build_concat(),
        ScanRequest::from_program(Arc::clone(&program)),
        ScanOrder::RowOrdered,
    )?
    .with_unnest_max_rows(4)
    .start();
    let (chunked_batches, _) = collect_all_batches(&chunked_scan)?;
    let lens: Vec<usize> = chunked_batches.iter().map(ArrayRef::len).collect();
    assert_eq!(lens, vec![4, 4, 1]);
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let mut all_v = Vec::new();
    let page = chunked_batches[0].as_::<Slice>().child().clone();
    let bst = page.as_::<vortex_array::arrays::Struct>();
    assert!(bst.unmasked_field(0).is::<RunEnd>());
    for b in chunked_batches {
        assert!(ArrayRef::ptr_eq(b.as_::<Slice>().child(), &page));
        let exec_b = b.execute::<StructArray>(&mut ctx)?;
        all_v.extend_from_slice(
            exec_b
                .unmasked_field(1)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?
                .as_slice::<i64>(),
        );
    }
    assert_eq!(all_v, vec![20, 30, 40, 50, 6, 7, 8, 9, 10]);

    // A retiring worker leaves the rest of the prepared page for its
    // successor. Even after input closure the final LIMIT view needs no
    // new compute turn, just as for an ordinary projection.
    for mode in [
        ScanOrder::RowOrdered,
        ScanOrder::ReverseRowOrdered,
        ScanOrder::Unordered,
    ] {
        let scan = Scan::builder(
            build_concat(),
            ScanRequest::from_program(Arc::clone(&program)),
            mode,
        )?
        .with_row_limit(6)
        .with_unnest_max_rows(4)
        .start();
        let mut first_worker = scan.worker();
        let first = loop {
            match first_worker.step()? {
                ScanWorkerProgress::Compute(work) => first_worker.complete(work.execute())?,
                ScanWorkerProgress::Batch(batch) => break batch,
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
                ScanWorkerProgress::Done => panic!("missing first chunk"),
            }
        };
        assert_eq!(first.len(), 4);
        assert!(first.is::<Slice>());
        drop(first_worker);
        let mut successor = scan.worker();
        let ScanWorkerProgress::Batch(last) = successor.step_inline()? else {
            panic!("missing prepared LIMIT chunk for {mode:?}");
        };
        assert_eq!(last.len(), 2);
        assert!(ArrayRef::ptr_eq(
            first.as_::<Slice>().child(),
            last.as_::<Slice>().child(),
        ));
        assert!(matches!(successor.step()?, ScanWorkerProgress::Done));
        assert_eq!(scan.resource_snapshot().buffered_output_bytes, 0);
        let mut values = Vec::new();
        for batch in [first, last] {
            let fields = batch.execute::<StructArray>(&mut ctx)?;
            values.extend_from_slice(
                fields
                    .unmasked_field(1)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?
                    .as_slice::<i64>(),
            );
        }
        if mode == ScanOrder::ReverseRowOrdered {
            assert_eq!(values, [10, 9, 8, 7, 6, 50]);
        } else {
            assert_eq!(values, [20, 30, 40, 50, 6, 7]);
        }
    }
    Ok(())
}
