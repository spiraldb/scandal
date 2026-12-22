use super::*;

#[test]
fn wave1_scan_cancel_purges_slots_dict_cache_order_buffer_and_io_scope() -> VortexResult<()> {
    let dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["s"]),
            vec![DType::Utf8(Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let (codes, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([0_u16, 1]).into_array());
    let (vals, _, _, _) =
        TrackingLeaf::new(VarBinViewArray::from_iter_str(["keep", "drop"]).into_array());
    let dict = Arc::new(Plan::dict(codes, vals, ShareId(999)));
    let chunk0 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![Arc::clone(&dict)],
        }),
    });
    let chunk1 = Arc::new(Plan::Struct {
        row_count: 2,
        fields: Arc::new(VecFieldSource {
            dtype: dt.clone(),
            cols: vec![dict],
        }),
    });
    let plan = Plan::from_partitions(dt.clone(), vec![chunk0, chunk1]);
    let request = ScanRequest::new(None, Emit::Project(root().bind(&dt)?));
    let scan = Scan::builder(plan, request, ScanOrder::RowOrdered)?.start();
    let mut w = scan.worker();

    let bindings = Arc::clone(&w.registration.bindings);
    let shared_slots = &bindings.dictionaries.values;
    // Populate dictionary values on chunk 0:
    let _first = loop {
        match w.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(b) => break b,
            ScanWorkerProgress::Compute(work) => {
                let res = work.execute();
                w.complete(res)?;
            }
            ScanWorkerProgress::Blocked(_) => unreachable!(),
            ScanWorkerProgress::Done => panic!("expected first batch"),
        }
    };
    assert!(!shared_slots.is_empty());

    let ScanWorkerProgress::Compute(held) = w.step()? else {
        panic!("expected outstanding projection")
    };
    // `Scan::cancel()` MUST immediately purge `OrderBuffer`, `canonical_slots`, `dict_filter_cache`, and `io_scope`!
    scan.cancel();
    assert!(scan.is_cancelled());
    assert!(shared_slots.is_empty());
    w.complete(held.execute())?;
    assert!(
        shared_slots.is_empty(),
        "late decode repopulated closed cache"
    );
    assert!(matches!(w.step()?, ScanWorkerProgress::Done));
    Ok(())
}
