use super::*;

#[test]
fn sole_poller_can_use_last_expansion_permit_while_other_footers_stall() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let objects: Vec<_> = (0..4)
        .map(|i| scheduler.register(ObjectSpec::nvme(format!("mem://stall/{i}"), Some(16))))
        .collect();
    let children = objects
        .iter()
        .map(|object| {
            Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
                split: true,
                object: *object,
                dtype: dtype.clone(),
            })))
        })
        .collect();
    let root = Plan::from_partitions(dtype.clone(), children);
    let request = ScanRequest::new(
        Some(gt_eq(col("x"), lit(20_i64)).bind(&dtype)?),
        crate::plan::Emit::project_all(&dtype),
    );
    let scan =
        Scan::builder_with_scheduler(root, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_row_limit(1)
            // Only one partition is polled. It must be able to fill the
            // shared window even if three more were expected by the host.
            .with_expected_workers(4)
            .map_options(|options| {
                options
                    .with_target_pending_expansions_per_worker(4)
                    .with_max_expansion_permits_per_scan(4)
            })
            .start();
    let mut worker = scan.worker();
    assert!(matches!(
        worker.step_inline()?,
        ScanWorkerProgress::Blocked(_)
    ));
    let mut reads = Vec::new();
    scheduler.take_reads(8, &mut reads);
    assert_eq!(reads.len(), 4);
    let ready = reads.iter().find(|r| r.object == objects[3]).unwrap();
    scheduler.complete(
        ready.id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
    let mut turns = 0;
    let batch = loop {
        turns += 1;
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => break batch,
            ScanWorkerProgress::Yield if turns < 16 => continue,
            other => {
                return Err(vortex_error::vortex_err!(
                    "first footer held back ready output: {other:?}"
                ));
            }
        }
    };
    assert_eq!(batch.len(), 1);
    for stalled in reads.iter().filter(|r| r.object != objects[3]) {
        scheduler.complete(
            stalled.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(16)),
                None,
            )),
        );
    }
    assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn expansion_permits_are_shared_and_refill_across_workers() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    // Rebinding a file to a wider table schema cannot waive its expansion permit.
    let table = DType::Struct(
        StructFields::new(
            FieldNames::from(["x", "added"]),
            vec![
                DType::Primitive(PType::I64, Nullability::NonNullable),
                DType::Primitive(PType::I64, Nullability::Nullable),
            ],
        ),
        Nullability::NonNullable,
    );
    let mut directory = crate::format::Directory::resolving(table.clone());
    for i in 0..12 {
        let object = scheduler.register(ObjectSpec::nvme(format!("mem://grant/{i}"), Some(16)));
        directory = directory.opened(Arc::new(IoBlockingLazy {
            split: false,
            object,
            dtype: dtype.clone(),
        }));
    }
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&table));
    let root = directory.into_plan()?;
    let scan =
        Scan::builder_with_scheduler(root, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_options(
                crate::scan::ScanOptions::new()
                    .with_target_pending_expansions_per_worker(2)
                    .with_max_expansion_permits_per_scan(4),
            )
            .start();
    let mut workers: Vec<_> = (0..8).map(|_| scan.worker()).collect();
    for worker in &mut workers {
        assert!(matches!(
            worker.step_inline()?,
            ScanWorkerProgress::Blocked(_)
        ));
    }
    let mut pending = Vec::new();
    scheduler.take_reads(12, &mut pending);
    assert_eq!(pending.len(), 4, "workers must share the four footer slots");
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 4);

    let finish = |id| {
        scheduler.complete(
            id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(16)),
                None,
            )),
        );
    };
    // Leave three original reads stalled and repeatedly recycle the fourth slot.
    for _ in 0..2 {
        let ready = pending.pop().unwrap();
        finish(ready.id);
        let mut rows = 0;
        for _ in 0..16 {
            for worker in &mut workers {
                match worker.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        worker.complete(work.execute())?;
                        continue;
                    }
                    ScanWorkerProgress::Batch(batch) => rows += batch.len(),
                    ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {}
                    ScanWorkerProgress::Done => panic!("worker finished with stalled files"),
                }
            }
            scheduler.take_reads(12, &mut pending);
            assert!(pending.len() <= 4, "one completion freed too many slots");
            if rows == 2 && pending.len() == 4 {
                break;
            }
        }
        assert_eq!(rows, 2, "stalled footers blocked the ready file");
        assert_eq!(pending.len(), 4, "released slot was never reused");
        assert!(pending.iter().all(|read| read.object != ready.object));
    }

    scan.cancel();
    for read in pending.drain(..) {
        finish(read.id);
    }
    for worker in &mut workers {
        assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Done));
    }
    assert_eq!(scheduler.take_reads(12, &mut pending), 0);
    let drained = scan.resource_snapshot();
    assert_eq!(drained.active_expansion_permits, 0);
    assert_eq!(drained.peak_expansion_permits, 4);
    assert_eq!(drained.scheduler.in_flight_bytes, 0);
    Ok(())
}

#[test]
fn saturated_discovery_cannot_hide_a_ready_child_behind_another_file() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let lazy = |key| {
        let object = scheduler.register(ObjectSpec::nvme(format!("mem://mixed/{key}"), Some(16)));
        Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
            split: false,
            object,
            dtype: dtype.clone(),
        })))
    };
    let eager = Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(VecFieldSource {
            dtype: dtype.clone(),
            cols: vec![Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([42_i64]).into_array(),
                object: None,
                byte_len: 0,
                decodes: Arc::new(AtomicUsize::new(0)),
            })))],
        }),
    });
    let plan = Plan::from_partitions(dtype.clone(), vec![lazy(0), lazy(1), eager]);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan =
        Scan::builder_with_scheduler(plan, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_options(crate::scan::ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .with_expected_workers(2)
            .with_row_limit(1)
            .start();
    let mut first = scan.worker();
    let mut peer = scan.worker();
    let ScanWorkerProgress::Blocked(stalled) = first.step_inline()? else {
        return Err(vortex_error::vortex_err!("footer should be pending"));
    };
    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(3, &mut reads), 1);
    let mut count = 0;
    for _ in 0..8 {
        match peer.step()? {
            ScanWorkerProgress::Compute(work) => {
                peer.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => {
                count += batch.len();
                break;
            }
            ScanWorkerProgress::Yield => continue,
            other => return Err(vortex_error::vortex_err!("ready child starved: {other:?}")),
        }
    }
    assert_eq!(count, 1);
    assert!(
        stalled.has_advanced(),
        "LIMIT must wake the worker behind the held footer"
    );
    assert!(matches!(first.step_inline()?, ScanWorkerProgress::Done));
    scheduler.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
    assert!(matches!(first.step_inline()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn expansion_permit_survives_until_last_descendant_compute_is_published() -> VortexResult<()> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let objects = [0, 1]
        .map(|i| scheduler.register(ObjectSpec::nvme(format!("mem://compute/{i}"), Some(16))));
    let children = objects
        .iter()
        .map(|&object| {
            Arc::new(Plan::Lazy(Arc::new(IoBlockingLazy {
                split: true,
                object,
                dtype: dtype.clone(),
            })))
        })
        .collect();
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let root = Plan::from_partitions(dtype, children);
    let scan =
        Scan::builder_with_scheduler(root, request, Arc::clone(&scheduler), ScanOrder::Unordered)?
            .with_options(crate::scan::ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .start();
    let mut worker = scan.worker();
    let finish = |id| {
        scheduler.complete(
            id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(16)),
                None,
            )),
        );
    };
    let mut reads = Vec::new();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    assert_eq!(scheduler.take_reads(2, &mut reads), 1);
    let first = reads.pop().unwrap();
    assert_eq!(first.object, objects[0]);
    assert_eq!(worker.dependencies().metadata_count, 1);
    // Retire the driver mid-footer. The next worker inherits the pending
    // operation and its permit without issuing a second read.
    drop(worker);
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    assert_eq!(scheduler.take_reads(2, &mut reads), 0);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
    finish(first.id);

    // The host finishes both groups but publishes them out of order.
    let ScanWorkerProgress::Compute(work) = worker.step()? else {
        return Err(vortex_error::vortex_err!("expected first group"));
    };
    let held = work.execute();
    let ScanWorkerProgress::Compute(sibling) = worker.step()? else {
        return Err(vortex_error::vortex_err!("expected second group"));
    };
    assert_eq!(
        {
            worker.complete(sibling.execute())?;
            worker.expect_batch()?
        }
        .len(),
        1
    );
    let ScanWorkerProgress::Blocked(waiter) = worker.step()? else {
        return Err(vortex_error::vortex_err!(
            "expected file capacity to block discovery"
        ));
    };
    assert_eq!(scheduler.take_reads(2, &mut reads), 0);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
    assert!(!waiter.has_advanced());

    assert_eq!(
        {
            worker.complete(held)?;
            worker.expect_batch()?
        }
        .len(),
        1
    );
    assert!(
        waiter.has_advanced(),
        "exhausted run retained the expansion permit"
    );
    assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
    assert_eq!(scheduler.take_reads(2, &mut reads), 1);
    assert_eq!(reads[0].object, objects[1]);
    scan.cancel();
    finish(reads[0].id);
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    let drained = scan.resource_snapshot();
    assert_eq!(drained.active_expansion_permits, 0);
    assert_eq!(drained.peak_expansion_permits, 1);
    assert_eq!(drained.scheduler.in_flight_bytes, 0);
    Ok(())
}
