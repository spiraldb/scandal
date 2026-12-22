use super::*;

#[test]
fn concat_cursor_shares_work_across_workers() {
    for mode in [
        ScanOrder::Unordered,
        ScanOrder::RowOrdered,
        ScanOrder::ReverseRowOrdered,
    ] {
        share_concat(mode);
    }
}

fn share_concat(mode: ScanOrder) {
    let scheduler = Arc::new(crate::io::IoScheduler::new(
        crate::io::IoLimits::default(),
        None,
    ));
    let i32_dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    // Keep adjacent claims observable even when the host coalesces reads.
    let objects: Vec<_> = (0..32)
        .map(|idx| scheduler.register(ObjectSpec::nvme(format!("mem://concat/{idx}"), Some(40))))
        .collect();
    let children: Vec<Arc<Plan>> = objects
        .iter()
        .map(|&object| {
            Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                object,
                offset: 0,
                rows: 10,
                dtype: i32_dtype.clone(),
            })))
        })
        .collect();
    let plan = Plan::from_partitions(i32_dtype.clone(), children);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&i32_dtype));
    let scan = Scan::open_with_scheduler(plan, request, scheduler, mode).expect("valid scan");

    let mut workers = [scan.worker(), scan.worker(), scan.worker(), scan.worker()];
    let mut total_rows = 0usize;
    let mut phys_reads = Vec::new();
    let mut first_wave = None;

    for _ in 0..64 {
        let mut any_active = false;
        for w in &mut workers {
            match w.step().expect("step") {
                ScanWorkerProgress::Compute(work) => {
                    w.complete(work.execute()).unwrap();
                    any_active = true;
                }
                ScanWorkerProgress::Batch(arr) => {
                    total_rows += arr.len();
                    any_active = true;
                }
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => {
                    any_active = true;
                }
                ScanWorkerProgress::Done => {}
            }
        }
        phys_reads.clear();
        scan.scheduler().take_reads(32, &mut phys_reads);
        first_wave.get_or_insert_with(|| {
            let mut objects: Vec<_> = phys_reads.iter().map(|read| read.object.0).collect();
            objects.sort_unstable();
            objects
        });
        for pr in &phys_reads {
            let len = match pr.read {
                ByteRead::Range { len_bytes: len, .. } | ByteRead::Suffix { len_bytes: len } => {
                    usize::try_from(len).unwrap_or(0)
                }
            };
            let mut raw = Vec::with_capacity(len);
            for i in 0..(len / 4) {
                raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
            }
            let buf = ByteBuffer::from(Bytes::from(raw));
            scan.scheduler().complete(
                pr.id,
                Ok(PhysicalReadResult {
                    bytes: BufferHandle::new_host(buf),
                    object_len_bytes: None,
                }),
            );
            any_active = true;
        }
        if !any_active {
            break;
        }
    }
    assert_eq!(total_rows, 320);
    let total_steals: u64 = workers.iter().map(|w| w.stats().steals).sum();
    if mode == ScanOrder::Unordered {
        assert!(
            total_steals > 0,
            "expected bisect-on-steal across 4 workers"
        );
    } else {
        // The steal counter includes payloads that change owners after
        // admission. Check the actual children claimed before any I/O.
        let ids = first_wave.unwrap();
        assert!(
            ids.len() >= 4,
            "all four workers can claim before completion"
        );
        let len = ids.len();
        let first = if mode == ScanOrder::ReverseRowOrdered {
            32 - len
        } else {
            0
        };
        assert!(
            ids.into_iter()
                .eq(objects[first..first + len].iter().map(|object| object.0))
        );
    }
}

#[test]
fn row_ordered_limit_100_four_workers_20_chunks() {
    let dtype = DType::Struct(
        vortex_array::dtype::StructFields::new(
            vortex_array::dtype::FieldNames::from([vortex_array::dtype::FieldName::from("c0")]),
            vec![DType::Primitive(PType::I32, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let scheduler = Arc::new(crate::io::IoScheduler::new(
        crate::io::IoLimits::default(),
        None,
    ));
    let obj_id = scheduler.register(crate::io::ObjectSpec::new(
        crate::io::ObjectIdentity::named("concat-test"),
        8,
        Some(crate::io::CoalesceConfig::in_memory()),
        Some(80_000),
    ));
    let children: Vec<Arc<Plan>> = (0..20)
        .map(|i| {
            Arc::new(Plan::Leaf(Arc::new(IoLeaf {
                object: obj_id,
                offset: u64::try_from(i).unwrap_or(0) * 4_000,
                rows: 1_000,
                dtype: dtype.clone(),
            })))
        })
        .collect();
    let plan = Plan::from_partitions(dtype.clone(), children);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan = Scan::builder_with_scheduler(plan, request, scheduler, ScanOrder::RowOrdered)
        .expect("valid scan")
        .with_row_limit(100)
        .start();
    let mut workers: Vec<crate::scan::ScanWorker> = (0..4).map(|_| scan.worker()).collect();
    let mut phys_reads = Vec::new();
    let mut total_rows = 0usize;

    for _ in 0..5_000 {
        if workers.is_empty() {
            break;
        }
        let mut active = Vec::with_capacity(workers.len());
        for mut w in workers.drain(..) {
            match w.step().expect("step") {
                ScanWorkerProgress::Compute(work) => w.complete(work.execute()).unwrap(),
                ScanWorkerProgress::Batch(arr) => {
                    total_rows += arr.len();
                    active.push(w);
                }
                ScanWorkerProgress::Done => {}
                ScanWorkerProgress::Yield | ScanWorkerProgress::Blocked(_) => active.push(w),
            }
        }
        workers = active;
        phys_reads.clear();
        scan.scheduler().take_reads(32, &mut phys_reads);
        for pr in &phys_reads {
            let len = match pr.read {
                ByteRead::Range { len_bytes: len, .. } | ByteRead::Suffix { len_bytes: len } => {
                    usize::try_from(len).unwrap_or(0)
                }
            };
            let mut raw = Vec::with_capacity(len);
            for i in 0..(len / 4) {
                raw.extend_from_slice(&i32::try_from(i).unwrap_or(0).to_le_bytes());
            }
            let buf = ByteBuffer::from(Bytes::from(raw));
            scan.scheduler().complete(
                pr.id,
                Ok(PhysicalReadResult {
                    bytes: BufferHandle::new_host(buf),
                    object_len_bytes: None,
                }),
            );
        }
    }
    assert!(
        workers.is_empty(),
        "4-worker RowOrdered LIMIT 100 must finish without deadlock"
    );
    assert_eq!(total_rows, 100);
}
