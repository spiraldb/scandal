//! Observe conservation through public host steps, output and wakeups.
use super::*;
use crate::plan::ReadDiscovery;
use crate::scan::{ComputeWork, ScanBuilder, ScanWorker};

const ORDERS: [ScanOrder; 2] = [ScanOrder::Unordered, ScanOrder::RowOrdered];

fn projection(order: ScanOrder, values: &[i64]) -> VortexResult<ScanBuilder> {
    let parts: Vec<_> = values
        .iter()
        .map(|&v| TrackingLeaf::new(PrimitiveArray::from_iter([v]).into_array()).0)
        .collect();
    let dt = parts[0].dtype().clone();
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dt));
    Scan::builder(Plan::from_partitions(dt, parts), request, order)
}

fn issue(worker: &mut ScanWorker) -> VortexResult<ComputeWork> {
    match worker.step()? {
        ScanWorkerProgress::Compute(work) => Ok(work),
        step => panic!("expected offload, got {step:?}"),
    }
}

#[test]
fn retiring_issuer_fails_before_the_host_releases_its_result() -> VortexResult<()> {
    for order in ORDERS {
        let scan = projection(order, &[1])?.start();
        let mut compute_issuer = scan.worker();
        let held = issue(&mut compute_issuer)?.execute();
        drop(compute_issuer);
        assert!(scan.worker().step().is_err());
        drop(held);
    }
    Ok(())
}

#[test]
fn misdirected_result_fails_only_the_issuing_scan() -> VortexResult<()> {
    for order in ORDERS {
        for same_scan in [true, false] {
            let source = projection(order, &[11])?.start();
            let other = projection(order, &[42])?.start();
            let mut compute_issuer = source.worker();
            let mut receiver = if same_scan {
                source.worker()
            } else {
                other.worker()
            };
            let foreign = issue(&mut compute_issuer)?.execute();
            let own = if same_scan {
                None
            } else {
                Some(issue(&mut receiver)?.execute())
            };
            assert!(receiver.complete(foreign).is_err());
            assert!(compute_issuer.step().is_err());
            if let Some(own) = own {
                receiver.complete(own)?;
                let batch = receiver.expect_batch()?;
                let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
                assert_eq!(
                    batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>(),
                    &[42]
                );
            }
        }
    }
    Ok(())
}

#[test]
fn cancelled_or_satisfied_output_releases_speculation() -> VortexResult<()> {
    for order in ORDERS {
        for cancel in [true, false] {
            let builder = projection(order, &[11, 22])?;
            let scan = if cancel {
                builder
            } else {
                builder.with_row_limit(1)
            }
            .start();
            let mut worker = scan.worker();
            let first = issue(&mut worker)?;
            let second = match worker.step()? {
                ScanWorkerProgress::Compute(task) => Some(task),
                ScanWorkerProgress::Blocked(_) if !cancel && order == ScanOrder::RowOrdered => None,
                step => panic!("unexpected {step:?} in {order:?} cancel {cancel}"),
            };
            if cancel {
                let held = first.execute();
                scan.cancel();
                drop(held);
            } else {
                assert_eq!(
                    {
                        worker.complete(first.execute())?;
                        worker.expect_batch()?
                    }
                    .len(),
                    1
                );
            }
            drop(second);
            drop(worker);
            assert!(matches!(scan.worker().step()?, ScanWorkerProgress::Done));
        }
    }
    Ok(())
}

#[derive(Default)]
struct Notify(AtomicUsize);
impl std::task::Wake for Notify {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn losing_the_prefix_never_publishes_a_buffered_suffix() -> VortexResult<()> {
    for executed in [false, true] {
        let scan = projection(ScanOrder::RowOrdered, &[11, 22])?.start();
        let mut compute_issuer = scan.worker();
        let first = issue(&mut compute_issuer)?;
        let last = issue(&mut compute_issuer)?.execute();
        compute_issuer.complete(last)?;
        let mut peer = scan.worker();
        let ScanWorkerProgress::Blocked(waiter) = peer.step()? else {
            panic!("peer should park")
        };
        let wakes = Arc::new(Notify::default());
        let _subscription = waiter
            .register_scoped(Arc::clone(&wakes).into())
            .expect("park");
        if executed {
            let held = first.execute();
            assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
            drop(held);
        } else {
            drop(first);
        }
        assert_ne!(wakes.0.load(Ordering::Relaxed), 0);
        assert!(scan.is_cancelled());
        assert!(peer.step().is_err());
        assert!(compute_issuer.step().is_err());
    }
    Ok(())
}

#[test]
fn exhaustion_waits_for_every_offload_even_in_reverse_completion_order() -> VortexResult<()> {
    let scan = projection(ScanOrder::Unordered, &[11, 22])?.start();
    let mut worker = scan.worker();
    let first = issue(&mut worker)?;
    let second = issue(&mut worker)?;
    let mut values = Vec::new();
    for task in [second, first] {
        let ScanWorkerProgress::Blocked(waiter) = worker.step()? else {
            panic!("premature EOF")
        };
        let batch = {
            worker.complete(task.execute())?;
            worker.expect_batch()?
        };
        assert!(waiter.has_advanced());
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        values.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>());
    }
    assert_eq!(values, [22, 11]);
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    Ok(())
}

#[derive(Debug)]
struct RejectDecode(DType);

impl LeafNode for RejectDecode {
    fn row_count(&self) -> u64 {
        1
    }
    fn dtype(&self) -> &DType {
        &self.0
    }
    fn reads(
        &self,
        _: &RowSet,
        _: &crate::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        Ok(crate::plan::ReadDiscovery::Complete)
    }
    fn decode(
        &self,
        _: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        vortex_error::vortex_bail!("injected prefix decode failure")
    }
}

#[test]
fn offloaded_decode_failure_is_published_before_any_suffix() -> VortexResult<()> {
    let last = TrackingLeaf::new(PrimitiveArray::from_iter([22_i64]).into_array()).0;
    let dtype = last.dtype().clone();
    let first = Arc::new(Plan::Leaf(Arc::new(RejectDecode(dtype.clone()))));
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan = Scan::builder(
        Plan::from_partitions(dtype, vec![first, last]),
        request,
        ScanOrder::RowOrdered,
    )?
    .start();
    let mut compute_issuer = scan.worker();
    let prefix = issue(&mut compute_issuer)?;
    let suffix = issue(&mut compute_issuer)?.execute();
    compute_issuer.complete(suffix)?;
    let mut peer = scan.worker();
    let ScanWorkerProgress::Blocked(waiter) = peer.step()? else {
        panic!("missing prefix")
    };
    let failed = std::thread::spawn(move || prefix.execute()).join().unwrap();
    assert!(!waiter.has_advanced());
    let err = compute_issuer.complete(failed).unwrap_err();
    assert!(err.to_string().contains("injected prefix decode failure"));
    assert!(waiter.has_advanced());
    assert_eq!(peer.step().unwrap_err().to_string(), err.to_string());
    Ok(())
}

#[test]
fn host_completion_wakes_a_worker_parked_on_unrelated_io() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let object = scheduler.register(ObjectSpec::nvme("mem://blocked", Some(8)));
    let parts = [None, Some(object)].map(|object| {
        Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
            arr: PrimitiveArray::from_iter([10_i64]).into_array(),
            object,
            byte_len: 8,
            decodes: Arc::default(),
        })))
    });
    let dtype = parts[0].dtype().clone();
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan = Scan::builder_with_scheduler(
        Plan::from_partitions(dtype, parts.into()),
        request,
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?
    .start();
    let mut worker = scan.worker();
    let first = issue(&mut worker)?;
    let ScanWorkerProgress::Blocked(waiter) = worker.step()? else {
        panic!("second input must block")
    };
    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(2, &mut reads), 1);
    assert_eq!(
        {
            worker.complete(first.execute())?;
            worker.expect_batch()?
        }
        .len(),
        1
    );
    assert!(waiter.has_advanced());
    scheduler.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(8)),
            None,
        )),
    );
    let second = issue(&mut worker)?;
    assert_eq!(
        {
            worker.complete(second.execute())?;
            worker.expect_batch()?
        }
        .len(),
        1
    );
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn a_late_failure_cannot_reopen_terminal_input() -> VortexResult<()> {
    for cancel in [false, true] {
        let first = TrackingLeaf::new(PrimitiveArray::from_iter([11_i64]).into_array()).0;
        let dtype = first.dtype().clone();
        let last = Arc::new(Plan::Leaf(Arc::new(RejectDecode(dtype.clone()))));
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
        let scan = Scan::builder(
            Plan::from_partitions(dtype, vec![first, last]),
            request,
            ScanOrder::Unordered,
        )?
        .with_row_limit(1)
        .start();
        let mut worker = scan.worker();
        let prefix = issue(&mut worker)?;
        let suffix = issue(&mut worker)?;
        // The failure is already computed but remains unaccepted. A limit
        // may still win and the host must be able to drain committed rows.
        let failed = suffix.execute();
        if cancel {
            scan.cancel();
            drop(prefix);
        } else {
            worker.complete(prefix.execute())?;
            assert_eq!(worker.expect_batch()?.len(), 1);
        }
        worker.complete(failed)?;
        assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
        assert_eq!(scan.is_cancelled(), cancel);
    }
    Ok(())
}

#[test]
fn a_queued_projection_gets_its_issuer_only_after_handoff() -> VortexResult<()> {
    let scan = projection(ScanOrder::Unordered, &[17, 29])?.start();
    let mut planner = scan.worker();
    let mut fuel = 128;
    planner.advance_subtrees(&mut fuel)?;
    assert!(planner.dependencies().ready_compute_count > 0);
    drop(planner);
    let mut receiver = scan.worker();
    let mut values = Vec::new();
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    for _ in 0..2 {
        let work = issue(&mut receiver)?;
        let batch = {
            receiver.complete(work.execute())?;
            receiver.expect_batch()?
        };
        values.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i64>());
    }
    values.sort_unstable();
    assert_eq!(values, [17, 29]);
    assert!(matches!(receiver.step()?, ScanWorkerProgress::Done));
    assert!(!scan.is_cancelled());
    Ok(())
}

struct CancelAtDispatch<'a>(&'a Scan);

impl crate::scan::WorkerExecutor for CancelAtDispatch<'_> {
    fn before_compute(&mut self) -> VortexResult<()> {
        self.0.cancel();
        Ok(())
    }
}

#[test]
fn inline_dispatch_obeys_the_same_cancellation_as_offload() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan = Scan::builder(
        Arc::new(Plan::Leaf(Arc::new(RejectDecode(dtype)))),
        request,
        ScanOrder::Unordered,
    )?
    .start();
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut worker = scan.worker();
    assert!(matches!(
        worker.drive(&mut ctx, &mut CancelAtDispatch(&scan))?,
        crate::scan::ScanWorkerProgress::Done
    ));
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn final_limit_batch_releases_undispatched_grants_without_repoll() -> VortexResult<()> {
    let groups = (0..64_i64)
        .map(|v| TrackingLeaf::new(PrimitiveArray::from_iter([v]).into_array()).0)
        .collect::<Vec<_>>();
    let dtype = groups[0].dtype().clone();
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let root = Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
        inner: Plan::from_partitions(dtype.clone(), groups),
        dtype,
        recorded_filters: Arc::default(),
    })));
    let scan = Scan::builder(root, request, ScanOrder::Unordered)?
        .with_row_limit(1)
        .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
        .start();
    let mut worker = scan.worker();
    assert!(matches!(
        worker.step_inline()?,
        ScanWorkerProgress::Batch(_)
    ));
    assert_eq!(scan.resource_snapshot().peak_expansion_permits, 1);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    assert!(scan.shared_work_exhausted());
    drop(worker);
    Ok(())
}

/// A direct leaf may have to traverse page or segment descriptors.
#[derive(Debug)]
struct PlannedPage {
    dtype: DType,
    visits: Arc<AtomicUsize>,
}

impl LeafNode for PlannedPage {
    fn row_count(&self) -> u64 {
        1
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(
        &self,
        _: &RowSet,
        _: &crate::plan::ReadBuffers,
        _: &mut Vec<IoRequest>,
    ) -> VortexResult<crate::plan::ReadDiscovery> {
        self.visits.fetch_add(1, Ordering::Relaxed);
        Ok(crate::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        _: &RowSet,
        _: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        Ok(PrimitiveArray::from_iter([1_i64]).into_array())
    }
}

#[test]
fn unreturned_page_plans_fill_the_window_without_parsing_on_the_issuer() -> VortexResult<()> {
    let window = crate::scan::scheduling::turn::MAX_PIPELINED_TASKS;
    let visits = Arc::new(AtomicUsize::new(0));
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let page = Arc::new(Plan::Leaf(Arc::new(PlannedPage {
        dtype: dtype.clone(),
        visits: Arc::clone(&visits),
    })));
    let root = Plan::from_partitions(dtype.clone(), vec![page; window + 1]);
    let request = ScanRequest::new(None, Emit::project_all(&dtype));
    let scan = Scan::builder(root, request, ScanOrder::Unordered)?.start();
    let mut worker = scan.worker();
    let mut held = (0..window)
        .map(|_| issue(&mut worker))
        .collect::<VortexResult<Vec<_>>>()?;
    assert_eq!(visits.load(Ordering::Relaxed), 0);
    let last = held.pop().unwrap();
    let result = std::thread::spawn(move || last.execute()).join().unwrap();
    assert_eq!(visits.load(Ordering::Relaxed), 1);
    let ScanWorkerProgress::Blocked(waiter) = worker.step()? else {
        panic!("host-held results still occupy the window")
    };
    let blocked = worker.dependencies();
    assert_eq!(blocked.outstanding_compute_count, window);
    assert_eq!(
        blocked.wait_reason,
        Some(crate::operator::scan::WorkerWaitReason::HostCompute)
    );
    worker.complete(result)?;
    assert!(waiter.has_advanced());
    assert_eq!(worker.dependencies().wait_reason, None);
    assert_eq!(worker.dependencies().outstanding_compute_count, window - 1);
    worker.expect_batch()?;
    held.push(issue(&mut worker)?);
    for work in held.into_iter().rev() {
        worker.complete(work.execute())?;
        worker.expect_batch()?;
    }
    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
    assert_eq!(visits.load(Ordering::Relaxed), window + 1);
    Ok(())
}

#[test]
fn packed_filter_projects_a_sibling_in_the_same_offload() -> VortexResult<()> {
    let input = StructArray::try_new(
        FieldNames::from(["key", "payload"]),
        vec![
            PrimitiveArray::from_iter([0_i64, 1, 0, 1]).into_array(),
            PrimitiveArray::from_iter([10_i64, 11, 12, 13]).into_array(),
        ],
        4,
        Validity::NonNullable,
    )?
    .into_array();
    let request = ScanRequest::project_columns(
        input.dtype(),
        Some(eq(col("key"), lit(1_i64)).bind(input.dtype())?),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let (plan, reads, decodes, _) = TrackingLeaf::new(input);
    let scan = Scan::builder(plan, request, ScanOrder::RowOrdered)?.start();
    let mut worker = scan.worker();
    let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
    let result = issue(&mut worker)?.execute_with(&mut ctx);
    worker.complete(result)?;
    let ScanWorkerProgress::Batch(batch) = worker.step()? else {
        panic!("a packed leaf must not issue evidence or projection work")
    };
    let output = batch.execute::<StructArray>(&mut ctx)?;
    let values = output
        .unmasked_field(0)
        .clone()
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(values.as_slice::<i64>(), &[11, 13]);
    assert_eq!(reads.load(Ordering::Relaxed), 1);
    assert_eq!(decodes.load(Ordering::Relaxed), 1);
    Ok(())
}

#[derive(Debug)]
struct StagedLeaf {
    header: ReadTarget,
    payload: ReadTarget,
    stall: bool,
}

impl LeafNode for StagedLeaf {
    fn row_count(&self) -> u64 {
        1
    }

    fn dtype(&self) -> &DType {
        const DTYPE: DType = DType::Primitive(PType::I64, Nullability::NonNullable);
        &DTYPE
    }

    fn reads(
        &self,
        _: &RowSet,
        buffers: &ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<ReadDiscovery> {
        if self.stall || buffers.get(&self.header).is_none() {
            out.push(IoRequest::new(
                self.header,
                IoIntent::Fetch(FetchPriority::Normal),
            ));
            return Ok(ReadDiscovery::Revisit);
        }
        out.extend(
            [self.header, self.payload]
                .map(|target| IoRequest::new(target, IoIntent::Fetch(FetchPriority::Normal))),
        );
        Ok(ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        _: &RowSet,
        buffers: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        assert!(buffers.get(&self.header).is_some());
        assert!(buffers.get(&self.payload).is_some());
        Ok(PrimitiveArray::from_iter([42_i64]).into_array())
    }
}

#[test]
fn staged_projection_requires_progress_before_revisiting() -> VortexResult<()> {
    for stall in [false, true] {
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let object = io.register(ObjectSpec::nvme("staged", Some(8)));
        let header = ReadTarget::new(object, ByteRead::range(0, 4));
        let payload = ReadTarget::new(object, ByteRead::range(4, 4));
        let plan = Arc::new(Plan::Leaf(Arc::new(StagedLeaf {
            header,
            payload,
            stall,
        })));
        let request = ScanRequest::new(None, Emit::project_all(plan.dtype()));
        let scan =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::Unordered)?
                .start();
        let mut worker = scan.worker();
        for target in [header, payload] {
            if stall && target == payload {
                let err = worker
                    .plan_until_blocked()
                    .expect_err("no new dependencies");
                assert!(err.to_string().contains("revisit"));
                break;
            }
            worker.plan_until_blocked()?;
            let (read, ack) = io.issue_reads(None, 1).next().expect("projection input");
            assert_eq!(read.read, target.read);
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::zeroed(4)),
                None,
            )));
        }
        if !stall {
            assert!(matches!(
                worker.step_inline()?,
                ScanWorkerProgress::Batch(_)
            ));
        }
    }
    Ok(())
}
