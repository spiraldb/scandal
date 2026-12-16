//! Retirement under stalled input and synchronous notification.
use std::task::{Poll, Waker};

use super::*;
use crate::io::ReadBatchStep;
use crate::split::{Splitter, SplitterProgress};

#[test]
fn pruning_the_pioneer_releases_the_next_file_without_repolling() -> VortexResult<()> {
    for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        let first = TrackingLeaf::new(PrimitiveArray::from_iter([0_i64]).into_array()).0;
        let dtype = first.dtype().clone();
        let last = Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
            inner: TrackingLeaf::new(PrimitiveArray::from_iter([1_i64]).into_array()).0,
            dtype: dtype.clone(),
            recorded_filters: Arc::default(),
        })));
        let parts = if mode == ScanOrder::ReverseRowOrdered {
            vec![last, first]
        } else {
            vec![first, last]
        };
        let predicate = gt(root(), lit(0_i64)).bind(&dtype)?;
        let request = ScanRequest::new(Some(predicate), crate::plan::Emit::project_all(&dtype));
        let scan = Scan::builder(Plan::from_partitions(dtype, parts), request, mode)?
            .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .start();
        let mut owner = scan.worker();
        let ScanWorkerProgress::Compute(head) = owner.step()? else {
            panic!("expected first filter")
        };
        let mut peer = scan.worker();
        let ScanWorkerProgress::Blocked(waiter) = peer.step()? else {
            panic!("file must wait for the pioneer")
        };
        assert!(!waiter.has_advanced());
        owner.complete(head.execute())?;
        drop(owner);
        assert!(
            waiter.has_advanced(),
            "pruned prefix stranded a waiting file"
        );
        drop(peer);
        let (out, _) = collect_all_batches(&scan)?;
        assert_eq!(out.iter().map(ArrayRef::len).sum::<usize>(), 1);
    }
    Ok(())
}

#[test]
fn parked_peers_do_not_outlive_their_wait() -> VortexResult<()> {
    let (root, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([1_i64]).into_array());
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(root.dtype()));
    let scan = Scan::builder(root, request, ScanOrder::RowOrdered)?.start();
    let mut worker = scan.worker();
    let ScanWorkerProgress::Compute(held) = worker.step()? else {
        panic!("expected first leaf")
    };
    for _ in 0..32 {
        let mut peer = scan.worker();
        let bridge = Arc::downgrade(&peer.wake_queue);
        let ScanWorkerProgress::Blocked(waiter) = peer.step()? else {
            panic!("missing head")
        };
        assert!(!waiter.has_advanced());
        drop(peer);
        assert!(bridge.upgrade().is_none());
    }
    assert_eq!(
        {
            worker.complete(held.execute())?;
            worker.expect_batch()?
        }
        .len(),
        1
    );
    Ok(())
}

struct ObserveTransfer {
    scan: Arc<Scan>,
    wakes: AtomicUsize,
}

impl std::task::Wake for ObserveTransfer {
    fn wake(self: Arc<Self>) {
        assert!(
            !self.scan.shared_work_exhausted(),
            "lost work between deque and handoff"
        );
        self.wakes.fetch_add(1, Ordering::Relaxed);
    }
}

#[test]
fn last_deque_removal_cannot_expose_an_empty_frontier_during_handoff() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::nvme(), None));
    let object = scheduler.register(ObjectSpec::nvme("mem://handoff", Some(8)));
    let children = (0..8)
        .map(|v| {
            Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                arr: PrimitiveArray::from_iter([v as i64]).into_array(),
                object: Some(object),
                byte_len: 8,
                decodes: Arc::default(),
            })))
        })
        .collect::<Vec<_>>();
    let dtype = children[0].dtype().clone();
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(&dtype));
    let scan = Arc::new(
        Scan::builder_with_scheduler(
            Plan::from_partitions(dtype, children),
            request,
            scheduler.clone(),
            ScanOrder::Unordered,
        )?
        .start(),
    );
    let mut owner = scan.worker();
    assert!(matches!(owner.step()?, ScanWorkerProgress::Blocked(_)));
    assert!(!owner.registration.deque.is_empty());
    let mut peer = scan.worker();
    let ScanWorkerProgress::Blocked(wait) = peer.step()? else {
        panic!("peer must park")
    };
    let observer = Arc::new(ObserveTransfer {
        scan: scan.clone(),
        wakes: AtomicUsize::new(0),
    });
    let _subscription = wait
        .register_scoped(std::task::Waker::from(observer.clone()))
        .expect("park");
    drop(owner);
    assert!(observer.wakes.load(Ordering::Relaxed) > 0);
    assert!(matches!(peer.step()?, ScanWorkerProgress::Blocked(_)));
    let mut reads = Vec::new();
    assert_eq!(scheduler.take_reads(8, &mut reads), 1);
    scheduler.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(8)),
            None,
        )),
    );
    let mut rows = 0;
    for _ in 0..32 {
        match peer.step()? {
            ScanWorkerProgress::Compute(work) => {
                peer.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(arr) => rows += arr.len(),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Done => break,
            ScanWorkerProgress::Blocked(_) => panic!("lost completed batch"),
        }
    }
    assert_eq!(rows, 8);
    Ok(())
}

#[derive(Debug)]
struct BusyFile(Arc<Plan>, ReadTarget);
impl LazyNode for BusyFile {
    fn row_domain(&self) -> crate::RowDomain {
        crate::RowDomain::Exact(1)
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let mut batch = io.submit_fetch([self.1], FetchPriority::Normal);
        let mut polls = 0;
        Box::pin(std::future::poll_fn(move |cx| {
            polls += 1;
            assert!(
                polls < 1024,
                "worker never returned control to the I/O driver"
            );
            match batch.poll() {
                ReadBatchStep::Blocked(_) => {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                }
                ReadBatchStep::Ready(result) => Poll::Ready(
                    result
                        .map(|_| self.0.clone())
                        .map_err(|e| vortex_error::vortex_err!("{e}")),
                ),
            }
        }))
    }
}

#[test]
fn self_waking_file_yields_to_its_io_driver() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::default());
    let target = ReadTarget::new(
        io.register(ObjectSpec::nvme("mem://busy", Some(4))),
        ByteRead::range(0, 4),
    );
    let plan = Arc::new(Plan::Lazy(Arc::new(BusyFile(
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i64]).into_array()).0,
        target,
    ))));
    let request = ScanRequest::new(None, crate::plan::Emit::project_all(plan.dtype()));
    let scan =
        Scan::builder_with_scheduler(plan, request, io.clone(), ScanOrder::Unordered)?.start();
    let mut worker = scan.worker();
    assert!(matches!(worker.step()?, ScanWorkerProgress::Yield));
    assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Yield));
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    assert!(matches!(
        worker.drive(&mut ctx, &mut crate::scan::InlineExecutor)?,
        ScanWorkerProgress::Yield
    ));
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    io.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(4)),
            None,
        )),
    );
    assert!(matches!(
        worker.step_inline()?,
        ScanWorkerProgress::Batch(_)
    ));
    assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Done));
    Ok(())
}

#[test]
fn self_waking_split_returns_the_observed_epoch_to_the_driver() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::default());
    let target = ReadTarget::new(
        io.register(ObjectSpec::nvme("busy-split", Some(4))),
        ByteRead::range(0, 4),
    );
    let plan = Arc::new(Plan::Lazy(Arc::new(BusyFile(
        TrackingLeaf::new(PrimitiveArray::from_iter([10_i64]).into_array()).0,
        target,
    ))));
    let mut splitter = Splitter::builder(plan, 1)
        .with_scheduler(io.clone())
        .start()?;
    let SplitterProgress::Blocked(waiter) = splitter.step()? else {
        panic!("split should need the lazy input")
    };
    assert!(waiter.has_advanced());
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(1, &mut reads), 1);
    io.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(4)),
            None,
        )),
    );
    assert!(matches!(splitter.step()?,SplitterProgress::Done(splits) if splits.len()==1));
    Ok(())
}

#[test]
fn publication_covers_selected_peer_retirement_without_waking_for_a_claimed_child()
-> VortexResult<()> {
    for consumed in [false, true] {
        let (root, _, _, _) = TrackingLeaf::new(PrimitiveArray::from_iter([1_i64]).into_array());
        let request = ScanRequest::new(None, crate::plan::Emit::project_all(root.dtype()));
        let scan = Scan::builder(root, request, ScanOrder::Unordered)?.start();
        let mut worker = scan.worker();
        let frontier = Arc::clone(&worker.registration.frontier);
        let (child, guard) = frontier.pop_front_if(|_, _| true).expect("root");
        let idle = frontier.waiter_at(frontier.epoch());
        let mut survivor = idle.register_scoped(Waker::noop().clone()).unwrap();
        let mut retiring = idle.register_scoped(Waker::noop().clone()).unwrap();
        let claimed = worker.transition(|worker| {
            worker.registration.publish(child, None);
            assert!(retiring.take_notification());
            drop(retiring);
            drop(guard);
            Ok(if consumed {
                frontier.pop_front_if(|_, _| true)
            } else {
                None
            })
        })?;
        assert_eq!(survivor.take_notification(), !consumed);
        let claimed = claimed
            .or_else(|| frontier.pop_front_if(|_, _| true))
            .expect("published child");
        drop(claimed);
        assert!(frontier.is_exhausted());
    }
    Ok(())
}
