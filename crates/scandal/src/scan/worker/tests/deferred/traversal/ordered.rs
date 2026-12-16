//! Ordered discovery must leave a path to the earliest outstanding row.
use std::sync::atomic::AtomicBool;
use std::task::{Wake, Waker};

use super::*;
use crate::scan::ScanWorker;
use crate::sync::Waiter;

fn groups(scheduler: &IoScheduler, i: usize) -> Arc<Plan> {
    let dtype = DType::Struct(
        StructFields::new(
            FieldNames::from(["x"]),
            vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
        ),
        Nullability::NonNullable,
    );
    let object = scheduler.register(ObjectSpec::nvme(format!("mem://groups/{i}"), Some(16)));
    let base = 2 * i as i64;
    Arc::new(Plan::Lazy(Arc::new(SelectedGroups(
        IoBlockingLazy {
            split: true,
            object,
            dtype,
        },
        [base, base + 1],
    ))))
}

fn complete(scheduler: &IoScheduler, read: PhysicalRead) {
    scheduler.complete(
        read.id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::zeroed(16)),
            None,
        )),
    );
}

#[derive(Default)]
struct Notice(AtomicBool);

impl Wake for Notice {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Release);
    }
}

// A new registration per park keeps a previous turn's wake from allowing a repoll.
fn resume_after(wait: Waiter, event: impl FnOnce()) {
    let notice = Arc::new(Notice::default());
    let parked = wait.register_scoped(Waker::from(notice.clone()));
    event();
    assert!(
        parked.is_none() || notice.0.load(Ordering::Acquire),
        "no wake after servicing outstanding work: {wait:?}"
    );
}

fn service_reads(scan: &Scan) {
    let mut reads = Vec::new();
    scan.scheduler().take_reads(16, &mut reads);
    for read in reads {
        complete(scan.scheduler(), read);
    }
}

fn drain(scan: &Scan, mut worker: ScanWorker, retire_at: Option<usize>) -> VortexResult<Vec<i64>> {
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut actual = Vec::new();
    for _ in 0..100 {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(batch) => {
                if Some(actual.len() + batch.len()) == retire_at {
                    // The host owns this committed batch even after the winner retires.
                    drop(worker);
                    worker = scan.worker();
                }
                let fields = batch.execute::<StructArray>(&mut ctx)?;
                let x = fields
                    .unmasked_field(0)
                    .clone()
                    .execute::<PrimitiveArray>(&mut ctx)?;
                actual.extend_from_slice(x.as_slice::<i64>());
            }
            ScanWorkerProgress::Done => {
                drop(worker);
                assert!(scan.is_drained()?);
                assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
                assert_eq!(scan.resource_snapshot().scheduler.in_flight_bytes, 0);
                return Ok(actual);
            }
            ScanWorkerProgress::Blocked(wait) => {
                resume_after(wait, || service_reads(scan));
                continue;
            }
            ScanWorkerProgress::Yield => {}
        }
        service_reads(scan);
    }
    panic!("no path to the next row")
}

#[test]
fn retiring_the_first_reader_with_a_full_reorder_buffer() -> VortexResult<()> {
    for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        for limit in [None, Some(3)] {
            for replace_peer in [false, true] {
                ordered_handoff(mode, limit, replace_peer)?;
            }
        }
    }
    Ok(())
}

fn ordered_handoff(mode: ScanOrder, limit: Option<usize>, replace_peer: bool) -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let children: Vec<_> = (0..8).map(|i| groups(&scheduler, i)).collect();
    let input = Plan::from_partitions(children[0].dtype().clone(), children);
    let builder =
        Scan::builder_with_scheduler(input.clone(), request(&input), scheduler.clone(), mode)?
            .with_options(ScanOptions::new().with_target_pending_expansions_per_worker(1));
    let scan = match limit {
        Some(n) => builder.with_row_limit(n as u64),
        None => builder,
    }
    .start();
    let mut owner = scan.worker();
    let mut peer = scan.worker();
    let buffer = owner.registration.output.order_buffer().unwrap().clone();
    buffer.set_reorder_ceiling_bytes(1);
    let mut reads = Vec::new();
    assert!(matches!(
        owner.step_inline()?,
        ScanWorkerProgress::Blocked(_)
    ));
    assert_eq!(scheduler.take_reads(8, &mut reads), 1);
    let first = reads.pop().unwrap();
    let ScanWorkerProgress::Blocked(wait) = peer.step_inline()? else {
        panic!("expected a second outstanding read");
    };
    resume_after(wait, || {
        assert_eq!(scheduler.take_reads(8, &mut reads), 1);
        complete(&scheduler, reads.pop().unwrap());
    });
    let mut parked_peer = None;
    for _ in 0..16 {
        match peer.step()? {
            ScanWorkerProgress::Compute(work) => {
                peer.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(wait)
                if buffer.buffered_bytes() > 0 && !wait.has_advanced() =>
            {
                parked_peer = Some(wait);
                break;
            }
            ScanWorkerProgress::Blocked(wait) => resume_after(wait, || service_reads(&scan)),
            other => panic!("head still outstanding: {other:?}"),
        }
    }
    assert!(buffer.buffered_bytes() >= buffer.reorder_ceiling_bytes());
    assert_eq!(buffer.next_delivery_row(), 0);
    let wait = parked_peer.expect("peer blocked behind the missing head");
    let mut replacement = if replace_peer {
        drop(owner);
        drop(peer);
        scan.worker()
    } else {
        resume_after(wait, || drop(owner));
        peer
    };
    for _ in 0..8 {
        match replacement.step()? {
            ScanWorkerProgress::Compute(work) => {
                replacement.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Blocked(wait) => {
                assert!(buffer.buffered_bytes() >= buffer.reorder_ceiling_bytes());
                assert_eq!(buffer.next_delivery_row(), 0);
                let notice = Arc::new(Notice::default());
                let Some(registration) = wait.register_scoped(Waker::from(notice.clone())) else {
                    continue;
                };
                complete(&scheduler, first);
                assert!(
                    notice.0.load(Ordering::Acquire),
                    "head did not wake its successor"
                );
                drop(registration);
                let mut expected: Vec<i64> = (0..16).collect();
                if mode == ScanOrder::ReverseRowOrdered {
                    expected.reverse();
                }
                if let Some(n) = limit {
                    expected.truncate(n);
                }
                let actual = drain(&scan, replacement, limit)?;
                assert_eq!(actual, expected, "{mode:?} {limit:?}");
                return Ok(());
            }
            other => panic!("missing head still outstanding: {other:?}"),
        }
    }
    panic!("replacement never parked on outstanding input")
}

/// A manifest can know its single physical seam more precisely than
/// the descriptor it materializes. The default file hint is conservative.
#[derive(Debug)]
struct OneChild(Arc<Plan>, u64);

impl PartitionSource for OneChild {
    fn partition_count(&self) -> usize {
        1
    }
    fn row_index(&self) -> Option<&dyn PartitionRowIndex> {
        Some(self)
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn partition_plan(&self, i: usize, _: Option<&SubtreeDemand>) -> VortexResult<Arc<Plan>> {
        assert_eq!(i, 0);
        Ok(self.0.clone())
    }
}

impl PartitionRowIndex for OneChild {
    fn row_count(&self) -> u64 {
        self.1
    }
    fn partition_row_range(&self, i: usize) -> Range<u64> {
        assert_eq!(i, 0);
        0..self.1
    }
}

#[test]
fn ancestor_seam_survives_wrapped_estimated_zero_until_file_open() -> VortexResult<()> {
    for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        let file = Arc::new(Plan::Lazy(Arc::new(Descriptor {
            inner: leaf(&[10, 20, 30, 40]),
            decision: PruneDecision::MayMatch,
            exact: false,
        })));
        let zoned = Arc::new(Plan::zoned(
            file.clone(),
            Arc::new(FixedI64ZoneSource { zones: Vec::new() }),
        ));
        for child in [file, zoned] {
            let input = Arc::new(Plan::Deleted {
                data: Plan::from_partition_source(Arc::new(OneChild(child, 4))),
                deletes: Arc::new(StaticDeleteSource(RowSet::from_range(1..3))),
            });
            assert_eq!(
                values(&Scan::open(input.clone(), request(&input), mode)?)?,
                [10, 40]
            );
        }
    }
    Ok(())
}

#[derive(Debug)]
struct Chunk(Arc<Plan>);
impl LazyNode for Chunk {
    fn expansion_scope(&self) -> crate::plan::ExpansionScope {
        crate::plan::ExpansionScope::Inherited
    }

    fn row_domain(&self) -> crate::RowDomain {
        self.0.row_domain()
    }
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }
    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        ready(Ok(self.0.clone())).boxed()
    }
}

fn check_four_rows(mode: ScanOrder, mut rows: Vec<i64>) {
    if mode == ScanOrder::Unordered {
        rows.sort_unstable();
    }
    let expected = if mode == ScanOrder::ReverseRowOrdered {
        [3, 2, 1, 0]
    } else {
        [0, 1, 2, 3]
    };
    assert_eq!(rows, expected);
}

#[test]
fn nested_chunk_cannot_wait_for_its_own_expansion_permit() -> VortexResult<()> {
    for mode in [
        ScanOrder::RowOrdered,
        ScanOrder::ReverseRowOrdered,
        ScanOrder::Unordered,
    ] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let children: Vec<_> = (0..2)
            .map(|i| {
                let directory =
                    Plan::from_partition_source(Arc::new(OneChild(groups(&scheduler, i), 2)));
                Arc::new(Plan::Lazy(Arc::new(Chunk(directory))))
            })
            .collect();
        let inner = Plan::from_partitions(children[0].dtype().clone(), children);
        let input = Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
            dtype: inner.dtype().clone(),
            inner,
            recorded_filters: Arc::default(),
        })));
        let scan =
            Scan::builder_with_scheduler(input.clone(), request(&input), scheduler.clone(), mode)?
                .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
                .start();
        let mut worker = scan.worker();
        let ScanWorkerProgress::Blocked(wait) = worker.step_inline()? else {
            panic!("expected pending nested discovery");
        };
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
        resume_after(wait, || service_reads(&scan));
        check_four_rows(mode, drain(&scan, worker, None)?);
        assert_eq!(scan.resource_snapshot().peak_expansion_permits, 1);
    }
    Ok(())
}

#[test]
fn wrappers_compete_for_the_same_opening_capacity() -> VortexResult<()> {
    for mode in [ScanOrder::Unordered, ScanOrder::RowOrdered] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let children: Vec<_> = (0..32)
            .map(|i| {
                Arc::new(Plan::zoned(
                    groups(&scheduler, i),
                    Arc::new(FixedI64ZoneSource { zones: Vec::new() }),
                ))
            })
            .collect();
        let input = Plan::from_partitions(children[0].dtype().clone(), children);
        let scan =
            Scan::builder_with_scheduler(input.clone(), request(&input), scheduler.clone(), mode)?
                .with_options(ScanOptions::new().with_target_pending_expansions_per_worker(2))
                .start();
        let mut worker = scan.worker();
        let mut reads = Vec::new();
        assert!(matches!(
            worker.step_inline()?,
            ScanWorkerProgress::Blocked(_) | ScanWorkerProgress::Yield
        ));
        assert!((1..=2).contains(&scheduler.take_reads(32, &mut reads)));
        scan.cancel();
        for read in reads {
            complete(&scheduler, read);
        }
        assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Done));
        assert_eq!(scan.resource_snapshot().scheduler.in_flight_bytes, 0);
    }
    Ok(())
}

#[test]
fn expansion_capacity_is_independent_of_directory_depth() -> VortexResult<()> {
    for mode in [
        ScanOrder::Unordered,
        ScanOrder::RowOrdered,
        ScanOrder::ReverseRowOrdered,
    ] {
        for wrapped in [false, true] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let files: Vec<_> = (0..2)
                .map(|i| {
                    let directory =
                        Plan::from_partition_source(Arc::new(OneChild(groups(&scheduler, i), 2)));
                    let inner = if wrapped {
                        let chunk = Arc::new(Plan::Lazy(Arc::new(Chunk(directory))));
                        Plan::from_partitions(chunk.dtype().clone(), vec![chunk])
                    } else {
                        directory
                    };
                    Arc::new(Plan::Lazy(Arc::new(QueryRecordingLazyFile {
                        dtype: inner.dtype().clone(),
                        inner,
                        recorded_filters: Arc::default(),
                    })))
                })
                .collect();
            let input = Plan::from_partitions(files[0].dtype().clone(), files);
            let scan = Scan::builder_with_scheduler(
                input.clone(),
                request(&input),
                scheduler.clone(),
                mode,
            )?
            .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
            .start();
            let mut first = scan.worker();
            let mut peer = scan.worker();
            assert!(matches!(
                first.step_inline()?,
                ScanWorkerProgress::Blocked(_)
            ));
            let ScanWorkerProgress::Blocked(wait) = peer.step_inline()? else {
                panic!("expected peer to wait for file capacity");
            };
            let mut reads = Vec::new();
            let count = scheduler.take_reads(8, &mut reads);
            assert_eq!(
                (count, scan.resource_snapshot().active_expansion_permits),
                (1, 1),
                "{mode:?} wrapped={wrapped}"
            );
            resume_after(wait, || {
                drop(first);
                complete(&scheduler, reads.pop().unwrap());
            });
            check_four_rows(mode, drain(&scan, peer, None)?);
        }
    }
    Ok(())
}

#[test]
fn first_completion_can_publish_while_later_opens_stall() -> VortexResult<()> {
    for mode in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
        for handoff in [false, true] {
            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let children: Vec<_> = (0..4).map(|i| groups(&scheduler, i)).collect();
            let input = Plan::from_partitions(children[0].dtype().clone(), children);
            let scan = Scan::builder_with_scheduler(
                input.clone(),
                request(&input),
                scheduler.clone(),
                mode,
            )?
            .with_options(
                ScanOptions::new().with_target_pending_expansions_per_worker(if handoff {
                    1
                } else {
                    4
                }),
            )
            .start();
            let mut first = scan.worker();
            first
                .registration
                .output
                .order_buffer()
                .unwrap()
                .set_reorder_ceiling_bytes(1);
            let mut reads = Vec::new();
            let ScanWorkerProgress::Blocked(wait) = first.step_inline()? else {
                panic!("expected pending discovery");
            };
            if handoff {
                assert_eq!(scheduler.take_reads(4, &mut reads), 1);
                let mut peer = scan.worker();
                assert!(matches!(
                    peer.step_inline()?,
                    ScanWorkerProgress::Blocked(_)
                ));
                assert_eq!(scheduler.take_reads(4, &mut reads), 1);
                drop(peer);
            } else {
                assert_eq!(scheduler.take_reads(4, &mut reads), 4);
                reads.sort_unstable_by_key(|read| read.object.0);
                if mode == ScanOrder::ReverseRowOrdered {
                    reads.reverse();
                }
            }
            resume_after(wait, || complete(&scheduler, reads.remove(0)));
            let mut published = false;
            for _ in 0..12 {
                match first.step()? {
                    ScanWorkerProgress::Compute(work) => {
                        first.complete(work.execute())?;
                        continue;
                    }
                    ScanWorkerProgress::Batch(batch) => {
                        let mut ctx = ExecutionCtx::new(scan.session().clone());
                        let fields = batch.execute::<StructArray>(&mut ctx)?;
                        let x = fields
                            .unmasked_field(0)
                            .clone()
                            .execute::<PrimitiveArray>(&mut ctx)?;
                        let head = if mode == ScanOrder::ReverseRowOrdered {
                            7
                        } else {
                            0
                        };
                        assert_eq!(x.as_slice::<i64>(), &[head]);
                        published = true;
                        break;
                    }
                    ScanWorkerProgress::Yield => {}
                    ScanWorkerProgress::Blocked(wait) => resume_after(wait, || {}),
                    ScanWorkerProgress::Done => panic!("later reads are still outstanding"),
                }
            }
            assert!(published, "{mode:?}, handoff={handoff}");
            scan.cancel();
            for read in reads {
                complete(&scheduler, read);
            }
            assert!(matches!(first.step_inline()?, ScanWorkerProgress::Done));
            assert_eq!(scan.resource_snapshot().scheduler.in_flight_bytes, 0);
        }
    }
    Ok(())
}
