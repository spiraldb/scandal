use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use futures::poll;
use scandal::format::{ExpansionRequest, ScanHints};
use tokio::sync::Notify;

use bytes::Bytes;
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectSpec,
    PhysicalReadResult, ReadTarget,
};
use scandal::kernel::morsel::DEFAULT_WORKERS;
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ConstantLeaf, DeleteSource, IoContext, LazyNode, PartitionSequence, Plan, PreloadedDeletes,
    RowSet, bound,
};
use scandal::plan::{DecodeContext, LeafNode, ReadBuffers};
use scandal::split::WindowedPlan;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};

use super::{ChainedDeleteSource, DataFileEntry, IcebergSnapshotNode, ManifestContent};
use crate::PosDeleteSource;

#[tokio::test]
async fn deferred_window_keeps_snapshot_offsets_across_prunable_files() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let files = [1_i64, 2].map(|key| DataFileEntry {
        row_count: 4,
        min_key: Some(key),
        max_key: Some(key),
        data_plan: ConstantLeaf::new(Scalar::from(key), 4).into_plan(),
        delete_source: None,
    });
    let snapshot = Arc::new(IcebergSnapshotNode::try_new(
        dtype.clone(),
        vec![ManifestContent::Data],
        files.to_vec(),
    )?);
    let plan = Arc::new(Plan::Lazy(Arc::clone(&snapshot) as Arc<dyn LazyNode>));
    let second = WindowedPlan::slice(&plan, 4..8)?;
    let Plan::Lazy(window) = second.as_ref() else {
        vortex_bail!("expected a deferred snapshot window");
    };

    for (expected, key) in files.iter().zip([1_i64, 2]) {
        let filter = bound::eq(bound::root(dtype.clone()), bound::lit(key));
        let base_request = ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(&dtype));
        let request =
            base_request.for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        let compact = snapshot.expand(&request, &mut io).await?;
        let Plan::Concat(PartitionSequence::Stored(children)) = compact.as_ref() else {
            vortex_bail!("expected a concatenation of surviving files");
        };
        assert_eq!(children.len(), 1);
        assert!(Arc::ptr_eq(&children[0], &expected.data_plan));

        // The second window always addresses the second physical file, even
        // when the predicate would prune one of the two files at open time.
        let expanded = window.expand(&request, &mut io).await?;
        assert!(Arc::ptr_eq(&expanded, &files[1].data_plan));

        // A snapshot-wide deletion in the second file must never be interpreted
        // as a file-local ordinal or shifted onto compacted coordinates.
        let deleted = RowSet::from_indices(vec![5])?;
        let request = base_request
            .with_deletes(Arc::new(PosDeleteSource::preloaded(deleted.clone())))
            .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
        let expanded = snapshot.expand(&request, &mut io).await?;
        let Plan::Deleted { data, deletes } = expanded.as_ref() else {
            vortex_bail!("expected a snapshot-wide delete");
        };
        assert_eq!(data.row_domain().estimated_rows(), 8);
        let PreloadedDeletes::Excluded(rows) = deletes.preloaded() else {
            vortex_bail!("expected preloaded positional deletes");
        };
        assert_eq!(rows, &deleted);
    }
    let all = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype))
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    assert_eq!(
        snapshot
            .expand(&all, &mut io)
            .await?
            .row_domain()
            .estimated_rows(),
        8
    );
    Ok(())
}

#[derive(Debug)]
struct PayloadByte(ReadTarget, DType);

impl LeafNode for PayloadByte {
    fn row_count(&self) -> u64 {
        1
    }
    fn dtype(&self) -> &DType {
        &self.1
    }
    fn reads(&self, _: &RowSet, out: &mut Vec<IoRequest>) {
        out.push(IoRequest::new(
            self.0,
            IoIntent::Fetch(FetchPriority::Normal),
        ));
    }
    fn decode(
        &self,
        _: &RowSet,
        bufs: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        let Some(buf) = bufs.get(&self.0) else {
            vortex_bail!("missing snapshot payload")
        };
        Ok(PrimitiveArray::from_iter([buf.as_host()[0]]).into_array())
    }
}

#[test]
fn snapshot_expansion_permit_covers_payload_until_retirement_or_cancel() -> VortexResult<()> {
    for cancel in [false, true] {
        let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let dtype = DType::Primitive(PType::U8, Nullability::NonNullable);
        let objects =
            ["mem://a", "mem://b"].map(|name| scheduler.register(ObjectSpec::nvme(name, Some(1))));
        let snapshots = objects
            .into_iter()
            .map(|object| {
                let target = ReadTarget::new(object, ByteRead::range(0, 1));
                let file = DataFileEntry {
                    row_count: 1,
                    min_key: None,
                    max_key: None,
                    delete_source: None,
                    data_plan: Arc::new(Plan::Leaf(Arc::new(PayloadByte(target, dtype.clone())))),
                };
                Ok(Arc::new(Plan::Lazy(Arc::new(
                    IcebergSnapshotNode::try_new(
                        dtype.clone(),
                        vec![ManifestContent::Data],
                        vec![file],
                    )?,
                ))))
            })
            .collect::<VortexResult<Vec<_>>>()?;
        let base_request = ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype));
        let scan = Scan::builder_with_scheduler(
            Plan::from_partitions(dtype, snapshots),
            base_request,
            Arc::clone(&scheduler),
            ScanOrder::Unordered,
        )?
        .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
        .start();
        let mut workers = [scan.worker(), scan.worker()];
        let mut seen = Vec::new();
        let mut rows = 0;
        for _ in 0..2 {
            let mut pending = Vec::new();
            for turn in 0..16 {
                for worker in &mut workers {
                    if let ScanWorkerProgress::Batch(batch) = worker.step_inline()? {
                        rows += batch.len();
                    }
                }
                if turn == 4 {
                    workers[0] = scan.worker();
                }
                let mut reads = Vec::new();
                scheduler.take_reads(2, &mut reads);
                pending.extend(reads);
            }
            assert_eq!(pending.len(), 1);
            assert_eq!(scan.resource_snapshot().active_expansion_permits, 1);
            let read = &pending[0];
            assert!(objects.contains(&read.object) && !seen.contains(&read.object));
            seen.push(read.object);
            if cancel {
                scan.cancel();
                for worker in &mut workers {
                    assert!(matches!(worker.step()?, ScanWorkerProgress::Done));
                }
                assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
            }
            scheduler.complete(
                read.id,
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(ByteBuffer::from(Bytes::from_static(&[7]))),
                    None,
                )),
            );
            if cancel {
                break;
            }
        }
        for _ in 0..16 {
            for worker in &mut workers {
                if let ScanWorkerProgress::Batch(batch) = worker.step_inline()? {
                    rows += batch.len();
                }
            }
        }
        let mut extra = Vec::new();
        scheduler.take_reads(2, &mut extra);
        assert!(extra.is_empty());
        assert_eq!(rows, if cancel { 0 } else { 2 });
        assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
        assert!(scan.shared_work_exhausted());
    }
    Ok(())
}

#[test]
fn snapshot_rejects_a_wrapped_manifest_extent() {
    let dtype = DType::Primitive(PType::U8, Nullability::NonNullable);
    let files = [u64::MAX, 1]
        .into_iter()
        .map(|row_count| DataFileEntry {
            row_count,
            min_key: None,
            max_key: None,
            delete_source: None,
            data_plan: Arc::new(Plan::Empty {
                dtype: dtype.clone(),
            }),
        })
        .collect();
    assert!(IcebergSnapshotNode::try_new(dtype, vec![ManifestContent::Data], files).is_err());
}

#[derive(Debug)]
struct DelayedFile {
    gate: Option<Arc<Notify>>,
    opened: Arc<AtomicUsize>,
    data: Arc<Plan>,
}

impl LazyNode for DelayedFile {
    fn row_domain(&self) -> scandal::RowDomain {
        self.data.row_domain()
    }

    fn dtype(&self) -> &DType {
        self.data.dtype()
    }

    fn expand<'a>(
        &'a self,
        _: &'a ExpansionRequest,
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        Box::pin(async move {
            self.opened.fetch_add(1, Ordering::Relaxed);
            if let Some(gate) = &self.gate {
                gate.notified().await;
            }
            tokio::task::yield_now().await;
            if self.data.row_domain().exact_rows() == Some(1) {
                tokio::task::yield_now().await;
            }
            Ok(Arc::clone(&self.data))
        })
    }
}

#[tokio::test]
async fn batched_bounds_defer_survivors_until_explicit_expansion() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoContext::new(&scope, &mut session);
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let opened = Arc::new(AtomicUsize::new(0));
    let files = (0..19)
        .map(|i| {
            let key = if i == 1 { 9_i64 } else { 7 };
            let rows = i as u64 + 1;
            let bound = (i != 2).then_some(key);
            DataFileEntry {
                row_count: rows,
                min_key: bound,
                max_key: bound,
                data_plan: Arc::new(Plan::Lazy(Arc::new(DelayedFile {
                    gate: None,
                    opened: Arc::clone(&opened),
                    data: ConstantLeaf::new(Scalar::from(key), rows).into_plan(),
                }))),
                delete_source: None,
            }
        })
        .collect();
    let snapshot = IcebergSnapshotNode::try_new(dtype.clone(), vec![ManifestContent::Data], files)?;
    let filter = bound::eq(bound::root(dtype.clone()), bound::lit(7_i64));
    let request = ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(&dtype))
        .with_hints(ScanHints {
            expected_workers: 2,
            ..ScanHints::default()
        })
        .for_expansion(scandal::compile::EvidenceEvaluator::default_session());
    let deferred = snapshot.expand(&request, &mut io).await?;
    assert!(deferred.has_lazy_nodes());
    assert_eq!(opened.load(Ordering::Relaxed), 0);
    let Some(mut expansion) = snapshot.expand_parts(&request, &mut io) else {
        vortex_bail!("expected explicit snapshot expansion");
    };
    assert!(poll!(&mut expansion).is_pending());
    assert_eq!(opened.load(Ordering::Relaxed), 2);
    let parts = expansion.await?;
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].parent_row_range, 0..190);
    let plan = &parts[0].plan;
    let Plan::Concat(PartitionSequence::Stored(children)) = plan.as_ref() else {
        vortex_bail!("expected surviving snapshot files")
    };
    let lengths = children
        .iter()
        .map(|child| child.row_domain().estimated_rows());
    assert!(lengths.eq((1..=19).filter(|&rows| rows != 2)));

    // The ordinary scan leaves file admission to the worker. With one slot,
    // the first surviving file can meet the limit without opening its siblings.
    opened.store(0, Ordering::Relaxed);
    let filter = bound::eq(bound::root(dtype.clone()), bound::lit(7_i64));
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(snapshot))),
        ScanRequest::new(Some(filter), scandal::plan::Emit::project_all(&dtype)),
        Arc::clone(&scheduler),
        ScanOrder::Unordered,
    )?
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .with_row_limit(1)
    .start();
    let mut worker = scan.worker();
    let mut rows = 0;
    for _ in 0..128 {
        match worker.step_inline()? {
            ScanWorkerProgress::Batch(batch) => rows += batch.len(),
            ScanWorkerProgress::Done => break,
            _ => tokio::task::yield_now().await,
        }
    }
    assert_eq!(rows, 1);
    assert_eq!(opened.load(Ordering::Relaxed), 1);
    assert_eq!(scan.resource_snapshot().active_expansion_permits, 0);
    Ok(())
}

#[derive(Debug)]
struct GatedDeletes {
    ready: Notify,
    rows: RowSet,
}

impl DeleteSource for GatedDeletes {
    fn fetch_deleted<'a>(
        &'a self,
        surviving: &'a RowSet,
        _io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<RowSet>> {
        Box::pin(async move {
            self.ready.notified().await;
            Ok(self.rows.intersect(surviving))
        })
    }
}

#[tokio::test]
async fn delete_union_admits_next_source_while_first_is_blocked() -> VortexResult<()> {
    for (limits, width) in [
        (IoLimits::new(0, 2), 2),
        (IoLimits::unlimited(), DEFAULT_WORKERS),
    ] {
        let scheduler = Arc::new(IoScheduler::new(limits, None));
        let scope = scheduler.scope();
        let mut session = scope.session();
        let mut io = IoContext::new(&scope, &mut session);
        let gated = |rows| {
            Arc::new(GatedDeletes {
                ready: Notify::new(),
                rows,
            })
        };
        let first = gated(RowSet::from_indices(vec![0, 1, 3])?);
        let second = gated(RowSet::from_indices(vec![2, 3])?);
        let calls = Arc::new(AtomicUsize::new(0));
        let mut sources: Vec<Arc<dyn DeleteSource>> =
            vec![Arc::<GatedDeletes>::clone(&first); width - 1];
        sources.push(Arc::<GatedDeletes>::clone(&second));
        sources.push(Arc::new(PosDeleteSource::from_positions(
            vec![3, 5, 6],
            Arc::clone(&calls),
        )));
        let deletes = ChainedDeleteSource::new(sources);
        let surviving = RowSet::from_range(1..6);
        let mut pending = deletes.fetch_deleted(&surviving, &mut io);
        assert!(poll!(&mut pending).is_pending());
        assert_eq!(calls.load(Ordering::Relaxed), 0);
        second.ready.notify_one();
        assert!(poll!(&mut pending).is_pending());
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        first.ready.notify_waiters();
        assert_eq!(pending.await?, RowSet::from_indices(vec![1, 2, 3, 5])?);
    }
    Ok(())
}

#[tokio::test]
async fn sibling_snapshot_files_compete_for_one_permit() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
    let opened = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Notify::new());
    let files = (0..2)
        .map(|key| DataFileEntry {
            row_count: 1,
            min_key: None,
            max_key: None,
            delete_source: None,
            data_plan: Arc::new(Plan::Lazy(Arc::new(DelayedFile {
                gate: Some(Arc::clone(&gate)),
                opened: Arc::clone(&opened),
                data: ConstantLeaf::new(Scalar::from(i64::from(key)), 1).into_plan(),
            }))),
        })
        .collect();
    let snapshot = IcebergSnapshotNode::try_new(dtype.clone(), vec![ManifestContent::Data], files)?;
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Lazy(Arc::new(snapshot))),
        ScanRequest::new(None, scandal::plan::Emit::project_all(&dtype)),
        scheduler,
        ScanOrder::Unordered,
    )?
    .with_options(ScanOptions::new().with_max_expansion_permits_per_scan(1))
    .start();
    let mut workers = [scan.worker(), scan.worker()];
    let mut rows = 0;
    for expected in 1..=3 {
        for _ in 0..32 {
            for worker in &mut workers {
                if let ScanWorkerProgress::Batch(batch) = worker.step_inline()? {
                    rows += batch.len();
                }
            }
            tokio::task::yield_now().await;
        }
        assert_eq!(opened.load(Ordering::Relaxed), expected.min(2));
        assert_eq!(rows, expected - 1);
        assert_eq!(
            scan.resource_snapshot().active_expansion_permits,
            usize::from(expected < 3)
        );
        gate.notify_one();
    }
    Ok(())
}
