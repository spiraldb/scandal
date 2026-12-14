use std::sync::Arc;

use bytes::Bytes;
use scandal::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectSpec,
    PhysicalReadResult, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ConstantLeaf, IoCx, LazyNode, PartitionSequence, Plan, PreloadedDeletes, RowSet, bound,
};
use scandal::plan::{DecodeCx, LeafNode, ReadBuffers};
use scandal::split::WindowedPlan;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, Nullability, PType};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_bail};

use super::{DataFileEntry, IcebergSnapshotNode, ManifestContent};
use crate::PosDeleteSource;

#[tokio::test]
async fn deferred_window_keeps_snapshot_offsets_across_prunable_files() -> VortexResult<()> {
    let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let scope = scheduler.scope();
    let mut session = scope.session();
    let mut io = IoCx::new(&scope, &mut session);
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
        let deleted = RowSet::from_indices(vec![5]);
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
        _: &mut DecodeCx<'_>,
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
