//! A speculative projection may be issued with the filter without delaying it.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use scandal::io::{
    ByteRead, IoLimits, IoRequest, IoScheduler, ObjectSpec, PhysicalRead, PhysicalReadId,
    PhysicalReadResult, ReadTarget,
};
use scandal::kernel::LateMaterializationMode::{self, AlwaysFuseSingleRtt, AlwaysLate};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::Emit;
use scandal::plan::{
    DecodeContext, FieldMask, FieldMaskExt, FieldSource, LeafNode, Plan, ReadBuffers, RowSet, col,
    gt, lit,
};
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use super::{DataPage, Host, ID};

#[derive(Debug)]
struct CountedPage(DataPage, Arc<AtomicUsize>, bool);

impl LeafNode for CountedPage {
    fn row_count(&self) -> u64 {
        1
    }

    fn dtype(&self) -> &DType {
        &ID
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &scandal::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        let start = out.len();
        self.0
            .reads(rows, &scandal::plan::ReadBuffers::empty(), out)
            .expect("leaf reads");
        for req in &mut out[start..] {
            *req = req.with_scope_retain(self.2);
        }
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        cx: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        self.1.fetch_add(1, Ordering::Relaxed);
        self.0.decode(rows, bufs, cx)
    }
}

#[derive(Debug)]
struct Columns {
    dtype: DType,
    fields: [Arc<Plan>; 2],
}

impl FieldSource for Columns {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(masks
            .resolve_struct_indices(&self.dtype)
            .into_iter()
            .map(|idx| (idx, Arc::clone(&self.fields[idx])))
            .collect())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Delivery {
    Queued,
    Held,
    Failed,
    Ready,
    FailedOnDemand,
    FailedKey,
}

fn take(reads: &mut Vec<PhysicalRead>, target: ReadTarget) -> PhysicalReadId {
    let idx = reads
        .iter()
        .position(|read| read.object == target.object && read.read == target.read)
        .expect("expected physical read");
    reads.swap_remove(idx).id
}

fn page(value: u8) -> PhysicalReadResult {
    PhysicalReadResult::new(BufferHandle::new_host(ByteBuffer::from(vec![value])), None)
}

fn trial(
    host: Host,
    mode: LateMaterializationMode,
    key: u8,
    delivery: Delivery,
) -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let target = |path| {
        let object = io.register(ObjectSpec::object_storage(path, Some(1)));
        ReadTarget::new(object, ByteRead::range(0, 1))
    };
    let filter = target("s3://fixture/key");
    let payload = target("s3://fixture/payload");
    let key_decodes = Arc::new(AtomicUsize::new(0));
    let decodes = Arc::new(AtomicUsize::new(0));
    let fields = Arc::new(Columns {
        dtype: DType::Struct(
            StructFields::new(
                FieldNames::from(["key", "payload"]),
                vec![ID.clone(), ID.clone()],
            ),
            Nullability::NonNullable,
        ),
        fields: [
            Arc::new(Plan::Leaf(Arc::new(CountedPage(
                DataPage(filter),
                Arc::clone(&key_decodes),
                false,
            )))),
            Arc::new(Plan::Leaf(Arc::new(CountedPage(
                DataPage(payload),
                Arc::clone(&decodes),
                matches!(host, Host::Fixed),
            )))),
        ],
    });
    let request = ScanRequest::new(
        Some(gt(col("key"), lit(0_u64)).bind(fields.dtype())?),
        Emit::Project(col("payload").bind(fields.dtype())?),
    );
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Struct {
            row_count: 1,
            fields,
        }),
        request,
        Arc::clone(&io),
        ScanOrder::RowOrdered,
    )?
    .with_options(ScanOptions::new().with_late_materialization_mode(mode))
    .start();
    let mut worker = scan.worker();
    let fused = mode == AlwaysFuseSingleRtt;
    let failure = match delivery {
        Delivery::FailedKey => Some("key failed"),
        Delivery::FailedOnDemand => Some("payload failed"),
        _ => None,
    };
    let batches = host.drive_tasks(std::iter::once(async move {
        let waiter = loop {
            match worker.step().expect("request key") {
                ScanWorkerProgress::Compute(work) if work.unlocks_io() => {
                    let dependencies = work.execute();
                    assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
                    worker
                        .complete(dependencies)
                        .expect("register filter reads");
                }
                ScanWorkerProgress::Blocked(waiter) => break waiter,
                other => panic!("expected key planning or storage wait, got {other:?}"),
            }
        };
        assert_eq!(key_decodes.load(Ordering::Relaxed), 0);
        let mut reads = Vec::new();
        let mut held = None;
        let queued = delivery == Delivery::Queued;
        assert_eq!(
            io.resource_snapshot().queued_logical_reads,
            1 + usize::from(fused)
        );
        let limit = if queued { 1 } else { 3 };
        let issued = match host {
            Host::Fixed => io.take_reads_for_session(worker.session_id(), limit, &mut reads),
            Host::Tokio => io.take_reads(limit, &mut reads),
        };
        assert_eq!(issued, 1 + usize::from(fused && !queued));
        let filter_id = take(&mut reads, filter);
        if fused && !queued {
            let id = take(&mut reads, payload);
            match delivery {
                Delivery::Ready => io.complete(id, Ok(page(42))),
                Delivery::Failed => io.complete(id, Err(Arc::new(vortex_err!("early failure")))),
                _ => held = Some(id),
            }
        }
        if delivery == Delivery::FailedKey {
            io.complete(filter_id, Err(Arc::new(vortex_err!("key failed"))));
        } else {
            io.complete(filter_id, Ok(page(key)));
        }
        assert!(waiter.has_advanced(), "key completion did not wake worker");
        waiter.wait().await;

        let mut batches = Vec::new();
        let mut demanded = false;
        loop {
            match worker.step() {
                Ok(ScanWorkerProgress::Yield) => continue,
                Ok(ScanWorkerProgress::Batch(batch)) => batches.push(batch),
                Ok(ScanWorkerProgress::Compute(work)) => {
                    let result = work.execute();
                    worker.complete(result).expect("publish");
                }
                Ok(ScanWorkerProgress::Blocked(waiter)) => {
                    assert!(key > 0 && !demanded, "unnecessary payload dependency");
                    assert_eq!(key_decodes.load(Ordering::Relaxed), 1);
                    demanded = true;
                    let id = if let Some(id) = held.take() {
                        // A survivor must join the in-flight payload without a duplicate GET.
                        assert_eq!(io.take_reads(3, &mut reads), 0);
                        id
                    } else {
                        assert!(!fused || delivery == Delivery::Failed);
                        assert_eq!(io.take_reads(3, &mut reads), 1);
                        take(&mut reads, payload)
                    };
                    if delivery == Delivery::FailedOnDemand {
                        io.complete(id, Err(Arc::new(vortex_err!("payload failed"))));
                    } else {
                        io.complete(id, Ok(page(42)));
                    }
                    assert!(
                        waiter.has_advanced(),
                        "payload completion did not wake worker"
                    );
                    waiter.wait().await;
                }
                Ok(ScanWorkerProgress::Done) => {
                    assert!(failure.is_none(), "demand failure was lost");
                    break;
                }
                Err(err) => {
                    assert!(
                        err.to_string()
                            .contains(failure.expect("unexpected scan error")),
                        "{err}"
                    );
                    break;
                }
            }
        }
        assert_eq!(
            key_decodes.load(Ordering::Relaxed),
            usize::from(delivery != Delivery::FailedKey)
        );
        assert_eq!(demanded, key > 0 && !(fused && delivery == Delivery::Ready));
        // Check before dropping the worker or acknowledging a cancelled physical read.
        assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
        assert_eq!(io.take_reads(3, &mut reads), 0);
        if let Some(id) = held {
            assert!(io.retire_if_unused(id), "payload retained after exhaustion");
            io.complete(id, Ok(page(42)));
        }
        batches
    }));
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut values = Vec::new();
    for batch in batches {
        values.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
    }
    let emits = key > 0 && failure.is_none();
    assert_eq!(values.as_slice(), if emits { &[42_u64][..] } else { &[] });
    assert_eq!(decodes.load(Ordering::Relaxed), usize::from(emits));
    assert_eq!(scan.resource_snapshot().scheduler.in_flight_reads, 0);
    Ok(())
}

#[test]
fn rejected_rows_never_require_speculative_payload() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        trial(host, AlwaysLate, 0, Delivery::Ready)?;
        for delivery in [
            Delivery::Held,
            Delivery::Failed,
            Delivery::Ready,
            Delivery::Queued,
        ] {
            trial(host, AlwaysFuseSingleRtt, 0, delivery)?;
        }
    }
    Ok(())
}

#[test]
fn survivors_join_or_reuse_speculation_and_observe_demand_failures() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for mode in [AlwaysLate, AlwaysFuseSingleRtt] {
            trial(host, mode, 0, Delivery::FailedKey)?;
            trial(host, mode, 1, Delivery::Ready)?;
            trial(host, mode, 1, Delivery::FailedOnDemand)?;
        }
        trial(host, AlwaysFuseSingleRtt, 1, Delivery::Held)?;
        trial(host, AlwaysFuseSingleRtt, 1, Delivery::Failed)?;
    }
    Ok(())
}
