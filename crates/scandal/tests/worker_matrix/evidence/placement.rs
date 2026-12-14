//! The same complete key page can retire a probe on either side of a struct.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;

use scandal::compile::ScanProgram;
use scandal::io::{ByteRead, IoLimits, IoScheduler, ObjectSpec, PhysicalReadResult, ReadTarget};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{
    EvidenceAction, EvidenceEvent, EvidenceSkip, Scan, ScanOrder, ScanWorkerProgress,
};
use scandal::plan::{FieldId, FieldMask, FieldMaskOps, FieldSource, Plan, and, col, gt, lit};
use vortex_array::ExecutionCtx;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use super::{DataPage, Host, ID, PAGE_BYTES, Page, PositiveIndex, run_trace};

#[derive(Debug)]
struct Keys {
    dtype: DType,
    children: Vec<Arc<Plan>>,
}

impl FieldSource for Keys {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        Ok(FieldMaskOps::resolve_struct_indices(&self.dtype, masks)
            .into_iter()
            .map(|idx| (idx, Arc::clone(&self.children[idx])))
            .collect())
    }

    fn resident_field_plan(&self, id: FieldId) -> Option<Arc<Plan>> {
        self.children.get(id.0).cloned()
    }
}

async fn trial(at_root: bool, value: u8) -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let target = |path, len| {
        let object = io.register(ObjectSpec::object_storage(path, Some(u64::from(len))));
        ReadTarget::new(object, ByteRead::range(0, len))
    };
    let index = target("s3://fixture/index", 1);
    let page = target("s3://fixture/key", PAGE_BYTES);
    let decodes = Arc::new(AtomicUsize::new(0));
    let leaf = Arc::new(Plan::Leaf(Arc::new(Page {
        data: DataPage(page),
        extra: None,
        decodes: Arc::clone(&decodes),
    })));
    let indexed = |data| {
        Arc::new(Plan::Indexed {
            data,
            index: Arc::new(PositiveIndex(index)),
        })
    };
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["key"]), vec![ID.clone()]),
        Nullability::NonNullable,
    );
    let query = ScanProgram::compile_project(
        Some(gt(col("key"), lit(0_u64)).bind(&dtype)?),
        col("key").bind(&dtype)?,
    );
    let table = Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(Keys {
            dtype,
            children: vec![if at_root { leaf } else { indexed(leaf) }],
        }),
    });
    let scan = Scan::open_with_scheduler(
        if at_root { indexed(table) } else { table },
        ScanRequest::from(Arc::new(query)),
        Arc::clone(&io),
        ScanOrder::RowOrdered,
    )?;
    let mut worker = scan.worker();
    let dispatch = |target: ReadTarget| {
        let mut reads = Vec::new();
        assert_eq!(io.take_reads(2, &mut reads), 1, "at_root={at_root}");
        assert_eq!(
            (reads[0].object, reads[0].read),
            (target.object, target.read)
        );
        reads[0].id
    };
    assert!(matches!(
        super::step_inline(&mut worker)?,
        ScanWorkerProgress::Blocked(_)
    ));
    let probe = dispatch(index);
    let ScanWorkerProgress::Blocked(waiter) = super::step_inline(&mut worker)? else {
        panic!("both reads pending");
    };
    let payload = dispatch(page);
    assert!(!io.retire_if_unused(probe));
    let bytes = BufferHandle::new_host(ByteBuffer::from(vec![value; PAGE_BYTES as usize]));
    io.complete(payload, Ok(PhysicalReadResult::new(bytes, None)));
    waiter.wait().await;

    let mut ctx = ExecutionCtx::new(scan.session().clone());
    let mut keys = Vec::new();
    for _ in 0..32 {
        let batch = match worker.step()? {
            ScanWorkerProgress::Yield => continue,
            ScanWorkerProgress::Batch(batch) => Some(batch),
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute()?)?;
                continue;
            }
            ScanWorkerProgress::Blocked(waiter) => {
                assert!(waiter.has_advanced(), "waiting on probe, at_root={at_root}");
                continue;
            }
            ScanWorkerProgress::Done => {
                let expected: &[u64] = if value == 0 { &[] } else { &[2] };
                assert_eq!(keys, expected);
                assert_eq!(decodes.load(Ordering::Relaxed), 1);
                assert_eq!(io.take_reads(2, &mut Vec::new()), 0);
                assert!(io.retire_if_unused(probe));
                assert_eq!(io.in_flight_bytes(), 1);
                io.complete(probe, Err(Arc::new(vortex_err!("cancelled probe"))));
                assert_eq!(io.in_flight_bytes(), 0);
                assert_eq!(io.resource_snapshot().reclaimable_host_bytes, 0);
                return Ok(());
            }
        };
        if let Some(batch) = batch {
            keys.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<u64>());
        }
    }
    panic!("scan did not finish before probe acknowledgement");
}

#[test]
fn complete_key_retires_root_and_field_probes_before_acknowledgement() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for at_root in [true, false] {
            for value in [0, 2] {
                run_trace(host, trial(at_root, value))?;
            }
        }
    }
    Ok(())
}

#[test]
fn independent_field_probes_cannot_both_claim_the_same_speculative_slot() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let target = |path, len| {
        let object = io.register(ObjectSpec::object_storage(path, Some(u64::from(len))));
        ReadTarget::new(object, ByteRead::range(0, len))
    };
    let pages = [
        target("s3://fixture/a", PAGE_BYTES),
        target("s3://fixture/b", PAGE_BYTES),
    ];
    let indexes = [target("s3://fixture/ia", 1), target("s3://fixture/ib", 1)];
    let children = (0..2)
        .map(|i| {
            Arc::new(Plan::Indexed {
                index: Arc::new(PositiveIndex(indexes[i])),
                data: Arc::new(Plan::Leaf(Arc::new(Page {
                    data: DataPage(pages[i]),
                    extra: None,
                    decodes: Arc::new(AtomicUsize::new(0)),
                }))),
            })
        })
        .collect();
    let dtype = DType::Struct(
        StructFields::new(FieldNames::from(["a", "b"]), vec![ID.clone(), ID.clone()]),
        Nullability::NonNullable,
    );
    let filter = and(gt(col("a"), lit(0_u64)), gt(col("b"), lit(0_u64)));
    let query = ScanProgram::project_all(&dtype, Some(filter.bind(&dtype)?));
    let (tx, rx) = mpsc::channel();
    let scan = Scan::builder_with_scheduler(
        Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(Keys { dtype, children }),
        }),
        ScanRequest::from(Arc::new(query)),
        Arc::clone(&io),
        ScanOrder::RowOrdered,
    )?
    .with_evidence_observer(move |event| {
        let _ = tx.send(event);
    })
    .start();
    let mut worker = scan.worker();
    assert!(matches!(
        super::step_inline(&mut worker)?,
        ScanWorkerProgress::Blocked(_)
    ));
    let mut reads = Vec::new();
    assert!(io.take_reads(4, &mut reads) > 0);
    for read in reads {
        assert!(
            pages
                .iter()
                .any(|page| (page.object, page.read) == (read.object, read.read))
        );
        io.complete(
            read.id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(1, PAGE_BYTES as usize)),
                None,
            )),
        );
    }
    let decisions = rx
        .try_iter()
        .filter_map(|event| match event {
            EvidenceEvent::Planned {
                index: Some(_),
                index_action,
                ..
            } => Some(index_action),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        decisions,
        [EvidenceAction::Skip(EvidenceSkip::ExtraRoundTrip); 2]
    );
    Ok(())
}
