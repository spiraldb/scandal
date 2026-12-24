//! A null parent can occupy physical elements even when its neighbor needs none.
//! Only the final parent creates a dependency on element bytes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use scandal::io::{
    ByteRead, IoLimits, IoRequest, IoScheduler, ObjectSpec, PhysicalReadResult, ReadTarget,
};
use scandal::kernel::LateMaterializationMode::{AlwaysFuseSingleRtt, AlwaysLate};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ConstantLeaf, DecodeContext, FieldMask, FieldMaskExt, FieldSource, LeafNode, ListMapping, Plan,
    ReadBuffers, RowSet,
};
use vortex_array::arrays::listview::ListViewArrayExt;
use vortex_array::arrays::{BoolArray, ListViewArray, PrimitiveArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, StructFields};
use vortex_array::scalar::Scalar;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use super::{DataPage, Host, ID};

#[derive(Debug)]
struct Page {
    page: DataPage,
    values: ArrayRef,
    decodes: Arc<AtomicUsize>,
}

impl LeafNode for Page {
    fn row_count(&self) -> u64 {
        self.values.len() as u64
    }

    fn dtype(&self) -> &DType {
        self.values.dtype()
    }

    fn reads(
        &self,
        rows: &RowSet,
        _: &scandal::plan::ReadBuffers,
        out: &mut Vec<IoRequest>,
    ) -> VortexResult<scandal::plan::ReadDiscovery> {
        self.page
            .reads(rows, &scandal::plan::ReadBuffers::empty(), out)
            .expect("leaf reads");
        Ok(scandal::plan::ReadDiscovery::Complete)
    }

    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        assert_eq!(rows.bounds(), Some(0..self.row_count()));
        assert_eq!(rows.len(), self.row_count());
        assert!(bufs.get(&self.page.0).is_some());
        self.decodes.fetch_add(1, Ordering::Relaxed);
        Ok(self.values.clone())
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Delivery {
    DemandOnly,
    Held,
    Failed,
    RequiredFailure,
}

fn trial(host: Host, views: bool, delivery: Delivery) -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
    let target = |name| {
        let object = io.register(ObjectSpec::object_storage(name, Some(1)));
        ReadTarget::new(object, ByteRead::range(0, 1))
    };
    let unused = target("s3://lists/unused");
    let required = target("s3://lists/required");
    let metadata_decodes = Arc::new(AtomicUsize::new(0));
    let element_decodes = Arc::new(AtomicUsize::new(0));
    let page = |target, values, decodes: &Arc<AtomicUsize>| {
        Arc::new(Plan::Leaf(Arc::new(Page {
            page: DataPage(target),
            values,
            decodes: Arc::clone(decodes),
        })))
    };
    let metadata = |name, values| page(target(name), values, &metadata_decodes);
    let ints = |values: &[u64]| PrimitiveArray::from_iter(values.iter().copied()).into_array();
    let mapping = if views {
        ListMapping::Views {
            offsets: metadata("s3://lists/offsets", ints(&[0, 1, 1])),
            sizes: metadata("s3://lists/sizes", ints(&[1, 0, 1])),
        }
    } else {
        ListMapping::Offsets(metadata("s3://lists/offsets", ints(&[0, 1, 1, 2])))
    };
    let metadata_count = mapping.columns().count() + 1;
    let plan = Arc::new(Plan::List {
        row_count: 3,
        dtype: DType::List(Arc::new(ID.clone()), Nullability::Nullable),
        mapping,
        validity: Some(metadata(
            "s3://lists/validity",
            BoolArray::from_iter([false, true, true]).into_array(),
        )),
        elements: Plan::from_partitions(
            ID.clone(),
            vec![
                page(unused, ints(&[99]), &element_decodes),
                page(required, ints(&[42]), &element_decodes),
            ],
        ),
    });
    let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
    let fused = delivery != Delivery::DemandOnly;
    let mode = if fused {
        AlwaysFuseSingleRtt
    } else {
        AlwaysLate
    };
    let scan = Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::RowOrdered)?
        .with_options(ScanOptions::new().with_late_materialization_mode(mode))
        .start();
    let mut worker = scan.worker();
    let fail_required = delivery == Delivery::RequiredFailure;
    let batches = host.drive_tasks(std::iter::once(async move {
        let ScanWorkerProgress::Compute(plan) = worker.step().expect("plan mapping") else {
            panic!("expected list dependency planning");
        };
        let dependencies = plan.execute();
        assert_eq!(metadata_decodes.load(Ordering::Relaxed), 0);
        assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
        worker
            .complete(dependencies)
            .expect("register list metadata");
        let ScanWorkerProgress::Blocked(waiter) = worker.step().expect("request mapping") else {
            panic!("expected list metadata reads");
        };
        let mut reads = Vec::new();
        let issued = match host {
            Host::Fixed => io.take_reads_for_session(worker.session_id(), 8, &mut reads),
            Host::Tokio => io.take_reads(8, &mut reads),
        };
        assert_eq!(issued, metadata_count + 2 * usize::from(fused));
        let ready = || {
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::from(vec![1])),
                None,
            ))
        };
        let mut held = None;
        let mut pending = None;
        // Deliver an optional failure before the mapping can identify survivors.
        reads.sort_by_key(|read| read.object != unused.object);
        for read in reads.drain(..) {
            if read.object == unused.object {
                assert!(fused);
                if delivery == Delivery::Failed {
                    io.complete(read.id, Err(Arc::new(vortex_err!("unused element"))));
                } else {
                    held = Some(read.id);
                }
            } else if read.object == required.object {
                pending = Some(read.id);
            } else {
                io.complete(read.id, ready());
            }
        }
        assert_eq!(pending.is_some(), fused);
        assert_eq!(held.is_some(), fused && delivery != Delivery::Failed);
        waiter.wait().await;

        let mut batches = Vec::new();
        let mut demanded = false;
        loop {
            match worker.step() {
                Ok(ScanWorkerProgress::Yield) => continue,
                Ok(ScanWorkerProgress::Compute(work)) => {
                    worker.complete(work.execute()).expect("publish");
                }
                Ok(ScanWorkerProgress::Batch(batch)) => batches.push(batch),
                Ok(ScanWorkerProgress::Blocked(waiter)) => {
                    assert!(!demanded, "unexpected dependency on unused elements");
                    demanded = true;
                    assert_eq!(metadata_decodes.load(Ordering::Relaxed), metadata_count);
                    assert_eq!(io.take_reads(8, &mut reads), usize::from(!fused));
                    let id = pending.take().unwrap_or_else(|| {
                        assert_eq!(reads[0].object, required.object);
                        reads[0].id
                    });
                    if fail_required {
                        io.complete(id, Err(Arc::new(vortex_err!("required element"))));
                    } else {
                        io.complete(id, ready());
                    }
                    waiter.wait().await;
                }
                Ok(ScanWorkerProgress::Done) => {
                    assert!(!fail_required);
                    break;
                }
                Err(error) => {
                    assert!(
                        fail_required && error.to_string().contains("required element"),
                        "{error}"
                    );
                    break;
                }
            }
        }
        assert!(demanded);
        assert_eq!(metadata_decodes.load(Ordering::Relaxed), metadata_count);
        assert_eq!(io.resource_snapshot().queued_logical_reads, 0);
        if let Some(id) = held {
            assert!(io.retire_if_unused(id), "unused elements still retained");
            io.complete(id, ready());
        }
        batches
    }));
    let io = scan.resource_snapshot().scheduler;
    assert_eq!(
        (
            io.queued_logical_reads,
            io.in_flight_reads,
            io.in_flight_bytes
        ),
        (0, 0, 0)
    );
    assert_eq!(
        element_decodes.load(Ordering::Relaxed),
        usize::from(!fail_required)
    );
    if fail_required {
        assert!(batches.is_empty());
        return Ok(());
    }
    let mut ctx = ExecutionCtx::new(scan.session().clone());
    assert_eq!(batches.len(), 1);
    let batch = &batches[0];
    assert_eq!(batch.len(), 3);
    assert!(!batch.is_valid(0, &mut ctx)?);
    assert!(batch.is_valid(1, &mut ctx)? && batch.is_valid(2, &mut ctx)?);
    let lists = batch.clone().execute::<ListViewArray>(&mut ctx)?;
    assert_eq!(lists.size_at(1, &mut ctx), 0);
    let values = lists
        .list_elements_at(2, &mut ctx)?
        .execute::<PrimitiveArray>(&mut ctx)?;
    assert_eq!(values.as_slice::<u64>(), &[42]);
    Ok(())
}

#[test]
fn list_metadata_limits_element_dependencies_on_both_hosts() -> VortexResult<()> {
    for host in [Host::Fixed, Host::Tokio] {
        for views in [false, true] {
            for delivery in [
                Delivery::DemandOnly,
                Delivery::Held,
                Delivery::Failed,
                Delivery::RequiredFailure,
            ] {
                trial(host, views, delivery)?;
            }
        }
    }
    Ok(())
}

#[derive(Debug)]
struct ListColumns {
    dtype: DType,
    fields: [Arc<Plan>; 3],
}

impl FieldSource for ListColumns {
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

#[test]
fn resident_mappings_choose_elements_before_a_sibling_size_arrives() -> VortexResult<()> {
    for mode in [AlwaysLate, AlwaysFuseSingleRtt] {
        let io = Arc::new(IoScheduler::new(IoLimits::default(), None));
        let target = |name| {
            let object = io.register(ObjectSpec::object_storage(name, Some(1)));
            ReadTarget::new(object, ByteRead::range(0, 1))
        };
        let unused = target("s3://mixed/unused");
        let required = target("s3://mixed/required");
        let size = target("s3://mixed/size");
        let deferred = target("s3://mixed/deferred");
        let constant = |value: u64| ConstantLeaf::new(Scalar::from(value), 1).into_plan();
        let page = |target| Arc::new(Plan::Leaf(Arc::new(DataPage(target))));
        let dtype = DType::List(Arc::new(ID.clone()), Nullability::NonNullable);
        let list = |sizes, elements| {
            Arc::new(Plan::List {
                row_count: 1,
                dtype: dtype.clone(),
                mapping: ListMapping::Views {
                    offsets: constant(0),
                    sizes,
                },
                validity: None,
                elements: page(elements),
            })
        };
        let plan = Arc::new(Plan::Struct {
            row_count: 1,
            fields: Arc::new(ListColumns {
                dtype: DType::Struct(
                    StructFields::new(
                        FieldNames::from(["empty", "ready", "pending"]),
                        vec![dtype.clone(); 3],
                    ),
                    Nullability::NonNullable,
                ),
                fields: [
                    list(constant(0), unused),
                    list(constant(1), required),
                    list(page(size), deferred),
                ],
            }),
        });
        let request = ScanRequest::new(None, scandal::plan::Emit::project_all(plan.dtype()));
        let scan =
            Scan::builder_with_scheduler(plan, request, Arc::clone(&io), ScanOrder::RowOrdered)?
                .with_options(ScanOptions::new().with_late_materialization_mode(mode))
                .start();
        let mut worker = scan.worker();
        let mut waves = 0;
        let mut rows = 0;
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => worker.complete(work.execute())?,
                ScanWorkerProgress::Blocked(_) => {
                    let mut reads = Vec::new();
                    io.take_reads(8, &mut reads);
                    let mut expected = match (waves, mode) {
                        (0, AlwaysLate) => vec![size.object, required.object],
                        (0, AlwaysFuseSingleRtt) => {
                            vec![size.object, required.object, deferred.object]
                        }
                        (1, AlwaysLate) => vec![deferred.object],
                        _ => panic!("unexpected list read wave {waves}"),
                    };
                    for read in reads {
                        assert!(expected.contains(&read.object), "unexpected {read:?}");
                        expected.retain(|&object| object != read.object);
                        io.complete(
                            read.id,
                            Ok(PhysicalReadResult::new(
                                BufferHandle::new_host(ByteBuffer::from(vec![1])),
                                None,
                            )),
                        );
                    }
                    assert!(expected.is_empty(), "missing reads {expected:?}");
                    waves += 1;
                }
                ScanWorkerProgress::Batch(batch) => rows += batch.len(),
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Done => break,
            }
        }
        assert_eq!(rows, 1);
        assert_eq!(waves, if mode == AlwaysLate { 2 } else { 1 });
    }
    Ok(())
}
