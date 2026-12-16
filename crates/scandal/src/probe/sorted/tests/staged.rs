//! Deferred list coordinates must select the same payload positions for
//! row addresses, key hits, semi joins and anti joins.
use std::sync::Arc;
use std::task::Poll;
use std::thread::{self, ThreadId};

use futures::future::{BoxFuture, poll_fn};
use vortex_array::arrays::listview::ListViewArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{ListViewArray, PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::ByteBuffer;
use vortex_error::{VortexResult, vortex_err};

use crate::io::{
    ByteRead, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler, ObjectId, ObjectIdentity,
    ObjectSpec, PhysicalReadResult, ReadHint, ReadTarget,
};
use crate::kernel::SortOrder;
use crate::operator::{ComputeResult, ComputeWork};
use crate::plan::{
    AsyncLeafNode, ColumnSelection, DecodeContext, FieldMask, FieldOrdinal, FieldSource, IoContext,
    LeafNode, ListMapping, Plan, ReadBuffers, RowSet,
};
use crate::probe::{
    KeySchema, MatchMode, RandomProbe, RandomProbeProgress, RandomProbeState, RandomProbeWave,
    SortedProbe, SortedProbeOrderMode, SortedProbeProgress,
};
use crate::scan::worker::WORKER_SESSION;
use crate::sync::Waiter;

use super::partitions::{DTYPE, leaf};
use super::{SortedLeaf, TwoColTable};

#[derive(Debug)]
struct Offsets(ReadTarget);

impl AsyncLeafNode for Offsets {
    fn row_count(&self) -> u64 {
        4
    }
    fn dtype(&self) -> &DType {
        &DType::Primitive(PType::U64, Nullability::NonNullable)
    }
    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        _: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        Box::pin(async move {
            assert_eq!(rows.to_runs_vec(), RowSet::from_range(1..3).to_runs_vec());
            let buffers = io.fetch([self.0]).await?;
            let target = self.0;
            io.compute(move |_| {
                let start = u64::from(buffers.get(&target).expect("offset page").as_host()[0]) * 4;
                Ok(PrimitiveArray::from_iter([start, start + 2]).into_array())
            })
            .await
        })
    }
}

#[derive(Debug)]
struct Elements(ReadTarget, ThreadId);

impl LeafNode for Elements {
    fn row_count(&self) -> u64 {
        10
    }
    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
        assert_ne!(
            thread::current().id(),
            self.1,
            "element planning ran on the driver"
        );
        assert_eq!(rows.to_runs_vec(), RowSet::from_range(4..6).to_runs_vec());
        out.push(IoRequest::new(
            self.0,
            IoIntent::Fetch(FetchPriority::Normal),
        ));
    }
    fn decode(
        &self,
        rows: &RowSet,
        bufs: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        assert!(bufs.get(&self.0).is_some());
        Ok(
            PrimitiveArray::from_iter(rows.to_runs_vec().into_iter().flatten().map(|i| i as i64))
                .into_array(),
        )
    }
}

#[derive(Debug)]
struct OffloadedFields(TwoColTable, ThreadId);

impl FieldSource for OffloadedFields {
    fn dtype(&self) -> &DType {
        self.0.dtype()
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        assert_ne!(
            thread::current().id(),
            self.1,
            "field planning ran on the driver"
        );
        self.0.field_plans(masks)
    }
}

fn offload(work: ComputeWork) -> ComputeResult {
    thread::spawn(move || work.execute())
        .join()
        .unwrap_or_else(|e| std::panic::resume_unwind(e))
}

fn layout(io: &IoScheduler) -> Arc<Plan> {
    let obj = io.register(ObjectSpec::new(
        ObjectIdentity::named("lists"),
        1,
        None,
        Some(2),
    ));
    let at = |offset| ReadTarget::new(obj, ByteRead::range(offset, 1));
    let payload = Arc::new(Plan::List {
        row_count: 3,
        dtype: DType::List(Arc::new(DTYPE.clone()), Nullability::NonNullable),
        mapping: ListMapping::Offsets(Arc::new(Plan::AsyncLeaf(Arc::new(Offsets(at(0)))))),
        elements: Arc::new(Plan::Leaf(Arc::new(Elements(
            at(1),
            thread::current().id(),
        )))),
        validity: None,
    });
    Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(OffloadedFields(
            TwoColTable {
                dtype: DType::Struct(
                    StructFields::new(
                        FieldNames::from(["id", "items"]),
                        vec![DTYPE.clone(), payload.dtype().clone()],
                    ),
                    Nullability::NonNullable,
                ),
                key: leaf(&[10, 20, 30]),
                payload,
            },
            thread::current().id(),
        )),
    })
}

fn complete(io: &IoScheduler, waiter: &Waiter, offset: u64) {
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(8, &mut reads), 1);
    assert_eq!(reads[0].read, ByteRead::range(offset, 1));
    io.complete(
        reads[0].id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(1, 1)),
            None,
        )),
    );
    assert!(waiter.has_advanced());
}

fn verify(batch: ArrayRef, expected_rows: usize) -> VortexResult<()> {
    let mut ctx = ExecutionCtx::new(WORKER_SESSION.clone());
    let st = batch.execute::<StructArray>(&mut ctx)?;
    assert_eq!(st.len(), expected_rows);
    let lists = st
        .unmasked_field_by_name("items")?
        .clone()
        .execute::<ListViewArray>(&mut ctx)?;
    for i in 0..expected_rows {
        let values = lists
            .list_elements_at(i, &mut ctx)?
            .execute::<PrimitiveArray>(&mut ctx)?;
        assert_eq!(values.as_slice::<i64>(), [4, 5]);
    }
    Ok(())
}

#[test]
fn point_wave_resumes_mapping_before_fetching_only_selected_elements() -> VortexResult<()> {
    for wave in [
        RandomProbeWave::from_global_row_ids([1, 1]),
        RandomProbeWave::from_scalar_keys([20_i64, 20]),
    ] {
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let mut probe = RandomProbe::builder(
            layout(&io),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            io.clone(),
        )
        .with_key_schema(KeySchema::single(FieldOrdinal(0)))
        .start()?;
        probe.push_input(wave)?;
        probe.finish_input();
        let offsets = loop {
            match probe.step()? {
                RandomProbeProgress::Compute(work) => {
                    probe.complete(offload(work))?;
                }
                RandomProbeProgress::Blocked(offsets) => break offsets,
                other => panic!("expected offset page, got {other:?}"),
            }
        };
        complete(&io, &offsets, 0);
        // The terminal reader suspends on host compute before list resolution.
        let RandomProbeProgress::Compute(decode) = probe.step()? else {
            panic!("expected async leaf decode")
        };
        let result = offload(decode);
        let RandomProbeProgress::Blocked(waiter) = probe.step()? else {
            panic!("decode has not been accepted")
        };
        assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
        probe.complete(result)?;
        assert!(waiter.has_advanced());
        let RandomProbeProgress::Compute(resolve) = probe.step()? else {
            panic!("expected list resolution after async leaf decode")
        };
        probe.complete(offload(resolve))?;
        let RandomProbeProgress::Blocked(elements) = probe.step()? else {
            panic!("expected selected elements")
        };
        complete(&io, &elements, 1);
        let RandomProbeProgress::Compute(work) = probe.step()? else {
            panic!("expected point decode")
        };
        probe.complete(offload(work))?;
        let RandomProbeProgress::Batch(batch) = probe.step()? else {
            panic!("expected payload")
        };
        assert_eq!(batch.request_indices, [0, 1]);
        assert_eq!(probe.stats().io_targets_fetched, 2);
        verify(batch.batch, 2)?;
    }
    Ok(())
}

#[test]
fn semi_and_anti_probe_stage_only_surviving_list_positions() -> VortexResult<()> {
    for (mode, keys) in [
        (MatchMode::Include, vec![20_i64]),
        (MatchMode::Exclude, vec![10, 30]),
    ] {
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let mut probe = SortedProbe::builder(
            layout(&io),
            FieldOrdinal(0),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
            SortOrder::ascending_sql(),
            SortedProbeOrderMode::Unordered,
            io.clone(),
        )
        .with_match_mode(mode)
        .start()?;
        probe.push_input(&keys)?;
        probe.finish_input();
        let mut next = || loop {
            match probe.step()? {
                SortedProbeProgress::Compute(work) => {
                    probe.complete(offload(work))?;
                }
                other => return VortexResult::Ok(other),
            }
        };
        for offset in 0..2 {
            let SortedProbeProgress::Blocked(waiter) = next()? else {
                panic!("expected blocked stage {offset}")
            };
            complete(&io, &waiter, offset);
        }
        let SortedProbeProgress::Batch(batch) = next()? else {
            panic!("expected payload")
        };
        assert_eq!(probe.stats().payload_io_requests, 2);
        verify(batch, 1)?;
    }
    Ok(())
}

#[derive(Debug)]
struct AsyncLeafFailure {
    yield_once: bool,
}

impl AsyncLeafNode for AsyncLeafFailure {
    fn row_count(&self) -> u64 {
        1
    }
    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn execute<'a>(
        &'a self,
        _: &'a RowSet,
        _: &'a [FieldMask],
        _: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        let mut pending = self.yield_once;
        Box::pin(poll_fn(move |cx| {
            if pending {
                pending = false;
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Err(vortex_err!("async leaf failure")))
        }))
    }
}

#[test]
fn async_leaf_wake_and_error_do_not_wait_for_ordinary_reads() -> VortexResult<()> {
    for yield_once in [false, true] {
        let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let obj = io.register(ObjectSpec::new(
            ObjectIdentity::named("flat"),
            1,
            None,
            Some(64),
        ));
        let plan = one_row(
            Arc::new(Plan::Leaf(Arc::new(SortedLeaf::with_io(
                DTYPE.clone(),
                vec![10],
                obj,
                0,
            )))),
            Arc::new(Plan::AsyncLeaf(Arc::new(AsyncLeafFailure { yield_once }))),
        );
        let mut probe = RandomProbe::open(plan, ColumnSelection::all(), io.clone())?;
        probe.push_input(RandomProbeWave::from_global_row_ids([0]))?;
        probe.finish_input();
        if yield_once {
            let RandomProbeProgress::Blocked(waiter) = probe.step_inline()? else {
                panic!("expected async leaf yield")
            };
            assert!(waiter.has_advanced());
        }
        let Err(err) = probe.step_inline() else {
            panic!("expected async leaf failure")
        };
        assert!(err.to_string().contains("async leaf failure"));
        assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
        drop(probe);
    }
    Ok(())
}

impl LeafNode for Offsets {
    fn row_count(&self) -> u64 {
        4
    }
    fn dtype(&self) -> &DType {
        &DType::Primitive(PType::U64, Nullability::NonNullable)
    }
    fn reads(&self, _: &RowSet, out: &mut Vec<IoRequest>) {
        // A passive announcement cannot replace the mapping fetch during deduplication.
        out.push(IoRequest::new(self.0, IoIntent::Hint(ReadHint::Announce)));
        out.push(IoRequest::new(
            self.0,
            IoIntent::Fetch(FetchPriority::Normal),
        ));
        for intent in [
            IoIntent::Hint(ReadHint::Announce),
            IoIntent::Hint(ReadHint::Prefetch),
        ] {
            out.push(IoRequest::new(
                ReadTarget::new(self.0.object, ByteRead::range(2, 1)),
                intent,
            ));
        }
    }
    fn decode(
        &self,
        _: &RowSet,
        bufs: &ReadBuffers,
        _: &mut DecodeContext<'_>,
    ) -> VortexResult<ArrayRef> {
        assert!(bufs.get(&self.0).is_some());
        Ok(PrimitiveArray::from_iter([4_u64, 6]).into_array())
    }
}

#[derive(Debug)]
struct DelayedSibling(ReadTarget);

impl AsyncLeafNode for DelayedSibling {
    fn row_count(&self) -> u64 {
        3
    }
    fn dtype(&self) -> &DType {
        &DTYPE
    }
    fn execute<'a>(
        &'a self,
        _: &'a RowSet,
        _: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        Box::pin(async move {
            io.fetch([self.0]).await?;
            Ok(PrimitiveArray::from_iter([20_i64]).into_array())
        })
    }
}

#[test]
fn list_elements_can_start_before_sibling_payload_and_without_hints() -> VortexResult<()> {
    for async_leaf in [false, true] {
        elements_before_sibling(async_leaf)?;
    }
    Ok(())
}

fn elements_before_sibling(async_leaf: bool) -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let obj = io.register(ObjectSpec::new(
        ObjectIdentity::named("metadata"),
        1,
        None,
        Some(3),
    ));
    let slow = io.register(ObjectSpec::new(
        ObjectIdentity::named("slow"),
        1,
        None,
        Some(64),
    ));
    let at = |offset| ReadTarget::new(obj, ByteRead::range(offset, 1));
    let payload = Arc::new(Plan::List {
        row_count: 3,
        dtype: DType::List(Arc::new(DTYPE.clone()), Nullability::NonNullable),
        mapping: ListMapping::Offsets(Arc::new(Plan::Leaf(Arc::new(Offsets(at(0)))))),
        elements: Arc::new(Plan::Leaf(Arc::new(Elements(
            at(1),
            thread::current().id(),
        )))),
        validity: None,
    });
    let plan = Arc::new(Plan::Struct {
        row_count: 3,
        fields: Arc::new(TwoColTable {
            dtype: DType::Struct(
                StructFields::new(
                    FieldNames::from(["id", "items"]),
                    vec![DTYPE.clone(), payload.dtype().clone()],
                ),
                Nullability::NonNullable,
            ),
            key: if async_leaf {
                Arc::new(Plan::AsyncLeaf(Arc::new(DelayedSibling(ReadTarget::new(
                    slow,
                    ByteRead::range(0, 64),
                )))))
            } else {
                Arc::new(Plan::Leaf(Arc::new(SortedLeaf::with_io(
                    DTYPE.clone(),
                    vec![10, 20, 30],
                    slow,
                    0,
                ))))
            },
            payload,
        }),
    });
    let mut probe = RandomProbe::open(plan, ColumnSelection::all(), io.clone())?;
    probe.push_input(RandomProbeWave::from_global_row_ids([1]))?;
    let RandomProbeProgress::Blocked(wait) = probe.step_inline()? else {
        panic!("expected offsets and sibling")
    };
    let mut reads = Vec::new();
    assert_eq!(io.take_reads(4, &mut reads), 2);
    let metadata = reads
        .iter()
        .find(|r| r.read == ByteRead::range(0, 1))
        .expect("metadata");
    let other = reads
        .iter()
        .find(|r| r.read == ByteRead::range(0, 64))
        .expect("sibling");
    io.complete(
        metadata.id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(1, 1)),
            None,
        )),
    );
    assert!(wait.has_advanced());
    // The offset job plans the selected elements while the sibling stays
    // pending on the issuer. Only acceptance can publish the new reads.
    let RandomProbeProgress::Compute(work) = probe.step()? else {
        panic!("expected offset resolution")
    };
    let result = offload(work);
    let RandomProbeProgress::Blocked(pending) = probe.step()? else {
        panic!("waiting for offset job")
    };
    assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
    probe.complete(result)?;
    assert!(pending.has_advanced());
    let RandomProbeProgress::Blocked(elements) = probe.step()? else {
        panic!("expected elements")
    };
    complete(&io, &elements, 1);
    let RandomProbeProgress::Blocked(sibling) = probe.step_inline()? else {
        panic!("expected sibling")
    };
    io.complete(
        other.id,
        Ok(PhysicalReadResult::new(
            BufferHandle::new_host(ByteBuffer::full(1, 64)),
            None,
        )),
    );
    assert!(sibling.has_advanced());
    let RandomProbeProgress::Batch(batch) = probe.step_inline()? else {
        panic!("expected row")
    };
    verify(batch.batch, 1)
}

fn one_row(key: Arc<Plan>, payload: Arc<Plan>) -> Arc<Plan> {
    Arc::new(Plan::Struct {
        row_count: 1,
        fields: Arc::new(TwoColTable {
            dtype: DType::Struct(
                StructFields::new(
                    FieldNames::from(["id", "item"]),
                    vec![DTYPE.clone(), DTYPE.clone()],
                ),
                Nullability::NonNullable,
            ),
            key,
            payload,
        }),
    })
}

#[test]
fn anti_probe_does_not_emit_unverified_rows_after_key_failure() -> VortexResult<()> {
    let key = Arc::new(Plan::AsyncLeaf(Arc::new(AsyncLeafFailure {
        yield_once: false,
    })));
    let mut probe = SortedProbe::builder(
        one_row(key, leaf(&[42])),
        FieldOrdinal(0),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        SortOrder::ascending_sql(),
        SortedProbeOrderMode::Unordered,
        Arc::new(IoScheduler::new(IoLimits::unlimited(), None)),
    )
    .with_match_mode(MatchMode::Exclude)
    .start()?;
    probe.push_input(&[10_i64])?;
    probe.finish_input();
    let Err(err) = probe.step_inline() else {
        panic!("expected async leaf key failure")
    };
    assert!(err.to_string().contains("async leaf failure"));
    assert!(matches!(probe.step_inline()?, SortedProbeProgress::Done));
    Ok(())
}

#[test]
fn point_read_error_releases_pending_sibling_before_drop() -> VortexResult<()> {
    let io = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
    let valid = io.register(ObjectSpec::new(
        ObjectIdentity::named("flat"),
        1,
        None,
        Some(64),
    ));
    let flat = |obj| {
        Arc::new(Plan::Leaf(Arc::new(SortedLeaf::with_io(
            DTYPE.clone(),
            vec![10],
            obj,
            0,
        ))))
    };
    let plan = one_row(flat(valid), flat(ObjectId(999)));
    let mut probe = RandomProbe::open(plan, ColumnSelection::all(), io.clone())?;
    probe.push_input(RandomProbeWave::from_global_row_ids([0]))?;
    probe.finish_input();
    assert!(probe.step_inline().is_err());
    assert_eq!(probe.state(), RandomProbeState::Failed);
    assert!(probe.step().is_err());
    assert!(
        probe
            .push_input(RandomProbeWave::from_global_row_ids([0]))
            .is_err()
    );
    assert_eq!(io.take_reads(1, &mut Vec::new()), 0);
    drop(probe);
    Ok(())
}
