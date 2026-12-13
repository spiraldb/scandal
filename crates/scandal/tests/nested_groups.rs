// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#![allow(
    clippy::tests_outside_test_module,
    clippy::unwrap_used,
    clippy::cast_possible_truncation
)]

//! Focused tests for:
//! 1. Nested early payload filtering (`NestedNode::eval_filter`).
//! 2. Parallel `LeaseNested` execution across multiple uncached nested fields.
//! 3. Colocated field groups (`FieldTable::field_groups`).
//! 4. `FieldTable` metadata hints (`object_ids` / `seek_granularity`) avoiding unprojected probes.
//! 5. Configurable `ScanOptions::max_concurrent_lazy_scouts`.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use futures::future::BoxFuture;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{Buffer, ByteBuffer};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use scandal::compile::Blueprint;
use scandal::format::ScanSpec;
use scandal::io::{
    ByteRead, IoLimits, IoRequest, IoScheduler, ObjectId, ObjectSpec, Priority, ReadBatch,
    ReadBatchBuilder, ReadBatchStep, ReadResult, ReadTarget,
};
use scandal::plan::{
    BoundExpression, ColMask, EvalCx, FieldGroup, FieldId, FieldMask, FieldMaskOps, FieldTable,
    IoCx, LazyLayout, LazyNode, LeafNode, NestedNode, Plan, ReadBuffers, RowSet, SeekGranularity,
    and_collect, col, gt, lit, not_eq,
};
use scandal::scan::{OrderMode, Progress, Scan, ScanOptions};
use scandal::split::WindowedPlan;

fn row_indices(rows: &RowSet) -> impl Iterator<Item = u64> + '_ {
    rows.to_runs_vec().into_iter().flatten()
}

async fn await_batch(batch: ReadBatch) -> VortexResult<()> {
    let _ = std::future::poll_fn(|cx| match batch.poll() {
        ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
        ReadBatchStep::Blocked(waiter) => {
            if waiter.register(cx.waker().clone()) {
                match batch.poll() {
                    ReadBatchStep::Ready(res) => std::task::Poll::Ready(res),
                    ReadBatchStep::Blocked(_) => std::task::Poll::Pending,
                }
            } else {
                std::task::Poll::Pending
            }
        }
    })
    .await?;
    Ok(())
}

fn drive_scan_sync(
    scan: &Scan,
    scheduler: &Arc<IoScheduler>,
    backing_bytes: &[u8],
) -> VortexResult<(Vec<ArrayRef>, usize, Vec<usize>)> {
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    let mut rtt_waves = 0usize;
    let mut reads_per_wave = Vec::new();
    let mut reqs = Vec::new();
    loop {
        match worker.step()? {
            Progress::Batch(b) => batches.push(b),
            Progress::Yield => {}
            Progress::Blocked(_) => {
                reqs.clear();
                scheduler.take_reads(usize::MAX, &mut reqs);
                assert!(
                    !reqs.is_empty(),
                    "worker returned Blocked with no queued reads"
                );
                rtt_waves += 1;
                reads_per_wave.push(reqs.len());
                for pr in reqs.drain(..) {
                    let slice = match pr.read {
                        ByteRead::Range { offset, len, .. } => {
                            let start = usize::try_from(offset).unwrap();
                            let end = start + usize::try_from(len).unwrap();
                            backing_bytes.get(start..end).unwrap_or(&[])
                        }
                        ByteRead::Suffix { len } => {
                            let n = usize::try_from(len).unwrap().min(backing_bytes.len());
                            &backing_bytes[backing_bytes.len() - n..]
                        }
                    };
                    let buf = ByteBuffer::copy_from(slice);
                    scheduler.complete(
                        pr.id,
                        Ok(ReadResult::new(BufferHandle::new_host(buf), None)),
                    );
                }
            }
            Progress::Done => break,
        }
    }
    Ok((batches, rtt_waves, reads_per_wave))
}

#[derive(Debug)]
struct CountingLeaf {
    values: Vec<i32>,
    dtype: DType,
    decode_calls: Arc<AtomicUsize>,
    decoded_rows: Arc<AtomicUsize>,
}

impl LeafNode for CountingLeaf {
    fn row_count(&self) -> u64 {
        self.values.len() as u64
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decode_calls.fetch_add(1, Ordering::Relaxed);
        self.decoded_rows
            .fetch_add(usize::try_from(rows.len()).unwrap_or(0), Ordering::Relaxed);
        let out: Vec<i32> = row_indices(rows)
            .map(|r| self.values[usize::try_from(r).unwrap()])
            .collect();
        Ok(PrimitiveArray::new(Buffer::from(out), Validity::NonNullable).into_array())
    }
}

#[derive(Debug)]
struct FilterableNestedNode {
    values: Vec<i32>,
    dtype: DType,
    threshold: Option<i32>,
    eval_filter_calls: Arc<AtomicUsize>,
    execute_calls: Arc<AtomicUsize>,
}

impl NestedNode for FilterableNestedNode {
    fn row_count(&self) -> u64 {
        self.values.len() as u64
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute(
        &self,
        rows: &RowSet,
        _masks: &[FieldMask],
        _io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        self.execute_calls.fetch_add(1, Ordering::Relaxed);
        let out: Vec<i32> = row_indices(rows)
            .map(|r| self.values[usize::try_from(r).unwrap()])
            .collect();
        Box::pin(async move {
            Ok(PrimitiveArray::new(Buffer::from(out), Validity::NonNullable).into_array())
        })
    }

    fn eval_filter<'a>(
        &'a self,
        rows: &'a RowSet,
        _predicate: &'a BoundExpression,
        _io: &'a mut IoCx<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<RowSet>>> {
        self.eval_filter_calls.fetch_add(1, Ordering::Relaxed);
        let threshold = self.threshold?;
        let matched: Vec<Range<u64>> = row_indices(rows)
            .filter(|&r| self.values[usize::try_from(r).unwrap()] > threshold)
            .map(|r| r..(r + 1))
            .collect();
        Some(Box::pin(async move { Ok(RowSet::from_ranges(matched)) }))
    }
}

#[derive(Debug)]
struct SimpleFieldTable {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
}

impl FieldTable for SimpleFieldTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
        Ok(indices
            .into_iter()
            .map(|i| (i, Arc::clone(&self.cols[i])))
            .collect())
    }
}

#[test]
fn nested_early_filter_avoids_decoding_sibling_columns_for_rejected_rows() -> VortexResult<()> {
    check_nested_filter(Some(94))
}

#[test]
fn long_unsupported_nested_conjunction_stays_in_the_residual() -> VortexResult<()> {
    check_nested_filter(None)
}

fn check_nested_filter(threshold: Option<i32>) -> VortexResult<()> {
    let n = 100usize;
    let a_vals: Vec<i32> = (0..n as i32).collect();
    let b_vals: Vec<i32> = (0..n as i32).map(|v| v * 10).collect();

    let eval_filter_calls = Arc::new(AtomicUsize::new(0));
    let execute_calls = Arc::new(AtomicUsize::new(0));
    let b_decode_calls = Arc::new(AtomicUsize::new(0));
    let b_decoded_rows = Arc::new(AtomicUsize::new(0));

    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let nested_a = Arc::new(Plan::Nested(Arc::new(FilterableNestedNode {
        values: a_vals,
        dtype: i32_dt.clone(),
        threshold,
        eval_filter_calls: Arc::clone(&eval_filter_calls),
        execute_calls: Arc::clone(&execute_calls),
    })));
    let leaf_b = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        values: b_vals,
        dtype: i32_dt.clone(),
        decode_calls: Arc::clone(&b_decode_calls),
        decoded_rows: Arc::clone(&b_decoded_rows),
    })));

    let struct_dt = DType::Struct(
        StructFields::new(FieldNames::from(["a", "b"]), vec![i32_dt.clone(), i32_dt]),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: n as u64,
        fields: Arc::new(SimpleFieldTable {
            dtype: struct_dt.clone(),
            cols: vec![nested_a, leaf_b],
        }),
    });

    // Use distinct exclusions so interval fusion cannot collapse the long conjunction.
    let (predicate, expected_calls) = match threshold {
        Some(value) => (gt(col("a"), lit(value)), 1),
        None => (
            and_collect((0..95i32).map(|value| not_eq(col("a"), lit(value)))).unwrap(),
            95,
        ),
    };
    let pred = predicate.bind(&struct_dt)?;
    let bp = Arc::new(Blueprint::compile(
        &struct_dt,
        Some(pred),
        ColMask::from_indices(vec![FieldId(1)]),
    )?);
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let scan = Scan::open_with_scheduler(
        plan,
        ScanSpec::new(bp),
        Arc::clone(&sched),
        OrderMode::RowOrdered,
    )?;
    let (batches, _, _) = drive_scan_sync(&scan, &sched, &[])?;

    assert_eq!(eval_filter_calls.load(Ordering::Relaxed), expected_calls);
    if threshold.is_some() {
        assert_eq!(execute_calls.load(Ordering::Relaxed), 0);
        assert_eq!(b_decoded_rows.load(Ordering::Relaxed), 5);
    } else {
        assert_eq!(execute_calls.load(Ordering::Relaxed), 1);
    }
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, 5);
    Ok(())
}

#[derive(Debug)]
struct AsyncIoNestedNode {
    row_count: u64,
    dtype: DType,
    object: ObjectId,
    byte_range: Range<u64>,
    fill_value: i32,
}

impl NestedNode for AsyncIoNestedNode {
    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute(
        &self,
        rows: &RowSet,
        _masks: &[FieldMask],
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<ArrayRef>> {
        let len = usize::try_from(rows.len()).unwrap();
        let target = ReadTarget::new(
            self.object,
            ByteRead::range(
                self.byte_range.start,
                u32::try_from(self.byte_range.end - self.byte_range.start).unwrap(),
            ),
        );
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        let batch = io.session_mut().submit_batch(builder, Priority::Demand);
        io.flush();
        let fill = self.fill_value;
        Box::pin(async move {
            await_batch(batch).await?;
            Ok(
                PrimitiveArray::new(Buffer::from(vec![fill; len]), Validity::NonNullable)
                    .into_array(),
            )
        })
    }
}

#[test]
fn lease_nested_overlaps_io_across_multiple_nested_fields() -> VortexResult<()> {
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let obj0 = sched.register(ObjectSpec::object_storage("test://nested-0", Some(4096)));
    let obj1 = sched.register(ObjectSpec::object_storage("test://nested-1", Some(4096)));
    let obj2 = sched.register(ObjectSpec::object_storage("test://nested-2", Some(4096)));

    // Three independent nested fields on distinct objects so they don't coalesce into 1 GET.
    let n0 = Arc::new(Plan::Nested(Arc::new(AsyncIoNestedNode {
        row_count: 8,
        dtype: i32_dt.clone(),
        object: obj0,
        byte_range: 0..8,
        fill_value: 1,
    })));
    let n1 = Arc::new(Plan::Nested(Arc::new(AsyncIoNestedNode {
        row_count: 8,
        dtype: i32_dt.clone(),
        object: obj1,
        byte_range: 1024..1032,
        fill_value: 2,
    })));
    let n2 = Arc::new(Plan::Nested(Arc::new(AsyncIoNestedNode {
        row_count: 8,
        dtype: i32_dt.clone(),
        object: obj2,
        byte_range: 2048..2056,
        fill_value: 3,
    })));

    let struct_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["n0", "n1", "n2"]),
            vec![i32_dt.clone(), i32_dt.clone(), i32_dt],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: 8,
        fields: Arc::new(SimpleFieldTable {
            dtype: struct_dt.clone(),
            cols: vec![n0, n1, n2],
        }),
    });

    let bp = Arc::new(Blueprint::compile(&struct_dt, None, ColMask::all())?);
    let scan = Scan::open_with_scheduler(
        plan,
        ScanSpec::new(bp),
        Arc::clone(&sched),
        OrderMode::RowOrdered,
    )?;
    let backing = vec![0u8; 4096];
    let (batches, rtt_waves, reads_per_wave) = drive_scan_sync(&scan, &sched, &backing)?;

    assert_eq!(
        rtt_waves, 1,
        "all 3 independent NestedNodes must overlap their I/O in 1 RTT wave, got {rtt_waves} waves ({reads_per_wave:?})"
    );
    assert_eq!(reads_per_wave, vec![3]);
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, 8);
    Ok(())
}

#[derive(Debug)]
struct PackedGroupLeaf {
    a_vals: Vec<i32>,
    b_vals: Vec<i32>,
    dtype: DType,
    decoded_names: FieldNames,
    decode_calls: Arc<AtomicUsize>,
}

impl LeafNode for PackedGroupLeaf {
    fn row_count(&self) -> u64 {
        self.a_vals.len() as u64
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn reads(&self, _rows: &RowSet, _out: &mut Vec<IoRequest>) {}

    fn decode(
        &self,
        rows: &RowSet,
        _bufs: &ReadBuffers,
        _cx: &mut EvalCx<'_>,
    ) -> VortexResult<ArrayRef> {
        self.decode_calls.fetch_add(1, Ordering::Relaxed);
        let a: Vec<i32> = row_indices(rows)
            .map(|r| self.a_vals[usize::try_from(r).unwrap()])
            .collect();
        let b: Vec<i32> = row_indices(rows)
            .map(|r| self.b_vals[usize::try_from(r).unwrap()])
            .collect();
        let len = a.len();
        let sa = StructArray::try_new(
            self.decoded_names.clone(),
            vec![
                PrimitiveArray::new(Buffer::from(a), Validity::NonNullable).into_array(),
                PrimitiveArray::new(Buffer::from(b), Validity::NonNullable).into_array(),
            ],
            len,
            Validity::NonNullable,
        )?;
        Ok(sa.into_array())
    }
}

#[derive(Debug)]
struct GroupedFieldTable {
    dtype: DType,
    group_plan: Arc<dyn LeafNode>,
    col_c: Arc<Plan>,
}

impl FieldTable for GroupedFieldTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
        let mut out = Vec::new();
        for idx in indices {
            if idx == 2 {
                out.push((2, Arc::clone(&self.col_c)));
            }
        }
        Ok(out)
    }

    fn field_groups(&self, masks: &[FieldMask]) -> VortexResult<Vec<FieldGroup>> {
        let indices = FieldMaskOps::resolve_struct_indices(&self.dtype, masks);
        if indices.contains(&0) && indices.contains(&1) {
            Ok(vec![FieldGroup {
                field_indices: vec![0, 1],
                leaf: Arc::clone(&self.group_plan),
            }])
        } else {
            Ok(Vec::new())
        }
    }
}

fn scan_packed_group(
    declared_names: FieldNames,
    decoded_names: FieldNames,
    group_decode_calls: &Arc<AtomicUsize>,
    c_decode_calls: &Arc<AtomicUsize>,
) -> VortexResult<Vec<ArrayRef>> {
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let group_dt = DType::Struct(
        StructFields::new(declared_names, vec![i32_dt.clone(), i32_dt.clone()]),
        Nullability::NonNullable,
    );
    let table_dt = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b", "c"]),
            vec![i32_dt.clone(), i32_dt.clone(), i32_dt.clone()],
        ),
        Nullability::NonNullable,
    );

    let group_plan = Arc::new(PackedGroupLeaf {
        a_vals: vec![1, 2, 3, 4],
        b_vals: vec![10, 20, 30, 40],
        dtype: group_dt,
        decoded_names,
        decode_calls: Arc::clone(group_decode_calls),
    });
    let col_c = Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
        values: vec![100, 200, 300, 400],
        dtype: i32_dt,
        decode_calls: Arc::clone(c_decode_calls),
        decoded_rows: Arc::new(AtomicUsize::new(0)),
    })));

    let plan = Arc::new(Plan::Struct {
        row_count: 4,
        fields: Arc::new(GroupedFieldTable {
            dtype: table_dt.clone(),
            group_plan,
            col_c,
        }),
    });

    let bp = Arc::new(Blueprint::compile(&table_dt, None, ColMask::all())?);
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let scan = Scan::open_with_scheduler(
        plan,
        ScanSpec::new(bp),
        Arc::clone(&sched),
        OrderMode::RowOrdered,
    )?;
    let (batches, _, _) = drive_scan_sync(&scan, &sched, &[])?;
    Ok(batches)
}

#[test]
fn field_group_rejects_swapped_same_type_columns() {
    let group_calls = Arc::new(AtomicUsize::new(0));
    let c_calls = Arc::new(AtomicUsize::new(0));
    let ordered = FieldNames::from(["a", "b"]);
    let swapped = FieldNames::from(["b", "a"]);

    let error =
        scan_packed_group(swapped.clone(), swapped.clone(), &group_calls, &c_calls).unwrap_err();
    assert!(error.to_string().contains("FieldGroup column"), "{error}");
    assert_eq!(group_calls.load(Ordering::Relaxed), 0);

    let error = scan_packed_group(ordered, swapped, &group_calls, &c_calls).unwrap_err();
    assert!(error.to_string().contains("Decoded FieldGroup"), "{error}");
    assert_eq!(group_calls.load(Ordering::Relaxed), 1);
}

#[test]
fn colocated_field_group_decodes_once_for_multiple_columns() -> VortexResult<()> {
    let group_decode_calls = Arc::new(AtomicUsize::new(0));
    let c_decode_calls = Arc::new(AtomicUsize::new(0));
    let names = FieldNames::from(["a", "b"]);
    let batches = scan_packed_group(names.clone(), names, &group_decode_calls, &c_decode_calls)?;

    assert_eq!(
        group_decode_calls.load(Ordering::Relaxed),
        1,
        "packed FieldGroup covering (a, b) must decode exactly once"
    );
    assert_eq!(c_decode_calls.load(Ordering::Relaxed), 1);

    assert_eq!(batches.len(), 1);
    let mut ctx = ExecutionCtx::new(VortexSession::empty());
    let sa = batches[0].clone().execute::<StructArray>(&mut ctx)?;
    assert_eq!(sa.iter_unmasked_fields().count(), 3);
    assert_eq!(sa.len(), 4);
    Ok(())
}

#[derive(Debug)]
struct HintedFieldTable {
    dtype: DType,
    fields_calls: Arc<AtomicUsize>,
    object_id: ObjectId,
}

impl FieldTable for HintedFieldTable {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn fields(&self, _masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        self.fields_calls.fetch_add(1, Ordering::Relaxed);
        Ok(Vec::new())
    }

    fn object_ids(&self) -> Option<Vec<ObjectId>> {
        Some(vec![self.object_id])
    }

    fn seek_granularity(&self) -> Option<SeekGranularity> {
        Some(SeekGranularity::RowGroup)
    }
}

#[test]
fn windowed_plan_uses_field_table_hints_without_probing_unprojected_columns() {
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let names: FieldNames = (0..10).map(|i| format!("c{i}")).collect();
    let dtypes = vec![i32_dt; 10];
    let table_dt = DType::Struct(StructFields::new(names, dtypes), Nullability::NonNullable);

    let fields_calls = Arc::new(AtomicUsize::new(0));
    let obj_id = ObjectId(42);
    let plan = Plan::Struct {
        row_count: 1000,
        fields: Arc::new(HintedFieldTable {
            dtype: table_dt,
            fields_calls: Arc::clone(&fields_calls),
            object_id: obj_id,
        }),
    };

    assert_eq!(WindowedPlan::discover_single_object(&plan), Some(obj_id));
    assert_eq!(
        WindowedPlan::seek_granularity(&plan),
        SeekGranularity::RowGroup
    );
    assert_eq!(
        fields_calls.load(Ordering::Relaxed),
        0,
        "WindowedPlan must not probe FieldTable::fields() when object_ids()/seek_granularity() hints are provided"
    );
}

#[derive(Debug)]
struct AsyncLazyFile {
    row_count: u64,
    dtype: DType,
    object: ObjectId,
    footer_range: Range<u64>,
    value: i32,
}

impl LazyNode for AsyncLazyFile {
    fn layout(&self) -> LazyLayout<'_> {
        LazyLayout::Opaque
    }

    fn has_exact_row_count(&self) -> bool {
        true
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand(
        &self,
        _request: &scandal::format::ScanRequest,
        io: &mut IoCx<'_>,
    ) -> BoxFuture<'_, VortexResult<Arc<Plan>>> {
        let target = ReadTarget::new(
            self.object,
            ByteRead::range(
                self.footer_range.start,
                u32::try_from(self.footer_range.end - self.footer_range.start).unwrap(),
            ),
        );
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        let batch = io.session_mut().submit_batch(builder, Priority::Demand);
        io.flush();
        let n = usize::try_from(self.row_count).unwrap();
        let val = self.value;
        let dt = self.dtype.clone();
        Box::pin(async move {
            await_batch(batch).await?;
            Ok(Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                values: vec![val; n],
                dtype: dt,
                decode_calls: Arc::new(AtomicUsize::new(0)),
                decoded_rows: Arc::new(AtomicUsize::new(0)),
            }))))
        })
    }
}

#[test]
fn configurable_max_concurrent_lazy_scouts_overlaps_lazy_opens() -> VortexResult<()> {
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let make_plan = |sched: &Arc<IoScheduler>| {
        let children: Vec<Arc<Plan>> = (0..4u64)
            .map(|i| {
                let obj = sched.register(ObjectSpec::object_storage(
                    format!("test://lazy-scout-{i}"),
                    Some(8192),
                ));
                Arc::new(Plan::Lazy(Arc::new(AsyncLazyFile {
                    row_count: 16,
                    dtype: i32_dt.clone(),
                    object: obj,
                    footer_range: (i * 1024)..(i * 1024 + 8),
                    value: i as i32,
                })))
            })
            .collect();
        Plan::from_partitions(i32_dt.clone(), children)
    };

    let backing = vec![0u8; 8192];

    // Default: max_concurrent_lazy_scouts == 1 -> first wave opens 1 lazy child.
    let sched_default = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let bp1 = Arc::new(Blueprint::compile(&i32_dt, None, ColMask::all())?);
    let scan_default = Scan::open_with_scheduler(
        make_plan(&sched_default),
        ScanSpec::new(bp1),
        Arc::clone(&sched_default),
        OrderMode::RowOrdered,
    )?;
    let (_, _, waves_default) = drive_scan_sync(&scan_default, &sched_default, &backing)?;
    assert_eq!(waves_default[0], 1);

    // Configured: max_concurrent_lazy_scouts == 4 -> first wave overlaps multiple lazy opens.
    let sched_parallel = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let bp2 = Arc::new(Blueprint::compile(&i32_dt, None, ColMask::all())?);
    let scan_parallel = Scan::builder_with_scheduler(
        make_plan(&sched_parallel),
        ScanSpec::new(bp2),
        Arc::clone(&sched_parallel),
        OrderMode::RowOrdered,
    )?
    .with_options(ScanOptions::new().with_max_concurrent_lazy_scouts(4))
    .start();
    let (batches, _, waves_parallel) = drive_scan_sync(&scan_parallel, &sched_parallel, &backing)?;
    assert!(
        waves_parallel[0] > 1,
        "expected > 1 concurrent lazy opens in wave 0 when max_concurrent_lazy_scouts=4, got {waves_parallel:?}"
    );
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, 64);
    Ok(())
}
