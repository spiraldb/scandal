// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#![allow(
    clippy::tests_outside_test_module,
    clippy::unwrap_used,
    clippy::cast_possible_truncation
)]

//! Focused tests for:
//! 1. Early async leaf payload filtering (`AsyncLeafNode::eval_filter`).
//! 2. Parallel `AsyncLeafReads` execution across multiple uncached async leaves.
//! 3. Colocated field groups (`FieldSource::field_groups`).
//! 4. `FieldSource` metadata hints (`object_ids` / `seek_granularity`) avoiding unprojected probes.
//! 5. Configurable `ScanOptions::target_pending_expansions_per_worker`.

use std::ops::Range;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures::future::BoxFuture;
use vortex_array::arrays::bool::BoolArrayExt;
use vortex_array::arrays::struct_::StructArrayExt;
use vortex_array::arrays::{BoolArray, PrimitiveArray, StructArray};
use vortex_array::buffer::BufferHandle;
use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, ExecutionCtx, IntoArray};
use vortex_buffer::{Buffer, ByteBuffer};
use vortex_error::VortexResult;
use vortex_session::VortexSession;

use scandal::compile::EvidenceEvaluator;
use scandal::io::{
    ByteRead, FetchPriority, IoLimits, IoRequest, IoScheduler, ObjectId, ObjectSpec,
    PhysicalReadResult, ReadBatchBuilder, ReadTarget,
};
use scandal::operator::scan::ScanRequest;
use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorkerProgress};
use scandal::plan::{
    ArrayExprExt, AsyncLeafNode, BoundExpression, ColumnSelection, DecodeContext, FieldGroup,
    FieldMask, FieldMaskExt, FieldOrdinal, FieldSource, IoContext, LazyNode, LeafNode, Plan,
    ReadBuffers, RowSet, SeekGranularity, ShareId, and_collect, col, gt, lit, not_eq, root,
};
use scandal::split::WindowedPlan;

fn row_indices(rows: &RowSet) -> impl Iterator<Item = u64> + '_ {
    rows.to_runs_vec().into_iter().flatten()
}

fn drive_scan_sync(
    scan: &Scan,
    scheduler: &Arc<IoScheduler>,
    backing_bytes: &[u8],
) -> VortexResult<(Vec<ArrayRef>, usize, Vec<usize>)> {
    let mut worker = scan.worker();
    let mut batches = Vec::new();
    let mut bytes_read = 0usize;
    let mut reads_per_wave = Vec::new();
    let mut reqs = Vec::new();
    loop {
        match worker.step()? {
            ScanWorkerProgress::Compute(work) => {
                worker.complete(work.execute())?;
                continue;
            }
            ScanWorkerProgress::Batch(b) => batches.push(b),
            ScanWorkerProgress::Yield => {}
            ScanWorkerProgress::Blocked(_) => {
                reqs.clear();
                scheduler.take_reads(usize::MAX, &mut reqs);
                assert!(
                    !reqs.is_empty(),
                    "worker returned Blocked with no queued reads"
                );
                reads_per_wave.push(reqs.len());
                for pr in reqs.drain(..) {
                    let slice = match pr.read {
                        ByteRead::Range {
                            byte_offset: offset,
                            len_bytes: len,
                            ..
                        } => {
                            let start = usize::try_from(offset).unwrap();
                            let end = start + usize::try_from(len).unwrap();
                            backing_bytes.get(start..end).unwrap_or(&[])
                        }
                        ByteRead::Suffix { len_bytes: len } => {
                            let n = usize::try_from(len).unwrap().min(backing_bytes.len());
                            &backing_bytes[backing_bytes.len() - n..]
                        }
                    };
                    bytes_read += slice.len();
                    let buf = ByteBuffer::copy_from(slice);
                    scheduler.complete(
                        pr.id,
                        Ok(PhysicalReadResult::new(BufferHandle::new_host(buf), None)),
                    );
                }
            }
            ScanWorkerProgress::Done => break,
        }
    }
    Ok((batches, bytes_read, reads_per_wave))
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
        _cx: &mut DecodeContext<'_>,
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

#[derive(Clone, Copy, Debug)]
enum FilterMode {
    Immediate,
    Suspended,
    Unsupported,
}

#[derive(Debug)]
struct FilterableAsyncLeaf {
    values: Vec<i32>,
    dtype: DType,
    mode: FilterMode,
    eval_filter_calls: Arc<AtomicUsize>,
    execute_calls: Arc<AtomicUsize>,
}

impl AsyncLeafNode for FilterableAsyncLeaf {
    fn row_count(&self) -> u64 {
        self.values.len() as u64
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        _masks: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
        self.execute_calls.fetch_add(1, Ordering::Relaxed);
        let out: Vec<i32> = row_indices(rows)
            .map(|r| self.values[usize::try_from(r).unwrap()])
            .collect();
        Box::pin(async move {
            if matches!(self.mode, FilterMode::Suspended) {
                let mut work = Box::pin(io.compute(|_| Ok(())));
                assert!(futures::poll!(&mut work).is_pending());
                work.await?;
            }
            Ok(PrimitiveArray::new(Buffer::from(out), Validity::NonNullable).into_array())
        })
    }

    fn eval_filter<'a>(
        &'a self,
        rows: &'a RowSet,
        predicate: &'a BoundExpression,
        io: &'a mut IoContext<'_>,
    ) -> Option<BoxFuture<'a, VortexResult<RowSet>>> {
        self.eval_filter_calls.fetch_add(1, Ordering::Relaxed);
        if matches!(self.mode, FilterMode::Unsupported) {
            return None;
        }
        let rows = rows.clone();
        let values = self.values.clone();
        let predicate = predicate.clone();
        let evaluate = move |ctx: &mut ExecutionCtx| {
            let input: Vec<_> = row_indices(&rows)
                .map(|r| values[usize::try_from(r).unwrap()])
                .collect();
            let mask = PrimitiveArray::new(Buffer::from(input), Validity::NonNullable)
                .into_array()
                .apply_bound(&predicate)?
                .execute::<BoolArray>(ctx)?
                .to_mask_fill_null_false(ctx)?;
            Ok(RowSet::from_indices(
                row_indices(&rows)
                    .enumerate()
                    .filter_map(|(i, row)| mask.value(i).then_some(row))
                    .collect(),
            )
            .unwrap())
        };
        Some(Box::pin(async move {
            if matches!(self.mode, FilterMode::Immediate) {
                return evaluate(&mut EvidenceEvaluator::pruning_execution_ctx());
            }
            let mut work = Box::pin(io.compute(evaluate));
            assert!(futures::poll!(&mut work).is_pending());
            work.await
        }))
    }
}

#[derive(Debug)]
struct SimpleFieldSource {
    dtype: DType,
    cols: Vec<Arc<Plan>>,
}

impl FieldSource for SimpleFieldSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = masks.resolve_struct_indices(&self.dtype);
        Ok(indices
            .into_iter()
            .map(|i| (i, Arc::clone(&self.cols[i])))
            .collect())
    }
}

#[test]
fn async_leaf_early_filter_avoids_decoding_sibling_columns_for_rejected_rows() -> VortexResult<()> {
    check_async_leaf_filter(FilterMode::Immediate)
}

#[test]
fn suspended_async_leaf_filter_resumes_before_decoding_siblings() -> VortexResult<()> {
    check_async_leaf_filter(FilterMode::Suspended)
}

#[test]
fn long_unsupported_async_leaf_conjunction_stays_in_the_residual() -> VortexResult<()> {
    check_async_leaf_filter(FilterMode::Unsupported)
}

fn check_async_leaf_filter(mode: FilterMode) -> VortexResult<()> {
    let n = 100usize;
    let a_vals: Vec<i32> = (0..n as i32).collect();
    let b_vals: Vec<i32> = (0..n as i32).map(|v| v * 10).collect();

    let eval_filter_calls = Arc::new(AtomicUsize::new(0));
    let execute_calls = Arc::new(AtomicUsize::new(0));
    let b_decode_calls = Arc::new(AtomicUsize::new(0));
    let b_decoded_rows = Arc::new(AtomicUsize::new(0));

    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let async_leaf_a = Arc::new(Plan::AsyncLeaf(Arc::new(FilterableAsyncLeaf {
        values: a_vals,
        dtype: i32_dt.clone(),
        mode,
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
        fields: Arc::new(SimpleFieldSource {
            dtype: struct_dt.clone(),
            cols: vec![async_leaf_a, leaf_b],
        }),
    });

    // Use distinct exclusions so interval fusion cannot collapse the long conjunction.
    let (predicate, expected_calls) = match mode {
        FilterMode::Immediate | FilterMode::Suspended => (gt(col("a"), lit(94i32)), 1),
        FilterMode::Unsupported => (
            and_collect((0..95i32).map(|value| not_eq(col("a"), lit(value)))).unwrap(),
            95,
        ),
    };
    let pred = predicate.bind(&struct_dt)?;
    let request = ScanRequest::project_columns(
        &struct_dt,
        Some(pred),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let scan = Scan::open_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let (batches, _, _) = drive_scan_sync(&scan, &sched, &[])?;

    assert_eq!(eval_filter_calls.load(Ordering::Relaxed), expected_calls);
    if !matches!(mode, FilterMode::Unsupported) {
        assert_eq!(execute_calls.load(Ordering::Relaxed), 0);
        assert_eq!(b_decoded_rows.load(Ordering::Relaxed), 5);
    } else {
        assert_eq!(execute_calls.load(Ordering::Relaxed), 1);
    }
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, 5);
    Ok(())
}

#[test]
fn root_dictionary_filter_waits_for_suspended_codes_or_values() -> VortexResult<()> {
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    for async_codes in [false, true] {
        let leaf = |values, suspended: bool| {
            if suspended {
                Arc::new(Plan::AsyncLeaf(Arc::new(FilterableAsyncLeaf {
                    values,
                    dtype: dtype.clone(),
                    mode: FilterMode::Suspended,
                    eval_filter_calls: Arc::default(),
                    execute_calls: Arc::default(),
                })))
            } else {
                Arc::new(Plan::Leaf(Arc::new(CountingLeaf {
                    values,
                    dtype: dtype.clone(),
                    decode_calls: Arc::default(),
                    decoded_rows: Arc::default(),
                })))
            }
        };
        let codes = leaf(vec![2, 0, 1, 2, 0], async_codes);
        let values = leaf(vec![10, 20, 30], !async_codes);
        let plan = Arc::new(Plan::dict(codes, values, ShareId(1)));
        let filter = gt(root(), lit(15i32)).bind(&dtype)?;
        let request = ScanRequest::project_columns(&dtype, Some(filter), ColumnSelection::all())?;
        let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
        let scan =
            Scan::open_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
        let (batches, _, _) = drive_scan_sync(&scan, &sched, &[])?;
        let mut ctx = EvidenceEvaluator::pruning_execution_ctx();
        let mut actual = Vec::new();
        for batch in batches {
            actual.extend_from_slice(batch.execute::<PrimitiveArray>(&mut ctx)?.as_slice::<i32>());
        }
        assert_eq!(actual, [30, 20, 30], "async_codes={async_codes}");
    }
    Ok(())
}

#[derive(Debug)]
struct FetchingAsyncLeaf {
    decoded_filter: bool,
    row_count: u64,
    dtype: DType,
    object: ObjectId,
    byte_range: Range<u64>,
    fill_value: i32,
}

impl AsyncLeafNode for FetchingAsyncLeaf {
    fn supports_decoded_filter(&self) -> bool {
        self.decoded_filter
    }

    fn row_count(&self) -> u64 {
        self.row_count
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn execute<'a>(
        &'a self,
        rows: &'a RowSet,
        _masks: &'a [FieldMask],
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<ArrayRef>> {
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
        let batch = io.submit_batch(builder, FetchPriority::Normal);
        let fill = self.fill_value;
        Box::pin(async move {
            batch.wait().await?;
            Ok(
                PrimitiveArray::new(Buffer::from(vec![fill; len]), Validity::NonNullable)
                    .into_array(),
            )
        })
    }
}

#[derive(Debug, PartialEq, Eq)]
struct WindowWork {
    reads: usize,
    bytes: usize,
    rows: usize,
}

fn rejected_async_window(decoded_filter: bool) -> VortexResult<(WindowWork, Duration)> {
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let dtype = DType::Primitive(PType::I32, Nullability::NonNullable);
    let column = |name, fill_value| {
        Arc::new(Plan::AsyncLeaf(Arc::new(FetchingAsyncLeaf {
            decoded_filter,
            row_count: 8,
            dtype: dtype.clone(),
            object: sched.register(ObjectSpec::object_storage(name, Some(8))),
            byte_range: 0..8,
            fill_value,
        })))
    };
    let schema = DType::Struct(
        StructFields::new(
            FieldNames::from(["a", "b"]),
            vec![dtype.clone(), dtype.clone()],
        ),
        Nullability::NonNullable,
    );
    let plan = Arc::new(Plan::Struct {
        row_count: 8,
        fields: Arc::new(SimpleFieldSource {
            dtype: schema.clone(),
            cols: vec![column("test://key", 1), column("test://payload", 2)],
        }),
    });
    let request = ScanRequest::project_columns(
        &schema,
        Some(gt(col("a"), lit(1i32)).bind(&schema)?),
        ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
    )?;
    let window = WindowedPlan::slice(&plan, 2..7)?;
    let start = Instant::now();
    let scan =
        Scan::open_with_scheduler(window, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let (batches, bytes, reads) = drive_scan_sync(&scan, &sched, &[0; 8])?;
    let elapsed = start.elapsed();
    let work = WindowWork {
        reads: reads.into_iter().sum(),
        bytes,
        rows: batches.iter().map(ArrayRef::len).sum(),
    };
    Ok((work, elapsed))
}

#[test]
fn rejected_async_window_reads_only_the_filter_column() -> VortexResult<()> {
    let (work, _) = rejected_async_window(true)?;
    assert_eq!(work.rows, 0);
    assert_eq!(work.reads, 1, "only the key object should be read");
    assert_eq!(work.bytes, 8);
    Ok(())
}

#[test]
#[ignore = "paired in-memory scan benchmark"]
fn benchmark_rejected_async_window() -> VortexResult<()> {
    // Warm both paths, then alternate their order to balance timing effects.
    let work = [
        rejected_async_window(false)?.0,
        rejected_async_window(true)?.0,
    ];
    let mut times = [Vec::new(), Vec::new()];
    for i in 0..101 {
        for mode in [i % 2, 1 - i % 2] {
            let (actual, elapsed) = rejected_async_window(mode == 1)?;
            assert_eq!(actual, work[mode]);
            times[mode].push(elapsed);
        }
    }
    for (mode, name) in ["residual", "early"].into_iter().enumerate() {
        times[mode].sort_unstable();
        let median = times[mode][times[mode].len() / 2];
        let WindowWork { reads, bytes, rows } = &work[mode];
        assert_eq!(*rows, 0);
        eprintln!("{name} reads={reads} bytes={bytes} rows={rows} median={median:?}");
    }
    Ok(())
}

#[test]
fn morsel_overlaps_io_across_async_leaves() -> VortexResult<()> {
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let obj0 = sched.register(ObjectSpec::object_storage(
        "test://async-leaf-0",
        Some(4096),
    ));
    let obj1 = sched.register(ObjectSpec::object_storage(
        "test://async-leaf-1",
        Some(4096),
    ));
    let obj2 = sched.register(ObjectSpec::object_storage(
        "test://async-leaf-2",
        Some(4096),
    ));

    // Three independent async leaves on distinct objects so they don't coalesce into 1 GET.
    let n0 = Arc::new(Plan::AsyncLeaf(Arc::new(FetchingAsyncLeaf {
        decoded_filter: false,
        row_count: 8,
        dtype: i32_dt.clone(),
        object: obj0,
        byte_range: 0..8,
        fill_value: 1,
    })));
    let n1 = Arc::new(Plan::AsyncLeaf(Arc::new(FetchingAsyncLeaf {
        decoded_filter: false,
        row_count: 8,
        dtype: i32_dt.clone(),
        object: obj1,
        byte_range: 1024..1032,
        fill_value: 2,
    })));
    let n2 = Arc::new(Plan::AsyncLeaf(Arc::new(FetchingAsyncLeaf {
        decoded_filter: false,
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
        fields: Arc::new(SimpleFieldSource {
            dtype: struct_dt.clone(),
            cols: vec![n0, n1, n2],
        }),
    });

    let request = ScanRequest::project_columns(&struct_dt, None, ColumnSelection::all())?;
    let scan = Scan::open_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
    let backing = vec![0u8; 4096];
    let (batches, _, reads_per_wave) = drive_scan_sync(&scan, &sched, &backing)?;
    let rtt_waves = reads_per_wave.len();

    assert_eq!(
        rtt_waves, 1,
        "all 3 independent AsyncLeafNodes must overlap their I/O in 1 RTT wave, got {rtt_waves} waves ({reads_per_wave:?})"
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
        _cx: &mut DecodeContext<'_>,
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
struct GroupedFieldSource {
    dtype: DType,
    group_plan: Arc<dyn LeafNode>,
    col_c: Arc<Plan>,
}

impl FieldSource for GroupedFieldSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
        let indices = masks.resolve_struct_indices(&self.dtype);
        let mut out = Vec::new();
        for idx in indices {
            if idx == 2 {
                out.push((2, Arc::clone(&self.col_c)));
            }
        }
        Ok(out)
    }

    fn field_groups(&self, masks: &[FieldMask]) -> VortexResult<Vec<FieldGroup>> {
        let indices = masks.resolve_struct_indices(&self.dtype);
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
        fields: Arc::new(GroupedFieldSource {
            dtype: table_dt.clone(),
            group_plan,
            col_c,
        }),
    });

    let request = ScanRequest::project_columns(&table_dt, None, ColumnSelection::all())?;
    let sched = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let scan = Scan::open_with_scheduler(plan, request, Arc::clone(&sched), ScanOrder::RowOrdered)?;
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
struct HintedFieldSource {
    dtype: DType,
    fields_calls: Arc<AtomicUsize>,
    object_id: ObjectId,
}

impl FieldSource for HintedFieldSource {
    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn field_plans(&self, _masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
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
fn windowed_plan_uses_field_source_hints_without_probing_unprojected_columns() {
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let names: FieldNames = (0..10).map(|i| format!("c{i}")).collect();
    let dtypes = vec![i32_dt; 10];
    let table_dt = DType::Struct(StructFields::new(names, dtypes), Nullability::NonNullable);

    let fields_calls = Arc::new(AtomicUsize::new(0));
    let obj_id = ObjectId(42);
    let plan = Plan::Struct {
        row_count: 1000,
        fields: Arc::new(HintedFieldSource {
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
        "WindowedPlan must not probe FieldSource::field_plans() when object_ids()/seek_granularity() hints are provided"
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
    fn row_domain(&self) -> scandal::RowDomain {
        scandal::RowDomain::Exact(self.row_count)
    }

    fn dtype(&self) -> &DType {
        &self.dtype
    }

    fn expand<'a>(
        &'a self,
        _request: &'a scandal::format::ExpansionRequest,
        io: &'a mut IoContext<'_>,
    ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
        let target = ReadTarget::new(
            self.object,
            ByteRead::range(
                self.footer_range.start,
                u32::try_from(self.footer_range.end - self.footer_range.start).unwrap(),
            ),
        );
        let mut builder = ReadBatchBuilder::with_capacity(1);
        builder.add_fetch(target);
        let batch = io.submit_batch(builder, FetchPriority::Normal);
        let n = usize::try_from(self.row_count).unwrap();
        let val = self.value;
        let dt = self.dtype.clone();
        Box::pin(async move {
            batch.wait().await?;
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
fn configurable_target_pending_expansions_per_worker_overlaps_lazy_opens() -> VortexResult<()> {
    let i32_dt = DType::Primitive(PType::I32, Nullability::NonNullable);
    let make_plan = |sched: &Arc<IoScheduler>| {
        let children: Vec<Arc<Plan>> = (0..4u64)
            .map(|i| {
                let obj = sched.register(ObjectSpec::object_storage(
                    format!("test://lazy-open-{i}"),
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

    // Default: target_pending_expansions_per_worker == 1 -> first wave opens 1 lazy child.
    let sched_default = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let request1 = ScanRequest::project_columns(&i32_dt, None, ColumnSelection::all())?;
    let scan_default = Scan::open_with_scheduler(
        make_plan(&sched_default),
        request1,
        Arc::clone(&sched_default),
        ScanOrder::RowOrdered,
    )?;
    let (_, _, waves_default) = drive_scan_sync(&scan_default, &sched_default, &backing)?;
    assert_eq!(waves_default[0], 1);

    // Configured: target_pending_expansions_per_worker == 4 -> first wave overlaps multiple lazy opens.
    let sched_parallel = Arc::new(IoScheduler::new(IoLimits::object_storage(), None));
    let request2 = ScanRequest::project_columns(&i32_dt, None, ColumnSelection::all())?;
    let scan_parallel = Scan::builder_with_scheduler(
        make_plan(&sched_parallel),
        request2,
        Arc::clone(&sched_parallel),
        ScanOrder::RowOrdered,
    )?
    .with_options(ScanOptions::new().with_target_pending_expansions_per_worker(4))
    .start();
    let (batches, _, waves_parallel) = drive_scan_sync(&scan_parallel, &sched_parallel, &backing)?;
    assert!(
        waves_parallel[0] > 1,
        "expected > 1 concurrent lazy opens in wave 0 when target_pending_expansions_per_worker=4, got {waves_parallel:?}"
    );
    let total_rows: usize = batches.iter().map(ArrayRef::len).sum();
    assert_eq!(total_rows, 64);
    Ok(())
}
