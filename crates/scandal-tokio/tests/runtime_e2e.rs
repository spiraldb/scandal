//! End-to-end integration tests for process-wide [`ScanRuntime`] and [`HostMemoryAccountant`]:
//! 1. Concurrent multi-worker scans sharing one `ScanRuntime` stay strictly under a shared
//!    `SegmentBudget` + `HostMemoryAccountant` ceiling and return to **exact `0 B`** on completion.
//! 2. Early stream/worker drop (`LIMIT 10` / abrupt cancellation) with active `Announce`d
//!    `DemandEntryState::Held` slices and in-flight reads returns `HostMemoryAccountant` to **exact `0 B`**.
//! 3. `HostMemoryAccountant::try_grow` rejection evicts `SegmentCache` first, backpressures cleanly
//!    when active permits exist, and surfaces hard OOM errors (`0 B` leaked, zero hang) when `in_use == 0`.
//! 4. Dropping a `SegmentBudget` with cached segments shrinks `HostMemoryAccountant` to **exact `0 B`**.
//! 5. Under `--features loom`, exhaustively model-checks concurrent `SegmentBudget` + `HostMemoryAccountant`.

#![allow(
    clippy::absolute_paths,
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::expect_used,
    clippy::many_single_char_names,
    clippy::new_ret_no_self,
    clippy::panic,
    clippy::redundant_clone,
    clippy::tests_outside_test_module,
    clippy::type_complexity,
    clippy::unwrap_used,
    clippy::use_debug
)]

mod runtime_suite {
    mod kv_lifetime;
    mod scheduler_ownership;
    mod transfer_lifetime;
    use scandal::operator::scan::ScanRequest;
    use scandal::operator::scan::{ScanWorker, ScanWorkerProgress, WorkerExecutor};
    use scandal::plan::Emit;
    use scandal::plan::{AggRequest, AggregateFnVTableExt, NumericalAggregateOpts};
    use std::num::NonZeroUsize;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::{Context, Poll, Wake, Waker};
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;

    use bytes::Bytes;
    use futures::future::{BoxFuture, try_join3};
    use futures::{Stream, StreamExt};
    use parking_lot::RwLock;
    use rustc_hash::FxHashMap;
    use scandal::budget::{BudgetAcquire, BudgetIntent, PioneerKey};
    use scandal::cache::CanonicalFingerprint;
    use scandal::host::{HostIoDriver, MemoryObjectDriver, SyncArrayScanner};
    use scandal::io::{
        ByteRead, CoalesceConfig, DispatchPriority, FetchPriority, IoIntent, IoLimits, IoRequest,
        IoScheduler, ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead, PhysicalReadResult,
        ReadBatchBuilder, ReadBatchStep, ReadHint, ReadTarget,
    };
    use scandal::operator::scan::{Scan, ScanBuilder, ScanOrder};
    use scandal::plan::{
        ColumnSelection, DecodeContext, FieldMask, FieldMaskExt, FieldOrdinal, FieldSource,
        IoContext, LeafNode, Plan, ReadBuffers, RowIdLeaf, RowSet, col, lit, lt, root,
    };
    use scandal::{HostMemoryAccountant, SegmentBudget, Waiter};
    use scandal_tokio::runtime::RuntimeBlockKey;
    use scandal_tokio::{ScanRuntime, SharedIoPump};
    use std::time::Duration;
    use tokio::sync::Notify;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::{DType, Nullability, PType};
    use vortex_array::validity::Validity;
    use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
    use vortex_buffer::{Alignment, Buffer, ByteBuffer};
    use vortex_error::{SharedVortexResult, VortexResult, vortex_ensure, vortex_err};

    /// Exact atomic [`HostMemoryAccountant`] verifying hard ceiling, peak usage, zero underflow, and `0 B` final state.
    #[derive(Debug)]
    struct StrictHostAccountant {
        cap_bytes: usize,
        reserved: AtomicUsize,
        peak: AtomicUsize,
        rejections: AtomicUsize,
        underflows: AtomicUsize,
    }

    impl StrictHostAccountant {
        fn new(cap_bytes: usize) -> Arc<Self> {
            Arc::new(Self {
                cap_bytes,
                reserved: AtomicUsize::new(0),
                peak: AtomicUsize::new(0),
                rejections: AtomicUsize::new(0),
                underflows: AtomicUsize::new(0),
            })
        }

        fn reserved_bytes(&self) -> usize {
            self.reserved.load(Ordering::Acquire)
        }

        fn peak_bytes(&self) -> usize {
            self.peak.load(Ordering::Acquire)
        }

        fn rejections(&self) -> usize {
            self.rejections.load(Ordering::Acquire)
        }

        fn underflows(&self) -> usize {
            self.underflows.load(Ordering::Acquire)
        }
    }

    impl HostMemoryAccountant for StrictHostAccountant {
        fn try_grow(&self, bytes: usize) -> VortexResult<()> {
            if bytes == 0 {
                return Ok(());
            }
            let mut cur = self.reserved.load(Ordering::Acquire);
            loop {
                let next = cur.saturating_add(bytes);
                if next > self.cap_bytes {
                    self.rejections.fetch_add(1, Ordering::AcqRel);
                    return Err(vortex_err!(
                        "StrictHostAccountant rejected {bytes} B (reserved={cur} B, cap={} B)",
                        self.cap_bytes
                    ));
                }
                match self.reserved.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        let _ = self.peak.fetch_max(next, Ordering::Relaxed);
                        return Ok(());
                    }
                    Err(actual) => cur = actual,
                }
            }
        }

        fn shrink(&self, bytes: usize) {
            if bytes == 0 {
                return;
            }
            let mut cur = self.reserved.load(Ordering::Acquire);
            loop {
                if bytes > cur {
                    self.underflows.fetch_add(1, Ordering::AcqRel);
                }
                let next = cur.saturating_sub(bytes);
                match self.reserved.compare_exchange_weak(
                    cur,
                    next,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => return,
                    Err(actual) => cur = actual,
                }
            }
        }
    }

    /// Async yielding [`HostIoDriver`] so concurrent scans genuinely overlap in flight on `SharedIoPump`.
    #[derive(Debug, Default)]
    struct YieldingAsyncDriver {
        objects: RwLock<FxHashMap<ObjectId, Bytes>>,
        yield_polls: usize,
        physical_reads: AtomicUsize,
    }

    impl YieldingAsyncDriver {
        fn new(yield_polls: usize) -> Arc<Self> {
            Arc::new(Self {
                objects: RwLock::new(FxHashMap::default()),
                yield_polls,
                physical_reads: AtomicUsize::new(0),
            })
        }

        fn insert(&self, id: ObjectId, bytes: Bytes) {
            self.objects.write().insert(id, bytes);
        }

        fn physical_reads(&self) -> usize {
            self.physical_reads.load(Ordering::Acquire)
        }

        fn reset_physical_reads(&self) {
            self.physical_reads.store(0, Ordering::Release);
        }
    }

    impl HostIoDriver for YieldingAsyncDriver {
        fn mode(&self) -> scandal::host::IoDriverMode {
            scandal::host::IoDriverMode::Async
        }

        fn execute_read<'a>(
            &'a self,
            pr: PhysicalRead,
        ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
            let yield_polls = self.yield_polls;
            Box::pin(async move {
                self.physical_reads.fetch_add(1, Ordering::AcqRel);
                for _ in 0..yield_polls {
                    tokio::task::yield_now().await;
                }
                let guard = self.objects.read();
                let Some(data) = guard.get(&pr.object).cloned() else {
                    return Err(Arc::new(vortex_err!(
                        "YieldingAsyncDriver missing {:?}",
                        pr.object
                    )));
                };
                drop(guard);
                let total = u64::try_from(data.len()).unwrap_or(0);
                let slice = match pr.read {
                    ByteRead::Range {
                        byte_offset: offset,
                        len_bytes: len,
                        ..
                    } => {
                        let s = usize::try_from(offset).unwrap_or(0).min(data.len());
                        let e = s
                            .saturating_add(usize::try_from(len).unwrap_or(0))
                            .min(data.len());
                        data.slice(s..e)
                    }
                    ByteRead::Suffix { len_bytes: len } => {
                        let l = usize::try_from(len).unwrap_or(0).min(data.len());
                        data.slice(data.len() - l..)
                    }
                };
                let aligned = ByteBuffer::from(slice).aligned(pr.read.alignment());
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(aligned),
                    Some(total),
                ))
            })
        }

        fn drive_sync(
            &self,
            _scheduler: &IoScheduler,
            _max_batch: usize,
        ) -> vortex_error::VortexResult<usize> {
            Ok(0)
        }
    }

    #[derive(Debug)]
    struct RawI64MorselLeaf {
        object: ObjectId,
        byte_offset: u64,
        rows: u64,
        dtype: DType,
    }

    impl RawI64MorselLeaf {
        fn new(object: ObjectId, byte_offset: u64, rows: u64) -> Arc<Self> {
            Arc::new(Self {
                object,
                byte_offset,
                rows,
                dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
            })
        }
    }

    impl LeafNode for RawI64MorselLeaf {
        fn has_fixed_inputs(&self) -> bool {
            true
        }
        fn row_count(&self) -> u64 {
            self.rows
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn reads(
            &self,
            _rows: &RowSet,
            _: &scandal::plan::ReadBuffers,
            out: &mut Vec<IoRequest>,
        ) -> VortexResult<scandal::plan::ReadDiscovery> {
            let len = u32::try_from(self.rows * 8).unwrap_or(u32::MAX);
            out.push(IoRequest::new(
                ReadTarget::new(
                    self.object,
                    ByteRead::range_aligned(self.byte_offset, len, Alignment::new(8)),
                ),
                IoIntent::Fetch(FetchPriority::Normal),
            ));
            Ok(scandal::plan::ReadDiscovery::Complete)
        }

        fn decode(
            &self,
            rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeContext<'_>,
        ) -> VortexResult<ArrayRef> {
            let len = u32::try_from(self.rows * 8).unwrap_or(u32::MAX);
            let target = ReadTarget::new(
                self.object,
                ByteRead::range_aligned(self.byte_offset, len, Alignment::new(8)),
            );
            let handle = bufs
                .get(&target)
                .ok_or_else(|| vortex_err!("missing ReadTarget {target:?}"))?;
            let raw = handle.as_host();
            let mut out = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
            for run in rows.to_runs_vec() {
                for r in run {
                    let off = usize::try_from(r).unwrap_or(0) * 8;
                    let mut arr = [0u8; 8];
                    arr.copy_from_slice(&raw.as_slice()[off..(off + 8)]);
                    out.push(i64::from_le_bytes(arr));
                }
            }
            Ok(PrimitiveArray::from_iter(out).into_array())
        }
    }

    #[derive(Debug)]
    struct SingleI64Table {
        dtype: DType,
        col: Arc<Plan>,
    }

    impl SingleI64Table {
        fn build_morsel_plan(
            object: ObjectId,
            morsels: usize,
            rows_per_morsel: u64,
        ) -> (Arc<Plan>, ScanRequest) {
            let col_dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
            let struct_dtype = DType::struct_([("val", col_dtype)], Nullability::NonNullable);
            let mut children = Vec::with_capacity(morsels);
            for m in 0..morsels {
                let byte_off = (m as u64) * rows_per_morsel * 8;
                let leaf = RawI64MorselLeaf::new(object, byte_off, rows_per_morsel);
                let tbl = Arc::new(Self {
                    dtype: struct_dtype.clone(),
                    col: Arc::new(Plan::Leaf(leaf)),
                });
                children.push(Arc::new(Plan::Struct {
                    row_count: rows_per_morsel,
                    fields: tbl,
                }));
            }
            let root = Plan::from_partitions(struct_dtype.clone(), children);
            let request = ScanRequest::project_columns(
                &struct_dtype,
                None,
                ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
            )
            .unwrap_or_else(|_| ScanRequest::new(None, Emit::project_all(&struct_dtype)));
            (root, request)
        }
    }

    impl FieldSource for SingleI64Table {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let mut out = Vec::new();
            for idx in masks.resolve_struct_indices(&self.dtype) {
                if idx == 0 {
                    out.push((0, Arc::clone(&self.col)));
                }
            }
            Ok(out)
        }
    }

    fn encode_i64_payload(base: i64, total_rows: usize) -> Bytes {
        let mut raw = Vec::with_capacity(total_rows * 8);
        for i in 0..total_rows {
            raw.extend_from_slice(&(base + (i as i64)).to_le_bytes());
        }
        Bytes::from(raw)
    }

    fn extract_struct_i64(
        arr: ArrayRef,
        exec_ctx: &mut ExecutionCtx,
        out: &mut Vec<i64>,
    ) -> VortexResult<()> {
        if arr.is_empty() {
            return Ok(());
        }
        let st = arr.execute::<StructArray>(exec_ctx)?;
        let col = st
            .unmasked_field(0)
            .clone()
            .execute::<PrimitiveArray>(exec_ctx)?;
        out.extend_from_slice(col.as_slice::<i64>());
        Ok(())
    }

    async fn drive_worker_values(
        runtime: &Arc<ScanRuntime>,
        scan: Arc<Scan>,
        max_batches: Option<usize>,
    ) -> VortexResult<Vec<i64>> {
        let _guard = runtime.acquire_io_guard();
        let mut exec_ctx = scan.session().create_execution_ctx();
        let mut worker = scan.worker();
        let pump = Arc::clone(runtime.pump());
        let mut vals = Vec::new();
        let mut batches = 0usize;

        loop {
            if let Some(limit_b) = max_batches
                && batches >= limit_b
            {
                return Ok(std::mem::take(&mut vals));
            }
            match worker.step_inline() {
                Ok(ScanWorkerProgress::Compute(_)) => unreachable!("inline execution"),
                Ok(ScanWorkerProgress::Batch(arr)) => {
                    extract_struct_i64(arr, &mut exec_ctx, &mut vals)?;
                    batches += 1;
                }
                Ok(ScanWorkerProgress::Yield) => continue,
                Ok(ScanWorkerProgress::Blocked(waiter)) => {
                    pump.kick();
                    waiter.wait().await;
                }
                Ok(ScanWorkerProgress::Done) => return Ok(std::mem::take(&mut vals)),
                Err(e) => return Err(e),
            }
        }
    }

    async fn drain_scan_values(
        runtime: &Arc<ScanRuntime>,
        plan: Arc<Plan>,
        request: ScanRequest,
        partitions: usize,
    ) -> VortexResult<Vec<i64>> {
        let scan = Arc::new(runtime.open_scan(plan, request, ScanOrder::Unordered)?);
        let mut futs = Vec::with_capacity(partitions);
        for _ in 0..partitions {
            let rt = Arc::clone(runtime);
            let sc = Arc::clone(&scan);
            futs.push(async move { drive_worker_values(&rt, sc, None).await });
        }
        let parts = futures::future::try_join_all(futs).await?;
        let mut combined: Vec<i64> = parts.into_iter().flatten().collect();
        combined.sort_unstable();
        Ok(combined)
    }

    fn block_on_rt<F: Future>(fut: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio current_thread runtime")
            .block_on(fut)
    }

    #[test]
    fn concurrent_scans_share_runtime_budget_stay_under_ceiling_and_return_to_zero()
    -> VortexResult<()> {
        block_on_rt(async {
            // 3 concurrent scans × 16 morsels × 16 KiB = 768 KiB total raw data, all sharing ONE
            // tight 128 KiB `SegmentBudget` + `StrictHostAccountant`!
            const CAP_BYTES: usize = 128 * 1024;
            const MORSELS: usize = 16;
            const ROWS_PER_MORSEL: u64 = 2_048; // 2,048 * 8 B = 16 KiB per morsel

            let accountant = StrictHostAccountant::new(CAP_BYTES);
            let runtime = ScanRuntime::builder()
                .with_memory_budget_bytes(CAP_BYTES)
                .with_accountant(Arc::clone(&accountant) as Arc<dyn HostMemoryAccountant>)
                .with_io_limits(IoLimits::new(CAP_BYTES * 2, 12))
                .build();

            let async_driver = YieldingAsyncDriver::new(3);
            let total_rows = MORSELS * (ROWS_PER_MORSEL as usize);

            let mut scan_specs = Vec::new();
            for t_idx in 0..3 {
                let base = (t_idx as i64) * 1_000_000;
                let payload = encode_i64_payload(base, total_rows);
                let name = format!("mem://concurrent_tbl_{t_idx}.bin");
                let obj_id = runtime
                    .register_custom_object(
                        ObjectSpec::new(
                            ObjectIdentity::named(name),
                            8,
                            Some(CoalesceConfig::new(32 * 1024, 64 * 1024)),
                            Some(payload.len() as u64),
                        ),
                        Arc::clone(&async_driver) as Arc<dyn HostIoDriver>,
                    )
                    .expect("compatible scheduler");
                async_driver.insert(obj_id, payload);
                let (plan, request) =
                    SingleI64Table::build_morsel_plan(obj_id, MORSELS, ROWS_PER_MORSEL);
                scan_specs.push((base, plan, request));
            }

            let (s0, s1, s2) = {
                let mut it = scan_specs.into_iter();
                let a = it.next().ok_or_else(|| vortex_err!("missing s0"))?;
                let b = it.next().ok_or_else(|| vortex_err!("missing s1"))?;
                let c = it.next().ok_or_else(|| vortex_err!("missing s2"))?;
                (a, b, c)
            };

            let (v0, v1, v2) = try_join3(
                drain_scan_values(&runtime, s0.1, s0.2, 2),
                drain_scan_values(&runtime, s1.1, s1.2, 2),
                drain_scan_values(&runtime, s2.1, s2.2, 2),
            )
            .await?;

            for (base, actual) in [(s0.0, v0), (s1.0, v1), (s2.0, v2)] {
                vortex_ensure!(actual.len() == total_rows, "row count mismatch");
                let expected: Vec<i64> = (0..(total_rows as i64)).map(|i| base + i).collect();
                vortex_ensure!(actual == expected, "value mismatch for base={base}");
            }

            tokio::time::timeout(Duration::from_secs(3), runtime.pump().wait_for_idle())
                .await
                .expect("concurrent scans did not settle");
            let peak = accountant.peak_bytes();
            vortex_ensure!(
                peak > 0 && peak <= CAP_BYTES,
                "Expected peak accounted bytes in (0, {CAP_BYTES}], got {peak}"
            );
            vortex_ensure!(
                accountant.underflows() == 0,
                "Accountant underflowed {} times",
                accountant.underflows()
            );
            vortex_ensure!(
                accountant.reserved_bytes() == 0,
                "Accountant leaked {} B after scans completed",
                accountant.reserved_bytes()
            );
            vortex_ensure!(
                runtime.budget().active_bytes() == 0 && runtime.budget().resident_bytes() == 0,
                "SegmentBudget non-zero after completion: {:?}",
                runtime.budget()
            );

            Ok(())
        })
    }

    #[test]
    fn early_stream_drop_limit_10_returns_accountant_to_exact_zero() -> VortexResult<()> {
        block_on_rt(async {
            const CAP_BYTES: usize = 256 * 1024;
            const MORSELS: usize = 24;
            const ROWS_PER_MORSEL: u64 = 1_024; // 8 KiB per morsel

            let accountant = StrictHostAccountant::new(CAP_BYTES);
            let runtime = ScanRuntime::builder()
                .with_memory_budget_bytes(CAP_BYTES)
                .with_accountant(Arc::clone(&accountant) as Arc<dyn HostMemoryAccountant>)
                .with_io_limits(IoLimits::new(CAP_BYTES, 8))
                .build();

            let async_driver = YieldingAsyncDriver::new(2);
            let total_rows = MORSELS * (ROWS_PER_MORSEL as usize);
            let payload = encode_i64_payload(42, total_rows);
            let obj_id = runtime
                .register_custom_object(
                    ObjectSpec::new(
                        ObjectIdentity::named("mem://early_drop.bin"),
                        8,
                        Some(CoalesceConfig::new(64 * 1024, 128 * 1024)),
                        Some(payload.len() as u64),
                    ),
                    Arc::clone(&async_driver) as Arc<dyn HostIoDriver>,
                )
                .expect("compatible scheduler");
            async_driver.insert(obj_id, payload);

            // 1. Test `ScanBuilder::with_row_limit(10)` early stop with an active `Announce` scope retaining `Held` slices!
            {
                let announce_scope = runtime.scheduler().scope();
                let mut announce_sess = announce_scope.session();
                for m in 0..MORSELS {
                    let _ = announce_sess.submit(
                        ReadTarget::new(
                            obj_id,
                            ByteRead::range_aligned((m as u64) * 8_192, 8_192, Alignment::new(8)),
                        ),
                        IoIntent::Hint(ReadHint::Announce),
                    );
                }
                announce_scope.flush(&mut announce_sess);

                let (plan, request) =
                    SingleI64Table::build_morsel_plan(obj_id, MORSELS, ROWS_PER_MORSEL);
                let scan = Arc::new(
                    runtime
                        .scan_builder(plan, request, ScanOrder::RowOrdered)?
                        .with_row_limit(10)
                        .start(),
                );
                let vals = drive_worker_values(&runtime, scan, None).await?;
                vortex_ensure!(
                    vals.len() == 10,
                    "Expected exact LIMIT 10 rows, got {}",
                    vals.len()
                );
                drop(announce_scope);
            }

            // 2. Test abrupt mid-stream consumer drop (`max_batches = Some(1)`) while background reads are in flight!
            {
                let (plan, request) =
                    SingleI64Table::build_morsel_plan(obj_id, MORSELS, ROWS_PER_MORSEL);
                let scan = Arc::new(runtime.open_scan(plan, request, ScanOrder::Unordered)?);
                let vals = drive_worker_values(&runtime, Arc::clone(&scan), Some(1)).await?;
                vortex_ensure!(!vals.is_empty(), "Expected at least one batch before drop");
                scan.cancel();
            }

            tokio::time::timeout(Duration::from_secs(3), runtime.pump().wait_for_idle())
                .await
                .expect("cancelled reads did not settle");

            vortex_ensure!(
                accountant.underflows() == 0,
                "Accountant underflowed {} times",
                accountant.underflows()
            );
            vortex_ensure!(
                accountant.reserved_bytes() == 0,
                "Accountant leaked {} B after LIMIT 10 / early stream drop",
                accountant.reserved_bytes()
            );
            vortex_ensure!(
                runtime.budget().active_bytes() == 0 && runtime.budget().resident_bytes() == 0,
                "SegmentBudget leaked bytes after early stream drop: {:?}",
                runtime.budget()
            );

            Ok(())
        })
    }

    #[test]
    fn accountant_rejection_evicts_cache_backpressures_and_surfaces_hard_oom_cleanly()
    -> VortexResult<()> {
        block_on_rt(async {
            // Budget soft cap = 512 KiB, external host accountant hard cap = 128 KiB!
            let accountant = StrictHostAccountant::new(128 * 1024);
            let budget = SegmentBudget::new(512 * 1024)
                .with_accountant(Arc::clone(&accountant) as Arc<dyn HostMemoryAccountant>);

            // 1. Acquire 48 KiB active permit.
            let key0 = PioneerKey::new(0, 0, 0);
            let _reg0 = budget.register_pioneer(key0);
            let permit_a =
                match budget.try_acquire_checked(48 * 1024, BudgetIntent::RankedDemand(key0))? {
                    BudgetAcquire::Granted(p) => p,
                    other => return Err(vortex_err!("expected Granted, got {other:?}")),
                };
            vortex_ensure!(accountant.reserved_bytes() == 48 * 1024, "expected 48 KiB");

            // 3. Request 64 KiB `Demand`: exceeds 128 KiB accountant unless LRU cache evicts!
            //    `SegmentBudget` must evict cached segments (shrinking accountant) and grant cleanly!
            let permit_b =
                match budget.try_acquire_checked(64 * 1024, BudgetIntent::RankedDemand(key0))? {
                    BudgetAcquire::Granted(p) => p,
                    other => {
                        return Err(vortex_err!(
                            "expected Granted after cache eviction, got {other:?}"
                        ));
                    }
                };
            vortex_ensure!(
                accountant.reserved_bytes() <= 128 * 1024,
                "accountant exceeded 128 KiB cap: {}",
                accountant.reserved_bytes()
            );

            // 4. With 112 KiB active in permits and 0 B cache left, requesting another 64 KiB
            //    MUST backpressure (`Blocked(waiter)`), NOT fail with OOM!
            let waiter = match budget
                .try_acquire_checked(64 * 1024, BudgetIntent::RankedDemand(key0))?
            {
                BudgetAcquire::Blocked(w) => w,
                other => return Err(vortex_err!("expected Blocked backpressure, got {other:?}")),
            };
            vortex_ensure!(accountant.rejections() > 0, "expected accountant rejection");

            drop(permit_a);
            drop(permit_b);
            vortex_ensure!(waiter.has_advanced(), "waiter must advance on permit drop");
            vortex_ensure!(
                accountant.reserved_bytes() == 0,
                "expected 0 B after permit drop, got {}",
                accountant.reserved_bytes()
            );

            // 5. With `0 B` active (`active_bytes == 0`), a single 256 KiB request (> 128 KiB cap)
            //    cannot succeed even as Global Pioneer -> `try_acquire_checked` surfaces `Err` with 0 B leak!
            let oom_res = budget.try_acquire_checked(256 * 1024, BudgetIntent::RankedDemand(key0));
            vortex_ensure!(
                oom_res.is_err(),
                "expected hard OOM error when single segment exceeds empty accountant"
            );
            vortex_ensure!(
                accountant.reserved_bytes() == 0 && budget.active_bytes() == 0,
                "0 B must remain reserved after hard OOM rejection"
            );

            // 6. End-to-end scan over `ScanRuntime` with an oversized 64 KiB morsel against a 16 KiB
            //    `StrictHostAccountant`: worker surfaces the OOM error cleanly without hanging!
            let tiny_acc = StrictHostAccountant::new(16 * 1024);
            let tiny_rt = ScanRuntime::builder()
                .with_memory_budget_bytes(16 * 1024)
                .with_accountant(Arc::clone(&tiny_acc) as Arc<dyn HostMemoryAccountant>)
                .build();
            let payload = encode_i64_payload(0, 8_192); // 64 KiB single morsel > 16 KiB accountant!
            let obj_id = tiny_rt.register_memory_object(
                ObjectSpec::new(
                    ObjectIdentity::named("mem://oversized_oom.bin"),
                    4,
                    None,
                    Some(payload.len() as u64),
                ),
                payload,
            );
            let (plan, request) = SingleI64Table::build_morsel_plan(obj_id, 1, 8_192);
            let scan_err = drain_scan_values(&tiny_rt, plan, request, 1).await;
            vortex_ensure!(
                scan_err.is_err(),
                "Expected scan over 64 KiB morsel with 16 KiB hard accountant to surface OOM Err"
            );
            vortex_ensure!(
                tiny_acc.reserved_bytes() == 0 && tiny_acc.underflows() == 0,
                "Accountant must remain at exact 0 B after scan OOM rejection"
            );

            Ok(())
        })
    }

    #[test]
    fn coalesce_fallback_and_held_eviction_never_orphan_entries_or_spurious_oom() -> VortexResult<()>
    {
        // Regression test for #588 (1) & (3):
        // Keep 16 KiB externally occupied through the first admission.
        let accountant = StrictHostAccountant::new(48 * 1024);
        accountant.try_grow(16 * 1024)?;
        let budget = SegmentBudget::new(128 * 1024)
            .with_accountant(Arc::clone(&accountant) as Arc<dyn HostMemoryAccountant>);
        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), Some(budget)));
        let obj = sched.register(ObjectSpec::new(
            ObjectIdentity::named("mem://coalesce_rollback_and_held.bin"),
            4,
            Some(CoalesceConfig::new(64 * 1024, 64 * 1024)),
            Some(256 * 1024),
        ));

        // Part A. A dense 48 KiB batch owns all three slices. With only
        // 32 KiB free, fall back to the seed and preserve both siblings.
        let scope = sched.scope();
        let mut sess = scope.session();
        let mut format_session = scope.session();
        let mut cx = IoContext::new(&scope, &mut format_session);
        let mut wave = cx.submit_fetch(
            [0, 1, 2].map(|i| ReadTarget::new(obj, ByteRead::range(i * 16 * 1024, 16 * 1024))),
            FetchPriority::Normal,
        );
        let mut phys = Vec::new();
        while phys.len() < 3 {
            let Some((read, ack)) = sched.issue_reads(None, 1).next() else {
                break;
            };
            if phys.is_empty() {
                assert_eq!(read.read.len(), 16 * 1024);
                assert!(accountant.rejections() > 0);
                accountant.shrink(16 * 1024);
            }
            ack.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(0x33, read.read.len())),
                None,
            )));
            phys.push(read);
        }
        let ReadBatchStep::Ready(buffers) = wave.poll() else {
            panic!("orphaned sibling")
        };
        assert_eq!(
            buffers?.iter().map(|buf| buf.len()).collect::<Vec<_>>(),
            [16 * 1024; 3]
        );
        drop(wave);
        assert_eq!(accountant.reserved_bytes(), 0);

        // Part B (#3): Retain 32 KiB backing through `DemandEntryState::Held` (while `in_use == 0`!),
        // then submit a 24 KiB `Fetch(Demand)` read -> `take_reads` MUST evict `DemandEntryState::Held` instead of OOMing!
        let hold_scope = sched.scope();
        let mut hold_sess = hold_scope.session();
        let seed = ReadTarget::new(obj, ByteRead::range(64 * 1024, 1024));
        let _ = hold_sess.submit(
            ReadTarget::new(obj, ByteRead::range(65 * 1024, 31 * 1024)),
            IoIntent::Hint(ReadHint::Announce),
        );
        let _ = hold_sess.submit(seed, IoIntent::Hint(ReadHint::Prefetch));
        hold_scope.flush(&mut hold_sess);
        phys.clear();
        vortex_ensure!(
            sched.take_reads(2, &mut phys) == 1,
            "expected 1 coalesced read"
        );
        sched.complete(
            phys[0].id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(0x77, phys[0].read.len())),
                None,
            )),
        );
        hold_sess.release(seed);
        hold_scope.flush(&mut hold_sess);
        vortex_ensure!(
            sched.resource_snapshot().reclaimable_host_bytes == 31 * 1024
                && accountant.reserved_bytes() == 32 * 1024,
            "expected 31 KiB indexed on one 32 KiB backing, got {}",
            accountant.reserved_bytes()
        );

        // Now request 24 KiB while `active_bytes == 0` and `Held == 31 KiB` (31 + 24 = 55 KiB > 48 KiB cap!).
        let r_after = sess.submit(
            ReadTarget::new(obj, ByteRead::range(128 * 1024, 24 * 1024)),
            IoIntent::Fetch(FetchPriority::Normal),
        );
        scope.flush(&mut sess);

        phys.clear();
        vortex_ensure!(
            sched.take_reads(2, &mut phys) == 1,
            "Held eviction must unblock 24 KiB Demand read without spurious OOM"
        );
        sched.complete(
            phys[0].id,
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(0x99, phys[0].read.len())),
                None,
            )),
        );
        let mut after_done = Vec::new();
        vortex_ensure!(
            sess.poll_completions(&mut after_done) == 1,
            "expected completion"
        );
        vortex_ensure!(
            after_done[0].request_id == r_after && after_done[0].result.is_ok(),
            "ok"
        );
        drop(after_done);
        drop(hold_scope);
        drop(scope);
        vortex_ensure!(
            accountant.reserved_bytes() == 0 && accountant.underflows() == 0,
            "expected 0 B and 0 underflows, got reserved={} underflows={}",
            accountant.reserved_bytes(),
            accountant.underflows()
        );

        Ok(())
    }

    // These tests control storage completions explicitly. Allow dependency
    // discovery before the wait, but never consume a terminal decode here.
    fn plan_until_blocked(worker: &mut ScanWorker) -> VortexResult<Waiter> {
        loop {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) if work.unlocks_io() => {
                    worker.complete(work.execute())?;
                }
                ScanWorkerProgress::Blocked(waiter) => return Ok(waiter),
                other => panic!("expected dependency work or a storage wait, got {other:?}"),
            }
        }
    }

    #[test]
    fn a_peer_waiting_for_storage_can_release_a_ready_siblings_grant() -> VortexResult<()> {
        for paused in [false, true] {
            run_peer_release(paused)?;
        }
        Ok(())
    }

    fn run_peer_release(paused: bool) -> VortexResult<()> {
        struct Retry(Arc<IoScheduler>, AtomicUsize);
        impl Wake for Retry {
            fn wake(self: Arc<Self>) {
                self.1.fetch_add(1, Ordering::SeqCst);
                assert_eq!(self.0.issue_reads(None, 1).len(), 0);
            }
        }
        const CAP: usize = 32 * 1024;
        let accountant = StrictHostAccountant::new(CAP);
        let rt = ScanRuntime::builder()
            .with_memory_budget_bytes(CAP)
            .with_accountant(accountant.clone())
            .with_io_limits(IoLimits::new(CAP, 4))
            .build();
        let data = encode_i64_payload(0, 16 * 2048);
        let obj = rt.register_memory_object(
            ObjectSpec::new(
                ObjectIdentity::named("shared-backing"),
                4,
                Some(CoalesceConfig::new(CAP as u64, CAP as u64)),
                Some(data.len() as u64),
            ),
            data,
        );
        let (plan, request) = SingleI64Table::build_morsel_plan(obj, 16, 2048);
        let scan = rt.open_scan(plan, request, ScanOrder::Unordered)?;
        let mut first = scan.worker();
        plan_until_blocked(&mut first)?;
        let mut peer = scan.worker();
        let io = rt.scheduler();
        let mut pair = io.issue_reads(None, 2);
        let (first_read, first_ack) = pair.next().unwrap();
        let (read, ack) = pair.next().unwrap();
        assert_eq!(first_read.read.len(), CAP / 2);
        assert_eq!(read.read.len(), CAP / 2);
        let parked = plan_until_blocked(&mut peer)?;
        assert!(io.resource_snapshot().queued_logical_reads > 0);
        if paused {
            first.pause();
        }
        first_ack.complete(rt.io_router().execute_read_sync(&first_read).unwrap());
        let retry = Arc::new(Retry(Arc::clone(io), AtomicUsize::new(0)));
        let reg = rt
            .budget()
            .waiter()
            .register_scoped(Waker::from(retry.clone()))
            .unwrap();
        ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
        assert_eq!(retry.1.load(Ordering::SeqCst), 1);
        drop(reg);
        let ScanWorkerProgress::Batch(a) = first.step_inline()? else {
            panic!("missing first batch")
        };
        assert!(parked.has_advanced());
        // The first batch released its half. An independent allocation
        // consumes it, leaving the ready sibling as the only local credit.
        assert_eq!(accountant.reserved_bytes(), CAP / 2);
        accountant.try_grow(CAP / 2)?;
        // Stop polling the owner. A host rejection here must not fail the
        // peer. It has a runnable sibling in the owner's stealable queue.
        assert_eq!(accountant.reserved_bytes(), CAP);
        assert_eq!(io.issue_reads(None, 1).len(), 0);
        let ScanWorkerProgress::Batch(b) = peer.step_inline()? else {
            panic!("peer did not resume the second batch")
        };
        let mut ctx = scan.session().create_execution_ctx();
        let mut out = Vec::new();
        extract_struct_i64(a, &mut ctx, &mut out)?;
        extract_struct_i64(b, &mut ctx, &mut out)?;
        accountant.shrink(CAP / 2);
        assert_eq!(out, (0..4096).collect::<Vec<i64>>());
        assert_eq!(accountant.reserved_bytes(), 0);
        assert_eq!(io.issue_reads(None, 1).len(), 1);
        scan.cancel();
        assert_eq!(accountant.underflows(), 0);
        Ok(())
    }

    #[test]
    fn paused_lookahead_releases_its_own_backing_and_replays_only_when_claimed() -> VortexResult<()>
    {
        const CAP: usize = 32 * 1024;
        for (handoff, cancel) in [(false, false), (true, false), (true, true)] {
            let accountant = StrictHostAccountant::new(CAP);
            let rt = ScanRuntime::builder()
                .with_memory_budget_bytes(CAP)
                .with_accountant(accountant.clone())
                .with_io_limits(IoLimits::new(CAP, 4))
                .build();
            let obj = rt.register_memory_object(
                ObjectSpec::new(
                    ObjectIdentity::named("paused"),
                    4,
                    Some(CoalesceConfig::new(CAP as u64, CAP as u64)),
                    Some(CAP as u64),
                ),
                encode_i64_payload(0, 4096),
            );
            let (plan, request) = SingleI64Table::build_morsel_plan(obj, 2, 2048);
            let scan = rt.open_scan(plan, request, ScanOrder::Unordered)?;
            let mut owner = scan.worker();
            let io = rt.scheduler();
            plan_until_blocked(&mut owner)?;
            let reads = io.issue_reads(None, 2);
            assert_eq!(reads.len(), 2);
            for (read, ack) in reads {
                assert_eq!(read.read.len(), CAP / 2);
                ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
            }
            let ScanWorkerProgress::Batch(first) = owner.step_inline()? else {
                panic!("missing first batch")
            };
            let mut ctx = scan.session().create_execution_ctx();
            let mut out = Vec::new();
            extract_struct_i64(first, &mut ctx, &mut out)?;
            assert_eq!(accountant.reserved_bytes(), CAP / 2);
            let peer = rt.register_memory_object(
                ObjectSpec::nvme("independent", Some(CAP as u64)),
                encode_i64_payload(10, 4096),
            );
            let scope = io.scope();
            let mut builder = ReadBatchBuilder::default();
            builder.add_fetch(ReadTarget::new(peer, ByteRead::range(0, CAP as u32)));
            let other = scope.submit_batch(&mut scope.session(), builder, FetchPriority::Normal);
            let (read, ack) = io
                .issue_reads(None, 1)
                .next()
                .expect("idle slab must be reclaimable");
            assert_eq!(read.object, peer);
            ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
            assert!(matches!(other.poll(), ReadBatchStep::Ready(Ok(_))));
            assert_eq!(accountant.reserved_bytes(), 0);
            assert!(!io.has_pending_io());
            if handoff {
                let successor = scan.worker();
                drop(owner);
                owner = successor;
            }
            if cancel {
                scan.cancel();
                drop(owner);
                assert_eq!(io.issue_reads(None, 1).len(), 0);
                assert_eq!(accountant.reserved_bytes(), 0);
                continue;
            }
            assert!(matches!(owner.step()?, ScanWorkerProgress::Blocked(_)));
            let (read, ack) = io
                .issue_reads(None, 1)
                .next()
                .expect("claim must restore one missing range");
            assert_eq!(read.object, obj);
            assert_eq!(read.read, ByteRead::range(16384, 16384));
            ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
            let ScanWorkerProgress::Batch(last) = owner.step_inline()? else {
                panic!("lost continuation")
            };
            extract_struct_i64(last, &mut ctx, &mut out)?;
            assert_eq!(out, (0..4096).collect::<Vec<i64>>());
            assert_eq!(accountant.reserved_bytes(), 0);
            assert_eq!(accountant.underflows(), 0);
            assert!(matches!(owner.step()?, ScanWorkerProgress::Done));
        }
        Ok(())
    }

    #[test]
    fn a_parked_peer_can_finish_both_payloads_after_a_pause_or_a_lost_pull() -> VortexResult<()> {
        for metered in [false, true] {
            for order in [ScanOrder::Unordered, ScanOrder::RowOrdered] {
                for (explicit, resume_owner) in [(true, false), (false, true), (false, false)] {
                    const CAP: usize = 16384;
                    let accountant = StrictHostAccountant::new(CAP);
                    let builder = ScanRuntime::builder().with_memory_budget_bytes(2 * CAP);
                    let rt = if metered {
                        builder
                            .with_accountant(accountant.clone())
                            .with_io_limits(IoLimits::new(2 * CAP, 2))
                    } else {
                        builder.with_io_limits(IoLimits::new(CAP, 2))
                    }
                    .build();
                    let obj = rt.register_memory_object(
                        ObjectSpec::object_storage("adopt", Some((2 * CAP) as u64)),
                        encode_i64_payload(0, 4096),
                    );
                    let (plan, request) = SingleI64Table::build_morsel_plan(obj, 2, 2048);
                    let scan = rt.open_scan(plan, request, order)?;
                    let mut owner = scan.worker();
                    plan_until_blocked(&mut owner)?;
                    let io = rt.scheduler();
                    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
                    assert_eq!(read.read, ByteRead::range(0, CAP as u32));
                    let mut peer = scan.worker();
                    if explicit {
                        owner.pause();
                        ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
                        assert_eq!(accountant.reserved_bytes(), if metered { CAP } else { 0 });
                    } else {
                        let wait = plan_until_blocked(&mut peer)?;
                        ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
                        assert!(wait.has_advanced(), "notified owner left peer asleep");
                    }
                    let consumer = if resume_owner { &mut owner } else { &mut peer };
                    let ScanWorkerProgress::Batch(head) = consumer.step_inline()? else {
                        panic!("lost head")
                    };
                    let mut out = Vec::new();
                    extract_struct_i64(head, &mut scan.session().create_execution_ctx(), &mut out)?;
                    assert_eq!(out, (0..2048).collect::<Vec<_>>());
                    plan_until_blocked(&mut peer)?;
                    let (read, ack) = io
                        .issue_reads(None, 1)
                        .next()
                        .expect("peer must drive the next slot");
                    assert_eq!(read.read, ByteRead::range(CAP as u64, CAP as u32));
                    ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
                    let ScanWorkerProgress::Batch(batch) = peer.step_inline()? else {
                        panic!("peer lost the second input")
                    };
                    extract_struct_i64(
                        batch,
                        &mut scan.session().create_execution_ctx(),
                        &mut out,
                    )?;
                    assert_eq!(out, (0..4096).collect::<Vec<_>>());
                    scan.cancel();
                    drop((owner, peer));
                    assert_eq!(accountant.reserved_bytes(), 0);
                }
            }
        }
        Ok(())
    }

    #[derive(Debug)]
    struct AliasLeaf(Arc<RawI64MorselLeaf>);

    impl LeafNode for AliasLeaf {
        fn has_fixed_inputs(&self) -> bool {
            self.0.has_fixed_inputs()
        }
        fn row_count(&self) -> u64 {
            self.0.row_count()
        }
        fn dtype(&self) -> &DType {
            self.0.dtype()
        }
        fn reads(
            &self,
            rows: &RowSet,
            _: &scandal::plan::ReadBuffers,
            out: &mut Vec<IoRequest>,
        ) -> VortexResult<scandal::plan::ReadDiscovery> {
            self.0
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
            let mut requests = Vec::new();
            self.reads(rows, &scandal::plan::ReadBuffers::empty(), &mut requests)
                .expect("leaf reads");
            let handle = bufs.get(&requests[0].target).unwrap();
            let buf = Buffer::<i64>::from_byte_buffer(handle.as_host().clone());
            assert_eq!(rows.len(), self.row_count());
            Ok(PrimitiveArray::new(buf, Validity::NonNullable).into_array())
        }
    }

    #[derive(Debug)]
    struct Gate {
        driver: Arc<YieldingAsyncDriver>,
        resume: Notify,
    }

    impl HostIoDriver for Gate {
        fn execute_read<'a>(
            &'a self,
            read: PhysicalRead,
        ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
            Box::pin(async move {
                self.resume.notified().await;
                self.driver.execute_read(read).await
            })
        }
        fn drive_sync(&self, _: &IoScheduler, _: usize) -> vortex_error::VortexResult<usize> {
            Ok(0)
        }
    }

    #[test]
    fn aggregate_future_reserves_the_run_before_its_first_poll() -> VortexResult<()> {
        block_on_rt(async {
            let rt = ScanRuntime::builder().build();
            let gate = Arc::new(Gate {
                driver: YieldingAsyncDriver::new(0),
                resume: Notify::new(),
            });
            let obj = rt
                .register_custom_object(ObjectSpec::nvme("sum", Some(16384)), gate.clone())
                .expect("compatible scheduler");
            gate.driver.insert(obj, encode_i64_payload(0, 2048));
            let leaf = AliasLeaf(RawI64MorselLeaf::new(obj, 0, 2048));
            let sum = AggRequest::root(
                leaf.dtype().clone(),
                SumV2.bind(NumericalAggregateOpts::default()),
            );
            let request = ScanRequest::new(None, Emit::scalar_aggregate(vec![sum]));
            let scan = Arc::new(rt.open_scan(
                Arc::new(Plan::Leaf(Arc::new(leaf))),
                request,
                ScanOrder::Unordered,
            )?);
            // Reject incompatible hosts before leasing this run. The valid
            // siblings below must still see the complete sum.
            let driver = Arc::new(MemoryObjectDriver::new());
            assert!(SyncArrayScanner::try_new(scan.clone(), 1, driver.clone()).is_err());
            let wrong = SharedIoPump::try_new(
                Arc::new(IoScheduler::new(IoLimits::default(), None)),
                driver.clone(),
            )
            .expect("compatible scheduler");
            let closed = SharedIoPump::try_new(scan.scheduler().clone(), driver)
                .expect("compatible scheduler");
            closed.shutdown();
            for pump in [wrong, closed] {
                let mut invalid = Box::pin(pump.drive_aggregate(scan.clone()));
                assert!(matches!(futures::poll!(&mut invalid), Poll::Ready(Err(_))));
                assert_eq!(pump.active_transport_users(), 0);
                assert!(!scan.is_cancelled());
            }
            let mut first = Box::pin(rt.pump().drive_aggregate(scan.clone()));
            let sibling = rt.pump().drive_aggregate(scan.clone());
            assert_eq!(rt.pump().active_transport_users(), 0);
            assert!(futures::poll!(&mut first).is_pending());
            drop(first);
            assert!(!scan.is_cancelled());
            assert_eq!(rt.pump().active_transport_users(), 0);
            gate.resume.notify_one();
            let mut state = tokio::time::timeout(Duration::from_secs(3), sibling)
                .await
                .expect("lost aggregate handoff")?;
            assert_eq!(
                state.finish()?[0].as_primitive().as_::<i64>(),
                Some((0_i64..2048).sum())
            );
            assert_eq!(rt.pump().active_transport_users(), 0);
            Ok(())
        })
    }

    #[test]
    fn a_conflicting_discovery_cannot_publish_to_the_block_cache() {
        block_on_rt(async {
            let rt = ScanRuntime::builder()
                .with_block_cache_tiered(64, 64, 8)
                .build();
            let io = rt.scheduler();
            let gate = Arc::new(Gate {
                driver: YieldingAsyncDriver::new(0),
                resume: Notify::new(),
            });
            let id = rt
                .register_custom_object(
                    ObjectSpec::new(ObjectIdentity::immutable("race", "A"), 2, None, None),
                    gate.clone(),
                )
                .expect("compatible scheduler");
            gate.driver.insert(id, Bytes::from_static(b"rejected"));
            let scope = io.scope();
            let fetch = |offset| {
                let mut b = ReadBatchBuilder::default();
                b.add_fetch(ReadTarget::new(id, ByteRead::range(offset, 8)));
                scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal)
            };
            let stale = fetch(0);
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            let mut task = rt.io_router().execute_read_with_scheduler(read, Some(io));
            assert!(futures::poll!(&mut task).is_pending());
            let winner = fetch(8);
            let (_, other) = io.issue_reads(None, 1).next().unwrap();
            other.complete(Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::full(3, 8)),
                Some(16),
            )));
            assert!(matches!(winner.poll(), ReadBatchStep::Ready(Ok(_))));
            gate.resume.notify_one();
            ack.complete(task.await);
            assert!(matches!(stale.poll(), ReadBatchStep::Ready(Err(_))));
            assert_eq!(io.object_len(id), Some(16));
            assert_eq!(rt.block_cache_resident_bytes(), 0);
            gate.driver
                .insert(id, Bytes::from_static(b"accepted........"));
            let retry = fetch(0);
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            gate.resume.notify_one();
            ack.complete(
                rt.io_router()
                    .execute_read_with_scheduler(read, Some(io))
                    .await,
            );
            let ReadBatchStep::Ready(Ok(out)) = retry.poll() else {
                panic!("valid read failed")
            };
            assert_eq!(out[0].as_host().as_slice(), b"accepted");
            assert_eq!(gate.driver.physical_reads(), 2);
            assert_eq!(rt.block_cache_resident_bytes(), 8);
        });
    }

    #[derive(Debug)]
    struct FaultyBlock {
        synchronous: bool,
        first: Option<(usize, u64)>,
        calls: AtomicUsize,
        accountant: Arc<StrictHostAccountant>,
    }

    struct CheckedPayload {
        bytes: Vec<u8>,
        accountant: Arc<StrictHostAccountant>,
        charged: usize,
    }
    impl AsRef<[u8]> for CheckedPayload {
        fn as_ref(&self) -> &[u8] {
            &self.bytes
        }
    }
    impl Drop for CheckedPayload {
        fn drop(&mut self) {
            assert!(
                self.accountant.reserved_bytes() >= self.charged,
                "payload outlived its grant"
            );
        }
    }

    impl FaultyBlock {
        fn read(&self, request: &PhysicalRead) -> SharedVortexResult<PhysicalReadResult> {
            let (len, size) = if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
                assert_eq!(request.read.len(), 8);
                self.first
                    .ok_or_else(|| Arc::new(vortex_err!("injected wide read error")))?
            } else {
                assert_eq!(self.accountant.reserved_bytes(), request.read.len());
                (request.read.len(), 8)
            };
            Ok(PhysicalReadResult::new(
                BufferHandle::new_host(ByteBuffer::from(Bytes::from_owner(CheckedPayload {
                    bytes: vec![17; len],
                    accountant: self.accountant.clone(),
                    charged: self.accountant.reserved_bytes(),
                }))),
                Some(size),
            ))
        }
    }
    impl HostIoDriver for FaultyBlock {
        fn mode(&self) -> scandal::host::IoDriverMode {
            if self.synchronous {
                scandal::host::IoDriverMode::Sync
            } else {
                scandal::host::IoDriverMode::Async
            }
        }
        fn execute_read_sync(
            &self,
            request: &PhysicalRead,
        ) -> Option<SharedVortexResult<PhysicalReadResult>> {
            self.synchronous.then(|| self.read(request))
        }
        fn execute_read<'a>(
            &'a self,
            request: PhysicalRead,
        ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
            Box::pin(async move { self.read(&request) })
        }
        fn drive_sync(&self, _: &IoScheduler, _: usize) -> vortex_error::VortexResult<usize> {
            Ok(0)
        }
    }

    #[test]
    fn a_route_hint_cannot_override_the_registered_extent_or_hide_a_conflict() {
        block_on_rt(async {
            for synchronous in [true, false] {
                for conflicting in [true, false] {
                    let rt = ScanRuntime::builder()
                        .with_block_cache_tiered(64, 64, 8)
                        .build();
                    let io = rt.scheduler();
                    let backend = Arc::new(FaultyBlock {
                        synchronous,
                        first: Some((8, if conflicting { 8 } else { 16 })),
                        calls: AtomicUsize::default(),
                        accountant: StrictHostAccountant::new(64),
                    });
                    let id = rt
                        .register_custom_object(ObjectSpec::nvme("hint", Some(16)), backend.clone())
                        .expect("compatible scheduler");
                    rt.io_router()
                        .register_driver_with_size(id, backend.clone(), Some(8))
                        .expect("compatible scheduler");
                    let scope = io.scope();
                    let mut b = ReadBatchBuilder::default();
                    b.add_fetch(ReadTarget::new(id, ByteRead::range(0, 4)));
                    b.add_announce(ReadTarget::new(id, ByteRead::range(4, 4)));
                    let batch = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
                    let (read, ack) = io.issue_reads(None, 1).next().unwrap();
                    assert_eq!(read.read.len(), 8);
                    let result = if synchronous {
                        rt.io_router().execute_read_sync(&read).unwrap()
                    } else {
                        rt.io_router().execute_read(read).await
                    };
                    ack.complete(result);
                    assert_eq!(io.issue_reads(None, 1).len(), 0);
                    if conflicting {
                        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
                        assert_eq!(rt.block_cache_resident_bytes(), 0);
                    } else {
                        assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
                        assert_eq!(rt.block_cache_resident_bytes(), 8);
                    }
                    assert_eq!(io.object_len(id), Some(16));
                    assert_eq!(backend.calls.load(Ordering::SeqCst), 1);
                }
            }
        });
    }

    #[test]
    fn only_an_accepted_response_can_teach_the_router_an_extent() {
        block_on_rt(async {
            for synchronous in [false, true] {
                for first in [None, Some((5, 8)), Some((8, 6)), Some((8, u64::MAX))] {
                    for discovery in [false, true] {
                        let accountant = StrictHostAccountant::new(16);
                        let rt = ScanRuntime::builder()
                            .with_memory_budget_bytes(16)
                            .with_accountant(accountant.clone())
                            .with_io_limits(IoLimits::new(8, 1))
                            .with_block_cache_tiered(16, 16, 8)
                            .build();
                        let io = rt.scheduler();
                        let driver = Arc::new(FaultyBlock {
                            synchronous,
                            first,
                            calls: AtomicUsize::default(),
                            accountant: accountant.clone(),
                        });
                        let id = rt
                            .register_custom_object(
                                ObjectSpec::new(
                                    ObjectIdentity::immutable("discovery", "v"),
                                    1,
                                    None,
                                    (!discovery).then_some(8),
                                ),
                                driver.clone(),
                            )
                            .expect("compatible scheduler");
                        let scope = io.scope();
                        let conflict = !discovery && first.is_some_and(|(_, n)| n != 8);
                        for attempt in 0..=usize::from(discovery) {
                            let mut b = ReadBatchBuilder::default();
                            let target = if discovery {
                                ByteRead::suffix(8)
                            } else {
                                ByteRead::range(3, 1)
                            };
                            b.add_fetch(ReadTarget::new(id, target));
                            let batch =
                                scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
                            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
                            let result = if synchronous {
                                rt.io_router().execute_read_sync(&read).unwrap()
                            } else {
                                rt.io_router()
                                    .execute_read_with_scheduler(read, Some(io))
                                    .await
                            };
                            assert_eq!(io.in_flight_bytes(), target.len());
                            ack.complete(result);
                            if (discovery && attempt == 0) || conflict {
                                assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
                                assert_eq!(io.object_len(id), conflict.then_some(8));
                            } else {
                                let ReadBatchStep::Ready(Ok(out)) = batch.poll() else {
                                    panic!("exact read did not recover")
                                };
                                assert_eq!(out[0].as_host().as_slice(), vec![17; target.len()]);
                                assert_eq!(io.object_len(id), Some(8));
                            }
                            if attempt == 0 {
                                assert_eq!(
                                    rt.block_cache_resident_bytes(),
                                    0,
                                    "sync={synchronous} discovery={discovery} response={first:?}"
                                );
                            }
                            let _ = rt.clear_caches();
                            scope.clear();
                            assert_eq!(accountant.reserved_bytes(), 0);
                        }
                        assert_eq!(
                            driver.calls.load(Ordering::SeqCst),
                            if conflict { 1 } else { 2 }
                        );
                    }
                }
            }
        })
    }

    #[test]
    fn a_late_join_never_needs_copy_credit_while_another_block_is_expanded() {
        block_on_rt(async {
            for (cache, cancel) in [(false, false), (true, false), (true, true)] {
                let accountant = StrictHostAccountant::new(17);
                let builder = ScanRuntime::builder()
                    .with_memory_budget_bytes(32)
                    .with_accountant(accountant.clone())
                    .with_io_limits(IoLimits::new(16, 2));
                let rt = if cache {
                    builder.with_block_cache_tiered(32, 32, 8)
                } else {
                    builder
                }
                .build();
                let io = rt.scheduler();
                let gate = Arc::new(Gate {
                    driver: YieldingAsyncDriver::new(0),
                    resume: Notify::new(),
                });
                let block = rt
                    .register_custom_object(ObjectSpec::nvme("block", Some(8)), gate.clone())
                    .expect("compatible scheduler");
                gate.driver.insert(block, Bytes::from_static(b"abcdefgh"));
                let file = io.register(ObjectSpec::nvme("join", Some(8)));
                let scope = io.scope();
                let fetch = |id, read| {
                    let mut b = ReadBatchBuilder::default();
                    b.add_fetch(ReadTarget::new(id, read));
                    scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal)
                };
                let original = fetch(file, ByteRead::range(0, 8));
                let (_, weak) = io.issue_reads(None, 1).next().unwrap();
                let neighbor = fetch(block, ByteRead::range(1, 1));
                let (request, ack) = io.issue_reads(None, 1).next().unwrap();
                let mut task = rt
                    .io_router()
                    .execute_read_with_scheduler(request, Some(io));
                assert!(futures::poll!(&mut task).is_pending());
                assert_eq!(accountant.reserved_bytes(), if cache { 17 } else { 9 });
                let align = Alignment::new(16);
                let late = fetch(file, ByteRead::range_aligned(0, 8, align));
                let raw = ByteBuffer::copy_from_preferred_aligned([7; 9], align, None)
                    .slice_unaligned(1..);
                weak.complete(Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(raw),
                    None,
                )));
                assert!(!original.is_ready() && !late.is_ready());
                let (read, retry) = io.issue_reads(None, 1).next().unwrap();
                assert_eq!(read.read.alignment(), align);
                let bytes = ByteBuffer::copy_from_aligned([7; 8], align);
                retry.complete(Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(bytes),
                    None,
                )));
                for b in [original, late] {
                    let ReadBatchStep::Ready(Ok(out)) = b.poll() else {
                        panic!("missing funded join")
                    };
                    assert!(out[0].is_aligned_to(align));
                    assert_eq!(out[0].as_host().as_slice(), &[7; 8]);
                }
                if cancel {
                    drop(task);
                    drop(ack);
                    assert!(matches!(neighbor.poll(), ReadBatchStep::Ready(Err(_))));
                } else {
                    gate.resume.notify_one();
                    ack.complete(task.await);
                    assert!(matches!(neighbor.poll(), ReadBatchStep::Ready(Ok(_))));
                }
                let _ = rt.clear_caches();
                assert_eq!(accountant.reserved_bytes(), 0);
                assert!(!io.has_pending_io());
            }
        })
    }

    #[test]
    fn block_expansion_charges_one_slot_and_only_the_live_extents() -> VortexResult<()> {
        block_on_rt(async {
            for (limit, window, cancel, expanded) in [
                (9, 8, false, true),
                (9, 8, true, true),
                (8, 8, false, false),
                (9, 7, false, false),
            ] {
                let accountant = StrictHostAccountant::new(limit);
                let rt = ScanRuntime::builder()
                    .with_memory_budget_bytes(16)
                    .with_accountant(accountant.clone())
                    .with_io_limits(IoLimits::new(window, 1))
                    .with_block_cache_tiered(16, 16, 8)
                    .build();
                let io = rt.scheduler();
                let gate = Arc::new(Gate {
                    driver: YieldingAsyncDriver::new(0),
                    resume: Notify::new(),
                });
                let identity = ObjectIdentity::immutable("extent", "A");
                let id = rt
                    .register_custom_object(
                        ObjectSpec::new(identity.clone(), 1, None, Some(8)),
                        gate.clone(),
                    )
                    .expect("compatible scheduler");
                gate.driver.insert(id, Bytes::from_static(b"abcdefgh"));
                let scope = io.scope();
                let mut request = ReadBatchBuilder::default();
                request.add_fetch(ReadTarget::new(id, ByteRead::range(3, 1)));
                let batch =
                    scope.submit_batch(&mut scope.session(), request, FetchPriority::Normal);
                let (read, ack) = io.issue_reads(None, 1).next().unwrap();
                let mut task = rt.io_router().execute_read_with_scheduler(read, Some(io));
                assert!(futures::poll!(&mut task).is_pending());
                assert_eq!(io.in_flight_reads(), 1);
                assert_eq!(io.in_flight_bytes(), if expanded { 8 } else { 1 });
                assert_eq!(accountant.reserved_bytes(), if expanded { 9 } else { 1 });
                if cancel {
                    drop(task);
                    assert_eq!(io.in_flight_bytes(), 1);
                    assert_eq!(accountant.reserved_bytes(), 1);
                    drop(ack);
                    assert!(matches!(batch.poll(), ReadBatchStep::Ready(Err(_))));
                } else {
                    gate.resume.notify_one();
                    let result = task.await;
                    assert_eq!(io.in_flight_bytes(), 1);
                    ack.complete(result);
                    let ReadBatchStep::Ready(Ok(out)) = batch.poll() else {
                        panic!("missing output")
                    };
                    assert_eq!(out[0].as_host().as_slice(), b"d");
                    let key = RuntimeBlockKey::Versioned(CanonicalFingerprint::block_key(
                        &identity,
                        Some(8),
                        0,
                        8,
                    ));
                    let alias = rt.block_cache().unwrap().get(&key);
                    assert_eq!(alias.is_some(), expanded);
                    assert_eq!(rt.clear_caches(), if expanded { 8 } else { 0 });
                    drop(out);
                    assert_eq!(accountant.reserved_bytes(), if expanded { 8 } else { 0 });
                    drop(alias);
                }
                assert_eq!(io.in_flight_reads(), 0);
                assert_eq!(io.in_flight_bytes(), 0);
                assert_eq!(accountant.reserved_bytes(), 0);
            }
            Ok(())
        })
    }

    struct Signalled(Notify);
    impl Wake for Signalled {
        fn wake(self: Arc<Self>) {
            self.0.notify_one();
        }
    }

    #[test]
    fn a_cancelled_next_never_claims_unrelated_host_progress() -> VortexResult<()> {
        block_on_rt(async {
            const CAP: usize = 16384;
            let accountant = StrictHostAccountant::new(CAP);
            let rt = ScanRuntime::builder()
                .with_memory_budget_bytes(2 * CAP)
                .with_accountant(accountant.clone())
                .with_io_limits(IoLimits::new(CAP, 1))
                .build();
            let gate = Arc::new(Gate {
                driver: YieldingAsyncDriver::new(1),
                resume: Notify::new(),
            });
            let obj = rt
                .register_custom_object(ObjectSpec::nvme("gated", Some(CAP as u64)), gate.clone())
                .expect("compatible scheduler");
            gate.driver.insert(obj, encode_i64_payload(0, 2048));
            let (plan, request) = SingleI64Table::build_morsel_plan(obj, 1, 2048);
            let scan = Arc::new(rt.open_scan(plan, request, ScanOrder::Unordered)?);
            let mut stream = scandal_tokio::ScanArrayStream::try_new(scan, rt.pump().clone())?
                .with_yield_next(false);
            let signal = Arc::new(Signalled(Notify::new()));
            let waker = Waker::from(signal.clone());
            {
                let mut next = stream.next();
                assert!(
                    Pin::new(&mut next)
                        .poll(&mut Context::from_waker(&waker))
                        .is_pending()
                );
            }
            gate.resume.notify_one();
            tokio::time::timeout(Duration::from_secs(3), signal.0.notified())
                .await
                .expect("stream was never notified");
            assert_eq!(accountant.reserved_bytes(), CAP);
            let peer = rt.register_memory_object(
                ObjectSpec::nvme("peer", Some(CAP as u64)),
                encode_i64_payload(0, 2048),
            );
            let scope = rt.scheduler().scope();
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(ReadTarget::new(peer, ByteRead::range(0, CAP as u32)));
            let wave = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
            rt.pump().kick();
            let values = tokio::time::timeout(Duration::from_secs(3), wave.wait())
                .await
                .expect("unpolled stream suppressed a direct consumer")?;
            assert_eq!(values[0].len(), CAP);
            drop(values);
            gate.resume.notify_one();
            let result = tokio::time::timeout(Duration::from_secs(3), stream.next())
                .await
                .expect("stream failed to restore input")
                .unwrap()?;
            assert_eq!(result.len(), 2048);
            assert_eq!(gate.driver.physical_reads(), 2);
            drop((result, stream));
            assert_eq!(accountant.reserved_bytes(), 0);
            Ok(())
        })
    }

    #[test]
    fn lost_compute_returns_its_payload_before_the_obligation_wakes_waiters() -> VortexResult<()> {
        struct Retry(Arc<ScanRuntime>);
        impl Wake for Retry {
            fn wake(self: Arc<Self>) {
                let (read, ack) = self
                    .0
                    .scheduler()
                    .issue_reads(None, 1)
                    .next()
                    .expect("discarded input still pinned");
                ack.complete(self.0.io_router().execute_read_sync(&read).unwrap());
            }
        }
        const CAP: usize = 16384;
        struct Fault;
        impl Wake for Fault {
            fn wake(self: Arc<Self>) {
                panic!("injected failed budget wake");
            }
        }
        for mode in 0..5 {
            let accountant = StrictHostAccountant::new(CAP);
            let rt = ScanRuntime::builder()
                .with_memory_budget_bytes(2 * CAP)
                .with_accountant(accountant.clone())
                .with_io_limits(IoLimits::new(CAP, 1))
                .build();
            let obj = rt.register_memory_object(
                ObjectSpec::nvme("offload", Some(CAP as u64)),
                encode_i64_payload(0, 2048),
            );
            let leaf = AliasLeaf(RawI64MorselLeaf::new(obj, 0, 2048));
            let request = ScanRequest::new(None, Emit::project_all(leaf.dtype()));
            let scan = rt.open_scan(
                Arc::new(Plan::Leaf(Arc::new(leaf))),
                request,
                ScanOrder::Unordered,
            )?;
            let mut worker = scan.worker();
            let io = rt.scheduler();
            assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            let held_scope = io.scope();
            let alias = (mode >= 3).then(|| {
                let mut b = ReadBatchBuilder::default();
                b.add_fetch(ReadTarget::new(obj, read.read));
                held_scope.submit_batch(&mut held_scope.session(), b, FetchPriority::Normal)
            });
            ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
            let ScanWorkerProgress::Compute(work) = worker.step()? else {
                panic!("expected decode")
            };
            let peer = rt.register_memory_object(
                ObjectSpec::nvme("next", Some(CAP as u64)),
                encode_i64_payload(0, 2048),
            );
            let scope = io.scope();
            let mut b = ReadBatchBuilder::default();
            b.add_fetch(ReadTarget::new(peer, ByteRead::range(0, CAP as u32)));
            let wave = scope.submit_batch(&mut scope.session(), b, FetchPriority::Normal);
            assert_eq!(io.issue_reads(None, 1).len(), 0);
            if mode >= 3 {
                let _registration = rt
                    .budget()
                    .waiter()
                    .register_scoped(Waker::from(Arc::new(Fault)))
                    .unwrap();
                let lost = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    if mode == 3 {
                        drop(work);
                    } else {
                        drop(work.execute());
                    }
                }));
                assert!(lost.is_err());
                assert!(worker.step().is_err());
                drop(alias);
                drop(wave);
                assert_eq!(accountant.reserved_bytes(), 0);
                continue;
            }
            let _reg = rt
                .budget()
                .waiter()
                .register_scoped(Waker::from(Arc::new(Retry(rt.clone()))))
                .unwrap();
            match mode {
                0 => drop(work),
                1 => drop(work.execute()),
                _ => assert!(scan.worker().complete(work.execute()).is_err()),
            }
            assert_eq!(accountant.reserved_bytes(), CAP);
            assert!(matches!(wave.poll(), ReadBatchStep::Ready(Ok(_))));
            assert_eq!(accountant.reserved_bytes(), 0);
        }
        Ok(())
    }

    struct OneCompute;

    impl WorkerExecutor for OneCompute {
        fn compute_budget(&self) -> usize {
            1
        }
    }

    fn one_grant_sum(
        filtered: bool,
    ) -> VortexResult<(Arc<ScanRuntime>, Arc<StrictHostAccountant>, ScanBuilder)> {
        const CAP: usize = 2048 * size_of::<i64>();
        let accountant = StrictHostAccountant::new(CAP);
        let rt = ScanRuntime::builder()
            .with_memory_budget_bytes(2 * CAP)
            .with_accountant(accountant.clone())
            .with_io_limits(IoLimits::new(CAP, 1))
            .build();
        let obj = rt.register_memory_object(
            ObjectSpec::nvme("sum", Some(CAP as u64)),
            encode_i64_payload(0, 2048),
        );
        let leaf = AliasLeaf(RawI64MorselLeaf::new(obj, 0, 2048));
        let sum = AggRequest::root(
            leaf.dtype().clone(),
            SumV2.bind(NumericalAggregateOpts::default()),
        );
        let filter = filtered
            .then(|| lt(root(), lit(2048_i64)).bind(leaf.dtype()))
            .transpose()?;
        let request = ScanRequest::new(filter, Emit::scalar_aggregate(vec![sum]))
            .with_reorderable_aggregates(|req| req.func().is::<SumV2>());
        let builder = rt.scan_builder(
            Arc::new(Plan::Leaf(Arc::new(leaf))),
            request,
            ScanOrder::Unordered,
        )?;
        Ok((rt, accountant, builder))
    }

    #[test]
    fn tokio_does_not_pause_while_reducing_the_only_input_grant() -> VortexResult<()> {
        block_on_rt(async {
            for windowed in [false, true] {
                let (rt, accountant, builder) = one_grant_sum(true)?;
                let mut run = std::pin::pin!(async {
                    if windowed {
                        let scan = builder.start_partials(NonZeroUsize::new(2048).unwrap())?;
                        let dtype = scan.partial_output_dtype().unwrap().clone();
                        let mut stream = scandal_tokio::ScanArrayStream::try_new(
                            Arc::new(scan),
                            rt.pump().clone(),
                        )?
                        .with_yield_next(false);
                        assert_eq!(vortex_array::stream::ArrayStream::dtype(&stream), &dtype);
                        assert_eq!(stream.next().await.unwrap()?.len(), 1);
                        assert!(stream.next().await.is_none());
                    } else {
                        let mut state =
                            rt.pump().drive_aggregate(Arc::new(builder.start())).await?;
                        assert_eq!(
                            state.finish()?[0].as_primitive().as_::<i64>(),
                            Some((0_i64..2048).sum())
                        );
                    }
                    Ok::<_, vortex_error::VortexError>(())
                });
                // Reads complete inline. At a pause the host can cancel this poll,
                // so a peer must be able to acquire the only grant immediately.
                futures::future::poll_fn(|cx| {
                    let result = run.as_mut().poll(cx);
                    assert_eq!(
                        accountant.reserved_bytes(),
                        0,
                        "paused with a retained input"
                    );
                    result
                })
                .await?;
            }
            Ok(())
        })
    }

    #[test]
    fn partial_computation_stays_runnable_across_host_turns() -> VortexResult<()> {
        const CAP: usize = 16384;
        for mode in 0..3 {
            let (rt, accountant, builder) = one_grant_sum(false)?;
            let scan = builder.start_partials(NonZeroUsize::new(2048).unwrap())?;
            let mut worker = scan.worker();
            let io = rt.scheduler();
            assert!(matches!(worker.step()?, ScanWorkerProgress::Blocked(_)));
            let (read, ack) = io.issue_reads(None, 1).next().unwrap();
            ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
            let mut ctx = scan.session().create_execution_ctx();
            match mode {
                0 => assert!(matches!(worker.step_inline()?, ScanWorkerProgress::Yield)),
                1 => assert!(matches!(
                    worker.drive(&mut ctx, &mut OneCompute)?,
                    ScanWorkerProgress::Yield
                )),
                _ => {
                    let ScanWorkerProgress::Compute(work) = worker.step()? else {
                        panic!("expected decode")
                    };
                    worker.complete(work.execute_with(&mut ctx))?;
                }
            }
            assert_eq!(accountant.reserved_bytes(), CAP);
            let peer = rt.register_memory_object(
                ObjectSpec::nvme("peer", Some(CAP as u64)),
                encode_i64_payload(0, 2048),
            );
            let scope = io.scope();
            let mut request = ReadBatchBuilder::default();
            request.add_fetch(ReadTarget::new(peer, ByteRead::range(0, CAP as u32)));
            let batch = scope.submit_batch(&mut scope.session(), request, FetchPriority::Normal);
            let wake = rt.budget().waiter();
            assert_eq!(io.issue_reads(None, 1).len(), 0);
            assert!(
                !batch.is_ready(),
                "runnable partial mistaken for a pinned export"
            );
            assert!(matches!(
                worker.step_inline()?,
                ScanWorkerProgress::Batch(_)
            ));
            assert!(wake.has_advanced());
            let (read, ack) = io
                .issue_reads(None, 1)
                .next()
                .expect("partial released its input");
            ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
            assert!(matches!(batch.poll(), ReadBatchStep::Ready(Ok(_))));
            assert_eq!(accountant.reserved_bytes(), 0);
        }
        Ok(())
    }

    #[test]
    fn a_later_zero_copy_payload_yields_credit_to_the_delivery_head() -> VortexResult<()> {
        const ROWS: usize = 2048;
        const CAP: usize = ROWS * 8;
        const PARTS: usize = 8;
        for order in [ScanOrder::RowOrdered, ScanOrder::ReverseRowOrdered] {
            let accountant = StrictHostAccountant::new(CAP);
            let rt = ScanRuntime::builder()
                .with_memory_budget_bytes(2 * CAP)
                .with_accountant(accountant.clone())
                .with_io_limits(IoLimits::new(CAP, 1))
                .build();
            let obj = rt.register_memory_object(
                ObjectSpec::nvme("ordered", Some((PARTS * CAP) as u64)),
                encode_i64_payload(0, PARTS * ROWS),
            );
            let dtype = DType::struct_(
                [(
                    "val",
                    DType::Primitive(PType::I64, Nullability::NonNullable),
                )],
                Nullability::NonNullable,
            );
            let parts = (0..PARTS)
                .map(|i| {
                    let leaf = RawI64MorselLeaf::new(obj, (i * CAP) as u64, ROWS as u64);
                    let fields = Arc::new(SingleI64Table {
                        dtype: dtype.clone(),
                        col: Arc::new(Plan::Leaf(Arc::new(AliasLeaf(leaf)))),
                    });
                    Arc::new(Plan::Struct {
                        row_count: ROWS as u64,
                        fields,
                    })
                })
                .collect();
            let plan = Plan::from_partitions(dtype.clone(), parts);
            let scan = rt.open_scan(
                plan,
                ScanRequest::new(None, Emit::project_all(&dtype)),
                order,
            )?;
            let mut head = scan.worker();
            let mut later = scan.worker();
            let io = rt.scheduler();
            let head_wait = plan_until_blocked(&mut head)?;
            plan_until_blocked(&mut later)?;
            let (read, ack) = io
                .issue_reads(Some(later.session_id()), 1)
                .next()
                .expect("admit later input first");
            let start = if order == ScanOrder::ReverseRowOrdered {
                (PARTS - 1) * CAP
            } else {
                0
            };
            assert_ne!(read.read, ByteRead::range(start as u64, CAP as u32));
            ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
            let ScanWorkerProgress::Blocked(later_wait) = later.step()? else {
                panic!("expected ordered wait")
            };
            let mut waits = [Some(head_wait), Some(later_wait)];
            assert_eq!(accountant.reserved_bytes(), CAP);
            let mut out = Vec::new();
            let mut ctx = scan.session().create_execution_ctx();
            let mut done = [false; 2];
            for _ in 0..128 {
                for (idx, worker) in [&mut head, &mut later].into_iter().enumerate() {
                    if done[idx] || waits[idx].as_ref().is_some_and(|w| !w.has_advanced()) {
                        continue;
                    }
                    waits[idx] = None;
                    match worker.step()? {
                        ScanWorkerProgress::Compute(work) => {
                            worker.complete(work.execute())?;
                            continue;
                        }
                        ScanWorkerProgress::Batch(array) => {
                            extract_struct_i64(array, &mut ctx, &mut out)?
                        }
                        ScanWorkerProgress::Done => done[idx] = true,
                        ScanWorkerProgress::Yield => {}
                        ScanWorkerProgress::Blocked(w) => waits[idx] = Some(w),
                    }
                }
                if done == [true, true] {
                    break;
                }
                if let Some((read, ack)) = io.issue_reads(None, 1).next() {
                    ack.complete(rt.io_router().execute_read_sync(&read).unwrap());
                }
            }
            assert_eq!(
                done,
                [true, true],
                "{order:?} stalled at {} rows",
                out.len()
            );
            let mut expected = (0..(PARTS * ROWS) as i64).collect::<Vec<_>>();
            if order == ScanOrder::ReverseRowOrdered {
                expected.reverse();
            }
            assert_eq!(out, expected);
            assert_eq!(accountant.reserved_bytes(), 0);
            assert_eq!(accountant.underflows(), 0);
        }
        Ok(())
    }

    #[test]
    fn sync_inline_pump_drains_backpressured_waves_and_handles_async_transition() -> VortexResult<()>
    {
        // Regression test for #588 (2):
        // 100% synchronous `MemoryObjectDriver` on `ScanRuntime` under a tight
        // 32 KiB `StrictHostAccountant` over 128 KiB data (`8 × 16 KiB` morsels), followed by dynamic
        // registration of an async `YieldingAsyncDriver` object on the SAME runtime!
        block_on_rt(async {
            const CAP_BYTES: usize = 32 * 1024;
            const MORSELS: usize = 16;
            const ROWS_PER_MORSEL: u64 = 2_048; // 16 KiB per morsel -> 128 KiB total (4x cap!)

            let accountant = StrictHostAccountant::new(CAP_BYTES);
            let runtime = ScanRuntime::builder()
                .with_memory_budget_bytes(CAP_BYTES)
                .with_accountant(Arc::clone(&accountant) as Arc<dyn HostMemoryAccountant>)
                .with_io_limits(IoLimits::new(CAP_BYTES, 4))
                .build();

            let total_rows = MORSELS * (ROWS_PER_MORSEL as usize);
            let sync_payload = encode_i64_payload(500, total_rows);
            let sync_obj = runtime.register_memory_object(
                ObjectSpec::new(
                    ObjectIdentity::named("mem://sync_inline_backpressure.bin"),
                    4,
                    Some(CoalesceConfig::new(64 * 1024, 64 * 1024)),
                    Some(sync_payload.len() as u64),
                ),
                sync_payload,
            );

            let (sync_plan, sync_request) =
                SingleI64Table::build_morsel_plan(sync_obj, MORSELS, ROWS_PER_MORSEL);
            let vals_sync = drain_scan_values(&runtime, sync_plan, sync_request, 2).await?;
            vortex_ensure!(vals_sync.len() == total_rows, "sync row count mismatch");

            // Now dynamically register an async driver on the SAME runtime and run sync + async together!
            let async_drv = YieldingAsyncDriver::new(2);
            let async_payload = encode_i64_payload(9_000, total_rows);
            let async_obj = runtime
                .register_custom_object(
                    ObjectSpec::new(
                        ObjectIdentity::named("mem://dynamic_async_transition.bin"),
                        4,
                        Some(CoalesceConfig::new(32 * 1024, 32 * 1024)),
                        Some(async_payload.len() as u64),
                    ),
                    Arc::clone(&async_drv) as Arc<dyn HostIoDriver>,
                )
                .expect("compatible scheduler");
            async_drv.insert(async_obj, async_payload);

            let (p_sync2, request_sync2) =
                SingleI64Table::build_morsel_plan(sync_obj, MORSELS, ROWS_PER_MORSEL);
            let (p_async, request_async) =
                SingleI64Table::build_morsel_plan(async_obj, MORSELS, ROWS_PER_MORSEL);
            let (v_sync2, v_async) = futures::future::try_join(
                drain_scan_values(&runtime, p_sync2, request_sync2, 2),
                drain_scan_values(&runtime, p_async, request_async, 2),
            )
            .await?;
            vortex_ensure!(
                v_sync2.len() == total_rows && v_async.len() == total_rows,
                "mixed sync+async transition row count mismatch"
            );
            vortex_ensure!(
                accountant.reserved_bytes() == 0 && accountant.underflows() == 0,
                "expected 0 B after sync+async transition, got {}",
                accountant.reserved_bytes()
            );

            Ok(())
        })
    }

    #[test]
    fn selective_dynamic_expr_runs_before_multicol_static_conjunct() -> VortexResult<()> {
        use parking_lot::Mutex;
        use scandal::plan::dynamic;
        use vortex_array::dtype::{FieldNames, StructFields};
        use vortex_array::scalar::Scalar;
        use vortex_array::scalar_fn::builtin::operators::CompareOperator;
        use vortex_array::validity::Validity;
        use vortex_buffer::Buffer;
        use vortex_expr::{and, gt_eq};

        #[derive(Debug)]
        struct CountingI64Leaf {
            dtype: DType,
            values: Vec<i64>,
            decoded_rows: Arc<AtomicUsize>,
        }

        impl LeafNode for CountingI64Leaf {
            fn row_count(&self) -> u64 {
                self.values.len() as u64
            }

            fn dtype(&self) -> &DType {
                &self.dtype
            }

            fn reads(
                &self,
                _rows: &RowSet,
                _: &scandal::plan::ReadBuffers,
                _out: &mut Vec<IoRequest>,
            ) -> VortexResult<scandal::plan::ReadDiscovery> {
                Ok(scandal::plan::ReadDiscovery::Complete)
            }

            fn decode(
                &self,
                rows: &RowSet,
                _bufs: &ReadBuffers,
                _cx: &mut DecodeContext<'_>,
            ) -> VortexResult<ArrayRef> {
                let mut out = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
                for range in rows.to_runs_vec() {
                    for r in range {
                        out.push(self.values[r as usize]);
                    }
                }
                self.decoded_rows.fetch_add(out.len(), Ordering::AcqRel);
                Ok(PrimitiveArray::new(Buffer::from(out), Validity::NonNullable).into_array())
            }
        }

        #[derive(Debug)]
        struct FourColTable {
            dtype: DType,
            cols: [Arc<Plan>; 4],
        }

        impl FieldSource for FourColTable {
            fn dtype(&self) -> &DType {
                &self.dtype
            }

            fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
                let mut out = Vec::new();
                for idx in masks.resolve_struct_indices(&self.dtype) {
                    if idx < 4 {
                        out.push((idx, Arc::clone(&self.cols[idx])));
                    }
                }
                Ok(out)
            }
        }

        let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let st_dt = DType::Struct(
            StructFields::new(
                FieldNames::from(["k_single", "k_join", "d_commit", "d_receipt"]),
                vec![
                    i64_dt.clone(),
                    i64_dt.clone(),
                    i64_dt.clone(),
                    i64_dt.clone(),
                ],
            ),
            Nullability::NonNullable,
        );

        let date_decoded_rows = Arc::new(AtomicUsize::new(0));
        let mut morsels = Vec::new();
        for m in 0..4_i64 {
            let base = m * 256;
            let k_single: Vec<i64> = (0..256).map(|i| base + i).collect();
            let k_join: Vec<i64> = (0..256).map(|i| 1_000_000 + base + i).collect();
            let d_commit: Vec<i64> = (0..256).map(|i| if i % 2 == 0 { 10 } else { 30 }).collect();
            let d_receipt: Vec<i64> = vec![20; 256];
            let mk_leaf = |vals: Vec<i64>, counter: Arc<AtomicUsize>| {
                Arc::new(Plan::Leaf(Arc::new(CountingI64Leaf {
                    dtype: i64_dt.clone(),
                    values: vals,
                    decoded_rows: counter,
                })))
            };
            let dummy = Arc::new(AtomicUsize::new(0));
            let tbl = FourColTable {
                dtype: st_dt.clone(),
                cols: [
                    mk_leaf(k_single, Arc::clone(&dummy)),
                    mk_leaf(k_join, Arc::clone(&dummy)),
                    mk_leaf(d_commit, Arc::clone(&date_decoded_rows)),
                    mk_leaf(d_receipt, Arc::clone(&date_decoded_rows)),
                ],
            };
            morsels.push(Arc::new(Plan::Struct {
                row_count: 256,
                fields: Arc::new(tbl),
            }));
        }
        let root_plan = Plan::from_partitions(st_dt.clone(), morsels);

        // Filter has a 1-col static conjunct (`k_single >= 0`), a 2-col static conjunct
        // (`d_commit < d_receipt`), AND a 1-col Vortex `DynamicExpression` range `[1_000_512, 1_000_514]`
        // on `k_join` matching ONLY 3 rows in morsel 2 (only `512` and `514` satisfy `d_commit < d_receipt`).
        let dyn_lo = Arc::new(Mutex::new(Scalar::from(1_000_512_i64).into_value()));
        let dyn_hi = Arc::new(Mutex::new(Scalar::from(1_000_514_i64).into_value()));
        let dyn_lo_r = Arc::clone(&dyn_lo);
        let dyn_hi_r = Arc::clone(&dyn_hi);
        let dyn_range = and(
            dynamic(
                CompareOperator::Gte,
                move || dyn_lo_r.lock().clone(),
                i64_dt.clone(),
                true,
                col("k_join"),
            ),
            dynamic(
                CompareOperator::Lte,
                move || dyn_hi_r.lock().clone(),
                i64_dt.clone(),
                true,
                col("k_join"),
            ),
        );
        let filter = and(
            and(
                gt_eq(col("k_single"), lit(0_i64)),
                lt(col("d_commit"), col("d_receipt")),
            ),
            dyn_range,
        )
        .bind(&st_dt)?;
        let request = ScanRequest::project_columns(
            &st_dt,
            Some(filter),
            ColumnSelection::from_indices(vec![FieldOrdinal(1)]),
        )?;

        let sched = Arc::new(IoScheduler::new(IoLimits::unlimited(), None));
        let scan = Scan::open_with_scheduler(root_plan, request, sched, ScanOrder::RowOrdered)?;
        let mut worker = scan.worker();
        let mut exec_ctx = scan.session().create_execution_ctx();
        let mut out_vals = Vec::new();
        for _ in 1..=256_u64 {
            match worker.step()? {
                ScanWorkerProgress::Compute(work) => {
                    worker.complete(work.execute())?;
                    continue;
                }
                ScanWorkerProgress::Batch(arr) => {
                    extract_struct_i64(arr, &mut exec_ctx, &mut out_vals)?
                }
                ScanWorkerProgress::Yield => {}
                ScanWorkerProgress::Blocked(_) => {
                    vortex_error::vortex_bail!("unexpected I/O block")
                }
                ScanWorkerProgress::Done => break,
            }
        }

        assert_eq!(out_vals, vec![1_000_512, 1_000_514]);
        // `d_commit` and `d_receipt` MUST ONLY be decoded on the 3 rows surviving the 1-col
        // `DynamicExpression` (`3 * 2 = 6` element decodes total, NEVER `1024 * 2 = 2048`!).
        assert_eq!(date_decoded_rows.load(Ordering::Acquire), 6);
        drop((dyn_lo, dyn_hi));
        Ok(())
    }

    #[test]
    fn native_block_cache_100pct_warm_hits_exact_accounting_eviction_and_zero_leak()
    -> VortexResult<()> {
        block_on_rt(async {
            const BLOCK_BYTES: usize = 64 * 1024;
            const DATA_CAP: usize = 512 * 1024;
            const PINNED_CAP: usize = 128 * 1024;
            const POOL_CAP: usize = 4 * 1024 * 1024;
            // 8 morsels × 4,096 rows × 8 B = 256 KiB = 4 × 64 KiB blocks (3 Data + 1 Pinned tail).
            const MORSELS_A: usize = 8;
            const ROWS_PER_MORSEL: u64 = 4_096;
            const TOTAL_ROWS_A: usize = MORSELS_A * (ROWS_PER_MORSEL as usize);

            let accountant = StrictHostAccountant::new(POOL_CAP);
            let runtime = ScanRuntime::builder()
                .with_memory_budget_bytes(2 * 1024 * 1024)
                .with_accountant(Arc::clone(&accountant) as Arc<dyn HostMemoryAccountant>)
                .with_io_limits(IoLimits::new(1024 * 1024, 8))
                .with_block_cache_tiered(DATA_CAP, PINNED_CAP, BLOCK_BYTES)
                .build();

            let driver = YieldingAsyncDriver::new(1);
            let payload_a = encode_i64_payload(10_000, TOTAL_ROWS_A);
            let obj_a = runtime
                .register_custom_object(
                    ObjectSpec::new(
                        ObjectIdentity::named("s3://bucket/obj_a.bin"),
                        8,
                        None,
                        Some(u64::try_from(payload_a.len()).unwrap_or(0)),
                    ),
                    Arc::clone(&driver) as Arc<dyn HostIoDriver>,
                )
                .expect("compatible scheduler");
            driver.insert(obj_a, payload_a);

            // Probe `execute_read_sync` directly on a cold async-driver read BEFORE scanning:
            // must return `None` without incrementing `block_cache_misses()` or calling driver!
            let sync_probe_pr = PhysicalRead {
                id: scandal::io::PhysicalReadId(999),
                object: obj_a,
                identity: ObjectIdentity::named("s3://bucket/obj_a.bin"),
                read: ByteRead::range_aligned(0, 4096, Alignment::new(8)),
                priority: DispatchPriority::Demand,
                placement: scandal::io::MemoryPlacement::Host,
            };
            assert!(
                runtime
                    .io_router()
                    .execute_read_sync(&sync_probe_pr)
                    .is_none()
            );
            assert_eq!(runtime.block_cache_misses(), 0);
            assert_eq!(runtime.block_cache_hits(), 0);
            assert_eq!(driver.physical_reads(), 0);

            // (a) Cold Scan #1 populates all 4 × 64 KiB = 256 KiB blocks in native `RuntimeIoRouter` cache.
            let (plan_a1, request_a1) =
                SingleI64Table::build_morsel_plan(obj_a, MORSELS_A, ROWS_PER_MORSEL);
            let out_a1 = drain_scan_values(&runtime, plan_a1, request_a1, 4).await?;
            let expected_a: Vec<i64> = (0..TOTAL_ROWS_A).map(|i| 10_000 + (i as i64)).collect();
            assert_eq!(out_a1, expected_a);
            assert!(driver.physical_reads() > 0);
            assert_eq!(runtime.block_cache_resident_bytes(), 256 * 1024);
            // (b) `HostMemoryAccountant` matches resident block-cache bytes to the exact byte!
            assert_eq!(
                accountant.reserved_bytes(),
                runtime.block_cache_resident_bytes()
            );

            // Verify `known_size = None` read extending past EOF (`100 KiB` object read at `0..192 KiB`
            // covering past-EOF block `b = 2`) caches 0 empty blocks and bills 0 phantom bytes!
            let eof_payload = Bytes::from(vec![7_u8; 100 * 1024]);
            let eof_identity = ObjectIdentity::immutable("s3://bucket/unknown_len_eof.bin", "v1");
            let obj_eof = runtime
                .register_custom_object(
                    ObjectSpec::new(eof_identity.clone(), 4, None, None),
                    Arc::clone(&driver) as Arc<dyn HostIoDriver>,
                )
                .expect("compatible scheduler");
            driver.insert(obj_eof, eof_payload);
            let misses_pre_eof = runtime.block_cache_misses();
            let eof_pr = PhysicalRead {
                id: scandal::io::PhysicalReadId(1000),
                object: obj_eof,
                identity: eof_identity.clone(),
                read: ByteRead::range_aligned(0, 192 * 1024, Alignment::new(1)),
                priority: DispatchPriority::Demand,
                placement: scandal::io::MemoryPlacement::Host,
            };
            let eof_res = runtime
                .io_router()
                .execute_read(eof_pr)
                .await
                .map_err(|e| vortex_err!("{e}"))?;
            assert_eq!(eof_res.bytes.as_host().len(), 100 * 1024);
            // A single unresolved block requires the original read. No
            // additional cache probes are issued for its remaining spans.
            assert_eq!(runtime.block_cache_misses() - misses_pre_eof, 1);
            assert_eq!(runtime.block_cache_resident_bytes(), (256 + 100) * 1024);
            assert_eq!(
                accountant.reserved_bytes(),
                runtime.block_cache_resident_bytes()
            );
            let block_key = |index| {
                RuntimeBlockKey::Versioned(CanonicalFingerprint::block_key(
                    &eof_identity,
                    Some(100 * 1024),
                    index,
                    BLOCK_BYTES as u32,
                ))
            };
            let cache = runtime.block_cache().expect("enabled block cache");
            assert!(cache.contains(&block_key(1)));
            assert!(
                !cache.contains(&block_key(2)),
                "past-EOF empty block must never be inserted into S3FifoCache"
            );

            // (a) Warm Scan #2 over the same object achieves 100% warm hits (`0` physical reads)!
            driver.reset_physical_reads();
            let hits_before = runtime.block_cache_hits();
            let misses_before = runtime.block_cache_misses();
            let (plan_a2, request_a2) =
                SingleI64Table::build_morsel_plan(obj_a, MORSELS_A, ROWS_PER_MORSEL);
            let out_a2 = drain_scan_values(&runtime, plan_a2, request_a2, 4).await?;
            assert_eq!(out_a2, expected_a);
            assert_eq!(
                driver.physical_reads(),
                0,
                "warm scan #2 must issue 0 physical driver reads"
            );
            assert_eq!(runtime.block_cache_misses(), misses_before);
            assert_eq!(
                runtime.block_cache_hits() - hits_before,
                MORSELS_A as u64,
                "every 32 KiB morsel read must hit its warm 64 KiB block"
            );
            assert_eq!(
                accountant.reserved_bytes(),
                runtime.block_cache_resident_bytes()
            );

            // Trigger S3-FIFO evictions by scanning a larger 640 KiB object (`10 × 64 KiB` blocks > 512 KiB data cap)
            // and verify `HostMemoryAccountant` tracks evictions to the exact byte with 0 underflows!
            const MORSELS_B: usize = 20;
            const TOTAL_ROWS_B: usize = MORSELS_B * (ROWS_PER_MORSEL as usize);
            let payload_b = encode_i64_payload(500_000, TOTAL_ROWS_B);
            let obj_b = runtime
                .register_custom_object(
                    ObjectSpec::new(
                        ObjectIdentity::named("s3://bucket/obj_b.bin"),
                        8,
                        None,
                        Some(u64::try_from(payload_b.len()).unwrap_or(0)),
                    ),
                    Arc::clone(&driver) as Arc<dyn HostIoDriver>,
                )
                .expect("compatible scheduler");
            driver.insert(obj_b, payload_b);
            let (plan_b, request_b) =
                SingleI64Table::build_morsel_plan(obj_b, MORSELS_B, ROWS_PER_MORSEL);
            let out_b = drain_scan_values(&runtime, plan_b, request_b, 4).await?;
            assert_eq!(out_b.len(), TOTAL_ROWS_B);
            let st_after_b = runtime
                .block_cache_stats()
                .ok_or_else(|| vortex_err!("missing block_cache_stats"))?;
            assert!(
                st_after_b.small_evictions + st_after_b.main_evictions > 0,
                "640 KiB scan over 512 KiB data cap must trigger S3-FIFO evictions"
            );
            assert!(runtime.block_cache_resident_bytes() <= DATA_CAP + PINNED_CAP);
            assert_eq!(
                accountant.reserved_bytes(),
                runtime.block_cache_resident_bytes()
            );
            assert_eq!(accountant.underflows(), 0);

            // (d1) `clear_caches()` shrinks `HostMemoryAccountant` back to exact `0 B`!
            let reclaimed = runtime.clear_caches();
            assert!(reclaimed > 0);
            assert_eq!(runtime.block_cache_resident_bytes(), 0);
            assert_eq!(accountant.reserved_bytes(), 0);
            assert_eq!(accountant.underflows(), 0);

            // (d2) Re-populate warm blocks and drop `ScanRuntime` WITHOUT calling `clear_caches()` ->
            // `S3FifoShardState::drop` must shrink `HostMemoryAccountant` to exact `0 B`!
            let (plan_a3, request_a3) =
                SingleI64Table::build_morsel_plan(obj_a, MORSELS_A, ROWS_PER_MORSEL);
            let out_a3 = drain_scan_values(&runtime, plan_a3, request_a3, 2).await?;
            assert_eq!(out_a3, expected_a);
            assert_eq!(runtime.block_cache_resident_bytes(), 256 * 1024);
            assert_eq!(accountant.reserved_bytes(), 256 * 1024);

            drop(runtime);
            assert_eq!(
                accountant.reserved_bytes(),
                0,
                "dropping ScanRuntime must shrink all cached block bytes to 0 B"
            );
            assert_eq!(accountant.underflows(), 0);
            Ok(())
        })
    }

    #[test]
    fn native_block_cache_oom_skips_insert_cleanly_and_evicts_under_budget_pressure()
    -> VortexResult<()> {
        block_on_rt(async {
            // Part 1 (c): Tight 48 KiB accountant ceiling with 32 KiB morsel & 32 KiB block size:
            // In-flight `PhysicalRead` reserves 32 KiB in `IoScheduler`, leaving only 16 KiB (< 32 KiB)
            // when `RuntimeIoRouter` attempts `block_cache.insert(32 KiB)`. Every cache insert fails
            // `try_grow`, skips caching gracefully, and the scan still completes 100% accurately!
            const BLOCK_BYTES: usize = 32 * 1024;
            const TIGHT_CAP: usize = 48 * 1024;
            const MORSELS: usize = 6;
            const ROWS_PER_MORSEL: u64 = 4_096; // 32 KiB per morsel
            const TOTAL_ROWS: usize = MORSELS * (ROWS_PER_MORSEL as usize);

            let tight_acc = StrictHostAccountant::new(TIGHT_CAP);
            // Leave enough soft capacity to reach the independent hard
            // accountant on every attempted block insertion.
            let rt_oom = ScanRuntime::builder()
                .with_memory_budget_bytes(2 * BLOCK_BYTES)
                .with_accountant(Arc::clone(&tight_acc) as Arc<dyn HostMemoryAccountant>)
                .with_io_limits(IoLimits::new(BLOCK_BYTES, 1))
                .with_block_cache(512 * 1024, BLOCK_BYTES)
                .build();

            let driver = YieldingAsyncDriver::new(1);
            let payload = encode_i64_payload(42, TOTAL_ROWS);
            let obj_id = rt_oom
                .register_custom_object(
                    ObjectSpec::new(
                        ObjectIdentity::named("s3://bucket/oom_skip.bin"),
                        1,
                        None,
                        Some(u64::try_from(payload.len()).unwrap_or(0)),
                    ),
                    Arc::clone(&driver) as Arc<dyn HostIoDriver>,
                )
                .expect("compatible scheduler");
            driver.insert(obj_id, payload.clone());

            let (plan, request) =
                SingleI64Table::build_morsel_plan(obj_id, MORSELS, ROWS_PER_MORSEL);
            let out = drain_scan_values(&rt_oom, plan, request, 2).await?;
            let expected: Vec<i64> = (0..TOTAL_ROWS).map(|i| 42 + (i as i64)).collect();
            assert_eq!(out, expected);
            assert!(
                tight_acc.rejections() >= MORSELS,
                "expected try_grow rejections on cache insert, got {}",
                tight_acc.rejections()
            );
            assert_eq!(rt_oom.block_cache_resident_bytes(), 0);
            assert_eq!(tight_acc.reserved_bytes(), 0);
            assert!(tight_acc.peak_bytes() <= TIGHT_CAP);
            assert_eq!(tight_acc.underflows(), 0);
            drop(rt_oom);

            // Part 2: Auxiliary cache eviction under `SegmentBudget` pressure — warm 192 KiB of
            // `block_cache` inside a 224 KiB accountant, then scan a second object needing 64 KiB
            // in-flight reads (`192 + 64 = 256 > 224 KiB`), proving `SegmentBudget` evicts cold
            // `S3FifoCache` blocks instead of failing with OOM!
            const SHARED_CAP: usize = 224 * 1024;
            let shared_acc = StrictHostAccountant::new(SHARED_CAP);
            let rt_evict = ScanRuntime::builder()
                .with_memory_budget_bytes(SHARED_CAP)
                .with_accountant(Arc::clone(&shared_acc) as Arc<dyn HostMemoryAccountant>)
                .with_io_limits(IoLimits::new(64 * 1024, 2))
                .with_block_cache(192 * 1024, BLOCK_BYTES)
                .build();

            let obj_1 = rt_evict
                .register_custom_object(
                    ObjectSpec::new(
                        ObjectIdentity::named("s3://bucket/warm_1.bin"),
                        2,
                        None,
                        Some(u64::try_from(payload.len()).unwrap_or(0)),
                    ),
                    Arc::clone(&driver) as Arc<dyn HostIoDriver>,
                )
                .expect("compatible scheduler");
            driver.insert(obj_1, payload);
            let (p1, b1) = SingleI64Table::build_morsel_plan(obj_1, MORSELS, ROWS_PER_MORSEL);
            assert_eq!(drain_scan_values(&rt_evict, p1, b1, 2).await?, expected);
            assert_eq!(
                shared_acc.reserved_bytes(),
                rt_evict.block_cache_resident_bytes()
            );
            // Concurrent results can still own their 32 KiB when the last
            // cache copy is offered. Warm the full working set with a
            // single outstanding read before forcing the 64 KiB eviction.
            let scope = rt_evict.scheduler().scope();
            let mut session = scope.session();
            for i in 0..MORSELS {
                let target = ReadTarget::new(
                    obj_1,
                    ByteRead::range((i * BLOCK_BYTES) as u64, BLOCK_BYTES as u32),
                );
                let _ = session.submit(target, IoIntent::Fetch(FetchPriority::Normal));
                let waiter = scope.inbox_waiter(&mut session);
                rt_evict.pump().kick();
                waiter.wait().await;
                let mut done = Vec::new();
                assert_eq!(session.poll_completions(&mut done), 1);
                assert_eq!(done[0].result.as_ref().unwrap().len(), BLOCK_BYTES);
            }
            drop((session, scope));
            assert_eq!(rt_evict.block_cache_resident_bytes(), 192 * 1024);
            assert_eq!(shared_acc.reserved_bytes(), 192 * 1024);

            // Second object with 64 KiB morsels (`8,192` rows × 8 B = 64 KiB > 32 KiB remaining in `shared_acc`)!
            let payload_2 = encode_i64_payload(999, 2 * 8_192);
            let obj_2 = rt_evict
                .register_custom_object(
                    ObjectSpec::new(
                        ObjectIdentity::named("s3://bucket/large_morsel_2.bin"),
                        2,
                        None,
                        Some(u64::try_from(payload_2.len()).unwrap_or(0)),
                    ),
                    Arc::clone(&driver) as Arc<dyn HostIoDriver>,
                )
                .expect("compatible scheduler");
            driver.insert(obj_2, payload_2);
            let (p2, b2) = SingleI64Table::build_morsel_plan(obj_2, 2, 8_192);
            let out_2 = drain_scan_values(&rt_evict, p2, b2, 1).await?;
            assert_eq!(out_2.len(), 16_384);
            assert!(shared_acc.peak_bytes() <= SHARED_CAP);
            assert_eq!(
                shared_acc.reserved_bytes(),
                rt_evict.block_cache_resident_bytes()
            );

            drop(rt_evict);
            assert_eq!(shared_acc.reserved_bytes(), 0);
            assert_eq!(shared_acc.underflows(), 0);
            Ok(())
        })
    }

    struct CountingWaker(AtomicUsize);

    impl Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    // Keep storage out of the cooperative-yield assertions. Every Pending
    // in a resident scan owes an immediate wake from this executor turn.
    fn resident_morsels(count: usize, width: u64) -> Arc<Plan> {
        let dtype = DType::Primitive(PType::I64, Nullability::NonNullable);
        let children = (0..count)
            .map(|i| RowIdLeaf::new_i64(1 + i as u64 * width, width).into_plan())
            .collect();
        Plan::from_partitions(dtype, children)
    }

    #[test]
    fn filtered_reads_resume_only_after_a_delivered_wake() -> VortexResult<()> {
        for cutoff in [8192_i64, 8191] {
            block_on_rt(async {
                let runtime = ScanRuntime::new(4 * 1024 * 1024);
                let payload = encode_i64_payload(1, 64 * 128);
                let obj = runtime.register_memory_object(
                    ObjectSpec::new(
                        ObjectIdentity::named("mem://filtered_yield.bin"),
                        8,
                        None,
                        Some(payload.len() as u64),
                    ),
                    payload,
                );
                let (plan, _) = SingleI64Table::build_morsel_plan(obj, 64, 128);
                let dtype = plan.dtype().clone();
                let request = ScanRequest::project_columns(
                    &dtype,
                    Some(lt(lit(cutoff), col("val")).bind(&dtype)?),
                    ColumnSelection::from_indices(vec![FieldOrdinal(0)]),
                )?;
                let scan = Arc::new(runtime.open_scan(plan, request, ScanOrder::Unordered)?);
                let mut ctx = scan.session().create_execution_ctx();
                let mut values = Vec::new();
                let mut stream =
                    scandal_tokio::ScanArrayStream::try_new(scan, Arc::clone(runtime.pump()))?
                        .with_yield_next(false);
                let mut waited = false;
                for _ in 0..512 {
                    let signal = Arc::new(Signalled(Notify::new()));
                    let waker = Waker::from(signal.clone());
                    match Pin::new(&mut stream).poll_next(&mut Context::from_waker(&waker)) {
                        Poll::Pending => {
                            waited = true;
                            tokio::time::timeout(Duration::from_secs(3), signal.0.notified())
                                .await
                                .map_err(|_| vortex_err!("filtered read missed a wake"))?
                        }
                        Poll::Ready(None) => {
                            assert!(waited);
                            assert!(values.into_iter().eq(cutoff + 1..=8192));
                            assert!(stream.pump_metrics().physical_gets > 0);
                            return Ok(());
                        }
                        Poll::Ready(Some(batch)) => {
                            extract_struct_i64(batch?, &mut ctx, &mut values)?;
                        }
                    }
                }
                Err(vortex_err!("filtered reads did not finish"))
            })?;
        }
        Ok(())
    }

    #[test]
    fn partition_stream_self_wakes_even_when_every_row_is_filtered() -> VortexResult<()> {
        let runtime = ScanRuntime::new(4 * 1024 * 1024);
        let plan = resident_morsels(64, 128);
        let dtype = plan.dtype().clone();
        let request = ScanRequest::new(
            Some(lt(root(), lit(0_i64)).bind(&dtype)?),
            Emit::project_all(&dtype),
        );
        let scan = Arc::new(runtime.open_scan(plan, request, ScanOrder::Unordered)?);
        let mut stream = scandal_tokio::ScanArrayStream::try_new(scan, Arc::clone(runtime.pump()))?
            .with_yield_next(false);
        let wakes = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(Arc::clone(&wakes));
        let mut cx = Context::from_waker(&waker);
        for turn in 0..128 {
            let before = wakes.0.load(Ordering::SeqCst);
            match Pin::new(&mut stream).poll_next(&mut cx) {
                Poll::Pending => assert_eq!(wakes.0.load(Ordering::SeqCst), before + 1),
                Poll::Ready(None) => {
                    assert!(turn > 0, "one poll consumed the entire filtered scan");
                    return Ok(());
                }
                Poll::Ready(Some(batch)) => {
                    let rows = batch?.len();
                    return Err(vortex_err!("unexpected filtered batch of {rows} rows"));
                }
            }
        }
        Err(vortex_err!("filtered scan failed to finish"))
    }

    #[test]
    fn ready_batches_share_a_bounded_turn() -> VortexResult<()> {
        let runtime = ScanRuntime::new(4 * 1024 * 1024);
        let plan = resident_morsels(40, 128);
        let request = ScanRequest::new(None, Emit::project_all(plan.dtype()));
        let scan = Arc::new(runtime.open_scan(plan, request, ScanOrder::Unordered)?);
        let mut stream = scandal_tokio::ScanArrayStream::try_new(scan, runtime.pump().clone())?
            .with_yield_next(false)
            .with_yield_interval(Duration::MAX)
            .with_target_batch_rows(256);
        let wakes = Arc::new(CountingWaker(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut batches = 0;
        loop {
            match Pin::new(&mut stream).poll_next(&mut Context::from_waker(&waker)) {
                Poll::Ready(Some(batch)) => {
                    assert_eq!(batch?.len(), 256);
                    batches += 1;
                }
                Poll::Ready(None) => break,
                Poll::Pending => {
                    assert_eq!(batches % 8, 0);
                    assert_eq!(wakes.0.load(Ordering::SeqCst), batches / 8);
                }
            }
        }
        assert_eq!(batches, 20);
        assert_eq!(wakes.0.load(Ordering::SeqCst), 2);
        Ok(())
    }

    /// A resident partition can compute without ever waiting for I/O.
    /// `PartitionStream` must still yield to the executor (wake itself, return `Pending`) on its
    /// first poll and at each turn boundary, or a sibling task parked in
    /// the same Tokio thread's unstealable LIFO slot would not start until this partition had
    /// scanned everything.
    #[test]
    fn zero_interval_yields_before_first_and_after_each_coalesced_batch() -> VortexResult<()> {
        const MORSELS: usize = 16;
        const ROWS_PER_MORSEL: u64 = 1_024;
        let total_rows = MORSELS * (ROWS_PER_MORSEL as usize);
        for (accounted, target) in [
            (false, None),
            (false, Some(1)),
            (true, None),
            (true, Some(1)),
        ] {
            let mut runtime = ScanRuntime::builder().with_memory_budget_bytes(4 * 1024 * 1024);
            if accounted {
                runtime = runtime.with_accountant(StrictHostAccountant::new(4 * 1024 * 1024));
            }
            let runtime = runtime.build();
            let plan = resident_morsels(MORSELS, ROWS_PER_MORSEL);
            let dtype = plan.dtype().clone();
            let request = ScanRequest::new(None, Emit::project_all(&dtype));
            let scan = Arc::new(runtime.open_scan(plan, request, ScanOrder::Unordered)?);
            let mut exec = scan.session().create_execution_ctx();
            let mut stream =
                scandal_tokio::ScanArrayStream::try_new(scan, Arc::clone(runtime.pump()))?
                    .with_yield_next(true);

            stream = stream.with_yield_interval(Duration::ZERO);
            if let Some(size) = target {
                stream = stream.with_target_batch_rows(size);
            }
            let wakes = Arc::new(CountingWaker(AtomicUsize::new(0)));
            let waker = Waker::from(Arc::clone(&wakes));
            let mut cx = Context::from_waker(&waker);
            let mut rows = Vec::new();
            let mut batches = 0_usize;

            loop {
                // Every unit of work is preceded by exactly one self-woken yield.
                let before = wakes.0.load(Ordering::SeqCst);
                vortex_ensure!(
                    Pin::new(&mut stream).poll_next(&mut cx).is_pending(),
                    "expected a yield before batch {batches}"
                );
                vortex_ensure!(
                    wakes.0.load(Ordering::SeqCst) == before + 1,
                    "a yield must wake its own task exactly once"
                );
                match Pin::new(&mut stream).poll_next(&mut cx) {
                    Poll::Ready(Some(batch)) => {
                        let batch = batch?.execute::<PrimitiveArray>(&mut exec)?;
                        assert!(!batch.is_empty());
                        rows.extend_from_slice(batch.as_slice::<i64>());
                        assert!(rows.len() <= total_rows);
                        batches += 1;
                    }
                    Poll::Ready(None) => break,
                    Poll::Pending => {
                        vortex_ensure!(false, "synchronous scan blocked after a yield")
                    }
                }
            }
            rows.sort_unstable();
            assert!(rows.into_iter().eq(1..=total_rows as i64));
            if target.is_none() {
                assert_eq!(batches, 2);
            } else {
                assert_eq!(batches, MORSELS);
            }
        }
        Ok(())
    }

    #[test]
    fn with_target_batch_rows_preserves_single_row_latency_for_limited_and_ordered_scans()
    -> VortexResult<()> {
        let runtime = ScanRuntime::new(4 * 1024 * 1024);
        let plan = resident_morsels(8, 128);
        let dtype = plan.dtype().clone();
        let request = ScanRequest::new(None, Emit::project_all(&dtype));

        // Both RowOrdered and limited Unordered scans must preserve 1-row latency delivery
        // even when a host calls `.with_target_batch_rows(8_192)`.
        for (order, limit) in [
            (ScanOrder::RowOrdered, None),
            (ScanOrder::Unordered, Some(500)),
        ] {
            let mut builder = runtime.scan_builder(Arc::clone(&plan), request.clone(), order)?;
            if let Some(n) = limit {
                builder = builder.with_row_limit(n);
            }
            let scan = Arc::new(builder.start());
            let mut stream =
                scandal_tokio::ScanArrayStream::try_new(scan, Arc::clone(runtime.pump()))?
                    .with_target_batch_rows(8_192);
            let wakes = Arc::new(CountingWaker(AtomicUsize::new(0)));
            let waker = Waker::from(wakes);
            let mut cx = Context::from_waker(&waker);
            match Pin::new(&mut stream).poll_next(&mut cx) {
                Poll::Ready(Some(Ok(batch))) => {
                    assert_eq!(
                        batch.len(),
                        128,
                        "order={order:?} limit={limit:?} must emit first morsel immediately without buffering up to 8192"
                    );
                }
                other => panic!("expected immediate first batch, got {other:?}"),
            }
        }
        Ok(())
    }
}
