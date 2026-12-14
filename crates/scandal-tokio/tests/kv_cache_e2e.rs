// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! End-to-end integration tests for Stage 2A pluggable KV cache wiring (`ScanOptions`, `Scan`,
//! `ScanWorker`, `ScanRuntime`, and `RuntimeIoRouter`):
//! 1. **Out-of-band 100 ms slow writer**: proves `ScanWorker` never blocks on `KvCache::put` (`< 30 ms`
//!    cold scan), then after `drain_writes_for_test()`, warm scan hits Tier 2 with **0 storage reads**.
//! 2. **Cross-query Tier-1 conjunct bitmap reuse**: Query A (`SELECT a, b WHERE x < 50`) populates
//!    `PredicateBitmap` for `x < 50`; Query B (`SELECT c WHERE x < 50`) hits Tier 1 with **0 reads
//!    on column `x`**, reading only `c` and returning exact rows.
//! 3. **Tier-1 soundness with multi-conjunct filters**: Query A (`WHERE a < 50 AND b < 20`) evaluates
//!    `b < 20` on a pre-narrowed row subset and MUST NOT corrupt Query B (`WHERE b < 20`)!
//! 4. **Tier-2 `Emit::Aggregate` & `Plan::Lazy` 0-GET hit**: cached `COUNT` / `SUM` / `MIN` / `MAX`
//!    over `Plan::Lazy` skips BOTH `LazyNode::expand` AND all leaf storage reads!
//! 5. **Correctness guards**: version bump invalidates cleanly, `DeleteSource::cache_digest` change
//!    invalidates cleanly (and `None` digest fails closed), `DynamicExpression` bypasses cache,
//!    corrupt cached bytes degrade cleanly to storage reads, and `SecondHitPolicy` stores on 2nd run
//!    and hits on 3rd.
//! 6. **Tier-0 `ScanRuntime` / `RuntimeIoRouter` block cache**: cold `ObjectStore` scan populates
//!    `CacheNamespace::Block` out-of-band via `ScanRuntime`'s scoped background writer; second scan
//!    on a fresh `ScanRuntime` sharing the same `ScanKvCache` hits `Block` with **0 `ObjectStore` GETs**!

#![allow(
    clippy::cast_possible_truncation,
    clippy::clone_on_ref_ptr,
    clippy::cognitive_complexity,
    clippy::redundant_clone
)]

#[cfg(test)]
mod kv_cache_e2e_suite {
    use scandal::operator::scan::ScanRequest;
    use std::fmt;
    use std::ops::Range;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use futures::future::BoxFuture;
    use object_store::memory::InMemory;
    use object_store::path::Path as ObjectPath;
    use object_store::{ObjectStore, ObjectStoreExt, PutPayload};
    use vortex_array::aggregate_fn::AggregateFnVTableExt;
    use vortex_array::aggregate_fn::fns::max::Max;
    use vortex_array::aggregate_fn::fns::min::Min;
    use vortex_array::aggregate_fn::fns::sum_v2::SumV2;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_array::scalar::Scalar;
    use vortex_array::{ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute};
    use vortex_buffer::{Alignment, ByteBuffer};
    use vortex_error::{SharedVortexResult, VortexResult, vortex_ensure, vortex_err};

    use scandal::cache::{
        CacheKey, CanonicalFingerprint, CostBenefitPolicy, KvCache, MemoryKvCache,
        PlanCacheIdentity, ScanKvCache, SecondHitPolicy, encode_aggregate_partials,
    };
    use scandal::compile::{EvidenceEvaluator, ScanProgram};
    use scandal::host::HostIoDriver;
    use scandal::io::{
        ByteRead, CoalesceConfig, FetchPriority, IoIntent, IoLimits, IoRequest, IoScheduler,
        ObjectId, ObjectIdentity, ObjectSpec, PhysicalRead, PhysicalReadResult, ReadTarget,
    };
    use scandal::kernel::LateMaterializationMode;
    use scandal::operator::scan::{Scan, ScanOptions, ScanOrder, ScanWorker, ScanWorkerProgress};
    use scandal::plan::{
        AggRequest, BoundExpression, ColMask, DecodeCx, DeleteSource, DynamicExpressionSource,
        Emit, FieldMask, FieldMaskOps, FieldPath, FieldSource, IoCx, LazyNode, LeafNode,
        NumericalAggregateOpts, Plan, PreloadedDeletes, ReadBuffers, RowSet, and, col,
        dynamic_expression, get_item, lit, lt, root,
    };
    use scandal_tokio::ScanRuntime;
    use scandal_tokio::runtime::RuntimeBlockKey;

    async fn async_delay(duration: Duration) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            std::thread::sleep(duration);
            let _ = tx.send(());
        });
        let _ = rx.await;
    }

    fn cols_by_name<'a>(names: impl IntoIterator<Item = &'a str>) -> ColMask {
        ColMask::from_paths(names.into_iter().map(FieldPath::from_name))
    }

    /// `KvCache` wrapper adding a configurable delay on `put` (and optional yields on `get`) to
    /// prove `ScanWorker` never awaits `put` on the scan hot path and polls async `get` cleanly.
    #[derive(Debug)]
    struct SlowPutKvCache {
        inner: MemoryKvCache,
        put_delay: Duration,
        get_yields: usize,
        gets: AtomicUsize,
        puts: AtomicUsize,
    }

    impl SlowPutKvCache {
        fn new(put_delay: Duration, get_yields: usize) -> Arc<Self> {
            Arc::new(Self {
                inner: MemoryKvCache::new(64 * 1024 * 1024),
                put_delay,
                get_yields,
                gets: AtomicUsize::new(0),
                puts: AtomicUsize::new(0),
            })
        }

        fn put_count(&self) -> usize {
            self.puts.load(Ordering::Acquire)
        }

        async fn insert_corrupt(&self, key: CacheKey, garbage: &'static [u8]) -> VortexResult<()> {
            self.inner
                .put(key, ByteBuffer::copy_from(garbage), None, 0)
                .await
        }
    }

    impl KvCache for SlowPutKvCache {
        fn get(&self, key: CacheKey) -> BoxFuture<'_, VortexResult<Option<ByteBuffer>>> {
            self.gets.fetch_add(1, Ordering::AcqRel);
            let yields = self.get_yields;
            Box::pin(async move {
                for _ in 0..yields {
                    tokio::task::yield_now().await;
                }
                self.inner.get(key).await
            })
        }

        fn put(
            &self,
            key: CacheKey,
            value: ByteBuffer,
            ttl_secs: Option<u64>,
            priority: u8,
        ) -> BoxFuture<'_, VortexResult<()>> {
            let delay = self.put_delay;
            Box::pin(async move {
                if !delay.is_zero() {
                    async_delay(delay).await;
                }
                self.puts.fetch_add(1, Ordering::AcqRel);
                self.inner.put(key, value, ttl_secs, priority).await
            })
        }

        fn name(&self) -> &'static str {
            "slow_put_test_kv"
        }
    }

    #[derive(Debug)]
    struct TrackedI64Leaf {
        object: ObjectId,
        byte_range: Range<u64>,
        values: Vec<i64>,
        dtype: DType,
        cache_id: Option<PlanCacheIdentity>,
        decoder_called: Arc<AtomicUsize>,
    }

    impl TrackedI64Leaf {
        fn new(
            object: ObjectId,
            byte_offset: u64,
            values: Vec<i64>,
            cache_id: Option<PlanCacheIdentity>,
        ) -> (Arc<Self>, Arc<AtomicUsize>) {
            let byte_len = u64::try_from(values.len() * 8).unwrap_or(0);
            let decoder_called = Arc::new(AtomicUsize::new(0));
            (
                Arc::new(Self {
                    object,
                    byte_range: byte_offset..(byte_offset + byte_len),
                    values,
                    dtype: DType::Primitive(PType::I64, Nullability::NonNullable),
                    cache_id,
                    decoder_called: Arc::clone(&decoder_called),
                }),
                decoder_called,
            )
        }
    }

    impl LeafNode for TrackedI64Leaf {
        fn row_count(&self) -> u64 {
            u64::try_from(self.values.len()).unwrap_or(0)
        }

        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn cache_identity(&self) -> Option<PlanCacheIdentity> {
            self.cache_id.clone()
        }

        fn reads(&self, rows: &RowSet, out: &mut Vec<IoRequest>) {
            if rows.is_empty() {
                return;
            }
            let len =
                u32::try_from(self.byte_range.end - self.byte_range.start).unwrap_or(u32::MAX);
            out.push(IoRequest::new(
                ReadTarget::new(
                    self.object,
                    ByteRead::range_aligned(self.byte_range.start, len, Alignment::new(8)),
                ),
                IoIntent::Fetch(FetchPriority::Normal),
            ));
        }

        fn decode(
            &self,
            rows: &RowSet,
            bufs: &ReadBuffers,
            _cx: &mut DecodeCx<'_>,
        ) -> VortexResult<ArrayRef> {
            if rows.is_empty() {
                return Ok(PrimitiveArray::empty::<i64>(Nullability::NonNullable).into_array());
            }
            self.decoder_called.fetch_add(1, Ordering::AcqRel);
            let len =
                u32::try_from(self.byte_range.end - self.byte_range.start).unwrap_or(u32::MAX);
            let target = ReadTarget::new(
                self.object,
                ByteRead::range_aligned(self.byte_range.start, len, Alignment::new(8)),
            );
            let handle = bufs
                .get(&target)
                .ok_or_else(|| vortex_err!("missing ReadTarget {target:?}"))?;
            let raw = handle.as_host();
            let mut out = Vec::with_capacity(usize::try_from(rows.len()).unwrap_or(0));
            for run in rows.to_runs_vec() {
                for r in run {
                    let idx = usize::try_from(r).unwrap_or(0);
                    let off = idx * 8;
                    let mut le = [0u8; 8];
                    le.copy_from_slice(&raw.as_slice()[off..(off + 8)]);
                    let val = i64::from_le_bytes(le);
                    vortex_ensure!(
                        val == self.values[idx],
                        "decoded value mismatch at row {idx}: got {val}, expected {}",
                        self.values[idx]
                    );
                    out.push(val);
                }
            }
            Ok(PrimitiveArray::from_iter(out).into_array())
        }
    }

    #[derive(Debug)]
    struct MultiColTable {
        dtype: DType,
        cols: Vec<Arc<Plan>>,
        cache_id: Option<PlanCacheIdentity>,
    }

    impl FieldSource for MultiColTable {
        fn dtype(&self) -> &DType {
            &self.dtype
        }

        fn cache_identity(&self) -> Option<PlanCacheIdentity> {
            self.cache_id.clone()
        }

        fn field_plans(&self, masks: &[FieldMask]) -> VortexResult<Vec<(usize, Arc<Plan>)>> {
            let mut out = Vec::new();
            for idx in FieldMaskOps::resolve_struct_indices(&self.dtype, masks) {
                if let Some(col_plan) = self.cols.get(idx) {
                    out.push((idx, Arc::clone(col_plan)));
                }
            }
            Ok(out)
        }
    }

    struct FourColFixture {
        scheduler: Arc<IoScheduler>,
        blob: ByteBuffer,
        col_stride: u64,
        dtype: DType,
        plan: Arc<Plan>,
        col_physical_gets: [AtomicUsize; 4],
        col_decodes: [Arc<AtomicUsize>; 4],
        physical_gets: Arc<AtomicUsize>,
    }

    impl FourColFixture {
        fn build(rows: usize, version: &str) -> Self {
            let i64_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
            let dtype = DType::Struct(
                StructFields::new(
                    FieldNames::from(["x", "a", "b", "c"]),
                    vec![i64_dt.clone(), i64_dt.clone(), i64_dt.clone(), i64_dt],
                ),
                Nullability::NonNullable,
            );

            let col_x: Vec<i64> = (0..rows).map(|i| (i % 100) as i64).collect();
            let col_a: Vec<i64> = (0..rows).map(|i| ((i * 7) % 100) as i64).collect();
            let col_b: Vec<i64> = (0..rows).map(|i| ((i * 13) % 100) as i64).collect();
            let col_c: Vec<i64> = (0..rows).map(|i| (i as i64) * 10 + 3).collect();

            // Place columns 2 MiB apart so S3 range coalescing (`max_gap = 64 KiB` / `1 MiB`)
            // never merges unused columns into the same physical GET, giving exact per-column I/O accounting.
            let col_stride: usize = 2 * 1024 * 1024;
            let total_bytes = col_stride * 3 + rows * 8;
            let mut raw = vec![0u8; total_bytes];
            for (c_idx, vals) in [&col_x, &col_a, &col_b, &col_c].into_iter().enumerate() {
                let base = c_idx * col_stride;
                for (r, &v) in vals.iter().enumerate() {
                    let off = base + r * 8;
                    raw[off..(off + 8)].copy_from_slice(&v.to_le_bytes());
                }
            }
            let blob = ByteBuffer::from(raw);

            let identity = ObjectIdentity::versioned("s3://kv-e2e-bucket/four_col.vortex", version);
            let mut spec = ObjectSpec::object_storage(
                "s3://kv-e2e-bucket/four_col.vortex",
                Some(total_bytes as u64),
            );
            spec.identity = identity.clone();

            let scheduler = Arc::new(IoScheduler::new(IoLimits::default(), None));
            let obj_id = scheduler.register(spec);

            let (leaf_x, x_dec) = TrackedI64Leaf::new(obj_id, 0, col_x, None);
            let (leaf_a, a_dec) = TrackedI64Leaf::new(obj_id, col_stride as u64, col_a, None);
            let (leaf_b, b_dec) = TrackedI64Leaf::new(obj_id, (col_stride * 2) as u64, col_b, None);
            let (leaf_c, c_dec) = TrackedI64Leaf::new(obj_id, (col_stride * 3) as u64, col_c, None);

            let plan_id = PlanCacheIdentity::new("vortex", identity, 0..(rows as u64));
            let table = Arc::new(MultiColTable {
                dtype: dtype.clone(),
                cols: vec![
                    Arc::new(Plan::Leaf(leaf_x)),
                    Arc::new(Plan::Leaf(leaf_a)),
                    Arc::new(Plan::Leaf(leaf_b)),
                    Arc::new(Plan::Leaf(leaf_c)),
                ],
                cache_id: Some(plan_id),
            });
            let plan = Arc::new(Plan::Struct {
                row_count: rows as u64,
                fields: table,
            });

            Self {
                scheduler,
                blob,
                col_stride: col_stride as u64,
                dtype,
                plan,
                col_physical_gets: [
                    AtomicUsize::new(0),
                    AtomicUsize::new(0),
                    AtomicUsize::new(0),
                    AtomicUsize::new(0),
                ],
                col_decodes: [x_dec, a_dec, b_dec, c_dec],
                physical_gets: Arc::new(AtomicUsize::new(0)),
            }
        }

        fn col_gets(&self, col_idx: usize) -> usize {
            self.col_physical_gets[col_idx].load(Ordering::Acquire)
        }

        fn col_decode_count(&self, col_idx: usize) -> usize {
            self.col_decodes[col_idx].load(Ordering::Acquire)
        }

        fn reset_counters(&self) {
            for g in &self.col_physical_gets {
                g.store(0, Ordering::Release);
            }
            for d in &self.col_decodes {
                d.store(0, Ordering::Release);
            }
            self.physical_gets.store(0, Ordering::Release);
        }

        fn pump_pending_reads(&self) {
            let mut reads = Vec::new();
            self.scheduler.take_reads(64, &mut reads);
            for pr in reads {
                self.physical_gets.fetch_add(1, Ordering::AcqRel);
                if let ByteRead::Range {
                    byte_offset: offset,
                    len_bytes: len,
                    ..
                } = pr.read
                {
                    let end = offset.saturating_add(u64::from(len));
                    for c_idx in 0..4u64 {
                        let c_base = c_idx * self.col_stride;
                        let c_end = c_base + self.col_stride;
                        if offset < c_end && end > c_base {
                            self.col_physical_gets[c_idx as usize].fetch_add(1, Ordering::AcqRel);
                        }
                    }
                }
                let slice = match pr.read {
                    ByteRead::Range {
                        byte_offset: offset,
                        len_bytes: len,
                        alignment,
                    } => {
                        let s = usize::try_from(offset).unwrap_or(0).min(self.blob.len());
                        let e = s
                            .saturating_add(usize::try_from(len).unwrap_or(0))
                            .min(self.blob.len());
                        self.blob.slice(s..e).aligned(alignment)
                    }
                    ByteRead::Suffix { len_bytes: len } => {
                        let l = usize::try_from(len).unwrap_or(0).min(self.blob.len());
                        self.blob
                            .slice((self.blob.len() - l)..)
                            .aligned(Alignment::new(1))
                    }
                };
                self.scheduler.complete(
                    pr.id,
                    Ok(PhysicalReadResult::new(
                        BufferHandle::new_host(slice),
                        Some(self.blob.len() as u64),
                    )),
                );
            }
        }
    }

    // These scans each have one cache candidate and no independent work.
    // A decoded hit may neither publish nor unlock payload reads until accepted.
    async fn complete_cache_hit(scan: &Scan) -> VortexResult<ScanWorker> {
        let mut worker = scan.worker();
        let result = loop {
            let progress = worker.step()?;
            assert!(!scan.scheduler().has_formable_io());
            match progress {
                ScanWorkerProgress::Compute(work) => break work.execute()?,
                ScanWorkerProgress::Yield => continue,
                ScanWorkerProgress::Blocked(waiter) => waiter.wait().await,
                other => return Err(vortex_err!("expected cache compute, got {other:?}")),
            }
        };
        let pending = worker.step()?;
        assert!(!scan.scheduler().has_formable_io());
        worker.complete(result)?;
        match pending {
            ScanWorkerProgress::Blocked(waiter) => assert!(waiter.has_advanced()),
            ScanWorkerProgress::Yield => {}
            other => return Err(vortex_err!("published before cache completion: {other:?}")),
        }
        Ok(worker)
    }

    async fn run_scan_batches(
        fixture: &FourColFixture,
        scan: &Scan,
    ) -> VortexResult<Vec<ArrayRef>> {
        drain_batches(fixture, scan.worker()).await
    }

    async fn drain_batches(
        fixture: &FourColFixture,
        mut worker: ScanWorker,
    ) -> VortexResult<Vec<ArrayRef>> {
        let mut batches = Vec::new();

        loop {
            fixture.pump_pending_reads();
            match worker.step_inline() {
                Ok(ScanWorkerProgress::Compute(_)) => unreachable!("inline execution"),
                Ok(ScanWorkerProgress::Batch(arr)) => {
                    if !arr.is_empty() {
                        batches.push(arr);
                    }
                }
                Ok(ScanWorkerProgress::Yield) => continue,
                Ok(ScanWorkerProgress::Blocked(waiter)) => {
                    fixture.pump_pending_reads();
                    waiter.wait().await;
                }
                Ok(ScanWorkerProgress::Done) => return Ok(std::mem::take(&mut batches)),
                Err(e) => return Err(e),
            }
        }
    }

    async fn run_scan_aggregates(
        fixture: &FourColFixture,
        scan: &Scan,
    ) -> VortexResult<Vec<Scalar>> {
        drain_aggregates(fixture, scan.worker()).await
    }

    async fn drain_aggregates(
        fixture: &FourColFixture,
        mut worker: ScanWorker,
    ) -> VortexResult<Vec<Scalar>> {
        loop {
            fixture.pump_pending_reads();
            match worker.step_inline() {
                Ok(ScanWorkerProgress::Compute(_)) => unreachable!("inline execution"),
                Ok(ScanWorkerProgress::Batch(_) | ScanWorkerProgress::Yield) => continue,
                Ok(ScanWorkerProgress::Blocked(waiter)) => {
                    fixture.pump_pending_reads();
                    waiter.wait().await;
                }
                Ok(ScanWorkerProgress::Done) => return worker.finish_aggregates(),
                Err(e) => return Err(e),
            }
        }
    }

    fn collect_struct_cols_i64(
        batches: &[ArrayRef],
        num_cols: usize,
        exec_ctx: &mut ExecutionCtx,
    ) -> VortexResult<Vec<Vec<i64>>> {
        let mut cols = vec![Vec::new(); num_cols];
        for batch in batches {
            if batch.is_empty() {
                continue;
            }
            let st = batch.clone().execute::<StructArray>(exec_ctx)?;
            for (c_idx, out_col) in cols.iter_mut().enumerate() {
                let prim = st
                    .unmasked_field(c_idx)
                    .clone()
                    .execute::<PrimitiveArray>(exec_ctx)?;
                out_col.extend_from_slice(prim.as_slice::<i64>());
            }
        }
        Ok(cols)
    }

    /// Test 1: Out-of-band 100 ms slow writer.
    /// Cold scan finishes in `< 30 ms` without awaiting `KvCache::put`; after `drain_writes_for_test()`,
    /// warm scan hits Tier 2 (`ScanResult`) with **0 storage reads** and identical rows!
    #[tokio::test]
    async fn e2e_1_out_of_band_slow_writer_non_blocking_then_zero_read_tier2_hit()
    -> VortexResult<()> {
        let fixture = FourColFixture::build(2_000, "etag-slow-1");
        let slow_backend = SlowPutKvCache::new(Duration::from_millis(100), 2);
        let kv_cache = Arc::new(ScanKvCache::new(
            Arc::clone(&slow_backend) as Arc<dyn KvCache>
        ));

        let filter: BoundExpression = lt(col("x"), lit(25_i64)).bind(&fixture.dtype)?;
        let program = Arc::new(ScanProgram::compile(
            &fixture.dtype,
            Some(filter),
            cols_by_name(["a", "c"]),
        )?);
        let opts = ScanOptions::new()
            .with_late_materialization_mode(LateMaterializationMode::AlwaysLate)
            .with_kv_cache(Arc::clone(&kv_cache));

        let t0 = Instant::now();
        let cold_scan = Scan::builder_with_scheduler(
            Arc::clone(&fixture.plan),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fixture.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let cold_batches = run_scan_batches(&fixture, &cold_scan).await?;
        let cold_elapsed = t0.elapsed();

        assert!(
            cold_elapsed < Duration::from_millis(30),
            "cold scan blocked on 100ms KvCache::put! elapsed={cold_elapsed:?}"
        );
        assert_eq!(
            slow_backend.put_count(),
            0,
            "put must not have run synchronously on reader path"
        );
        assert!(
            kv_cache.write_sink().pending_jobs() >= 1,
            "Tier-1 and Tier-2 writes must be queued in CacheWriteSink"
        );
        assert!(fixture.physical_gets.load(Ordering::Acquire) >= 2);

        let mut exec_ctx = cold_scan.session().create_execution_ctx();
        let cold_cols = collect_struct_cols_i64(&cold_batches, 2, &mut exec_ctx)?;
        assert_eq!(cold_cols[0].len(), 500);

        // Drain queued writes (executes the 100ms slow puts out-of-band).
        kv_cache.drain_writes_for_test().await;
        assert!(slow_backend.put_count() >= 1);

        // Warm scan: must hit Tier-2 `ScanResult` with 0 storage reads!
        fixture.reset_counters();
        let warm_scan = Scan::builder_with_scheduler(
            Arc::clone(&fixture.plan),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fixture.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts)
        .start();
        let worker = complete_cache_hit(&warm_scan).await?;
        let warm_batches = drain_batches(&fixture, worker).await?;
        let warm_cols = collect_struct_cols_i64(&warm_batches, 2, &mut exec_ctx)?;

        assert_eq!(
            fixture.physical_gets.load(Ordering::Acquire),
            0,
            "warm Tier-2 hit must issue 0 storage GETs"
        );
        assert_eq!(fixture.col_gets(0), 0);
        assert_eq!(fixture.col_gets(1), 0);
        assert_eq!(fixture.col_gets(3), 0);
        assert_eq!(warm_cols, cold_cols);
        Ok(())
    }

    /// Test 2: Cross-query Tier-1 conjunct bitmap reuse.
    /// Query A (`SELECT a, b WHERE x < 50`) populates Tier 1 (`PredicateBitmap`) for `x < 50`.
    /// Query B (`SELECT c WHERE x < 50`, different projection!) misses Tier 2, hits Tier 1 for
    /// `x < 50` with **0 reads on column `x`**, reads only `c`, and returns exact rows!
    #[tokio::test]
    async fn e2e_2_cross_query_tier1_conjunct_bitmap_skips_filter_column_io() -> VortexResult<()> {
        let fixture = FourColFixture::build(2_000, "etag-tier1-reuse");
        let backend: Arc<dyn KvCache> = Arc::new(MemoryKvCache::new(32 * 1024 * 1024));
        let kv_cache = Arc::new(ScanKvCache::new(backend));
        let opts = ScanOptions::new()
            .with_late_materialization_mode(LateMaterializationMode::AlwaysLate)
            .with_kv_cache(Arc::clone(&kv_cache));

        let filter: BoundExpression = lt(col("x"), lit(50_i64)).bind(&fixture.dtype)?;

        // Query A: SELECT a, b WHERE x < 50
        let program_a = Arc::new(ScanProgram::compile(
            &fixture.dtype,
            Some(filter.clone()),
            cols_by_name(["a", "b"]),
        )?);
        let scan_a = Scan::builder_with_scheduler(
            Arc::clone(&fixture.plan),
            ScanRequest::from(program_a),
            Arc::clone(&fixture.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let batches_a = run_scan_batches(&fixture, &scan_a).await?;
        let mut exec_ctx = scan_a.session().create_execution_ctx();
        let cols_a = collect_struct_cols_i64(&batches_a, 2, &mut exec_ctx)?;
        assert_eq!(cols_a[0].len(), 1_000);
        assert_eq!(fixture.col_gets(0), 1);

        kv_cache.drain_writes_for_test().await;

        // Query B: SELECT c WHERE x < 50 (different projection -> Tier 2 misses, Tier 1 hits!)
        fixture.reset_counters();
        let program_b = Arc::new(ScanProgram::compile(
            &fixture.dtype,
            Some(filter),
            cols_by_name(["c"]),
        )?);
        let scan_b = Scan::builder_with_scheduler(
            Arc::clone(&fixture.plan),
            ScanRequest::from(program_b),
            Arc::clone(&fixture.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts)
        .start();
        let worker = complete_cache_hit(&scan_b).await?;
        let batches_b = drain_batches(&fixture, worker).await?;
        let cols_b = collect_struct_cols_i64(&batches_b, 1, &mut exec_ctx)?;

        assert_eq!(
            fixture.col_gets(0),
            0,
            "Query B must skip column `x` filter I/O completely via Tier-1 PredicateBitmap hit!"
        );
        assert_eq!(fixture.col_decode_count(0), 0);
        assert_eq!(fixture.col_gets(1), 0);
        assert_eq!(fixture.col_gets(2), 0);
        assert_eq!(
            fixture.col_gets(3),
            1,
            "Query B must issue physical GET only on projected column `c`"
        );
        assert_eq!(fixture.col_decode_count(3), 1);

        let expected_c: Vec<i64> = (0..2_000usize)
            .filter(|&i| (i % 100) < 50)
            .map(|i| (i as i64) * 10 + 3)
            .collect();
        assert_eq!(cols_b[0], expected_c);
        Ok(())
    }

    /// Test 3: Tier-1 soundness with multi-conjunct filters.
    /// Query A (`WHERE a < 50 AND b < 20`) evaluates `a < 50` over `0..N` (narrowing active rows)
    /// and `b < 20` only over that narrowed subset. Query B (`WHERE b < 20`) MUST NOT receive a
    /// pre-narrowed bitmap for `b < 20` and must return 100% of rows where `b < 20`!
    #[tokio::test]
    async fn e2e_3_multi_conjunct_filter_never_stores_prenarrowed_bitmap() -> VortexResult<()> {
        let fixture = FourColFixture::build(2_000, "etag-soundness");
        let backend: Arc<dyn KvCache> = Arc::new(MemoryKvCache::new(32 * 1024 * 1024));
        let kv_cache = Arc::new(ScanKvCache::new(backend));
        let opts = ScanOptions::new()
            .with_late_materialization_mode(LateMaterializationMode::AlwaysLate)
            .with_kv_cache(Arc::clone(&kv_cache));

        // Query A: SELECT c WHERE a < 50 AND b < 20
        let filter_ab: BoundExpression =
            and(lt(col("a"), lit(50_i64)), lt(col("b"), lit(20_i64))).bind(&fixture.dtype)?;
        let program_a = Arc::new(ScanProgram::compile(
            &fixture.dtype,
            Some(filter_ab),
            cols_by_name(["c"]),
        )?);
        let scan_a = Scan::builder_with_scheduler(
            Arc::clone(&fixture.plan),
            ScanRequest::from(program_a),
            Arc::clone(&fixture.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let batches_a = run_scan_batches(&fixture, &scan_a).await?;
        let mut exec_ctx = scan_a.session().create_execution_ctx();
        let cols_a = collect_struct_cols_i64(&batches_a, 1, &mut exec_ctx)?;
        let expected_a: Vec<i64> = (0..2_000usize)
            .filter(|&i| ((i * 7) % 100) < 50 && ((i * 13) % 100) < 20)
            .map(|i| (i as i64) * 10 + 3)
            .collect();
        assert_eq!(cols_a[0], expected_a);

        kv_cache.drain_writes_for_test().await;

        // Query B: SELECT c WHERE b < 20 (includes rows where `a >= 50` and `b < 20`!).
        fixture.reset_counters();
        let filter_b: BoundExpression = lt(col("b"), lit(20_i64)).bind(&fixture.dtype)?;
        let program_b = Arc::new(ScanProgram::compile(
            &fixture.dtype,
            Some(filter_b.clone()),
            cols_by_name(["c"]),
        )?);
        let scan_b = Scan::builder_with_scheduler(
            Arc::clone(&fixture.plan),
            ScanRequest::from(program_b),
            Arc::clone(&fixture.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let batches_b = run_scan_batches(&fixture, &scan_b).await?;
        let cols_b = collect_struct_cols_i64(&batches_b, 1, &mut exec_ctx)?;

        let expected_b: Vec<i64> = (0..2_000usize)
            .filter(|&i| ((i * 13) % 100) < 20)
            .map(|i| (i as i64) * 10 + 3)
            .collect();
        assert!(
            expected_b.len() > expected_a.len(),
            "sanity: b < 20 alone must match strictly more rows than a < 50 AND b < 20"
        );
        assert_eq!(
            cols_b[0], expected_b,
            "Tier-1 soundness violated: pre-narrowed bitmap from `a < 50 AND b < 20` corrupted `WHERE b < 20`!"
        );
        assert_eq!(
            fixture.col_gets(2),
            1,
            "Query B must evaluate `b < 20` over full 0..N since Query A only evaluated `b` on a subset"
        );

        // Now that Query B evaluated `b < 20` over ALL 0..N rows, drain and run Query C
        // (`SELECT a WHERE b < 20`) to verify `b < 20` IS now cached and hits with 0 `b` reads!
        kv_cache.drain_writes_for_test().await;
        fixture.reset_counters();
        let program_c = Arc::new(ScanProgram::compile(
            &fixture.dtype,
            Some(filter_b),
            cols_by_name(["a"]),
        )?);
        let scan_c = Scan::builder_with_scheduler(
            Arc::clone(&fixture.plan),
            ScanRequest::from(program_c),
            Arc::clone(&fixture.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts)
        .start();
        let _ = run_scan_batches(&fixture, &scan_c).await?;
        assert_eq!(fixture.col_gets(2), 0);
        assert_eq!(fixture.col_decode_count(2), 0);
        Ok(())
    }

    #[derive(Debug)]
    struct CountingLazyNode {
        inner: Arc<Plan>,
        cache_id: PlanCacheIdentity,
        expand_calls: Arc<AtomicUsize>,
    }

    impl LazyNode for CountingLazyNode {
        fn row_domain(&self) -> scandal::RowDomain {
            scandal::RowDomain::Estimated(self.inner.row_domain().estimated_rows())
        }

        fn dtype(&self) -> &DType {
            self.inner.dtype()
        }

        fn cache_identity(&self) -> Option<PlanCacheIdentity> {
            Some(self.cache_id.clone())
        }

        fn expand<'a>(
            &'a self,
            _request: &'a scandal::format::ExpansionRequest,
            _io: &'a mut IoCx<'_>,
        ) -> BoxFuture<'a, VortexResult<Arc<Plan>>> {
            self.expand_calls.fetch_add(1, Ordering::AcqRel);
            let plan = Arc::clone(&self.inner);
            Box::pin(async move { Ok(plan) })
        }
    }

    #[tokio::test]
    async fn incomplete_aggregate_retries_subtree_and_morsel_before_caching_typed_null()
    -> VortexResult<()> {
        let fixture = FourColFixture::build(1_000, "etag-incomplete-aggregate");
        let plan_id = fixture
            .plan
            .cache_identity()
            .ok_or_else(|| vortex_err!("missing cache_identity"))?;
        let filter = lt(col("x"), lit(0_i64)).bind(&fixture.dtype)?;
        let emit = Emit::scalar_aggregate(vec![
            AggRequest::row_count(),
            AggRequest::column(
                &fixture.dtype,
                &FieldPath::from_name("c"),
                Min.bind(NumericalAggregateOpts::default()),
            )?,
        ]);
        let key = CanonicalFingerprint::scan_result_key(
            &plan_id,
            std::slice::from_ref(&filter),
            &ScanProgram::compile_emit(None, emit.clone()),
            &fixture.dtype,
        )
        .ok_or_else(|| vortex_err!("missing aggregate key"))?;
        let program = Arc::new(ScanProgram::compile_emit(Some(filter), emit));
        let expands = Arc::new(AtomicUsize::new(0));
        let lazy = Arc::new(Plan::Lazy(Arc::new(CountingLazyNode {
            inner: Arc::clone(&fixture.plan),
            cache_id: plan_id,
            expand_calls: Arc::clone(&expands),
        })));
        let backend = Arc::new(MemoryKvCache::new(32 * 1024 * 1024));
        let cache = Arc::new(ScanKvCache::new(backend));
        let scan = || -> VortexResult<Scan> {
            Ok(Scan::builder_with_scheduler(
                Arc::clone(&lazy),
                ScanRequest::from(Arc::clone(&program)),
                Arc::clone(&fixture.scheduler),
                ScanOrder::Unordered,
            )?
            .with_kv_cache(Arc::clone(&cache))
            .start())
        };

        // The lazy node and its expanded morsel probe the same key. Neither
        // may apply the sentinel COUNT before discovering the missing MIN.
        let cold = scan()?;
        let incomplete =
            encode_aggregate_partials(&[Some(Scalar::from(17_u64)), None], cold.session())?;
        cache.backend().put(key, incomplete, None, 0).await?;
        let result = run_scan_aggregates(&fixture, &cold).await?;
        assert_eq!(cache.stats().hits, 2);
        assert_eq!(expands.load(Ordering::Relaxed), 1);
        assert!(fixture.col_gets(0) > 0);
        assert_eq!(result[0], Scalar::from(0_u64));
        assert!(result[1].is_null());

        // No row satisfies x < 0. The actual empty MIN state must be
        // reusable as a hit, including its SQL null.
        cache.drain_writes_for_test().await;
        fixture.reset_counters();
        assert_eq!(run_scan_aggregates(&fixture, &scan()?).await?, result);
        assert_eq!(expands.load(Ordering::Relaxed), 1);
        assert_eq!(fixture.physical_gets.load(Ordering::Relaxed), 0);
        Ok(())
    }

    /// Test 4: Tier-2 `Emit::Aggregate` (`COUNT(*)` / `SUM` / `MIN` / `MAX`) over `Plan::Lazy`
    /// hits with **0 `LazyNode::expand` calls** and **0 leaf reads**!
    #[tokio::test]
    async fn e2e_4_tier2_aggregate_over_plan_lazy_skips_expand_and_all_leaf_reads()
    -> VortexResult<()> {
        let fixture = FourColFixture::build(2_000, "etag-lazy-agg-v1");
        let plan_id = fixture.plan.cache_identity().ok_or_else(|| {
            vortex_err!("expected PlanCacheIdentity on FourColFixture struct plan")
        })?;
        let expand_calls = Arc::new(AtomicUsize::new(0));
        let lazy_plan = Arc::new(Plan::Lazy(Arc::new(CountingLazyNode {
            inner: Arc::clone(&fixture.plan),
            cache_id: plan_id,
            expand_calls: Arc::clone(&expand_calls),
        })));

        let filter: BoundExpression = lt(col("x"), lit(40_i64)).bind(&fixture.dtype)?;
        let c_path = FieldPath::from_name("c");
        let aggs = vec![
            AggRequest::row_count(),
            AggRequest::column(
                &fixture.dtype,
                &c_path,
                SumV2.bind(NumericalAggregateOpts::default()),
            )?,
            AggRequest::column(
                &fixture.dtype,
                &c_path,
                Min.bind(NumericalAggregateOpts::default()),
            )?,
            AggRequest::column(
                &fixture.dtype,
                &c_path,
                Max.bind(NumericalAggregateOpts::default()),
            )?,
        ];
        let program = Arc::new(ScanProgram::compile_emit(
            Some(filter),
            Emit::scalar_aggregate(aggs),
        ));

        let backend: Arc<dyn KvCache> = Arc::new(MemoryKvCache::new(32 * 1024 * 1024));
        let kv_cache = Arc::new(ScanKvCache::new(backend));
        let opts = ScanOptions::new()
            .with_late_materialization_mode(LateMaterializationMode::AlwaysLate)
            .with_kv_cache(Arc::clone(&kv_cache));

        // Cold run: expands LazyNode and reads filter `x` + agg payload `c`.
        let cold_scan = Scan::builder_with_scheduler(
            Arc::clone(&lazy_plan),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fixture.scheduler),
            ScanOrder::Unordered,
        )?
        .with_options(opts.clone())
        .start();
        let cold_scalars = run_scan_aggregates(&fixture, &cold_scan).await?;
        assert_eq!(expand_calls.load(Ordering::Acquire), 1);
        assert!(fixture.physical_gets.load(Ordering::Acquire) >= 2);

        let matching_c: Vec<i64> = (0..2_000usize)
            .filter(|&i| (i % 100) < 40)
            .map(|i| (i as i64) * 10 + 3)
            .collect();
        let expected_count = matching_c.len() as u64;
        let expected_sum: i64 = matching_c.iter().sum();
        let expected_min = matching_c.iter().copied().min().unwrap_or(0);
        let expected_max = matching_c.iter().copied().max().unwrap_or(0);

        assert_eq!(
            cold_scalars[0]
                .as_primitive_opt()
                .and_then(|p| p.as_::<u64>()),
            Some(expected_count)
        );
        assert_eq!(
            cold_scalars[1]
                .as_primitive_opt()
                .and_then(|p| p.as_::<i64>()),
            Some(expected_sum)
        );
        assert_eq!(
            cold_scalars[2]
                .as_primitive_opt()
                .and_then(|p| p.as_::<i64>()),
            Some(expected_min)
        );
        assert_eq!(
            cold_scalars[3]
                .as_primitive_opt()
                .and_then(|p| p.as_::<i64>()),
            Some(expected_max)
        );

        kv_cache.drain_writes_for_test().await;

        // Warm run: 0 LazyNode::expand calls AND 0 physical storage GETs!
        expand_calls.store(0, Ordering::Release);
        fixture.reset_counters();
        let warm_scan = Scan::builder_with_scheduler(
            Arc::clone(&lazy_plan),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fixture.scheduler),
            ScanOrder::Unordered,
        )?
        .with_options(opts)
        .start();
        let worker = complete_cache_hit(&warm_scan).await?;
        let warm_scalars = drain_aggregates(&fixture, worker).await?;

        assert_eq!(
            expand_calls.load(Ordering::Acquire),
            0,
            "warm Plan::Lazy aggregate hit must skip LazyNode::expand completely (0 footer GETs)!"
        );
        assert_eq!(
            fixture.physical_gets.load(Ordering::Acquire),
            0,
            "warm Plan::Lazy aggregate hit must issue 0 leaf reads!"
        );
        assert_eq!(warm_scalars, cold_scalars);
        Ok(())
    }

    #[tokio::test]
    async fn checked_sum_cache_requires_an_unsplit_input() -> VortexResult<()> {
        let fixture = FourColFixture::build(2_000, "etag-sum-domain");
        let program = Arc::new(ScanProgram::compile_aggregates(
            None,
            vec![AggRequest::column(
                &fixture.dtype,
                &FieldPath::from_name("c"),
                SumV2.bind(NumericalAggregateOpts::default()),
            )?],
        ));
        let cache = Arc::new(ScanKvCache::new(Arc::new(MemoryKvCache::new(1 << 20))));
        let run = async |plan| {
            let scan = Scan::builder_with_scheduler(
                plan,
                ScanRequest::from(Arc::clone(&program)),
                Arc::clone(&fixture.scheduler),
                ScanOrder::Unordered,
            )?
            .with_kv_cache(Arc::clone(&cache))
            .start();
            let result = run_scan_aggregates(&fixture, &scan).await?;
            result[0]
                .as_primitive_opt()
                .and_then(|p| p.as_::<i64>())
                .ok_or_else(|| vortex_err!("expected an i64 sum"))
        };
        let total: i64 = (0..2_000_i64).map(|i| 10 * i + 3).sum();
        assert_eq!(run(Arc::clone(&fixture.plan)).await?, total);
        cache.drain_writes_for_test().await;
        assert_eq!(run(Arc::clone(&fixture.plan)).await?, total);
        let warm = cache.stats();
        assert_eq!(warm.hits, 1);

        // Each sibling has the warm root's identity. The lazy child has
        // only an estimated extent, so ordinal isolation matters after open.
        let lazy = Arc::new(Plan::Lazy(Arc::new(CountingLazyNode {
            inner: Arc::clone(&fixture.plan),
            cache_id: fixture
                .plan
                .cache_identity()
                .ok_or_else(|| vortex_err!("no identity"))?,
            expand_calls: Arc::new(AtomicUsize::new(0)),
        })));
        let siblings =
            Plan::from_partitions(fixture.dtype.clone(), vec![lazy, Arc::clone(&fixture.plan)]);
        assert_eq!(run(siblings).await?, 2 * total);
        let excluded = RowSet::from_range(1..2_000);
        let prefix = Arc::new(Plan::Deleted {
            data: Arc::clone(&fixture.plan),
            deletes: Arc::new(VersionedDeleteMask {
                digest: Some(CanonicalFingerprint::delete_rowset_digest(&excluded, false)),
                excluded,
            }),
        });
        assert_eq!(run(prefix).await?, 3);
        assert_eq!(cache.stats().lookups, warm.lookups);
        assert_eq!(cache.stats().writes_admitted, warm.writes_admitted);
        Ok(())
    }

    #[derive(Debug)]
    struct VersionedDeleteMask {
        excluded: RowSet,
        digest: Option<[u8; 32]>,
    }

    impl DeleteSource for VersionedDeleteMask {
        fn preloaded(&self) -> PreloadedDeletes<'_> {
            PreloadedDeletes::Excluded(&self.excluded)
        }

        fn cache_digest(&self) -> Option<[u8; 32]> {
            self.digest
        }

        fn fetch_deleted(
            &self,
            _live_rows: &RowSet,
            _io: &mut IoCx<'_>,
        ) -> BoxFuture<'_, VortexResult<RowSet>> {
            let ex = self.excluded.clone();
            Box::pin(async move { Ok(ex) })
        }
    }

    #[derive(Debug)]
    struct MutableDynamicThreshold {
        epoch: AtomicU64,
        threshold: AtomicU64,
    }

    impl fmt::Display for MutableDynamicThreshold {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            write!(f, "dyn_x_lt_{}", self.threshold.load(Ordering::Acquire))
        }
    }

    impl DynamicExpressionSource for MutableDynamicThreshold {
        fn generation(&self) -> u64 {
            self.epoch.load(Ordering::Acquire)
        }

        fn current(&self, scope: &DType) -> VortexResult<BoundExpression> {
            let thresh = i64::try_from(self.threshold.load(Ordering::Acquire)).unwrap_or(0);
            lt(get_item("0", root()), lit(thresh)).bind(scope)
        }
    }

    /// Test 5: Correctness guards:
    /// - Version bump (`etag-v1` -> `etag-v2`) invalidates cleanly.
    /// - `DeleteSource::cache_digest` change invalidates cleanly, and `None` fails closed.
    /// - `DynamicExpression` bypasses cache cleanly across runtime threshold mutations.
    /// - Corrupt cached bytes in `ScanResult` and `PredicateBitmap` degrade cleanly to storage reads.
    /// - `SecondHitPolicy` skips storing on 1st run, stores on 2nd run, and hits with 0 reads on 3rd run.
    #[tokio::test]
    async fn e2e_5_correctness_guards_versions_deletes_dynamic_corrupt_and_second_hit()
    -> VortexResult<()> {
        let slow_backend = SlowPutKvCache::new(Duration::ZERO, 1);
        let kv_cache = Arc::new(ScanKvCache::new(
            Arc::clone(&slow_backend) as Arc<dyn KvCache>
        ));
        let opts = ScanOptions::new()
            .with_late_materialization_mode(LateMaterializationMode::AlwaysLate)
            .with_kv_cache(Arc::clone(&kv_cache));

        // 5a. Version bump invalidation (`v1` -> `v2`).
        let fix_v1 = FourColFixture::build(1_000, "etag-guard-v1");
        let fix_v2 = FourColFixture::build(1_000, "etag-guard-v2");
        let filter: BoundExpression = lt(col("x"), lit(20_i64)).bind(&fix_v1.dtype)?;
        let program = Arc::new(ScanProgram::compile(
            &fix_v1.dtype,
            Some(filter.clone()),
            cols_by_name(["c"]),
        )?);

        let scan_v1 = Scan::builder_with_scheduler(
            Arc::clone(&fix_v1.plan),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_v1.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let _ = run_scan_batches(&fix_v1, &scan_v1).await?;
        kv_cache.drain_writes_for_test().await;

        let scan_v2 = Scan::builder_with_scheduler(
            Arc::clone(&fix_v2.plan),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_v2.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let _ = run_scan_batches(&fix_v2, &scan_v2).await?;
        assert!(
            fix_v2.physical_gets.load(Ordering::Acquire) >= 2,
            "version bump etag-guard-v1 -> etag-guard-v2 must miss cache and read storage"
        );
        kv_cache.drain_writes_for_test().await;

        // 5b. DeleteSource::cache_digest invalidation + `None` fail-closed guard.
        let del_set_1 = RowSet::from_range(0..100);
        let del_set_2 = RowSet::from_range(0..300);
        let plan_del_1 = Arc::new(Plan::Deleted {
            data: Arc::clone(&fix_v1.plan),
            deletes: Arc::new(VersionedDeleteMask {
                excluded: del_set_1.clone(),
                digest: Some(CanonicalFingerprint::delete_rowset_digest(
                    &del_set_1, false,
                )),
            }),
        });
        let plan_del_2 = Arc::new(Plan::Deleted {
            data: Arc::clone(&fix_v1.plan),
            deletes: Arc::new(VersionedDeleteMask {
                excluded: del_set_2.clone(),
                digest: Some(CanonicalFingerprint::delete_rowset_digest(
                    &del_set_2, false,
                )),
            }),
        });

        let mut exec_ctx = EvidenceEvaluator::default_session().create_execution_ctx();
        let scan_d1 = Scan::builder_with_scheduler(
            Arc::clone(&plan_del_1),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_v1.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let d1_cols = collect_struct_cols_i64(
            &run_scan_batches(&fix_v1, &scan_d1).await?,
            1,
            &mut exec_ctx,
        )?;
        kv_cache.drain_writes_for_test().await;

        // Warm hit on identical delete mask `plan_del_1`: 0 storage GETs!
        fix_v1.reset_counters();
        let scan_d1_warm = Scan::builder_with_scheduler(
            plan_del_1,
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_v1.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let d1_warm_cols = collect_struct_cols_i64(
            &run_scan_batches(&fix_v1, &scan_d1_warm).await?,
            1,
            &mut exec_ctx,
        )?;
        assert_eq!(fix_v1.physical_gets.load(Ordering::Acquire), 0);
        assert_eq!(d1_warm_cols, d1_cols);

        // Identical visible rows with query provenance cannot reuse a
        // persisted result keyed by a stored delete mask, even after peeling.
        for restriction in [
            scandal::RowRestriction::Exclude(del_set_1.clone()),
            scandal::RowRestriction::Include(RowSet::from_range(100..1_000)),
        ] {
            fix_v1.reset_counters();
            let plan = Arc::new(Plan::Selected {
                data: Arc::clone(&fix_v1.plan),
                restriction,
            });
            assert!(plan.cache_identity().is_none());
            let scan = Scan::builder_with_scheduler(
                plan,
                ScanRequest::from(Arc::clone(&program)),
                Arc::clone(&fix_v1.scheduler),
                ScanOrder::RowOrdered,
            )?
            .with_options(opts.clone())
            .start();
            let cols = collect_struct_cols_i64(
                &run_scan_batches(&fix_v1, &scan).await?,
                1,
                &mut exec_ctx,
            )?;
            assert_eq!(cols, d1_cols);
            assert!(fix_v1.col_gets(3) >= 1);
        }

        // Changed delete mask `plan_del_2`: must NOT return stale `d1_cols`!
        let scan_d2 = Scan::builder_with_scheduler(
            plan_del_2,
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_v1.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let d2_cols = collect_struct_cols_i64(
            &run_scan_batches(&fix_v1, &scan_d2).await?,
            1,
            &mut exec_ctx,
        )?;
        assert!(d2_cols[0].len() < d1_cols[0].len());
        kv_cache.drain_writes_for_test().await;

        // Opaque delete mask (`cache_digest() == None`) must fail closed (never hit/store Tier-2).
        // Use a dedicated `fix_opaque` fixture so even Tier-1 bitmap isn't already populated!
        let fix_opaque = FourColFixture::build(1_000, "etag-opaque-del-v1");
        let plan_opaque_fresh = Arc::new(Plan::Deleted {
            data: Arc::clone(&fix_opaque.plan),
            deletes: Arc::new(VersionedDeleteMask {
                excluded: RowSet::from_range(0..300),
                digest: None,
            }),
        });
        let opaque_backend = SlowPutKvCache::new(Duration::ZERO, 0);
        let opaque_kv = Arc::new(ScanKvCache::new(
            Arc::clone(&opaque_backend) as Arc<dyn KvCache>
        ));
        let opaque_opts = ScanOptions::new()
            .with_late_materialization_mode(LateMaterializationMode::AlwaysLate)
            .with_kv_cache(Arc::clone(&opaque_kv));
        let scan_opaque = Scan::builder_with_scheduler(
            Arc::clone(&plan_opaque_fresh),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_opaque.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opaque_opts.clone())
        .start();
        let opaque_cols = collect_struct_cols_i64(
            &run_scan_batches(&fix_opaque, &scan_opaque).await?,
            1,
            &mut exec_ctx,
        )?;
        opaque_kv.drain_writes_for_test().await;
        assert_eq!(opaque_cols, d2_cols);
        // Second run on `plan_opaque_fresh` MUST STILL read projected column `c` from storage
        // (proving Tier-2 ScanResult was NOT cached under an opaque DeleteSource!).
        fix_opaque.reset_counters();
        let scan_opaque_2 = Scan::builder_with_scheduler(
            plan_opaque_fresh,
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_opaque.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opaque_opts)
        .start();
        let opaque_cols_2 = collect_struct_cols_i64(
            &run_scan_batches(&fix_opaque, &scan_opaque_2).await?,
            1,
            &mut exec_ctx,
        )?;
        assert_eq!(opaque_cols_2, d2_cols);
        assert!(
            fix_opaque.col_gets(3) >= 1,
            "DeleteSource with cache_digest() == None must fail closed on Tier-2 and never skip payload reads"
        );

        // 5c. DynamicExpression bypasses cache cleanly.
        let dyn_src = Arc::new(MutableDynamicThreshold {
            epoch: AtomicU64::new(1),
            threshold: AtomicU64::new(10),
        });
        let dyn_filter = dynamic_expression(
            Arc::clone(&dyn_src) as Arc<dyn DynamicExpressionSource>,
            [col("x")],
        )
        .bind(&fix_v1.dtype)?;
        let program_dyn = Arc::new(ScanProgram::compile(
            &fix_v1.dtype,
            Some(dyn_filter),
            cols_by_name(["c"]),
        )?);
        let puts_before_dyn = slow_backend.put_count();
        let scan_dyn1 = Scan::builder_with_scheduler(
            Arc::clone(&fix_v1.plan),
            ScanRequest::from(Arc::clone(&program_dyn)),
            Arc::clone(&fix_v1.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let dyn1_cols = collect_struct_cols_i64(
            &run_scan_batches(&fix_v1, &scan_dyn1).await?,
            1,
            &mut exec_ctx,
        )?;
        assert_eq!(dyn1_cols[0].len(), 100);

        dyn_src.threshold.store(30, Ordering::Release);
        dyn_src.epoch.fetch_add(1, Ordering::AcqRel);
        let scan_dyn2 = Scan::builder_with_scheduler(
            Arc::clone(&fix_v1.plan),
            ScanRequest::from(program_dyn),
            Arc::clone(&fix_v1.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts.clone())
        .start();
        let dyn2_cols = collect_struct_cols_i64(
            &run_scan_batches(&fix_v1, &scan_dyn2).await?,
            1,
            &mut exec_ctx,
        )?;
        kv_cache.drain_writes_for_test().await;
        assert_eq!(dyn2_cols[0].len(), 300);
        assert_eq!(
            slow_backend.put_count(),
            puts_before_dyn,
            "DynamicExpression scans must bypass KV cache completely"
        );

        // 5d. Corrupt cached bytes in both Tier-2 (`ScanResult`) and Tier-1 (`PredicateBitmap`)
        // degrade cleanly to storage reads without failing the user query!
        let fix_corrupt = FourColFixture::build(1_000, "etag-corrupt-v1");
        let plan_id = fix_corrupt
            .plan
            .cache_identity()
            .ok_or_else(|| vortex_err!("missing cache_identity"))?;
        let emit_c = Emit::project_fields(&fix_corrupt.dtype, ["c"])?;
        let res_key = CanonicalFingerprint::scan_result_key(
            &plan_id,
            std::slice::from_ref(&filter),
            &ScanProgram::compile_emit(None, emit_c.clone()),
            &fix_corrupt.dtype,
        )
        .ok_or_else(|| vortex_err!("missing scan_result_key"))?;
        let pred_key = CanonicalFingerprint::conjunct_key(&plan_id, &filter, &fix_corrupt.dtype)
            .ok_or_else(|| vortex_err!("missing conjunct_key"))?;
        slow_backend
            .insert_corrupt(res_key, b"NOT_VALID_VORTEX_RESULT_BYTES")
            .await?;
        slow_backend
            .insert_corrupt(pred_key, b"NOT_VALID_ROWSET_BYTES")
            .await?;

        let scan_corrupt = Scan::builder_with_scheduler(
            Arc::clone(&fix_corrupt.plan),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_corrupt.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(opts)
        .start();
        let corrupt_fallback_cols = collect_struct_cols_i64(
            &run_scan_batches(&fix_corrupt, &scan_corrupt).await?,
            1,
            &mut exec_ctx,
        )?;
        assert_eq!(corrupt_fallback_cols[0].len(), 200);
        assert!(
            fix_corrupt.physical_gets.load(Ordering::Acquire) >= 2,
            "corrupt cache payload must fall back cleanly to physical storage reads"
        );

        // 5e. `SecondHitPolicy`: skips store on 1st run, stores on 2nd run, hits with 0 reads on 3rd!
        let fix_sh = FourColFixture::build(1_000, "etag-second-hit");
        let sh_backend: Arc<dyn KvCache> = Arc::new(MemoryKvCache::new(32 * 1024 * 1024));
        let sh_policy = Arc::new(SecondHitPolicy::new(CostBenefitPolicy::default()));
        let sh_kv = Arc::new(ScanKvCache::new(sh_backend).with_policy(sh_policy));
        let sh_opts = ScanOptions::new()
            .with_late_materialization_mode(LateMaterializationMode::AlwaysLate)
            .with_kv_cache(Arc::clone(&sh_kv));

        // 1st run: policy observes keys for the first time -> skips storing.
        let sh_scan1 = Scan::builder_with_scheduler(
            Arc::clone(&fix_sh.plan),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_sh.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(sh_opts.clone())
        .start();
        let sh_out1 = collect_struct_cols_i64(
            &run_scan_batches(&fix_sh, &sh_scan1).await?,
            1,
            &mut exec_ctx,
        )?;
        sh_kv.drain_writes_for_test().await;
        assert_eq!(sh_kv.stats().writes_completed, 0);

        // 2nd run: still misses cache (reads storage), policy sees 2nd access -> stores!
        fix_sh.reset_counters();
        let sh_scan2 = Scan::builder_with_scheduler(
            Arc::clone(&fix_sh.plan),
            ScanRequest::from(Arc::clone(&program)),
            Arc::clone(&fix_sh.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(sh_opts.clone())
        .start();
        let sh_out2 = collect_struct_cols_i64(
            &run_scan_batches(&fix_sh, &sh_scan2).await?,
            1,
            &mut exec_ctx,
        )?;
        assert!(fix_sh.physical_gets.load(Ordering::Acquire) >= 2);
        sh_kv.drain_writes_for_test().await;
        assert!(sh_kv.stats().writes_completed >= 1);
        assert_eq!(sh_out2, sh_out1);

        // 3rd run: hits Tier 2 in KV cache -> 0 storage reads!
        fix_sh.reset_counters();
        let sh_scan3 = Scan::builder_with_scheduler(
            Arc::clone(&fix_sh.plan),
            ScanRequest::from(program),
            Arc::clone(&fix_sh.scheduler),
            ScanOrder::RowOrdered,
        )?
        .with_options(sh_opts)
        .start();
        let sh_out3 = collect_struct_cols_i64(
            &run_scan_batches(&fix_sh, &sh_scan3).await?,
            1,
            &mut exec_ctx,
        )?;
        assert_eq!(
            fix_sh.physical_gets.load(Ordering::Acquire),
            0,
            "3rd run under SecondHitPolicy must hit Tier-2 KV cache with 0 storage GETs"
        );
        assert_eq!(sh_out3, sh_out1);
        Ok(())
    }

    /// Async cloud-storage driver recording physical GET calls across fresh `ScanRuntime` instances.
    #[derive(Debug)]
    struct CountingCloudObjectDriver {
        payload: Bytes,
        get_calls: AtomicUsize,
    }

    impl CountingCloudObjectDriver {
        fn new(payload: Bytes) -> Arc<Self> {
            Arc::new(Self {
                payload,
                get_calls: AtomicUsize::new(0),
            })
        }

        fn gets(&self) -> usize {
            self.get_calls.load(Ordering::Acquire)
        }

        fn reset_gets(&self) {
            self.get_calls.store(0, Ordering::Release);
        }
    }

    impl HostIoDriver for CountingCloudObjectDriver {
        fn is_synchronous(&self) -> bool {
            false
        }

        fn execute_read<'a>(
            &'a self,
            pr: PhysicalRead,
        ) -> BoxFuture<'a, SharedVortexResult<PhysicalReadResult>> {
            Box::pin(async move {
                self.get_calls.fetch_add(1, Ordering::AcqRel);
                tokio::task::yield_now().await;
                let total = u64::try_from(self.payload.len()).unwrap_or(0);
                let slice = match pr.read {
                    ByteRead::Range {
                        byte_offset: offset,
                        len_bytes: len,
                        ..
                    } => {
                        let s = usize::try_from(offset).unwrap_or(0).min(self.payload.len());
                        let e = s
                            .saturating_add(usize::try_from(len).unwrap_or(0))
                            .min(self.payload.len());
                        self.payload.slice(s..e)
                    }
                    ByteRead::Suffix { len_bytes: len } => {
                        let l = usize::try_from(len).unwrap_or(0).min(self.payload.len());
                        self.payload.slice((self.payload.len() - l)..)
                    }
                };
                let aligned = ByteBuffer::from(slice).aligned(pr.read.alignment());
                Ok(PhysicalReadResult::new(
                    BufferHandle::new_host(aligned),
                    Some(total),
                ))
            })
        }

        fn drive_sync(&self, _scheduler: &IoScheduler, _max_batch: usize) -> usize {
            0
        }
    }

    async fn drive_runtime_scan_i64(
        runtime: &Arc<ScanRuntime>,
        scan: &Scan,
    ) -> VortexResult<Vec<i64>> {
        let _guard = runtime.acquire_io_guard();
        let mut exec_ctx = scan.session().create_execution_ctx();
        let mut worker = scan.worker();
        let pump = Arc::clone(runtime.pump());
        let mut vals = Vec::new();

        loop {
            match worker.step_inline() {
                Ok(ScanWorkerProgress::Compute(_)) => unreachable!("inline execution"),
                Ok(ScanWorkerProgress::Batch(arr)) => {
                    if !arr.is_empty() {
                        let st = match arr.execute::<StructArray>(&mut exec_ctx) {
                            Ok(s) => s,
                            Err(e) => return Err(e),
                        };
                        let col = match st
                            .unmasked_field(0)
                            .clone()
                            .execute::<PrimitiveArray>(&mut exec_ctx)
                        {
                            Ok(p) => p,
                            Err(e) => return Err(e),
                        };
                        vals.extend_from_slice(col.as_slice::<i64>());
                    }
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

    fn build_unidentified_single_col_plan(
        obj_id: ObjectId,
        values: &[i64],
    ) -> (Arc<Plan>, Arc<ScanProgram>) {
        let col_dt = DType::Primitive(PType::I64, Nullability::NonNullable);
        let struct_dt = DType::struct_([("val", col_dt)], Nullability::NonNullable);
        // `cache_id: None` ensures Tier-1 and Tier-2 are bypassed so reads flow directly through
        // `IoScheduler` -> `RuntimeIoRouter` -> Tier-0 `CacheNamespace::Block`!
        let (leaf, _) = TrackedI64Leaf::new(obj_id, 0, values.to_vec(), None);
        let table = Arc::new(MultiColTable {
            dtype: struct_dt.clone(),
            cols: vec![Arc::new(Plan::Leaf(leaf))],
            cache_id: None,
        });
        let plan = Arc::new(Plan::Struct {
            row_count: values.len() as u64,
            fields: table,
        });
        let program = Arc::new(ScanProgram::project_all(&struct_dt, None));
        (plan, program)
    }

    /// Test 6: Tier-0 `ScanRuntime` / `RuntimeIoRouter` block cache + scoped background writer.
    /// Cold cloud scan on `ScanRuntime` #1 populates `KvCache` (`CacheNamespace::Block`) out-of-band
    /// via `ScanRuntime`'s automatic background writer (and dropping `ScanRuntime` #1 does NOT close
    /// the shared `ScanKvCache`!). Second scan on a **fresh** `ScanRuntime` #2 sharing the same
    /// `ScanKvCache` hits Tier-0 `Block` with **0 cloud storage GETs** and exact rows!
    #[tokio::test]
    async fn e2e_6_tier0_scan_runtime_router_block_cache_across_fresh_runtimes() -> VortexResult<()>
    {
        let rows = 16_384usize; // 128 KiB across four 32 KiB blocks
        let expected_vals: Vec<i64> = (0..rows).map(|i| (i as i64) * 3 - 17).collect();
        let mut raw = Vec::with_capacity(rows * 8);
        for &v in &expected_vals {
            raw.extend_from_slice(&v.to_le_bytes());
        }
        let total_len = raw.len() as u64;
        let cloud_driver = CountingCloudObjectDriver::new(Bytes::from(raw));

        let backend: Arc<dyn KvCache> = Arc::new(MemoryKvCache::new(32 * 1024 * 1024));
        let shared_kv = Arc::new(ScanKvCache::new(backend));

        let versioned_spec = ObjectSpec::new(
            ObjectIdentity::versioned("s3://bucket/warehouse/tier0_blocks.bin", "etag-b0-v1"),
            16,
            Some(CoalesceConfig::object_store()),
            Some(total_len),
        );

        // Runtime 1: L1 RAM block cache set to 32 KiB block size, backed by `shared_kv`.
        {
            let rt1 = ScanRuntime::builder()
                .with_block_cache(1024 * 1024, 32 * 1024)
                .with_kv_cache(Arc::clone(&shared_kv))
                .build();
            assert!(rt1.kv_cache().is_some());

            let obj1 = rt1.register_custom_object(
                versioned_spec.clone(),
                Arc::clone(&cloud_driver) as Arc<dyn HostIoDriver>,
            );
            let (plan1, program1) = build_unidentified_single_col_plan(obj1, &expected_vals);
            let scan1 = rt1.open_scan(
                plan1,
                scandal::operator::scan::ScanRequest::from(program1),
                ScanOrder::RowOrdered,
            )?;
            let out1 = drive_runtime_scan_i64(&rt1, &scan1).await?;
            assert_eq!(out1, expected_vals);
            assert!(
                cloud_driver.gets() >= 1,
                "cold scan on Runtime 1 must read from cloud storage driver"
            );

            // Wait briefly for `rt1`'s automatically-spawned background `CacheWriteDriver` to flush
            // all four 32 KiB blocks without manual `drain_writes_for_test()`!
            let deadline = Instant::now() + Duration::from_secs(2);
            while shared_kv.stats().writes_completed < 4 && Instant::now() < deadline {
                async_delay(Duration::from_millis(5)).await;
            }
            assert_eq!(
                shared_kv.stats().writes_completed,
                4,
                "ScanRuntime's automatic background CacheWriteDriver must flush all 4 blocks"
            );
            // `rt1` drops here: its scoped `CacheWriterGuard` stops `rt1`'s task WITHOUT closing `shared_kv.write_sink()`!
        }

        assert!(
            !shared_kv.write_sink().is_closed(),
            "dropping ScanRuntime #1 must NOT permanently close a user-shared ScanKvCache!"
        );

        // Runtime 2: completely fresh `ScanRuntime` sharing `shared_kv` (empty L1 RAM cache!).
        cloud_driver.reset_gets();
        let rt2 = ScanRuntime::builder()
            .with_block_cache(1024 * 1024, 32 * 1024)
            .with_kv_cache(Arc::clone(&shared_kv))
            .build();
        let obj2 = rt2.register_custom_object(
            versioned_spec.clone(),
            Arc::clone(&cloud_driver) as Arc<dyn HostIoDriver>,
        );
        let (plan2, program2) = build_unidentified_single_col_plan(obj2, &expected_vals);
        let scan2 = rt2.open_scan(
            plan2,
            scandal::operator::scan::ScanRequest::from(program2),
            ScanOrder::RowOrdered,
        )?;
        let out2 = drive_runtime_scan_i64(&rt2, &scan2).await?;

        assert_eq!(
            cloud_driver.gets(),
            0,
            "fresh ScanRuntime #2 sharing ScanKvCache must hit Tier-0 Block cache with 0 cloud GETs!"
        );
        assert_eq!(out2, expected_vals);

        let l1 = rt2.block_cache().ok_or_else(|| vortex_err!("missing L1"))?;
        for index in 0..4 {
            let key = CanonicalFingerprint::block_key(&versioned_spec.identity, index, 32 * 1024);
            assert!(
                l1.contains(&RuntimeBlockKey::Versioned(key)),
                "KV block {index} was not promoted"
            );
        }

        // Also verify `without_block_cache()` (pure Tier-0 KV block cache, zero local L1 RAM cache)
        // populates `shared_kv` on Runtime 3 (affirming `shared_kv` is still open for writes after
        // `rt1` dropped!) and hits with 0 cloud GETs on Runtime 4!
        let pure_cloud = CountingCloudObjectDriver::new(Bytes::from(vec![0xAB; 64 * 1024]));
        let pure_vals: Vec<i64> = vec![i64::from_le_bytes([0xAB; 8]); 8_192];
        let spec_no_l1 = ObjectSpec::new(
            ObjectIdentity::versioned("s3://bucket/warehouse/tier0_pure_kv.bin", "etag-pure-v1"),
            16,
            Some(CoalesceConfig::object_store()),
            Some(64 * 1024),
        );

        let rt3 = ScanRuntime::builder()
            .without_block_cache()
            .with_kv_cache(Arc::clone(&shared_kv))
            .build();
        let obj3 = rt3.register_custom_object(
            spec_no_l1.clone(),
            Arc::clone(&pure_cloud) as Arc<dyn HostIoDriver>,
        );
        let (plan3, program3) = build_unidentified_single_col_plan(obj3, &pure_vals);
        let scan3 = rt3.open_scan(
            plan3,
            scandal::operator::scan::ScanRequest::from(program3),
            ScanOrder::RowOrdered,
        )?;
        let out3 = drive_runtime_scan_i64(&rt3, &scan3).await?;
        assert_eq!(out3, pure_vals);
        assert!(pure_cloud.gets() >= 1);
        shared_kv.drain_writes_for_test().await;

        pure_cloud.reset_gets();
        let rt4 = ScanRuntime::builder()
            .without_block_cache()
            .with_kv_cache(Arc::clone(&shared_kv))
            .build();
        let obj4 = rt4
            .register_custom_object(spec_no_l1, Arc::clone(&pure_cloud) as Arc<dyn HostIoDriver>);
        let (plan4, program4) = build_unidentified_single_col_plan(obj4, &pure_vals);
        let scan4 = rt4.open_scan(
            plan4,
            scandal::operator::scan::ScanRequest::from(program4),
            ScanOrder::RowOrdered,
        )?;
        let out4 = drive_runtime_scan_i64(&rt4, &scan4).await?;
        assert_eq!(
            pure_cloud.gets(),
            0,
            "fresh ScanRuntime without L1 block cache must hit Tier-0 KV Block cache with 0 cloud GETs!"
        );
        assert_eq!(out4, pure_vals);

        // Also verify real `object_store::memory::InMemory` via `register_object_store_with_spec`
        // and corrupt Tier-0 `Block` bytes degrading cleanly to physical storage reads!
        let mem_store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let os_path = ObjectPath::from("warehouse/real_objstore.bin");
        let mut os_raw = Vec::with_capacity(64 * 1024);
        for i in 0..8_192_i64 {
            os_raw.extend_from_slice(&(i * 5 + 11).to_le_bytes());
        }
        let os_vals: Vec<i64> = (0..8_192_i64).map(|i| i * 5 + 11).collect();
        let _ = mem_store
            .put(&os_path, PutPayload::from(Bytes::from(os_raw)))
            .await
            .map_err(|e| vortex_err!("InMemory::put failed: {e}"))?;
        let os_identity =
            ObjectIdentity::versioned("s3://bucket/warehouse/real_objstore.bin", "etag-os-v1");
        let os_spec = ObjectSpec::new(
            os_identity.clone(),
            16,
            Some(CoalesceConfig::object_store()),
            Some(64 * 1024),
        );

        // Pre-seed a corrupt truncated block (`3 bytes` instead of `64 KiB`) in `shared_kv` to
        // verify Tier-0 `Block` validation rejects corrupt lengths and falls back cleanly to `ObjectStore`!
        let corrupt_bkey = CanonicalFingerprint::block_key(&os_identity, 0, 256 * 1024);
        shared_kv
            .backend()
            .put(corrupt_bkey, ByteBuffer::copy_from(b"BAD"), None, 0)
            .await?;

        let rt5 = ScanRuntime::builder()
            .without_block_cache()
            .with_kv_cache(Arc::clone(&shared_kv))
            .build();
        let obj5 = rt5.register_object_store_with_spec(os_spec, mem_store, os_path);
        let initial = rt5.scheduler().latency_profile(obj5);
        let (plan5, program5) = build_unidentified_single_col_plan(obj5, &os_vals);
        let scan5 = rt5.open_scan(
            plan5,
            scandal::operator::scan::ScanRequest::from(program5),
            ScanOrder::RowOrdered,
        )?;
        let out5 = drive_runtime_scan_i64(&rt5, &scan5).await?;
        assert_eq!(out5, os_vals);
        // InMemory delivers one chunk. The pump should train RTT while leaving bandwidth alone.
        let learned = rt5.scheduler().latency_profile(obj5);
        assert_ne!(learned, initial);
        assert_eq!(
            learned.map(|p| p.bandwidth_bytes_per_sec),
            initial.map(|p| p.bandwidth_bytes_per_sec)
        );
        Ok(())
    }
}
