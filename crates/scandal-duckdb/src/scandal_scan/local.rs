//! [`LocalScanState`]: one DuckDB worker thread's ScanDAL worker and vector exporter.

use std::sync::Arc;
use std::task::{Wake, Waker};

use parking_lot::{Condvar, Mutex};
use scandal::scan::{Progress, Worker};
use vortex_array::arrays::chunked::ChunkedArrayExt as _;
use vortex_array::arrays::{Chunked, StructArray};
use vortex_array::{ArrayRef, ExecutionCtx};
use vortex_error::{VortexResult, vortex_err};

use super::ScandalInitData;
use super::runtime::{shared_runtime, shared_session};
use crate::duckdb::{DataChunkRef, duckdb_vector_size};
use crate::exporter::{ArrayExporter, ConversionCache};

/// Batches exported between resets of the per-thread [`ConversionCache`].
const CONVERSION_CACHE_RESET_INTERVAL: usize = 256;

#[derive(Default)]
struct BlockLatch {
    ready: Mutex<bool>,
    condvar: Condvar,
}

impl BlockLatch {
    fn reset(&self) {
        *self.ready.lock() = false;
    }

    fn wait(&self) {
        let mut ready = self.ready.lock();
        while !*ready {
            self.condvar.wait(&mut ready);
        }
    }
}

impl Wake for BlockLatch {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        *self.ready.lock() = true;
        self.condvar.notify_all();
    }
}

/// Thread-local scan state owned exclusively by one DuckDB worker thread (zero locks).
pub struct LocalScanState {
    worker: Option<Worker>,
    latch: Option<(Arc<BlockLatch>, Waker)>,
    exporter: Option<ArrayExporter>,
    pending: Vec<ArrayRef>,
    cache: ConversionCache,
    batches_exported: usize,
    pending_count_rows: usize,
    done: bool,
}

impl LocalScanState {
    pub(super) fn new() -> Self {
        Self {
            worker: None,
            latch: None,
            exporter: None,
            pending: Vec::new(),
            cache: ConversionCache::default(),
            batches_exported: 0,
            pending_count_rows: 0,
            done: false,
        }
    }

    fn latch(&mut self) -> &(Arc<BlockLatch>, Waker) {
        self.latch.get_or_insert_with(|| {
            let latch = Arc::new(BlockLatch::default());
            let waker = Waker::from(Arc::clone(&latch));
            (latch, waker)
        })
    }

    fn next_batch(&mut self, init: &ScandalInitData) -> VortexResult<Option<ArrayRef>> {
        if let Some(arr) = self.pending.pop() {
            return Ok(Some(arr));
        }
        if self.done {
            return Ok(None);
        }
        let _ = self.worker.get_or_insert_with(|| init.scan.worker());
        loop {
            let step = {
                let worker = self
                    .worker
                    .as_mut()
                    .ok_or_else(|| vortex_err!("missing local scan worker"))?;
                worker.step()?
            };
            match step {
                Progress::Batch(arr) => {
                    if let Some(chunked) = arr.as_opt::<Chunked>() {
                        self.pending.extend(chunked.chunks().into_iter().rev());
                        if let Some(first) = self.pending.pop() {
                            return Ok(Some(first));
                        }
                        continue;
                    }
                    return Ok(Some(arr));
                }
                Progress::Yield => {
                    shared_runtime().pump().kick();
                }
                Progress::Blocked(waiter) => {
                    let pump = shared_runtime().pump();
                    pump.kick();
                    let (latch, waker) = self.latch();
                    latch.reset();
                    if !waiter.register(waker.clone()) {
                        pump.kick();
                        latch.wait();
                    }
                }
                Progress::Done => {
                    self.done = true;
                    return Ok(None);
                }
            }
        }
    }

    fn poll_count_only(
        &mut self,
        init: &ScandalInitData,
        output: &mut DataChunkRef,
    ) -> VortexResult<()> {
        let vec_size = duckdb_vector_size();
        loop {
            if self.pending_count_rows > 0 {
                let take = self.pending_count_rows.min(vec_size);
                self.pending_count_rows -= take;
                output.reset();
                output.set_len(take);
                return Ok(());
            }
            match self.next_batch(init)? {
                Some(arr) => {
                    let n = arr.len();
                    if n == 0 {
                        continue;
                    }
                    let take = n.min(vec_size);
                    self.pending_count_rows = n - take;
                    output.reset();
                    output.set_len(take);
                    return Ok(());
                }
                None => {
                    output.reset();
                    output.set_len(0);
                    return Ok(());
                }
            }
        }
    }

    pub(super) fn poll_chunk(
        &mut self,
        init: &ScandalInitData,
        output: &mut DataChunkRef,
    ) -> VortexResult<()> {
        if init.count_only {
            return self.poll_count_only(init, output);
        }

        loop {
            if let Some(exporter) = self.exporter.as_mut() {
                if exporter.export(output, None)? {
                    return Ok(());
                }
                self.exporter = None;
            }

            let Some(arr) = self.next_batch(init)? else {
                output.reset();
                output.set_len(0);
                return Ok(());
            };
            if arr.is_empty() {
                continue;
            }

            self.batches_exported += 1;
            if self
                .batches_exported
                .is_multiple_of(CONVERSION_CACHE_RESET_INTERVAL)
            {
                self.cache = ConversionCache::default();
            }

            let mut ctx = ExecutionCtx::new(shared_session().clone());
            let struct_arr = arr.execute::<StructArray>(&mut ctx)?;
            self.exporter = Some(ArrayExporter::try_new(&struct_arr, &self.cache, ctx)?);
        }
    }
}
