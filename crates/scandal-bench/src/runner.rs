//! Multi-threaded `ScandalRunner` for 1..16-thread scaling & CPU/I/O utilization benchmarking.

use std::sync::Arc;
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::Instant;

use futures::future::{Either, poll_fn, select};
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use scandal::{Progress, Scan, WorkerStats};
use vortex::buffer::ByteBuffer;
use vortex::error::{VortexResult, vortex_err};
use vortex_array::buffer::BufferHandle;

/// Aggregated metrics from a multi-worker `ScandalRunner` execution.
#[derive(Copy, Clone, Debug, Default)]
pub struct RunMetrics {
    pub wall_ms: f64,
    pub rows: u64,
    pub rows_per_sec: f64,
    pub cpu_util_pct: f64,
    pub io_wait_pct: f64,
    pub frontier_wait_pct: f64,
    pub budget_wait_pct: f64,
}

struct ThreadUnparker(Thread);

impl Wake for ThreadUnparker {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Format-agnostic multi-threaded `Scan` + `ObjectStore` execution harness.
#[derive(Debug, Default)]
pub struct ScandalRunner;

impl ScandalRunner {
    /// Runs `scan` with `num_workers` concurrent workers and `io_concurrency` in-flight I/O reads.
    pub async fn run(
        scan: Arc<Scan>,
        store: Arc<dyn ObjectStore>,
        location: ObjPath,
        num_workers: usize,
        io_concurrency: usize,
    ) -> Result<RunMetrics, Box<dyn std::error::Error + Send + Sync>> {
        Self::run_impl(scan, store, location, None, num_workers, io_concurrency).await
    }

    /// Runs `scan` against a local file with an inline `pread <= 128 KiB` fast path on scan workers.
    pub async fn run_local(
        scan: Arc<Scan>,
        store: Arc<dyn ObjectStore>,
        location: ObjPath,
        local_path: &std::path::Path,
        num_workers: usize,
        io_concurrency: usize,
    ) -> Result<RunMetrics, Box<dyn std::error::Error + Send + Sync>> {
        Self::run_impl(
            scan,
            store,
            location,
            Some(local_path),
            num_workers,
            io_concurrency,
        )
        .await
    }

    async fn run_impl(
        scan: Arc<Scan>,
        store: Arc<dyn ObjectStore>,
        location: ObjPath,
        local_path: Option<&std::path::Path>,
        num_workers: usize,
        io_concurrency: usize,
    ) -> Result<RunMetrics, Box<dyn std::error::Error + Send + Sync>> {
        let t0 = Instant::now();
        let workers_n = num_workers.max(1);
        let max_io = io_concurrency.max(1);
        #[cfg(unix)]
        let local_file: Option<(Arc<std::fs::File>, u64)> = match local_path {
            Some(p) => {
                let f = std::fs::File::open(p)?;
                let len = f.metadata()?.len();
                Some((Arc::new(f), len))
            }
            None => None,
        };
        #[cfg(not(unix))]
        let local_file: Option<(Arc<std::fs::File>, u64)> = {
            let _ = local_path;
            None
        };

        let mut handles = Vec::with_capacity(workers_n);
        for _ in 0..workers_n {
            let scan_w = Arc::clone(&scan);
            let local_c = local_file.clone();
            handles.push(tokio::task::spawn_blocking(move || -> VortexResult<WorkerStats> {
                let mut w = scan_w.worker();
                let unparker = Arc::new(ThreadUnparker(std::thread::current()));
                let waker = Waker::from(unparker);
                let mut inline_reads = Vec::new();
                loop {
                    let now_ns = u64::try_from(t0.elapsed().as_nanos()).unwrap_or(u64::MAX);
                    match w.step(now_ns)? {
                        Progress::Batch(_) | Progress::Yield => {}
                        Progress::Blocked(waiter) => {
                            #[cfg(unix)]
                            if let Some((ref file, file_len)) = local_c {
                                use std::os::unix::fs::FileExt;
                                inline_reads.clear();
                                scan_w.scheduler().take_reads(1, &mut inline_reads);
                                if let Some(pr) = inline_reads.pop() {
                                    let (offset, len, obj_len) = match pr.read {
                                        scandal::ByteRead::Range { offset, len, .. } => {
                                            (offset, usize::try_from(len).unwrap_or(0), None)
                                        }
                                        scandal::ByteRead::Suffix { len } => {
                                            let l = u64::from(len).min(file_len);
                                            (
                                                file_len.saturating_sub(l),
                                                usize::try_from(l).unwrap_or(0),
                                                Some(file_len),
                                            )
                                        }
                                    };
                                    let mut buf = vortex::buffer::ByteBufferMut::zeroed_aligned(
                                        len,
                                        pr.read.alignment(),
                                    );
                                    let res =
                                        file.read_exact_at(buf.as_mut_slice(), offset).map(|()| {
                                            scandal::ReadResult {
                                                bytes: BufferHandle::new_host(buf.freeze()),
                                                object_len: obj_len,
                                            }
                                        });
                                    scan_w.scheduler().complete(
                                        pr.id,
                                        res.map_err(|e| {
                                            Arc::new(vortex_err!("local pread failed: {e}"))
                                        }),
                                    );
                                    continue;
                                }
                            }
                            let _ = (&local_c, &mut inline_reads);
                            if !waiter.register(waker.clone()) {
                                std::thread::park();
                            }
                        }
                        Progress::Done => break,
                    }
                }
                Ok(w.stats())
            }));
        }

        if local_file.is_none() {
        let mut in_flight = FuturesUnordered::new();
        let mut phys_reads = Vec::new();
        loop {
            let drv_waiter = scan.scheduler().driver_waiter();
            while in_flight.len() < max_io {
                phys_reads.clear();
                scan.scheduler().take_reads(max_io - in_flight.len(), &mut phys_reads);
                if phys_reads.is_empty() {
                    break;
                }
                for pr in phys_reads.drain(..) {
                    let store_c = Arc::clone(&store);
                    let loc_c = location.clone();
                    in_flight.push(async move {
                        let res = match pr.read {
                            scandal::ByteRead::Range { offset, len, .. } => {
                                let end = offset.saturating_add(u64::from(len));
                                store_c.get_range(&loc_c, offset..end).await.map(|b| (b, None))
                            }
                            scandal::ByteRead::Suffix { len } => {
                                let meta = store_c.head(&loc_c).await;
                                match meta {
                                    Ok(m) => {
                                        let start = m.size.saturating_sub(u64::from(len));
                                        store_c
                                            .get_range(&loc_c, start..m.size)
                                            .await
                                            .map(|b| (b, Some(m.size)))
                                    }
                                    Err(e) => Err(e),
                                }
                            }
                        };
                        (pr.id, res)
                    });
                }
            }

            if !in_flight.is_empty() {
                let waiter_fut = poll_fn(|cx| {
                    if drv_waiter.register(cx.waker().clone()) {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                });
                futures::pin_mut!(waiter_fut);
                match select(in_flight.next(), waiter_fut).await {
                    Either::Left((Some((id, res)), _)) => match res {
                        Ok((bytes, object_len)) => {
                            let buf = ByteBuffer::from(bytes);
                            scan.scheduler().complete(
                                id,
                                Ok(scandal::ReadResult {
                                    bytes: BufferHandle::new_host(buf),
                                    object_len,
                                }),
                            );
                        }
                        Err(e) => {
                            scan.scheduler().complete(
                                id,
                                Err(Arc::new(vortex_err!("object_store error: {e}"))),
                            );
                        }
                    },
                    Either::Left((None, _)) | Either::Right(((), _)) => {}
                }
            } else if handles.iter().all(tokio::task::JoinHandle::is_finished) {
                break;
            } else {
                tokio::task::yield_now().await;
            }
        }
        }

        let mut total_rows = 0_u64;
        let mut total_cpu = 0_u64;
        let mut total_io = 0_u64;
        let mut total_frontier = 0_u64;
        let mut total_budget = 0_u64;
        for h in handles {
            let st = h.await??;
            total_rows = total_rows.saturating_add(st.rows_emitted);
            total_cpu = total_cpu.saturating_add(st.cpu_work_ns);
            total_io = total_io.saturating_add(st.io_blocked_ns);
            total_frontier = total_frontier.saturating_add(st.frontier_blocked_ns);
            total_budget = total_budget.saturating_add(st.budget_blocked_ns);
        }

        let elapsed = t0.elapsed();
        let wall_ms = elapsed.as_secs_f64() * 1000.0;
        let rows_per_sec = if elapsed.as_secs_f64() > 0.0 {
            (total_rows as f64) / elapsed.as_secs_f64()
        } else {
            0.0
        };
        let total_ns = total_cpu
            .saturating_add(total_io)
            .saturating_add(total_frontier)
            .saturating_add(total_budget)
            .max(1) as f64;
        Ok(RunMetrics {
            wall_ms,
            rows: total_rows,
            rows_per_sec,
            cpu_util_pct: (total_cpu as f64) * 100.0 / total_ns,
            io_wait_pct: (total_io as f64) * 100.0 / total_ns,
            frontier_wait_pct: (total_frontier as f64) * 100.0 / total_ns,
            budget_wait_pct: (total_budget as f64) * 100.0 / total_ns,
        })
    }
}
