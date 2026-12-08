//! Multi-threaded `ScandalRunner` for 1..16-thread scaling & CPU/I/O utilization benchmarking.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Poll, Wake, Waker};
use std::thread::Thread;
use std::time::Instant;

use futures::future::{Either, poll_fn, select};
use futures::stream::{FuturesUnordered, StreamExt};
use object_store::path::Path as ObjPath;
use object_store::{ObjectStore, ObjectStoreExt};
use scandal::{Progress, Scan};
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

        let stop_prefetch = Arc::new(AtomicBool::new(false));
        #[cfg(unix)]
        if let Some((ref file, file_len)) = local_file {
            // Drain any pre-seeded `IoIntent::Prefetch` / `Demand` reads upfront so sub-ms NVMe
            // scans hit `EntryState::Held` immediately with 0 `Progress::Blocked` transitions!
            let mut prime_reads = Vec::with_capacity(32);
            loop {
                prime_reads.clear();
                scan.scheduler().take_reads(32, &mut prime_reads);
                if prime_reads.is_empty() {
                    break;
                }
                for pr in prime_reads.drain(..) {
                    let res = exec_local_pread_fast(file, file_len, pr.read);
                    scan.scheduler().complete(pr.id, res);
                }
            }
        }

        #[cfg(unix)]
        let prefetcher_handles = if workers_n > 1
            && let Some((ref file, file_len)) = local_file
        {
            let pf_n = (workers_n / 4).clamp(1, 2);
            let mut pumps = Vec::with_capacity(pf_n);
            for _ in 0..pf_n {
                let sched_pf = Arc::clone(scan.scheduler());
                let file_pf = Arc::clone(file);
                let stop_pf = Arc::clone(&stop_prefetch);
                pumps.push(tokio::task::spawn_blocking(move || {
                    let mut pf_reads = Vec::with_capacity(8);
                    while !stop_pf.load(Ordering::Relaxed) {
                        pf_reads.clear();
                        sched_pf.take_reads(8, &mut pf_reads);
                        if pf_reads.is_empty() {
                            std::thread::yield_now();
                            if stop_pf.load(Ordering::Relaxed) {
                                break;
                            }
                            pf_reads.clear();
                            sched_pf.take_reads(8, &mut pf_reads);
                            if pf_reads.is_empty() {
                                break;
                            }
                        }
                        for pr in pf_reads.drain(..) {
                            let res = exec_local_pread_fast(&file_pf, file_len, pr.read);
                            sched_pf.complete(pr.id, res);
                        }
                    }
                }));
            }
            pumps
        } else {
            Vec::new()
        };

        let mut handles = Vec::with_capacity(workers_n);
        for _ in 0..workers_n {
            let scan_w = Arc::clone(&scan);
            let local_c = local_file.clone();
            handles.push(tokio::task::spawn_blocking(
                move || -> VortexResult<(u64, u64, u64)> {
                    let mut w = scan_w.worker();
                    let unparker = Arc::new(ThreadUnparker(std::thread::current()));
                    let waker = Waker::from(unparker);
                    let mut inline_reads = Vec::with_capacity(8);
                    let mut cpu_ns = 0_u64;
                    let mut wait_ns = 0_u64;
                    loop {
                        let step_t0 = Instant::now();
                        let step = w.step()?;
                        cpu_ns = cpu_ns.saturating_add(
                            u64::try_from(step_t0.elapsed().as_nanos()).unwrap_or(u64::MAX),
                        );
                        match step {
                            Progress::Batch(_) | Progress::Yield => {}
                            Progress::Blocked(waiter) => {
                                let block_t0 = Instant::now();
                                #[cfg(unix)]
                                if let Some((ref file, file_len)) = local_c {
                                    inline_reads.clear();
                                    scan_w.scheduler().take_reads(8, &mut inline_reads);
                                    if !inline_reads.is_empty() {
                                        for pr in inline_reads.drain(..) {
                                            let res =
                                                exec_local_pread_fast(file, file_len, pr.read);
                                            scan_w.scheduler().complete(pr.id, res);
                                        }
                                        wait_ns = wait_ns.saturating_add(
                                            u64::try_from(block_t0.elapsed().as_nanos())
                                                .unwrap_or(u64::MAX),
                                        );
                                        continue;
                                    }
                                }
                                let _ = (&local_c, &mut inline_reads);
                                if !waiter.register(waker.clone()) {
                                    std::thread::park();
                                }
                                wait_ns = wait_ns.saturating_add(
                                    u64::try_from(block_t0.elapsed().as_nanos())
                                        .unwrap_or(u64::MAX),
                                );
                            }
                            Progress::Done => break,
                        }
                    }
                    Ok((w.stats().rows_emitted, cpu_ns, wait_ns))
                },
            ));
        }

        if local_file.is_none() {
            let mut in_flight = FuturesUnordered::new();
            let mut phys_reads = Vec::new();
            loop {
                let drv_waiter = scan.scheduler().driver_waiter();
                while in_flight.len() < max_io {
                    phys_reads.clear();
                    scan.scheduler()
                        .take_reads(max_io - in_flight.len(), &mut phys_reads);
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
                                    store_c
                                        .get_range(&loc_c, offset..end)
                                        .await
                                        .map(|b| (b, None))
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
        } else {
            #[cfg(unix)]
            if let Some((ref file, file_len)) = local_file {
                let mut drv_reads = Vec::with_capacity(16);
                while !handles.iter().all(tokio::task::JoinHandle::is_finished) {
                    drv_reads.clear();
                    scan.scheduler().take_reads(16, &mut drv_reads);
                    if !drv_reads.is_empty() {
                        for pr in drv_reads.drain(..) {
                            let res = exec_local_pread_fast(file, file_len, pr.read);
                            scan.scheduler().complete(pr.id, res);
                        }
                    } else {
                        tokio::task::yield_now().await;
                    }
                }
            }
        }

        let mut total_rows = 0_u64;
        let mut total_cpu = 0_u64;
        let mut total_io = 0_u64;
        for h in handles {
            let (rows_emitted, cpu_ns, wait_ns) = h.await??;
            total_rows = total_rows.saturating_add(rows_emitted);
            total_cpu = total_cpu.saturating_add(cpu_ns);
            total_io = total_io.saturating_add(wait_ns);
        }
        stop_prefetch.store(true, Ordering::Relaxed);
        #[cfg(unix)]
        for pf in prefetcher_handles {
            let _ = pf.await;
        }

        let elapsed = t0.elapsed();
        let wall_ms = elapsed.as_secs_f64() * 1000.0;
        let rows_per_sec = if elapsed.as_secs_f64() > 0.0 {
            (total_rows as f64) / elapsed.as_secs_f64()
        } else {
            0.0
        };
        let total_ns = total_cpu.saturating_add(total_io).max(1) as f64;
        Ok(RunMetrics {
            wall_ms,
            rows: total_rows,
            rows_per_sec,
            cpu_util_pct: (total_cpu as f64) * 100.0 / total_ns,
            io_wait_pct: (total_io as f64) * 100.0 / total_ns,
            frontier_wait_pct: 0.0,
            budget_wait_pct: 0.0,
        })
    }
}

#[cfg(unix)]
/// Reads exactly `len` bytes from `file` at `offset` directly into uninitialized `Vec<u8>` spare
/// capacity via POSIX `pread`, calling `set_len(len)` strictly **after** the kernel initializes
/// all `0..len` bytes (zero `memset(0)` overhead, 100% sound without forming `&mut [u8]` over uninit).
pub fn pread_exact_uninit(
    file: &std::fs::File,
    len: usize,
    offset: u64,
) -> std::io::Result<Vec<u8>> {
    use std::os::fd::AsRawFd;

    unsafe extern "C" {
        fn pread(
            fd: core::ffi::c_int,
            buf: *mut core::ffi::c_void,
            count: usize,
            offset: i64,
        ) -> isize;
    }

    if len == 0 {
        return Ok(Vec::new());
    }
    let mut vec = Vec::<u8>::with_capacity(len);
    let base_ptr = vec.spare_capacity_mut().as_mut_ptr().cast::<u8>();
    let raw_fd = file.as_raw_fd();
    let mut done = 0usize;

    while done < len {
        let cur_off = offset
            .checked_add(u64::try_from(done).unwrap_or(0))
            .and_then(|o| i64::try_from(o).ok())
            .ok_or_else(|| {
                std::io::Error::new(std::io::ErrorKind::InvalidInput, "pread offset overflow")
            })?;
        // SAFETY: `done < len` and `vec` was allocated with `with_capacity(len)`, so `base_ptr.add(done)`
        // points to at least `len - done` valid writable bytes in `vec`'s spare capacity.
        let rc = unsafe {
            pread(
                raw_fd,
                base_ptr.add(done).cast::<core::ffi::c_void>(),
                len - done,
                cur_off,
            )
        };
        if rc > 0 {
            #[expect(clippy::cast_sign_loss, reason = "checked rc > 0")]
            {
                done += rc as usize;
            }
        } else if rc == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "unexpected EOF in pread_exact_uninit",
            ));
        } else {
            let err = std::io::Error::last_os_error();
            if err.kind() == std::io::ErrorKind::Interrupted {
                continue;
            }
            return Err(err);
        }
    }

    // SAFETY: `done == len` bytes in `0..len` were initialized by kernel `pread` calls above.
    unsafe { vec.set_len(len) };
    Ok(vec)
}

#[cfg(unix)]
fn exec_local_pread_fast(
    file: &std::fs::File,
    file_len: u64,
    read: scandal::ByteRead,
) -> Result<scandal::ReadResult, Arc<vortex::error::VortexError>> {
    let (offset, len, align, obj_len) = match read {
        scandal::ByteRead::Range {
            offset,
            len,
            alignment,
        } => (offset, usize::try_from(len).unwrap_or(0), alignment, None),
        scandal::ByteRead::Suffix { len } => {
            let l = u64::from(len).min(file_len);
            (
                file_len.saturating_sub(l),
                usize::try_from(l).unwrap_or(0),
                read.alignment(),
                Some(file_len),
            )
        }
    };
    let vec = pread_exact_uninit(file, len, offset)
        .map_err(|e| Arc::new(vortex_err!("local pread failed: {e}")))?;
    let bb = ByteBuffer::from(vec).aligned(align);
    Ok(scandal::ReadResult {
        bytes: BufferHandle::new_host(bb),
        object_len: obj_len,
    })
}
