//! Hosts drive workers and reads independently on the same clock.
use crate::ffi::*;
use scandal::scan::{Clock, Progress, Scan, Worker};
use std::ptr::null_mut;
use std::sync::Arc;
use vortex_error::vortex_err;
use vortex_session::VortexSession;

pub struct scandal_scan {
    pub(crate) scan: Scan,
    session: VortexSession,
    clock: Clock,
}
pub struct scandal_worker {
    worker: Worker,
    seat: usize,
    session: VortexSession,
    clock: Clock,
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_scan_open(
    plan: *const scandal_plan,
    query: *const scandal_query,
    config: *const scandal_config,
    err: *mut *mut scandal_error,
) -> *mut scandal_scan {
    // SAFETY: all descriptors and their nested arrays are borrowed until return.
    unsafe {
        call(err, null_mut(), || {
            let plan = get(plan);
            let request = get(config);
            let mut config = request.resources.config(&plan.session)?;
            config.objects = request.resources.objects().into();
            if request.workers != 0 {
                config.workers = request.workers
            }
            if request.batch_rows != 0 {
                config.batch_rows = request.batch_rows
            }
            if request.reads != 0 {
                config.reads = request.reads
            }
            let clock = Arc::clone(&config.clock);
            let query = get(query).bind(plan)?;
            let scan = Scan::open(Arc::clone(&plan.plan), query, config)?;
            Ok(owned(scandal_scan {
                scan,
                clock,
                session: plan.session.clone(),
            }))
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_scan_next_read(scan: *const scandal_scan) -> *mut scandal_read {
    guard(|| {
        // SAFETY: live shared scan.
        let s = unsafe { get(scan) };
        s.scan.next_read((s.clock)()).map_or(null_mut(), |read| {
            owned(scandal_read {
                read,
                session: s.session.clone(),
                clock: Some(Arc::clone(&s.clock)),
            })
        })
    })
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_scan_more_reads(scan: *const scandal_scan) -> usize {
    // SAFETY: live shared scan.
    guard(|| unsafe { get(scan) }.scan.more_reads())
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_scan_cancel(scan: *const scandal_scan, message: scandal_bytes) {
    // SAFETY: the message and scan are borrowed during cancellation.
    unsafe {
        guard(|| {
            let message = String::from_utf8_lossy(message.as_slice());
            get(scan).scan.cancel(vortex_err!("{message}"))
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_scan_worker(
    scan: *const scandal_scan,
    err: *mut *mut scandal_error,
) -> *mut scandal_worker {
    // SAFETY: live shared scan and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let scan = get(scan);
            let mut worker = scan.scan.worker();
            let seat = worker.seat()?;
            Ok(owned(scandal_worker {
                worker,
                seat,
                clock: Arc::clone(&scan.clock),
                session: scan.session.clone(),
            }))
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_worker_seat(worker: *const scandal_worker) -> usize {
    // SAFETY: host lends a worker with a claimed seat.
    guard(|| unsafe { get(worker) }.seat)
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_worker_step(
    worker: *mut scandal_worker,
    out: *mut *mut scandal_batch,
    err: *mut *mut scandal_error,
) -> scandal_progress {
    // SAFETY: exclusive worker and separate output slots. Only Output transfers a batch.
    unsafe {
        call(err, SCANDAL_ERROR, || {
            let w = get_mut(worker);
            Ok(match w.worker.step(w.clock.as_ref())? {
                Progress::Continue => SCANDAL_CONTINUE,
                Progress::Done => SCANDAL_DONE,
                Progress::Idle => SCANDAL_IDLE,
                Progress::Output(batch) => {
                    out.write(owned(scandal_batch {
                        batch,
                        session: w.session.clone(),
                    }));
                    SCANDAL_OUTPUT
                }
            })
        })
    }
}
#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_worker_handoff(worker: *mut scandal_worker, now: *const u64) {
    // SAFETY: exclusive worker and optional timestamp borrowed for this call.
    unsafe { guard(|| get_mut(worker).worker.handoff(now.as_ref().copied())) }
}
