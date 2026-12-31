#![allow(clippy::tests_outside_test_module, reason = "Integration test")]
//! Drive reads across the ABI with one byte per independent file.
use std::ffi::c_void;
use std::ptr::{null, null_mut};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Barrier};
use std::thread;

use prost::Message;
use scandal::plan::{Children, ColumnPlan, Plan, Span};
use scandal::session::new_scan_session;
use scandal_c::*;
use vortex_array::IntoArray;
use vortex_array::arrays::PrimitiveArray;
use vortex_array::dtype::{DType, Nullability, PType, StructFields};
use vortex_array::proto::expr::Expr;
use vortex_error::VortexResult;

#[derive(Default)]
struct Signals {
    tick: AtomicU64,
    readers: AtomicUsize,
}

extern "C" fn clock(context: *mut c_void) -> u64 {
    // SAFETY: Each test keeps its signals alive through the last scan and read.
    unsafe { get(context.cast::<Signals>()) }
        .tick
        .fetch_add(1, Relaxed)
}

extern "C" fn reader(context: *mut c_void) {
    // SAFETY: The signal is atomic and outlives all the client's callbacks.
    unsafe { get(context.cast::<Signals>()) }
        .readers
        .fetch_add(1, Relaxed);
}

fn input(files: u32) -> VortexResult<scandal_plan> {
    let dtype = DType::from(PType::U8);
    let root = DType::Struct(
        StructFields::new(["x"].into(), vec![dtype.clone()]),
        Nullability::NonNullable,
    );
    let groups = (0..files)
        .map(|object| {
            let column = ColumnPlan::array(
                1,
                dtype.clone(),
                Span {
                    object,
                    offset: 0,
                    len: 1,
                },
                |bytes| {
                    assert_ne!(bytes[0], 255, "injected decode failure");
                    Ok(PrimitiveArray::from_iter([bytes[0]]).into_array())
                },
            );
            Plan::group(1, root.clone(), Children::resident(vec![Arc::new(column)])).map(Arc::new)
        })
        .collect::<VortexResult<_>>()?;
    Ok(scandal_plan {
        session: new_scan_session(),
        plan: Arc::new(Plan::concat(root, groups)?),
    })
}

unsafe fn open(
    plan: &scandal_plan,
    bank: *const scandal_memory,
    signals: &Signals,
) -> *mut scandal_scan {
    let callbacks = scandal_callbacks {
        context: std::ptr::from_ref(signals).cast_mut().cast(),
        clock: Some(clock),
        reader: Some(reader),
        ..Default::default()
    };
    // SAFETY: all callbacks borrow signals until the scan is destroyed.
    unsafe { open_with(plan, bank, &callbacks) }
}

unsafe fn open_with(
    plan: &scandal_plan,
    bank: *const scandal_memory,
    callbacks: &scandal_callbacks,
) -> *mut scandal_scan {
    let root = Expr {
        id: "vortex.root".into(),
        ..Default::default()
    }
    .encode_to_vec();
    let query = scandal_query {
        emit: scandal_emit {
            projection: root.as_slice().into(),
            ..Default::default()
        },
        ordered: 1,
        ..Default::default()
    };
    // SAFETY: Opening consumes no inputs, and the host callbacks keep a borrow of signals.
    unsafe {
        let host = scandal_host_new(callbacks, null_mut());
        assert!(!host.is_null());
        let config = scandal_config {
            workers: 2,
            resources: scandal_resources {
                host,
                memory: bank,
                ..Default::default()
            },
            ..Default::default()
        };
        let scan = scandal_scan_open(plan, &query, &config, null_mut());
        scandal_host_free(host);
        assert!(!scan.is_null());
        scan
    }
}

unsafe fn plan_reads(scan: *const scandal_scan) -> *mut scandal_worker {
    // SAFETY: The worker stays exclusive and needs no output slot beyond each step.
    unsafe {
        let worker = scandal_scan_worker(scan, null_mut());
        assert!(!worker.is_null());
        loop {
            match scandal_worker_step(worker, &mut null_mut(), null_mut()) {
                SCANDAL_CONTINUE => (),
                status => {
                    assert_eq!(status, SCANDAL_IDLE);
                    return worker;
                }
            }
        }
    }
}

#[test]
fn refund_wakes_the_other_scan_and_the_returned_read_is_offered_again() -> VortexResult<()> {
    let a = Signals::default();
    let b = Signals::default();
    let one = input(1)?;
    let two = input(2)?;
    // SAFETY: Each handle has one owner and callbacks borrow the two live signals.
    unsafe {
        let bank = scandal_memory_new(2, null(), null_mut());
        let left = open(&one, bank, &a);
        let right = open(&two, bank, &b);
        let wl = plan_reads(left);
        let wr = plan_reads(right);
        let held = scandal_scan_next_read(left);
        let head = scandal_scan_next_read(right);
        assert!(!held.is_null() && !head.is_null());
        assert_eq!(scandal_memory_get_usage(bank).drawn, 2);
        assert!(scandal_scan_next_read(right).is_null());
        let wakes = b.readers.load(Relaxed);
        let first = scandal_read_span(held);
        scandal_read_free(held);
        assert!(b.readers.load(Relaxed) > wakes);
        let second = scandal_scan_next_read(right);
        assert!(!second.is_null());
        assert_ne!(
            scandal_read_span(head).object,
            scandal_read_span(second).object
        );
        scandal_read_free(second);
        let retry = scandal_scan_next_read(left);
        assert!(!retry.is_null());
        let next = scandal_read_span(retry);
        assert_eq!(
            (next.object, next.offset, next.len),
            (first.object, first.offset, first.len)
        );
        scandal_read_free(retry);
        scandal_read_free(head);
        scandal_worker_free(wl);
        scandal_worker_free(wr);
        scandal_scan_free(left);
        scandal_scan_free(right);
        assert_eq!(scandal_memory_get_usage(bank).drawn, 0);
        scandal_memory_free(bank);
    }
    Ok(())
}

#[test]
fn two_workers_receive_reads_completed_on_other_threads() -> VortexResult<()> {
    let signals = Signals::default();
    let plan = input(2)?;
    let gate = Barrier::new(4);
    let rows = AtomicUsize::new(0);
    // SAFETY: Each worker and read moves to one thread. The scan and signals
    // outlive the scope. No worker or read is used again after its transfer.
    unsafe {
        let scan = open(&plan, null(), &signals);
        let a = plan_reads(scan);
        let b = scandal_scan_worker(scan, null_mut());
        assert!(!b.is_null());
        assert_ne!(scandal_worker_seat(a), scandal_worker_seat(b));
        let reads = [scandal_scan_next_read(scan), scandal_scan_next_read(scan)];
        assert!(reads.iter().all(|p| !p.is_null()));
        thread::scope(|scope| {
            let gate = &gate;
            let rows = &rows;
            for p in reads {
                let read = Box::from_raw(p);
                scope.spawn(move || {
                    let read = Box::into_raw(read);
                    let value = scandal_read_span(read).object.to_le_bytes();
                    let buffer = scandal_buffer {
                        data: value.as_ptr(),
                        len: 1,
                        ..Default::default()
                    };
                    gate.wait();
                    scandal_read_complete(read, null(), &buffer);
                });
            }
            for p in [a, b] {
                let worker = Box::from_raw(p);
                scope.spawn(move || {
                    let worker = Box::into_raw(worker);
                    gate.wait();
                    loop {
                        let mut batch = null_mut();
                        match scandal_worker_step(worker, &mut batch, null_mut()) {
                            SCANDAL_CONTINUE => (),
                            SCANDAL_IDLE => thread::yield_now(),
                            SCANDAL_OUTPUT => {
                                let mut positions = [0; 2];
                                assert!(scandal_batch_positions(
                                    batch,
                                    positions.as_mut_ptr(),
                                    2,
                                    null_mut()
                                ));
                                let len = scandal_batch_get_info(batch).rows;
                                for pos in positions
                                    .into_iter()
                                    .take(usize::try_from(len).unwrap_or_default())
                                {
                                    let bit = 1usize << pos;
                                    assert_eq!(rows.fetch_or(bit, Relaxed) & bit, 0);
                                }
                                scandal_batch_free(batch);
                            }
                            status => {
                                assert_eq!(status, SCANDAL_DONE);
                                break;
                            }
                        }
                    }
                    scandal_worker_free(worker);
                });
            }
        });
        scandal_scan_free(scan);
    }
    assert_eq!(rows.load(Relaxed), 3);
    Ok(())
}

#[test]
fn decoder_panic_fails_peers_and_preserves_batch_slot() -> VortexResult<()> {
    let signals = Signals::default();
    let plan = input(1)?;
    // SAFETY: the scan outlives both exclusive workers. The sentinel is never dereferenced.
    unsafe {
        let scan = open(&plan, null(), &signals);
        let a = plan_reads(scan);
        let b = scandal_scan_worker(scan, null_mut());
        assert!(!b.is_null());
        let read = scandal_scan_next_read(scan);
        assert!(!read.is_null());
        scandal_read_complete(
            read,
            null(),
            &scandal_buffer {
                data: &255,
                len: 1,
                ..Default::default()
            },
        );
        for worker in [a, b] {
            let sentinel = std::ptr::dangling_mut();
            let mut output = sentinel;
            let mut err = null_mut();
            loop {
                let status = scandal_worker_step(worker, &mut output, &mut err);
                assert_eq!(output, sentinel);
                if status == SCANDAL_CONTINUE {
                    continue;
                }
                assert_eq!(status, SCANDAL_ERROR);
                break;
            }
            assert!(!err.is_null());
            assert!(!scandal_error_message(err).is_null());
            scandal_error_free(err);
            scandal_worker_free(worker);
        }
        scandal_scan_free(scan);
    }
    Ok(())
}

#[path = "support/ownership.rs"]
mod ownership;
