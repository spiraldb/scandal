//! Point-lookup gather over a pinned plan.
use std::ptr::{null, null_mut};
use std::sync::Arc;
use std::task::Poll;

use scandal::gather::{Delivery, Gather};
use scandal::plan::RowSet;
use scandal::scan::{Batch, Clock};
use vortex_array::dtype::FieldName;
use vortex_error::vortex_err;
use vortex_session::VortexSession;

use crate::ffi::*;

pub struct scandal_gather {
    gather: Arc<Gather>,
    session: VortexSession,
    clock: Clock,
}

pub struct scandal_gather_delivery {
    delivery: Delivery,
    session: VortexSession,
}

unsafe fn open_gather(
    plan: *const scandal_plan,
    columns: *const usize,
    columns_len: usize,
    position: Option<FieldName>,
    config: *const scandal_config,
    err: *mut *mut scandal_error,
) -> *mut scandal_gather {
    // SAFETY: all descriptors and their nested arrays are borrowed until return.
    unsafe {
        call(err, null_mut(), || {
            let plan = get(plan);
            let request = get(config);
            let mut config = request.resources.config(&plan.session)?;
            config.objects = request.resources.objects().into();
            if request.workers != 0 {
                config.workers = request.workers;
            }
            if request.batch_rows != 0 {
                config.batch_rows = request.batch_rows;
            }
            if request.reads != 0 {
                config.reads = request.reads;
            }
            let clock = Arc::clone(&config.clock);
            let cols = slice(columns, columns_len).to_vec();
            let gather =
                Gather::open_with_position(Arc::clone(&plan.plan), cols, config, position)?;
            Ok(owned(scandal_gather {
                gather,
                session: plan.session.clone(),
                clock,
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_open(
    plan: *const scandal_plan,
    columns: *const usize,
    columns_len: usize,
    config: *const scandal_config,
    err: *mut *mut scandal_error,
) -> *mut scandal_gather {
    // SAFETY: forwarded to open_gather.
    unsafe { open_gather(plan, columns, columns_len, None, config, err) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_open_with_position(
    plan: *const scandal_plan,
    columns: *const usize,
    columns_len: usize,
    position_name: scandal_bytes,
    config: *const scandal_config,
    err: *mut *mut scandal_error,
) -> *mut scandal_gather {
    // SAFETY: position_name and all descriptors are borrowed until return.
    unsafe {
        call(err, null_mut(), || {
            let name = FieldName::from(position_name.text()?);
            let plan = get(plan);
            let request = get(config);
            let mut config = request.resources.config(&plan.session)?;
            config.objects = request.resources.objects().into();
            if request.workers != 0 {
                config.workers = request.workers;
            }
            if request.batch_rows != 0 {
                config.batch_rows = request.batch_rows;
            }
            if request.reads != 0 {
                config.reads = request.reads;
            }
            let clock = Arc::clone(&config.clock);
            let cols = slice(columns, columns_len).to_vec();
            let gather =
                Gather::open_with_position(Arc::clone(&plan.plan), cols, config, Some(name))?;
            Ok(owned(scandal_gather {
                gather,
                session: plan.session.clone(),
                clock,
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_announce(
    gather: *const scandal_gather,
    id: u64,
    positions: *const u64,
    positions_len: usize,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: live shared gather and readable positions slice.
    unsafe {
        call(err, false, || {
            let g = get(gather);
            let pos: Arc<[u64]> = Arc::from(slice(positions, positions_len));
            g.gather.announce(id, pos)?;
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_end(gather: *const scandal_gather) {
    // SAFETY: live shared gather.
    guard(|| unsafe { get(gather) }.gather.end())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_turn(
    gather: *const scandal_gather,
    err: *mut *mut scandal_error,
) -> scandal_progress {
    // SAFETY: live shared gather and optional error slot.
    unsafe {
        call(err, SCANDAL_ERROR, || {
            Ok(if get(gather).gather.turn()? {
                SCANDAL_CONTINUE
            } else {
                SCANDAL_IDLE
            })
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_pop(
    gather: *const scandal_gather,
    out: *mut *mut scandal_gather_delivery,
    err: *mut *mut scandal_error,
) -> scandal_progress {
    // SAFETY: live shared gather and separate output slots.
    unsafe {
        call(err, SCANDAL_ERROR, || {
            let g = get(gather);
            Ok(match g.gather.pop()? {
                Poll::Ready(Some(delivery)) => {
                    out.write(owned(scandal_gather_delivery {
                        delivery,
                        session: g.session.clone(),
                    }));
                    SCANDAL_OUTPUT
                }
                Poll::Ready(None) => SCANDAL_DONE,
                Poll::Pending => SCANDAL_IDLE,
            })
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_delivery_id(
    delivery: *const scandal_gather_delivery,
) -> u64 {
    // SAFETY: live delivery handle.
    guard(|| unsafe { get(delivery) }.delivery.id)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_delivery_missing(
    delivery: *const scandal_gather_delivery,
    out_len: *mut usize,
) -> *const u32 {
    guard(|| {
        // SAFETY: live delivery handle and writable out_len slot.
        let missing = unsafe { get(delivery) }.delivery.missing();
        if !out_len.is_null() {
            // SAFETY: caller supplied writable out_len.
            unsafe { out_len.write(missing.len()) };
        }
        if missing.is_empty() {
            null()
        } else {
            missing.as_ptr()
        }
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_delivery_batch(
    delivery: *const scandal_gather_delivery,
) -> *mut scandal_batch {
    guard(|| {
        // SAFETY: live delivery handle.
        let d = unsafe { get(delivery) };
        let mut batch = Batch::new(0, RowSet::empty(), d.delivery.array.clone());
        batch.sequence = d.delivery.id;
        owned(scandal_batch {
            batch,
            session: d.session.clone(),
        })
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_cancel(gather: *const scandal_gather, id: u64) {
    // SAFETY: live shared gather.
    guard(|| unsafe { get(gather) }.gather.cancel(id))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_abort(
    gather: *const scandal_gather,
    message: scandal_bytes,
) {
    // SAFETY: live shared gather and readable message slice.
    unsafe {
        guard(|| {
            let message = String::from_utf8_lossy(message.as_slice());
            get(gather).gather.abort(vortex_err!("{message}"))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_more_reads(gather: *const scandal_gather) -> usize {
    // SAFETY: live shared gather.
    guard(|| unsafe { get(gather) }.gather.more_reads())
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_gather_next_read(
    gather: *const scandal_gather,
) -> *mut scandal_read {
    guard(|| {
        // SAFETY: live shared gather.
        let g = unsafe { get(gather) };
        g.gather.next_read((g.clock)()).map_or(null_mut(), |read| {
            owned(scandal_read {
                read,
                session: g.session.clone(),
                clock: Some(Arc::clone(&g.clock)),
            })
        })
    })
}

#[cfg(test)]
mod tests {
    use std::ffi::c_void;
    use std::ptr::null_mut;
    use std::sync::Arc;

    use scandal::plan::{Children, ColumnPlan, Plan};
    use scandal::session::new_scan_session;
    use vortex_array::arrays::struct_::StructArrayExt;
    use vortex_array::arrays::{PrimitiveArray, StructArray};
    use vortex_array::dtype::{DType, FieldNames, Nullability, PType, StructFields};
    use vortex_array::{IntoArray, VortexSessionExecute};
    use vortex_error::VortexResult;

    use super::*;
    use crate::plan::PlanHandle;
    use crate::resources::{scandal_callbacks, scandal_host_new};
    use crate::{
        scandal_batch_free, scandal_batch_get_info, scandal_gather_delivery_free,
        scandal_gather_free, scandal_host_free, scandal_plan_free,
    };

    extern "C" fn zero_clock(_: *mut c_void) -> u64 {
        0
    }

    #[test]
    fn gather_out_of_order_duplicates_and_missing() -> VortexResult<()> {
        let session = new_scan_session();
        let values = PrimitiveArray::from_iter([10_i64, 20, 30, 40]).into_array();
        let dtype = DType::Struct(
            StructFields::new(
                FieldNames::from(["x"]),
                vec![DType::Primitive(PType::I64, Nullability::NonNullable)],
            ),
            Nullability::NonNullable,
        );
        let col = ColumnPlan::resident(values);
        let plan = Plan::group(4, dtype, Children::resident(vec![col]))?;
        let handle = owned(PlanHandle {
            plan: Arc::new(plan),
            session: session.clone(),
        });

        // SAFETY: test owns all handles and frees them in order.
        unsafe {
            let mut err: *mut scandal_error = null_mut();
            let callbacks = scandal_callbacks {
                clock: Some(zero_clock),
                ..Default::default()
            };
            let host = scandal_host_new(&callbacks, &mut err);
            assert!(!host.is_null() && err.is_null());
            let config = scandal_config {
                resources: scandal_resources {
                    host,
                    ..Default::default()
                },
                ..Default::default()
            };
            let cols = [0_usize];
            let gather = scandal_gather_open(handle, cols.as_ptr(), cols.len(), &config, &mut err);
            assert!(!gather.is_null() && err.is_null());

            // Out-of-order, duplicate (2), and out-of-range missing (99).
            let positions = [3_u64, 1, 99, 2, 2];
            assert!(scandal_gather_announce(
                gather,
                7,
                positions.as_ptr(),
                positions.len(),
                &mut err
            ));
            scandal_gather_end(gather);

            let mut delivery: *mut scandal_gather_delivery = null_mut();
            loop {
                let step = scandal_gather_turn(gather, &mut err);
                assert_ne!(step, SCANDAL_ERROR);
                let popped = scandal_gather_pop(gather, &mut delivery, &mut err);
                assert_ne!(popped, SCANDAL_ERROR);
                if popped == SCANDAL_OUTPUT {
                    break;
                }
            }
            assert_eq!(scandal_gather_delivery_id(delivery), 7);
            let mut missing_len = 0;
            let missing_ptr = scandal_gather_delivery_missing(delivery, &mut missing_len);
            assert_eq!(missing_len, 1);
            assert_eq!(std::slice::from_raw_parts(missing_ptr, missing_len), &[2]);

            let batch = scandal_gather_delivery_batch(delivery);
            let info = scandal_batch_get_info(batch);
            assert_eq!(info.rows, 4);
            assert_eq!(info.sequence, 7);

            // Verify values: [40, 20, 30, 30].
            let mut ctx = session.create_execution_ctx();
            let struct_arr = get(batch)
                .batch
                .array
                .clone()
                .execute::<StructArray>(&mut ctx)?;
            let col = struct_arr
                .unmasked_field(0)
                .clone()
                .execute::<PrimitiveArray>(&mut ctx)?;
            assert_eq!(col.as_slice::<i64>(), &[40, 20, 30, 30]);

            // Drain DONE.
            let mut next_del: *mut scandal_gather_delivery = null_mut();
            assert_eq!(
                scandal_gather_pop(gather, &mut next_del, &mut err),
                SCANDAL_DONE
            );
            assert!(next_del.is_null());

            scandal_batch_free(batch);
            scandal_gather_delivery_free(delivery);
            scandal_gather_free(gather);
            scandal_host_free(host);
            scandal_plan_free(handle);
        }
        Ok(())
    }
}
