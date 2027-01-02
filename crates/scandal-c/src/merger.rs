//! Scalar aggregate inspection, partials and finalization.
use std::ptr::{self, null_mut};

use scandal::kernel::RowSet;
use scandal::scan::Batch;
use scandal_vortex_kernels::{AccumulatorSet, group_by::group_by_field_names};
use vortex_array::arrays::{ConstantArray, StructArray};
use vortex_array::validity::Validity;
use vortex_array::{ArrayRef, IntoArray, VortexSessionExecute};
use vortex_error::{vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use crate::ffi::*;

pub struct scandal_merger {
    session: VortexSession,
    merger: AccumulatorSet,
}

impl scandal_batch {
    fn scalar(session: VortexSession, array: ArrayRef) -> Self {
        Self {
            session,
            batch: Batch::new(0, RowSet::empty(), array),
        }
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_query_measure(
    plan: *const scandal_plan,
    query: *const scandal_query,
    i: usize,
    out: *mut scandal_measure_info,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: the caller lends the request and provides separate output storage.
    unsafe {
        call(err, false, || {
            let plan = get(plan);
            let query = get(query).bind(plan)?;
            let measure = query
                .emit
                .aggregates()
                .get(i)
                .ok_or_else(|| vortex_err!("invalid measure index {i}"))?;
            let partial = encode_dtype(
                &measure
                    .partial_dtype()
                    .ok_or_else(|| vortex_err!("missing partial dtype"))?,
            )?;
            let result = encode_dtype(
                &measure
                    .return_dtype()
                    .ok_or_else(|| vortex_err!("missing final dtype"))?,
            )?;
            let floating_sum = measure.is_floating_sum();
            // Inspection reports the function's permission before host acceptance.
            let permits_reordered = !floating_sum && measure.permits_reordered_partials();
            query.dtype(plan.plan.dtype())?;
            out.write(scandal_measure_info {
                partial_dtype: owned(partial),
                final_dtype: owned(result),
                permits_reordered,
                floating_sum,
            });
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_query_metadata_partial(
    plan: *const scandal_plan,
    query: *const scandal_query,
    out: *mut *mut scandal_batch,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: the caller lends the request and provides separate output storage.
    unsafe {
        call(err, false, || {
            let plan = get(plan);
            let query = get(query).bind(plan)?;
            let partial =
                query.metadata_partial(&plan.plan, &mut plan.session.create_execution_ctx());
            query.dtype(plan.plan.dtype())?;
            out.write(partial.map_or(null_mut(), |array| {
                owned(scandal_batch::scalar(plan.session.clone(), array))
            }));
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_merger_new(
    plan: *const scandal_plan,
    query: *const scandal_query,
    err: *mut *mut scandal_error,
) -> *mut scandal_merger {
    // SAFETY: the caller lends the query and its measure descriptors until return.
    unsafe {
        call(err, null_mut(), || {
            let plan = get(plan);
            let query = get(query);
            let bound = query.bind(plan)?;
            vortex_ensure!(
                bound.emit.is_scalar_aggregate(),
                "merger requires a scalar aggregate"
            );
            let measures = bound.emit.aggregates();
            let flags = slice(query.emit.measures, query.emit.measures_len);
            // Equal measures can have different permissions. Match the slot by identity.
            let merger = AccumulatorSet::new(measures, |measure| {
                measures
                    .iter()
                    .zip(flags)
                    .any(|(slot, flag)| ptr::eq(slot, measure) && flag.accept_reordered != 0)
            })?;
            bound.dtype(plan.plan.dtype())?;
            Ok(owned(scandal_merger {
                session: plan.session.clone(),
                merger,
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_merger_merge(
    merger: *mut scandal_merger,
    batch: *const scandal_batch,
    err: *mut *mut scandal_error,
) -> bool {
    // SAFETY: the host lends the batch and grants exclusive access to the merger.
    unsafe {
        call(err, false, || {
            let merger = get_mut(merger);
            merger.merger.merge(
                &get(batch).batch.array,
                &mut merger.session.create_execution_ctx(),
            )?;
            Ok(true)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_merger_finish(
    merger: *mut scandal_merger,
    err: *mut *mut scandal_error,
) -> *mut scandal_batch {
    // SAFETY: ownership of the unique merger transfers here even on error.
    unsafe {
        call(err, null_mut(), || {
            let scandal_merger { session, merger } = take(merger);
            let values = merger.finish()?;
            let names = group_by_field_names(0, values.len());
            let columns = values
                .into_iter()
                .map(|v| ConstantArray::new(v, 1).into_array());
            let row = StructArray::try_new(names, columns, 1, Validity::NonNullable)?.into_array();
            Ok(owned(scandal_batch::scalar(session, row)))
        })
    }
}
