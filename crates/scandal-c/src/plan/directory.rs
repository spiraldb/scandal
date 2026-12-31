//! Lower directory recipes without opening unsampled files.
use std::ptr::null_mut;
use std::sync::Arc;

use prost::Message;
use scandal::plan::{Directory, Names, Plan};
use vortex_array::ExecutionCtx;
use vortex_array::proto::scalar;
use vortex_array::scalar::Scalar;
use vortex_error::{VortexResult, vortex_bail, vortex_ensure, vortex_err};
use vortex_session::VortexSession;

use super::PlanHandle;
use crate::ffi::*;

impl scandal_file_column {
    unsafe fn decode(
        &self,
        session: &VortexSession,
        files: usize,
    ) -> VortexResult<(String, Vec<Scalar>)> {
        // SAFETY: The host lends the column name and one scalar message per file.
        unsafe {
            let values = slice(self.values, files)
                .iter()
                .map(|bytes| {
                    let value = scalar::Scalar::decode(bytes.as_slice())
                        .map_err(|e| vortex_err!("invalid scalar: {e}"))?;
                    Scalar::from_proto(&value, session)
                })
                .collect::<VortexResult<_>>()?;
            Ok((self.name.text()?.to_owned(), values))
        }
    }
}

unsafe fn listing(
    plans: *const *const scandal_plan,
    len: usize,
    files: usize,
    columns: *const scandal_file_column,
    n: usize,
    names: scandal_names,
    build: impl FnOnce(
        Vec<Arc<Plan>>,
        Vec<(String, Vec<Scalar>)>,
        &mut ExecutionCtx,
        Names,
    ) -> VortexResult<Arc<Plan>>,
) -> VortexResult<*mut scandal_plan> {
    let names = match names {
        SCANDAL_NAMES_EXACT => Names::Exact,
        SCANDAL_NAMES_ASCII_INSENSITIVE => Names::AsciiInsensitive,
        _ => vortex_bail!("invalid name matching rule"),
    };
    vortex_ensure!(len > 0 && files > 0, "directory needs a schema sample");
    vortex_ensure!(files <= Directory::MAX_FILES, "too many files");
    // SAFETY: The host lends the nonempty plan array and the columns for the whole listing.
    let (session, plans, columns) = unsafe {
        let plans = slice(plans, len);
        let session = get(plans[0]).session.clone();
        let columns = slice(columns, n)
            .iter()
            .map(|c| c.decode(&session, files))
            .collect::<VortexResult<_>>()?;
        let plans = plans.iter().map(|&p| Arc::clone(&get(p).plan)).collect();
        (session, plans, columns)
    };
    let plan = build(
        plans,
        columns,
        &mut ExecutionCtx::new(session.clone()),
        names,
    )?;
    Ok(owned(PlanHandle { session, plan }))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_directory_plan(
    session: *const scandal_session,
    dtype: scandal_bytes,
    files: *const *const scandal_file,
    len: usize,
    err: *mut *mut scandal_error,
) -> *mut scandal_plan {
    // SAFETY: The host lends session, type, file handles and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            vortex_ensure!(len <= Directory::MAX_FILES, "too many files");
            let session = get(session);
            let files = slice(files, len)
                .iter()
                .map(|&file| get(file).cell.clone())
                .collect();
            let plan = Directory::plan(dtype.dtype(session)?, files);
            Ok(owned(PlanHandle {
                session: session.clone(),
                plan: Arc::new(plan),
            }))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_directory_sample(len: usize, out: *mut usize) -> usize {
    guard(|| {
        let indices = Directory::sample(len);
        let count = indices.len();
        for (i, index) in indices.enumerate() {
            // SAFETY: The host provides room for both endpoints.
            unsafe { out.add(i).write(index) };
        }
        count
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_directory_with_columns(
    sample: *const *const scandal_plan,
    len: usize,
    files: *const *const scandal_file,
    files_len: usize,
    columns: *const scandal_file_column,
    n: usize,
    names: scandal_names,
    err: *mut *mut scandal_error,
) -> *mut scandal_plan {
    // SAFETY: The host lends the listing and an optional error slot. Only unsampled slots require handles.
    unsafe {
        call(err, null_mut(), || {
            listing(
                sample,
                len,
                files_len,
                columns,
                n,
                names,
                |sample, columns, ctx, names| {
                    let cells = (0..files_len)
                        .map(|i| {
                            (!Directory::sample(files_len).any(|index| index == i))
                                .then(|| get(*files.add(i)).cell.clone())
                        })
                        .collect::<Vec<_>>();
                    Directory::with_columns(
                        sample,
                        files_len,
                        move |i| cells[i].clone(),
                        columns,
                        ctx,
                        names,
                    )
                },
            )
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_directory_union(
    files: *const *const scandal_plan,
    len: usize,
    columns: *const scandal_file_column,
    n: usize,
    names: scandal_names,
    err: *mut *mut scandal_error,
) -> *mut scandal_plan {
    // SAFETY: The host lends the listing and an optional error slot.
    unsafe {
        call(err, null_mut(), || {
            listing(files, len, len, columns, n, names, Directory::union)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_plan_concat(
    session: *const scandal_session,
    dtype: scandal_bytes,
    plans: *const *const scandal_plan,
    len: usize,
    err: *mut *mut scandal_error,
) -> *mut scandal_plan {
    // SAFETY: The host lends session, type, plans and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let session = get(session);
            let plans = slice(plans, len)
                .iter()
                .map(|&p| Arc::clone(&get(p).plan))
                .collect();
            let plan = Plan::concat(dtype.dtype(session)?, plans)?;
            Ok(owned(PlanHandle {
                session: session.clone(),
                plan: Arc::new(plan),
            }))
        })
    }
}
