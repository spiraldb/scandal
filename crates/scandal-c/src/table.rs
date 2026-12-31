//! Table binding and file checks share the same path lookup protocol.
mod lookup;
pub use lookup::*;

use std::ptr::null_mut;
use std::sync::Arc;

use scandal::format::{Source, Table};
use vortex_error::vortex_bail;
use vortex_session::VortexSession;

use crate::ffi::*;

pub struct scandal_table {
    session: VortexSession,
    table: Arc<dyn Table>,
}

enum Answer {
    Check,
    Table(Arc<dyn Table>),
    Plan(Arc<scandal::plan::Plan>),
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_format_check(
    format: *const scandal_format,
    path: scandal_bytes,
    session: *const scandal_session,
    err: *mut *mut scandal_error,
) -> *mut scandal_lookup {
    // SAFETY: The host lends both handles, path and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let lookup = get(format).check(path.text()?)?.map(|()| Answer::Check);
            Ok(owned(scandal_lookup::new(get(session), lookup)))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_source_open_table(
    source: *const scandal_source,
    path: scandal_bytes,
    options: *const scandal_option,
    len: usize,
    formats: *const scandal_formats,
    session: *const scandal_session,
    link: scandal_link,
    err: *mut *mut scandal_error,
) -> *mut scandal_lookup {
    // SAFETY: The host lends the source, path, options, formats, session and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let (Source::Table(table), args) = get(source).bind(options, len)? else {
                vortex_bail!("expected a table source")
            };
            let session = get(session);
            let lookup = table
                .open(path.text()?, &args, get(formats), session, link.into())?
                .map(Answer::Table);
            Ok(owned(scandal_lookup::new(session, lookup)))
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_table_dtype(
    table: *const scandal_table,
    err: *mut *mut scandal_error,
) -> *mut scandal_message {
    // SAFETY: The host lends the table and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            encode_dtype(get(table).table.dtype()).map(owned)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_table_rows(table: *const scandal_table) -> scandal_cardinality {
    // SAFETY: The host lends a live table.
    unsafe { guard(|| get(table).table.count().into()) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn scandal_table_plan(
    table: *const scandal_table,
    filter: scandal_bytes,
    err: *mut *mut scandal_error,
) -> *mut scandal_lookup {
    // SAFETY: The host lends the table, filter and optional error slot.
    unsafe {
        call(err, null_mut(), || {
            let table = get(table);
            let filter = filter
                .static_filter(&table.session, table.table.dtype())?
                .map(|(_, bound)| bound);
            let lookup = table.table.plan(filter.as_ref())?.map(Answer::Plan);
            Ok(owned(scandal_lookup::new(&table.session, lookup)))
        })
    }
}
