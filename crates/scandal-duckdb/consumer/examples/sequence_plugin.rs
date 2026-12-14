// SPDX-License-Identifier: Apache-2.0

//! Standalone shared library for an application that provides a DuckDB database.
use std::ffi::c_void;
use std::sync::Arc;

use scandal_duckdb_adapter::{Database, TableScan};

#[path = "../tests/sequence/mod.rs"]
mod sequence;

/// Install a table function in the host's database.
///
/// # Safety
/// Pass a live duckdb_database handle from the matching DuckDB library.
/// Keep this library loaded until the host has destroyed the database.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn register_sequences(database: *mut c_void) -> bool {
    std::panic::catch_unwind(|| {
        let db = unsafe { Database::borrow(database.cast()) };
        db.register_table_scan(
            "seeds",
            TableScan::reader("seq", Arc::new(sequence::SequenceFormat(0))),
        )
        .is_ok()
    })
    .unwrap_or(false)
}
