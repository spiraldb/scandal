// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! DuckDB table functions backed by ScanDAL.
#![expect(clippy::missing_safety_doc)]

use scandal::session::ScanSessionExt;
use std::sync::LazyLock;
use vortex::VortexSessionDefault;
use vortex::array::memory::MemorySessionExt;
use vortex::session::VortexSession;

mod allocator;
mod ffi;

pub mod duckdb;
mod registration;
pub use crate::duckdb::Connection;
pub use crate::duckdb::ConnectionRef;
pub use crate::duckdb::DataChunk;
pub use crate::duckdb::DataChunkRef;
pub use crate::duckdb::Database;
pub use crate::duckdb::DatabaseRef;
pub use crate::duckdb::ExtractedValue;
pub use crate::duckdb::LogicalType;
pub use crate::duckdb::QueryResult;
pub use allocator::DuckDbAllocator;
use registration::TableScan;
pub use scandal::format::{FileFormat, Formats, TableFormat};

mod convert;
mod exporter;
mod native_io;
mod projection;
mod scan_request;
mod table_function;
mod table_scan;

#[doc(hidden)]
pub use cpp::duckdb_state;

#[cfg(feature = "_test-harness")]
pub use exporter::{ArrayExporter, ConversionCache};
#[cfg(feature = "_test-harness")]
pub use native_io::{AFTER_PLAN_HIT, AFTER_TABLE_OPEN, BEFORE_SCAN, NATIVE_IO_STATS};

#[rustfmt::skip]
#[allow(rustdoc::all)]
#[path = "./cpp.rs"]
#[doc(hidden)]
/// cbindgen:ignore
mod cpp;

static SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    let mut session = VortexSession::default().with_scan_plugins();
    if std::env::var("VORTEX_DUCKDB_ALLOCATOR").as_deref() != Ok("0") {
        session = session.with_allocator(DuckDbAllocator::buffer_allocator());
    }
    vortex_spatial::initialize(&session);
    session
});
