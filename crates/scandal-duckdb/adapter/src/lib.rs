// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! DuckDB table functions backed by a Scandal plan or a configured file reader.
#![expect(clippy::missing_safety_doc)]

use std::sync::LazyLock;
use vortex::VortexSessionDefault;
use vortex::array::memory::MemorySessionExt;
use vortex::session::VortexSession;

mod allocator;
mod buffer_pool;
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
pub use native_io::{DuckDbIo, ObjectReader};
pub use registration::{BindInput, PlanBinding, TableScan};
pub use scandal_next::format::{FileFormat, Formats, TableFormat};

mod convert;
mod exporter;
mod native_io;
mod projection;
mod scan_request;
mod scan_v3;
mod table_function;
mod table_scan;

#[doc(hidden)]
pub use cpp::duckdb_state;

/// Internal bridge for the bundled extension's native multi-file integration.
#[cfg(feature = "_extension")]
#[doc(hidden)]
pub mod extension {
    pub use crate::ffi::push_io_task;
    pub mod cpp {
        pub use crate::cpp::*;
    }
    pub mod convert {
        pub use crate::convert::*;
    }
    pub mod exporter {
        pub use crate::exporter::*;
    }
    pub mod native_io {
        pub use crate::native_io::*;
    }
    pub mod projection {
        pub use crate::projection::*;
    }
    pub mod scan_request {
        pub use crate::scan_request::*;
    }
    pub mod scan_v3 {
        pub use crate::scan_v3::*;
    }
    pub mod table_function {
        pub use crate::table_function::*;
    }
    pub mod table_scan {
        pub use crate::table_scan::*;
    }
}

#[rustfmt::skip]
#[allow(rustdoc::all)]
#[path = "./cpp.rs"]
#[doc(hidden)]
/// cbindgen:ignore
mod cpp;

static SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    use scandal::session::ScanSessionExt;

    let mut session = VortexSession::default().with_scan_plugins();
    if std::env::var("VORTEX_DUCKDB_ALLOCATOR").as_deref() != Ok("0") {
        session = session.with_allocator(DuckDbAllocator::buffer_allocator());
    }
    vortex_spatial::initialize(&session);
    session
});
