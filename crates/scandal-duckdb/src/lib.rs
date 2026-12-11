// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! DuckDB extension powered by the ScanDAL scan engine.
//!
//! Two families of table functions share one DuckDB bridge (bindings, C++ glue, exporter,
//! allocator, and `DuckDbVfs`):
//!
//! - `read_vortex` / `vortex_scan` (+ `COPY ... (FORMAT vortex)`): the Vortex extension with
//!   C++ filter, aggregate, and unnest pushdown. [`ScanEngineMode`] selects its scan executor;
//!   `v1`/`v2` keep the stock Vortex scans as baselines next to ScanDAL (`v3`, `v3+opt`).
//! - `scandal_vortex` / `scandal_parquet` / `scandal_duckdb(path, table)` (and `vortex_table_scan`,
//!   an alias of `scandal_vortex`): one ScanDAL `Plan::Concat` of lazily opened files per scan,
//!   across Vortex, Parquet and `.duckdb` storage, read through DuckDB's `FileSystem` with native
//!   filter and projection pushdown. [`initialize`] registers every function.

#![expect(clippy::missing_safety_doc)]

use std::ffi::c_char;
use std::ffi::c_void;
use std::sync::LazyLock;
use std::sync::OnceLock;
use std::sync::atomic::AtomicU8;
use std::sync::atomic::Ordering;

use vortex::VortexSessionDefault;
use vortex::cloud::Registry;
use vortex::editions::CORE_2026_08_3;
use vortex::editions::EditionSessionExt;
use vortex::error::VortexExpect;
use vortex::error::VortexResult;
use vortex::io::runtime::BlockingRuntime;
use vortex::io::runtime::current::CurrentThreadRuntime;
use vortex::io::session::RuntimeSessionExt;
use vortex::session::VortexSession;

pub use crate::duckdb::Connection;
pub use crate::duckdb::ConnectionRef;
pub use crate::duckdb::DataChunk;
pub use crate::duckdb::DataChunkRef;
pub use crate::duckdb::Database;
pub use crate::duckdb::DatabaseRef;
pub use crate::duckdb::ExtractedValue;
pub use crate::duckdb::LogicalType;
pub use crate::duckdb::QueryResult;
pub use crate::native_io::DuckDbIo;
pub use crate::table_scan::BoundTable;
pub use crate::table_scan::DuckDbTableFormat;
pub use crate::table_scan::ParquetFormat;
pub use crate::table_scan::TableFormat;
pub use crate::table_scan::TableQuery;
pub use crate::table_scan::VortexFormat;
pub use crate::table_scan::file_spec;

mod allocator;
mod column_statistics;
mod convert;
pub mod duckdb;
mod exporter;
mod ffi;
mod file_reader;
mod native_io;
mod projection;
mod scan_v2;
mod scan_v3;
mod table_function;
mod table_scan;

#[rustfmt::skip]
#[allow(rustdoc::all)]
#[path = "./cpp.rs"]
/// This module provides the FFI interface to our C++ code exposing additional functionality
/// for DuckDB, such as custom data types and functions.
/// cbindgen:ignore
mod cpp;
mod copy;
#[cfg(test)]
mod e2e_test;

/// The exporter internals that the benchmarks in `benches/` build on. This is not a stable API.
#[doc(hidden)]
pub mod _benchmarking {
    pub use crate::exporter::ArrayExporter;
    pub use crate::exporter::ConversionCache;
}

// A global runtime for Vortex operations within DuckDB.
static RUNTIME: LazyLock<CurrentThreadRuntime> = LazyLock::new(CurrentThreadRuntime::new);
/// Process-wide registry, so repeated scans against the same bucket share one client.
static REGISTRY: LazyLock<Registry> = LazyLock::new(Registry::new);
static SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    use vortex::array::memory::MemorySessionExt;

    let mut session = VortexSession::default().with_handle(RUNTIME.handle());
    if std::env::var("VORTEX_DUCKDB_ALLOCATOR").as_deref() != Ok("0") {
        session = session.with_allocator(DuckDbAllocator::buffer_allocator());
    }
    session
        .enable_edition(CORE_2026_08_3)
        .vortex_expect("DuckDB-supported draft core edition is registered");
    vortex_spatial::initialize(&session);
    session
});

/// Active Vortex scan engine mode. Configured via `VORTEX_SCAN=v1|v2|v3|v3+opt` (with
/// backwards-compatible fallback to `VORTEX_SCAN_V3=1` / `VORTEX_SCAN_V2=1`).
static SCAN_MODE: LazyLock<AtomicU8> =
    LazyLock::new(|| AtomicU8::new(ScanEngineMode::from_env() as u8));

pub use allocator::DuckDbAllocator;
pub use scandal::ScanEngineMode;

/// Sets the active Vortex scan engine mode (`v1`, `v2`, `v3`, or `v3+opt`) for subsequent scans.
pub fn set_scan_mode(mode: ScanEngineMode) {
    SCAN_MODE.store(mode as u8, Ordering::Relaxed);
}

/// Returns the active Vortex scan engine mode for scans initialized now.
pub fn scan_mode() -> ScanEngineMode {
    ScanEngineMode::from_u8(SCAN_MODE.load(Ordering::Relaxed))
}

/// Selects the planner-driven V2 scan executor for scans initialized from now on.
pub fn set_scan_v2(enabled: bool) {
    if enabled {
        set_scan_mode(ScanEngineMode::V2);
    } else if scan_mode().uses_v2() {
        set_scan_mode(ScanEngineMode::V1);
    }
}

/// Whether scans initialized now use the planner-driven V2 scan executor.
pub fn scan_v2() -> bool {
    scan_mode().uses_v2()
}

/// Selects the sans-IO V3 scan executor for scans initialized from now on. Takes precedence over V2.
pub fn set_scan_v3(enabled: bool) {
    if enabled {
        set_scan_mode(ScanEngineMode::V3);
    } else if scan_mode().uses_v3() {
        set_scan_mode(ScanEngineMode::V1);
    }
}

/// Whether scans initialized now use the sans-IO V3 scan executor (`v3` or `v3+opt`).
pub fn scan_v3() -> bool {
    scan_mode().uses_v3()
}

/// Whether scans initialized now enable the experimental V3 optimizer rules (`v3+opt`).
pub fn scan_v3_opt() -> bool {
    scan_mode().uses_v3_opt()
}

#[unsafe(no_mangle)]
pub extern "C" fn duckdb_vx_scan_v3_opt() -> bool {
    scan_v3_opt()
}

// Duckdb's logger requires a *Context as first argument which
// would be hard to integrate with tracing::. We use logging for
// debugging only anyway, so that's good enough.
fn init_tracing() {
    static ONCE: OnceLock<()> = OnceLock::new();
    ONCE.get_or_init(|| {
        drop(
            tracing_subscriber::fmt()
                .with_writer(std::io::stdout)
                .try_init(),
        );
    });
}

/// Initialize the Vortex extension by registering the extension functions.
/// Note: This also registers extension options. If you want to register options
/// separately (e.g., before creating connections), call `register_extension_options` first.
pub fn initialize(db: &DatabaseRef) -> VortexResult<()> {
    db.register_table_functions()?;
    db.register_version_function(env!("VORTEX_VERSION"))?;
    db.register_optimizer_extension()?;
    db.register_copy_function()
}

/// Initialize the DuckDB extension from a raw DuckDB database pointer.
pub unsafe fn initialize_extension_from_raw(db: *mut c_void) {
    init_tracing();
    let database = unsafe { Database::borrow(db.cast()) };

    database
        .register_vortex_scan_replacement()
        .vortex_expect("failed to register vortex scan replacement");
    initialize(database).vortex_expect("Failed to initialize Vortex extension");
}

/// Returns the version of the DuckDB library the extension is built against.
pub fn duckdb_library_version() -> *const c_char {
    unsafe { cpp::duckdb_library_version() }
}

/// Returns the version of the Vortex DuckDB extension.
pub fn extension_version() -> *const c_char {
    concat!(env!("CARGO_PKG_VERSION"), "\0").as_ptr().cast()
}
