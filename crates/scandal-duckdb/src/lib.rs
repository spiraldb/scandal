// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! DuckDB extension powered by the ScanDAL scan engine.
//!
//! Three families of table functions share one DuckDB bridge (bindings, C++ glue, exporter,
//! allocator, and `DuckDbVfs`):
//!
//! - `read_vortex` / `vortex_scan` (+ `COPY ... (FORMAT vortex)`): the native Vortex extension
//!   baseline with C++ filter and aggregate pushdown. [`ScanEngineMode`] selects `v1` or `v2`.
//! - `scandal_vortex` / `scandal_parquet` / `scandal_duckdb(path, table)`: one ScanDAL `Plan::Concat`
//!   of lazily opened files per scan, across Vortex, Parquet and `.duckdb` storage, read through
//!   DuckDB's `FileSystem` with native filter, projection, and unnest pushdown. [`initialize`]
//!   registers every function.
//! - `next_parquet`, `next_vortex` and `next_duckdb` drive a single-file `scandal-next` scan.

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

use scandal_duckdb_adapter::extension::{convert, exporter, projection};
pub use scandal_duckdb_adapter::{
    Connection, ConnectionRef, DataChunk, DataChunkRef, Database, DatabaseRef, DuckDbAllocator,
    DuckDbIo, ExtractedValue, LogicalType, QueryResult, TableScan, duckdb,
};

pub use crate::formats::ScandalFormat;
pub use crate::registration::DatabaseExt;
mod column_statistics;
mod ffi;
mod file_reader;
mod formats;
mod registration;
mod scan_v2;
mod table_function;

/// cbindgen:ignore
#[allow(clippy::absolute_paths)]
mod cpp {
    pub use scandal_duckdb_adapter::extension::cpp::*;
    include!("cpp.rs");
}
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
    use scandal::session::ScanSessionExt;
    use vortex::array::memory::MemorySessionExt;

    let mut session = VortexSession::default()
        .with_handle(RUNTIME.handle())
        .with_scan_plugins();
    if std::env::var("VORTEX_DUCKDB_ALLOCATOR").as_deref() != Ok("0") {
        session = session.with_allocator(DuckDbAllocator::buffer_allocator());
    }
    session
        .enable_edition(CORE_2026_08_3)
        .vortex_expect("DuckDB-supported draft core edition is registered");
    vortex_spatial::initialize(&session);
    session
});

/// Unified Vortex scan engine selection (`v1` or `v2`).
///
/// Configured via the `VORTEX_SCAN` environment variable (`v1` or `v2`), with
/// backwards-compatible fallback to legacy `VORTEX_SCAN_V2=1`.
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ScanEngineMode {
    /// Legacy `LayoutReader`-based V1 scan.
    #[default]
    V1 = 1,
    /// Planner-driven V2 scan (`vortex-scan::planning`).
    V2 = 2,
}

impl ScanEngineMode {
    /// Environment variable name controlling the default scan mode (`v1|v2`).
    pub const ENV_VAR: &'static str = "VORTEX_SCAN";

    /// Parses a scan mode string (`v1`, `v2`).
    #[must_use]
    pub fn parse_str(s: &str) -> Option<Self> {
        match s.trim().to_ascii_lowercase().as_str() {
            "v1" | "1" => Some(Self::V1),
            "v2" | "2" => Some(Self::V2),
            _ => None,
        }
    }

    /// Reads the scan mode from `VORTEX_SCAN` (falling back to legacy `VORTEX_SCAN_V2=1` if
    /// `VORTEX_SCAN` is unset). Returns `None` if no env var is set.
    #[must_use]
    pub fn from_env_opt() -> Option<Self> {
        if let Ok(val) = std::env::var(Self::ENV_VAR)
            && let Some(mode) = Self::parse_str(&val)
        {
            return Some(mode);
        }
        if std::env::var("VORTEX_SCAN_V2").is_ok_and(|v| v == "1") {
            return Some(Self::V2);
        }
        None
    }

    /// Reads the scan mode from the environment, defaulting to [`Self::V1`].
    #[must_use]
    pub fn from_env() -> Self {
        Self::from_env_opt().unwrap_or(Self::V1)
    }

    /// Canonical string representation (`"v1"` or `"v2"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::V1 => "v1",
            Self::V2 => "v2",
        }
    }

    /// Returns `true` for [`Self::V2`].
    #[must_use]
    pub const fn uses_v2(self) -> bool {
        matches!(self, Self::V2)
    }

    /// Converts from the `repr(u8)` discriminant.
    #[must_use]
    pub const fn from_u8(v: u8) -> Self {
        match v {
            2 => Self::V2,
            _ => Self::V1,
        }
    }
}

impl std::fmt::Display for ScanEngineMode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for ScanEngineMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse_str(s)
            .ok_or_else(|| format!("invalid scan mode '{s}'; expected one of: v1, v2"))
    }
}

/// Active Vortex scan engine mode. Configured via `VORTEX_SCAN=v1|v2` (with
/// backwards-compatible fallback to `VORTEX_SCAN_V2=1`).
static SCAN_MODE: LazyLock<AtomicU8> =
    LazyLock::new(|| AtomicU8::new(ScanEngineMode::from_env() as u8));

/// Sets the active Vortex scan engine mode (`v1` or `v2`) for subsequent scans.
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
