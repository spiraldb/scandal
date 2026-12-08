//! Process-wide state shared by every `scandal_*` scan: the [`ScanRuntime`] (I/O pump, block
//! cache, memory budget), the Vortex session, and the host memory accountant.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, LazyLock};

use scandal::budget::{HostMemoryAccountant, S3FifoStats};
use scandal::compile::EvidenceEvaluator;
use scandal::io::IoLimits;
use scandal::runtime::ScanRuntime;
use vortex::VortexSessionDefault;
use vortex::array::memory::MemorySessionExt;
use vortex_error::{VortexResult, vortex_bail, vortex_err};
use vortex_file::register_default_encodings;
use vortex_session::VortexSession;
use vortex_temporal::initialize as initialize_temporal;

use crate::DuckDbAllocator;

/// Most DuckDB threads (and per-object in-flight reads) one `scandal_*` scan uses.
pub(crate) const MAX_DUCKDB_SCAN_THREADS: usize = 16;
const DEFAULT_RUNTIME_BUDGET_BYTES: usize = 256 * 1024 * 1024;
const DEFAULT_BLOCK_CACHE_DATA_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_BLOCK_CACHE_PINNED_BYTES: usize = 16 * 1024 * 1024;

/// Host memory accountant tracking `SegmentBudget` reservations for DuckDB scans.
#[derive(Debug)]
pub struct DuckDbMemoryAccountant {
    reserved_bytes: AtomicUsize,
    max_bytes: usize,
}

impl DuckDbMemoryAccountant {
    /// Creates a new accountant with an optional byte ceiling (`usize::MAX` for unbounded).
    #[must_use]
    pub const fn new(max_bytes: usize) -> Self {
        Self {
            reserved_bytes: AtomicUsize::new(0),
            max_bytes,
        }
    }

    /// Returns the currently reserved host memory bytes.
    #[must_use]
    pub fn reserved_bytes(&self) -> usize {
        self.reserved_bytes.load(Ordering::Relaxed)
    }
}

impl HostMemoryAccountant for DuckDbMemoryAccountant {
    fn try_grow(&self, bytes: usize) -> VortexResult<()> {
        if bytes == 0 {
            return Ok(());
        }
        let mut current = self.reserved_bytes.load(Ordering::Relaxed);
        loop {
            let next = current
                .checked_add(bytes)
                .ok_or_else(|| vortex_err!("host memory accounting overflow"))?;
            if next > self.max_bytes {
                vortex_bail!(
                    "DuckDB host memory limit exceeded: requested {bytes} B, reserved {current} B, limit {} B",
                    self.max_bytes
                );
            }
            match self.reserved_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return Ok(()),
                Err(observed) => current = observed,
            }
        }
    }

    fn shrink(&self, bytes: usize) {
        if bytes == 0 {
            return;
        }
        let mut current = self.reserved_bytes.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_sub(bytes);
            match self.reserved_bytes.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Relaxed,
            ) {
                Ok(_) => return,
                Err(observed) => current = observed,
            }
        }
    }
}

static SHARED_ACCOUNTANT: LazyLock<Arc<DuckDbMemoryAccountant>> =
    LazyLock::new(|| Arc::new(DuckDbMemoryAccountant::new(usize::MAX)));

static SHARED_RUNTIME: LazyLock<Arc<ScanRuntime>> = LazyLock::new(|| {
    let data_bytes = std::env::var("SCANDAL_DUCKDB_CACHE_BYTES")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(DEFAULT_BLOCK_CACHE_DATA_BYTES);
    let pinned_bytes = (data_bytes / 4).max(DEFAULT_BLOCK_CACHE_PINNED_BYTES.min(data_bytes));
    ScanRuntime::builder()
        .with_memory_budget_bytes(DEFAULT_RUNTIME_BUDGET_BYTES)
        .with_accountant(Arc::clone(&SHARED_ACCOUNTANT) as Arc<dyn HostMemoryAccountant>)
        .with_block_cache(data_bytes, pinned_bytes)
        .with_io_limits(IoLimits::object_storage())
        .with_pump_mode(scandal::host::IoPumpMode::DedicatedThread)
        .build()
});

static SHARED_SESSION: LazyLock<VortexSession> = LazyLock::new(|| {
    let mut session = VortexSession::default();
    if std::env::var("VORTEX_DUCKDB_ALLOCATOR").as_deref() != Ok("0") {
        session = session.with_allocator(DuckDbAllocator::buffer_allocator());
    }
    register_default_encodings(&session);
    initialize_temporal(&session);
    EvidenceEvaluator::register_rules(&session);
    session
});

/// Returns the shared process-wide [`VortexSession`] with `DuckDbAllocator`, default encodings,
/// temporal types, and `EvidenceEvaluator` rewrite rules registered.
#[must_use]
pub(crate) fn shared_session() -> &'static VortexSession {
    &SHARED_SESSION
}

/// Returns the shared [`ScanRuntime`] with `S3FifoCache` and `DuckDbMemoryAccountant`.
#[must_use]
pub fn shared_runtime() -> &'static Arc<ScanRuntime> {
    &SHARED_RUNTIME
}

/// Returns the shared [`DuckDbMemoryAccountant`] tracking `SegmentBudget` host reservations.
#[must_use]
pub fn shared_accountant() -> &'static Arc<DuckDbMemoryAccountant> {
    &SHARED_ACCOUNTANT
}

/// Returns the current `S3FifoCache` block cache statistics from the shared `ScanRuntime`.
#[must_use]
pub fn runtime_block_cache_stats() -> Option<S3FifoStats> {
    SHARED_RUNTIME.block_cache_stats()
}

/// Clears all cached blocks/pages from the shared `ScanRuntime`.
pub fn clear_runtime_caches() -> usize {
    SHARED_RUNTIME.clear_caches()
}
