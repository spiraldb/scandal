//! Pure-Rust sans-IO DuckDB (`.duckdb` v1.5.2) storage format reader lowering directly into `scandal::Plan`.
//!
//! Zero C/C++ `libduckdb-sys` dependencies, zero Arrow intermediates, `#![forbid(unsafe_code)]`, and zero syscalls
//! inside the execution core. Lowers `.duckdb` tables into:
//! `Plan::RowSequence[RowGroups]` -> (`Plan::Lazy(DuckDbLazyRowGroup)` | `Plan::Deleted(DuckDbDeleteSource)` ->
//! `Plan::Indexed(DuckDbRowGroupEvidence)` -> `Plan::Struct(DuckDbFieldTable)` -> `Plan::Leaf(DuckDbColumnLeaf)`).

#![forbid(unsafe_code)]

pub mod catalog;
pub mod codec;
pub mod deser;
mod discovery;
pub mod format;
pub mod header;
pub mod lazy;
pub mod merge;
mod metadata;
pub mod plan;
pub mod probe;
pub mod stats;
pub mod types;

use scandal::compile::EvidenceEvaluator;
use vortex_array::aggregate_fn::session::AggregateFnSession;
use vortex_array::dtype::session::DTypeSession;
use vortex_array::memory::MemorySession;
use vortex_array::optimizer::kernels::KernelSession;
use vortex_array::scalar_fn::session::ScalarFnSession;
use vortex_array::session::ArraySession;
use vortex_expr::stats::StatsSession;
use vortex_session::VortexSession;

pub use catalog::{
    DuckDbCatalog, DuckDbColumnDef, DuckDbColumnSegments, DuckDbRowGroupMeta, DuckDbSegmentDesc,
    DuckDbTableMeta,
};
pub use codec::{BlockPayloadMap, DuckDbColumnDecoder};
pub use deser::{DataBlockPointer, MetaBlockPointer, MetadataBlockStore};
pub use format::{DuckDbFile, DuckDbFormat};
pub use header::{DatabaseHeader, DuckDbChecksum, DuckDbFileHeader, MainHeader};
pub use lazy::{DuckDbLazyRowGroup, DuckDbLazyTable, DuckDbOpenOptions};
pub use merge::{DuckDbMergeExt, DuckDbMergeRun, RawMergeRun};
pub use plan::{
    DuckDbColumnLeaf, DuckDbDatabase, DuckDbDeleteSource, DuckDbFieldTable, DuckDbPlanBuilder,
};
pub use probe::{DuckDbRandomProbeExt, DuckDbSortedProber};
pub use stats::DuckDbRowGroupEvidence;
pub use types::{DuckDbCompression, DuckDbStatValue, DuckDbStats, DuckDbType};

/// Factory for a sans-IO `VortexSession` pre-registered with Vortex expression, function, temporal,
/// and `EvidenceEvaluator` rewrite rules.
pub struct DuckDbSession;

impl DuckDbSession {
    /// Creates a new sans-IO `VortexSession` for scanning `.duckdb` plans (`0` `Instant::now()`).
    #[must_use]
    #[allow(clippy::new_ret_no_self)]
    pub fn new() -> VortexSession {
        let session = VortexSession::empty()
            .with::<DTypeSession>()
            .with::<ArraySession>()
            .with::<KernelSession>()
            .with::<ScalarFnSession>()
            .with::<StatsSession>()
            .with::<AggregateFnSession>()
            .with::<MemorySession>();
        vortex_expr::initialize(&session);
        vortex_functions::initialize(&session);
        vortex_temporal::initialize(&session);
        EvidenceEvaluator::register_rules(&session);
        session
    }
}
