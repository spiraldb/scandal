// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! DuckDB extension for the bundled ScanDAL formats.

use scandal::session::ScanSessionExt;
use vortex::VortexSessionDefault;
use vortex::editions::{CORE_2026_08_3, EditionSessionExt};
use vortex::error::VortexResult;
use vortex::session::VortexSession;

pub use scandal_duckdb_adapter::{
    Connection, ConnectionRef, DataChunk, DataChunkRef, Database, DatabaseRef, DuckDbAllocator,
    ExtractedValue, LogicalType, QueryResult, duckdb,
};

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;
#[cfg(test)]
mod e2e_test;

/// Install ScanDAL's default formats and optimizer in this database.
pub fn initialize(db: &DatabaseRef) -> VortexResult<()> {
    let mut session = VortexSession::default().with_scan_plugins();
    if std::env::var("VORTEX_DUCKDB_ALLOCATOR").as_deref() != Ok("0") {
        session = db.scan_allocator(session);
    }
    session.enable_edition(CORE_2026_08_3)?;
    vortex_spatial::initialize(&session);
    db.register_formats(session, scandal_formats::defaults())
}
