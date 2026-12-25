//! Commits that are not in the database file yet.
//!
//! DuckDB appends each commit to a write-ahead log beside the file and moves it into the file at the
//! next checkpoint. A reader of the file alone misses those commits, and nothing in the file says so.
//! Only the host can look, so it does this before it opens the file.

use vortex_error::{VortexResult, vortex_ensure};

/// The logs that DuckDB may keep beside the database at `path`. The last two exist only during a
/// checkpoint, or after a crash in one.
#[must_use]
pub fn wal_paths(path: &str) -> [String; 3] {
    // As in DuckDB, a query string stays at the end.
    let (file, query) = path.split_at(path.find('?').unwrap_or(path.len()));
    [".wal", ".wal.checkpoint", ".wal.recovery"].map(|suffix| format!("{file}{suffix}{query}"))
}

/// Refuses a database whose log at `wal`, one of [`wal_paths`], has `len` bytes. A log that does not
/// exist has none.
pub fn ensure_checkpointed(wal: &str, len: u64) -> VortexResult<()> {
    vortex_ensure!(
        len == 0,
        "DuckDB database has commits outside its file, in {wal} ({len} bytes). Run CHECKPOINT first"
    );
    Ok(())
}
