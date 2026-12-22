//! Format-agnostic `UNNEST` pushdown ([`ScandalUnnestRule`] & [`ScandalUnnestExec`]) over
//! [`ScandalExec`](crate::ScandalExec), lifting `Emit::Unnest` across Vortex, Parquet, Iceberg,
//! DuckDB, and Mixed tables:
//! 1. Deep `List<Struct>` (and nested `Struct -> ... -> List`) subfield pruning across `UnnestExec`,
//! 2. Element-level zone-map falsification and two-phase element late materialization before parent expansion,
//! 3. Zero-duplication `RunEnd`-encoded parent columns preserved through native `post_filter` / `projection` and Arrow export,
//! 4. Join dynamic filter propagation from upstream `HashJoinExec` onto parent columns.

mod exec;

pub use crate::rules::unnest::ScandalUnnestRule;
pub use exec::ScandalUnnestExec;
