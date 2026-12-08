//! Format-agnostic `UNNEST` pushdown ([`ScandalUnnestRule`] & [`ScandalUnnestExec`]) over
//! [`ScandalExec`](crate::ScandalExec), lifting `Emit::Unnest` across Vortex, Parquet, Iceberg,
//! ORC, DuckDB, and Mixed tables:
//! 1. Deep `List<Struct>` (and nested `Struct -> ... -> List`) subfield pruning across `UnnestExec`,
//! 2. Element-level zone-map falsification and two-phase element late materialization before parent expansion,
//! 3. Zero-duplication `RunEnd`-encoded parent columns preserved through native `post_filter` / `projection` and Arrow export,
//! 4. Join `DynamicFilter` propagation from upstream `HashJoinExec` onto parent columns.

mod exec;
mod rule;

pub use exec::ScandalUnnestExec;
pub use rule::ScandalUnnestRule;
