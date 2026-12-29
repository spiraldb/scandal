//! Explicit bundle for executables and test fixtures.
use std::sync::LazyLock;

pub use scandal_next::format::{FileFormat, Formats};

pub fn defaults() -> Formats {
    static DEFAULTS: LazyLock<Formats> = LazyLock::new(|| {
        Formats::new()
            .file(scandal_next_arrow::Arrow)
            .file(scandal_next_lance::Lance)
            .file(scandal_next_parquet::Parquet)
            .file(scandal_next_vortex::Vortex)
            .table(scandal_next_delta::Delta)
            .table(scandal_next_iceberg::Iceberg)
            .table(scandal_next_lance_table::Lance)
            .table(scandal_next_duckdb::DuckDb)
    });
    DEFAULTS.clone()
}
