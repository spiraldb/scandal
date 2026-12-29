//! Explicit bundle for executables and test fixtures.
use std::sync::LazyLock;

use scandal::format::Formats;

pub fn defaults() -> Formats {
    static DEFAULTS: LazyLock<Formats> = LazyLock::new(|| {
        Formats::new()
            .file(scandal_arrow::Arrow)
            .file(scandal_lance_file::Lance)
            .file(scandal_parquet::Parquet)
            .file(scandal_vortex::Vortex)
            .table(scandal_delta::Delta)
            .table(scandal_iceberg::Iceberg)
            .table(scandal_lance_table::Lance)
            .file(scandal_duckdb_format::DuckDb)
    });
    DEFAULTS.clone()
}
