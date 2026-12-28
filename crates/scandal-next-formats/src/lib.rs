//! Readers shipped with both SQL hosts.
use std::collections::BTreeSet;
use std::sync::LazyLock;

pub use scandal_next::format::{Format, Formats};
pub use scandal_next_duckdb as duckdb;
use vortex_error::{VortexExpect, VortexResult, vortex_ensure};

pub fn defaults() -> Formats {
    static DEFAULTS: LazyLock<Formats> = LazyLock::new(|| {
        Formats::new([
            scandal_next_arrow::FORMAT,
            scandal_next_lance::FORMAT,
            scandal_next_parquet::FORMAT,
            scandal_next_vortex::FORMAT,
        ])
        .vortex_expect("distinct names and extensions in the shipped readers")
    });
    DEFAULTS.clone()
}

/// Check SQL names before installing the first function.
pub fn functions(formats: &Formats) -> VortexResult<Vec<(String, Format)>> {
    let mut names = BTreeSet::new();
    formats
        .all()
        .map(|format| {
            let name = format.name.to_ascii_lowercase();
            let function = if matches!(name.as_str(), "lance" | "iceberg" | "duckdb") {
                format!("next_{name}_file")
            } else {
                format!("next_{name}")
            };
            vortex_ensure!(
                names.insert(function.clone()),
                "ambiguous SQL function {function}"
            );
            Ok((function, format))
        })
        .collect()
}
