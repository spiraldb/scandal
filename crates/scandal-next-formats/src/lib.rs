//! The readers shipped with both SQL hosts. Linking a reader brings its registration.
pub use scandal_next::format::Format;
use scandal_next_arrow as _;
use scandal_next_duckdb as _;
use scandal_next_lance as _;
use scandal_next_parquet as _;
use scandal_next_vortex as _;

use std::collections::BTreeSet;
use vortex_error::{VortexResult, vortex_ensure};

/// Reserve snapshot functions and their position helpers before registering
/// anything. A duplicate must not silently replace a SQL function.
pub fn functions() -> VortexResult<Vec<(String, &'static Format)>> {
    let mut names = BTreeSet::new();
    Format::all()
        .map(|format| {
            let name = format.name.to_ascii_lowercase();
            vortex_ensure!(
                !name.is_empty() && !name.starts_with("take_") && !name.starts_with("revision_"),
                "reserved format name {name}"
            );
            let function = if matches!(name.as_str(), "lance" | "iceberg") {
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
