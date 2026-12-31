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

#[cfg(test)]
mod tests {
    use super::*;
    use vortex_error::{VortexResult, vortex_err};

    #[test]
    fn selection_shares_readers_and_resolves_colliding_names() -> VortexResult<()> {
        let formats = defaults();
        let sources = formats.functions()?;
        let index = |name: &str| {
            sources
                .iter()
                .position(|(s, _)| s == name)
                .ok_or_else(|| vortex_err!("missing {name}"))
        };
        let file = index("lance_file")?;
        let table = index("lance")?;
        let selected = formats.select(&[file, table])?;
        let names: Vec<_> = selected.functions()?.into_iter().map(|(s, _)| s).collect();
        assert_eq!(names, ["lance", "lance_file"]);
        let selected = formats.select(&[file])?;
        assert_eq!(selected.functions()?[0].0, "lance");
        assert!(std::sync::Arc::ptr_eq(
            &selected.named("lance")?,
            &formats.named("lance")?,
        ));
        assert!(formats.select(&[file, file]).is_err());
        assert!(formats.select(&[sources.len()]).is_err());
        Ok(())
    }
}
