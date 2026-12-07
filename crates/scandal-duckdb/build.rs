//! Propagate `vortex-duckdb`'s DuckDB v2.0.0 library directory as an rpath on non-Windows targets.

fn main() {
    if let Ok(duckdb_lib) = std::env::var("DEP_DUCKDB_LIB_DIR") {
        let is_windows = std::env::var("TARGET")
            .map(|t| t.contains("windows"))
            .unwrap_or(false);
        if !is_windows {
            println!("cargo:rustc-link-arg=-Wl,-rpath,{duckdb_lib}");
        }
    }
}
