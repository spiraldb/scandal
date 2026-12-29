fn main() {
    let lib = std::env::var("DEP_DUCKDB_LIB_DIR")
        .or_else(|_| std::env::var("DUCKDB_LIB_DIR"))
        .unwrap();
    println!("cargo:rerun-if-env-changed=DUCKDB_LIB_DIR");
    println!("cargo:rustc-link-search=native={lib}");
    println!("cargo:rustc-link-lib=duckdb");
    println!("cargo:rustc-link-arg=-Wl,-rpath,{lib}");
}
