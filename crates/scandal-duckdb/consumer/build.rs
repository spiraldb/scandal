// SPDX-License-Identifier: Apache-2.0

use std::env;

fn main() {
    // Cargo does not propagate linker rpaths from dependencies.
    if let Ok(dir) = env::var("DEP_DUCKDB_LIB_DIR")
        && env::var("CARGO_CFG_TARGET_FAMILY").as_deref() == Ok("unix")
    {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
    }
}
