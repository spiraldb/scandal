// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
use std::env;

fn main() {
    println!("cargo:rustc-check-cfg=cfg(duckdb_release)");
    if env::var_os("DEP_DUCKDB_RELEASE").is_some() {
        println!("cargo:rustc-cfg=duckdb_release");
    }
    if let Ok(dir) = env::var("DEP_DUCKDB_LIB_DIR")
        && env::var("CARGO_CFG_TARGET_FAMILY").as_deref() == Ok("unix")
    {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
    }
}
