// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

#![expect(clippy::unwrap_used)]
#![expect(clippy::exit)]

use std::env;
use std::path::{Path, PathBuf};
use std::process::Command;

#[path = "adapter/build/native.rs"]
mod native;

fn git(crate_dir: &Path, args: &[&str]) -> Option<String> {
    let output = Command::new("git")
        .arg("-C")
        .arg(crate_dir)
        .args(args)
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let stdout = String::from_utf8(output.stdout).ok()?;
    let stdout = stdout.trim();
    (!stdout.is_empty()).then(|| stdout.to_owned())
}

fn vortex_version(crate_dir: &Path) {
    println!("cargo:rerun-if-env-changed=VORTEX_VERSION");
    let version = env::var("VORTEX_VERSION")
        .ok()
        .filter(|version| !version.is_empty())
        // If this commit belongs to a tag
        .or_else(|| git(crate_dir, &["describe", "--tags", "--exact-match", "HEAD"]))
        // If this commit doesn't belong to a tag
        .or_else(|| git(crate_dir, &["rev-parse", "HEAD"]))
        // No version, can't build
        .unwrap();
    println!("cargo:rustc-env=VORTEX_VERSION={version}");
}

fn main() {
    println!("cargo:rerun-if-changed=cpp/include");
    println!("cargo:rerun-if-env-changed=VX_DUCKDB_DEBUG");
    println!("cargo:rustc-check-cfg=cfg(duckdb_release)");
    if env::var_os("DEP_DUCKDB_RELEASE").is_some() {
        println!("cargo:rustc-cfg=duckdb_release");
    }
    if let Ok(dir) = env::var("DEP_DUCKDB_LIB_DIR")
        && env::var("CARGO_CFG_TARGET_FAMILY").as_deref() == Ok("unix")
    {
        println!("cargo:rustc-link-arg=-Wl,-rpath,{dir}");
    }
    let crate_dir = PathBuf::from(env::var_os("CARGO_MANIFEST_DIR").unwrap());
    vortex_version(&crate_dir);
    let duckdb = PathBuf::from(env::var_os("DEP_DUCKDB_INCLUDE").unwrap());
    let adapter = PathBuf::from(env::var_os("DEP_DUCKDB_ADAPTER").unwrap());
    let headers = adapter.join("cpp/include");
    bindgen::Builder::default()
        .header("cpp/include/extension.h")
        .override_abi(bindgen::Abi::CUnwind, ".*")
        .allowlist_function("duckdb_vx_(optimizer_extension_register|register_.*)")
        .allowlist_type("duckdb_(column_statistics|vx_written_.*)")
        .allowlist_recursively(false)
        .clang_arg(format!("-I{}", duckdb.display()))
        .generate()
        .unwrap()
        .write_to_file(crate_dir.join("src/cpp.rs"))
        .unwrap();
    native::cbindgen_rust2c(&crate_dir, "vortex.h");
    native::compile_cpp(
        &duckdb,
        &[
            "cpp/vortex_duckdb.cpp",
            "cpp/copy_function.cpp",
            "cpp/spatial_overrides.cpp",
            "cpp/rules/binding_remap.cpp",
            "cpp/rules/aggregate.cpp",
            "cpp/rules/grouped_aggregate.cpp",
            "cpp/rules/distinct.cpp",
            "cpp/rules/aggregate_pushdown.cpp",
            "cpp/rules/limit.cpp",
            "cpp/rules/topk.cpp",
            "cpp/rules/project.cpp",
            "cpp/rules/reuse.cpp",
            "cpp/rules/unnest.cpp",
            "cpp/multi_file_reader.cpp",
            "cpp/table_function.cpp",
        ],
        &[&headers, &adapter.join("include"), &crate_dir.join("cpp")],
        "scandal-duckdb-extension",
    );
}
