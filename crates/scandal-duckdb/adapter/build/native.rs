// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors
use std::env;
use std::fs;
use std::path::Path;
use std::process::{Command, exit};

pub fn env_true(key: &str) -> bool {
    env::var(key).is_ok_and(|v| matches!(v.as_str(), "1" | "true"))
}

pub fn compile_cpp(duckdb_include_dir: &Path, files: &[&str], includes: &[&Path], name: &str) {
    let mut build = cc::Build::new();

    let has_debuginfo = env::var("DEBUG")
        .map(|v| !matches!(v.as_str(), "false" | "0" | "none" | ""))
        .unwrap_or(false);
    if env_true("VX_DUCKDB_DEBUG") || has_debuginfo {
        build.define("DEBUG", None);
    } else {
        build.define("NDEBUG", None);
    }

    if build.get_compiler().is_like_msvc() {
        build.flag("/W4").flag("/EHsc").include(duckdb_include_dir);
    } else {
        build
            .flags(["-Wall", "-Wextra", "-Wpedantic", "-Werror"])
            // We don't want compiler warnings inside duckdb headers, pass as flags
            .flag("-isystem")
            .flag(duckdb_include_dir);
    }

    build.std("c++20").cpp(true);

    if let Some(root) = duckdb_include_dir.parent().and_then(Path::parent) {
        let third_party = root.join("third_party");
        if let Ok(entries) = fs::read_dir(&third_party) {
            for entry in entries.flatten() {
                let include = entry.path().join("include");
                if include.is_dir() {
                    if build.get_compiler().is_like_msvc() {
                        build.include(include);
                    } else {
                        build.flag("-isystem").flag(include);
                    }
                }
            }
        }
    }

    build
        .include("include")
        .include("cpp/include")
        .includes(includes)
        .files(files)
        .compile(name);
    for e in files {
        println!("cargo:rerun-if-changed={e}");
    }
}

pub fn cbindgen_rust2c(crate_dir: &Path, header_name: &str) {
    let header = crate_dir.join("include").join(header_name);
    let output = cbindgen::Builder::new()
        .with_config(cbindgen::Config::from_file(crate_dir.join("cbindgen.toml")).unwrap())
        .with_crate(crate_dir)
        .with_no_includes()
        .generate();
    match output {
        Ok(bindings) => bindings.write_to_file(&header),
        Err(e) => {
            println!("cargo:error=Failed to generate cbindgen bindings for {header_name}: {e}");
            exit(1);
        }
    };

    let mut cmd = Command::new("clang-format");
    let format = cmd.arg("-i").arg("--style=file").arg(&header);
    if let Ok(status) = format.status() {
        if !status.success() {
            println!("cargo:warning=clang-format exited with status {status}");
        }
    } else {
        println!("cargo:warning=clang-format not found, skipping formatting of generated header");
    }
}
