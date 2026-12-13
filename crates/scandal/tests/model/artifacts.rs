use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use serde_json::json;

use super::Case;
use super::coverage::Counts;
use super::replay::Record;

fn directory() -> PathBuf {
    env::var_os("SCANDAL_CASE_DIR").map_or_else(
        || Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/execution-failures"),
        PathBuf::from,
    )
}

pub fn save(record: &Record, name: &str) -> PathBuf {
    let dir = directory();
    fs::create_dir_all(&dir).expect("create artifact directory");
    let path = dir.join(format!("{}-{name}.json", record.case.seed));
    fs::write(
        &path,
        serde_json::to_vec_pretty(record).expect("serialize trace"),
    )
    .expect("write case");
    path
}

pub fn preserve(r: &Record) {
    // Never overwrite a different failure from this seed, even across
    // feature jobs or generator revisions.
    let key = blake3::hash(&serde_json::to_vec(r).expect("trace")).to_hex();
    let path = save(r, &format!("original-{key}"));
    let version = |tool: &str, args: &[&str]| {
        Command::new(tool)
            .args(args)
            .output()
            .ok()
            .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_owned())
    };
    let features = [
        ("tokio", cfg!(feature = "tokio")),
        ("merge", cfg!(feature = "merge")),
        ("probe", cfg!(feature = "probe")),
        ("vortex-io", cfg!(feature = "vortex-io")),
        ("loom", cfg!(feature = "loom")),
    ]
    .into_iter()
    .filter_map(|(name, active)| active.then_some(name))
    .collect::<Vec<_>>()
    .join(",");
    let metadata = json!({
        "revision":version("git",&["rev-parse","HEAD"]),
        "compiler":version("rustc",&["-Vv"]),
        "features": features,
        "host":"single-thread virtual", "os":env::consts::OS,"arch":env::consts::ARCH,
        "toolchain":env::var("RUSTUP_TOOLCHAIN").ok(), "rustflags":env::var("RUSTFLAGS").ok(),
        "failure":r.failure,
        "tail":&r.events[r.events.len().saturating_sub(16)..],
    });
    fs::write(path.with_extension("meta.json"), metadata.to_string()).expect("write context");
    let absolute = fs::canonicalize(path).expect("saved artifact path");
    let escaped = absolute.to_string_lossy().replace(char::from(39), "'\\''");
    eprintln!(
        "SCANDAL_CASE='{escaped}' cargo +ohm test --profile ci --locked -p scandal --no-default-features --features '{features}' --test generated_execution replay_case -- --exact --nocapture"
    );
}

/// A killed job still leaves its last fully resolved input. The nested case
/// can be extracted for semantic replay before an event trace is available.
pub fn checkpoint(counts: &Counts, pending: Option<(&Case, &str)>) {
    let Some(dir) = env::var_os("SCANDAL_CASE_DIR").map(PathBuf::from) else {
        return;
    };
    fs::create_dir_all(&dir).expect("artifact directory");
    let next = dir.join("progress.tmp");
    let current = json!({"completed": counts, "pending": pending.map(|(case, variant)| json!({"variant":variant, "input":case}))});
    fs::write(&next, current.to_string()).expect("save campaign progress");
    fs::rename(next, dir.join("progress.json")).expect("publish campaign progress");
}
