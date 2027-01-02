"""Build the Linux comparison binaries. Pass optional readers by name."""
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

os.chdir(Path(__file__).resolve().parents[1])
target = Path(os.environ.get("CARGO_TARGET_DIR", "target")).resolve()
rev = "f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f"


def prepare():
    # Upstream generates headers in its source tree. Leave Cargo's checkout alone.
    home = Path(os.environ.get("CARGO_HOME", Path.home() / ".cargo"))
    for source in (home / "git/checkouts").glob(f"vortex-*/{rev[:7]}*"):
        if subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip() == rev:
            break
    else:
        sys.exit(f"Missing Vortex checkout at {rev}. Run cargo fetch first.")
    dest = Path("target/upstream") / rev
    shutil.copytree(source / "vortex-duckdb", dest / "vortex-duckdb", dirs_exist_ok=True, symlinks=True)
    manifest = (source / "Cargo.toml").read_text()
    inherited = manifest[manifest.index("[workspace.package]"):manifest.index("[profile.release]")]
    inherited = re.sub(r'path = "[^"]+"', f'git = "https://github.com/vortex-data/vortex", rev = "{rev}"', inherited)
    (dest / "Cargo.toml").write_text('[workspace]\nmembers = ["vortex-duckdb"]\nresolver = "3"\n' + inherited)


def build(*args):
    command = ["cargo", "build", "--release", "--locked", "--target-dir", target, *args]
    # The upstream example handles an explicit library path in its own build.rs.
    if args[-1] == "duckdb_native_suites" and "DUCKDB_SOURCE_DIR" in os.environ:
        lib = os.environ["DUCKDB_LIB_DIR"]
        command[1] = "rustc"
        command.extend(["--", "-L", f"native={lib}", "-l", "dylib=duckdb", "-C", f"link-arg=-Wl,-rpath,{lib}"])
    subprocess.run(command, check=True)


if __name__ == "__main__":
    # Apply the same release settings across the independent Cargo workspaces.
    os.environ.setdefault("CARGO_PROFILE_RELEASE_LTO", "off")
    os.environ.setdefault("CARGO_PROFILE_RELEASE_CODEGEN_UNITS", "16")
    build("-p", "scandal-datafusion", "--example", "compare")
    build("--manifest-path", "crates/scandal-duckdb/Cargo.toml", "--example", "duckdb_native_suites")
    for reader in sys.argv[1:]:
        if reader == "upstream":
            prepare()
            os.environ["VORTEX_VERSION"] = rev
            build("--manifest-path", "benchmarks/upstream/Cargo.toml",
                  "--features", "upstream", "--example", "vortex_native_suites")
        elif reader in ("iceberg", "lance"):
            build("--manifest-path", f"benchmarks/{reader}/Cargo.toml", "--example", f"{reader}_native")
        else:
            sys.exit(f"Unknown reader {reader}")
