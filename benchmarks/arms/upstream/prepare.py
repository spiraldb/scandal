"""Upstream's build.rs generates headers in its source tree. Keep the checkout read-only."""
from pathlib import Path
import re
import shutil
import subprocess

rev = "f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f"
source = Path.home() / ".cargo/git/checkouts/vortex-0eff073da78b9952" / rev[:7]
assert subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=source, text=True).strip() == rev
dest = Path("target/arms") / rev
if not (dest / "Cargo.toml").exists():
    shutil.copytree(source / "vortex-duckdb", dest / "vortex-duckdb", dirs_exist_ok=True, symlinks=True)
    manifest = (source / "Cargo.toml").read_text()
    inherited = manifest[manifest.index("[workspace.package]"):manifest.index("[profile.release]")]
    inherited = re.sub(r'path = "[^"]+"', f'git = "https://github.com/vortex-data/vortex", rev = "{rev}"', inherited)
    (dest / "Cargo.toml").write_text('[workspace]\nmembers = ["vortex-duckdb"]\nresolver = "3"\n' + inherited)
