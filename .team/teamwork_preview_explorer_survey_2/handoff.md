# Survey Agent 2 Handoff — Environment, Git & Vortex Baseline (`abf3b3aaf`, PR `#12594`, PR `#12625`)

**Summary**: Verified `/home/antigravity/gatesn/scandal` (unborn `main`, no `develop` locally or remotely), VM toolchain/hardware (`rustc 1.100.0`, `CARGO_HOME=/opt/cargo` unpopulated, `2` vCPUs / `7.8 GiB` RAM, `valgrind-3.22.0`, no `nextest`/`samply`/`toxiproxy`/`mold`/`nightly` `rustfmt`), pinned `vortex-data/vortex` `abf3b3aaf7e5978f3d8700039669816aadf6632a` dependency graph (`arrow-*`/`parquet` `60.x`, `object_store` `0.14.2`, folded `vortex-dtype`/`vortex-scalar`), and the exact APIs/gaps in open PRs `#12594` and `#12625` that `scandal` must own and adapt around.

---

## 1. Observation

### 1.1 Repository & Git State (`/home/antigravity/gatesn/scandal`)
- `git status` -> `On branch main` / `No commits yet` / `nothing to commit`.
- `git branch -a`, `git ls-remote origin`, `gh api repos/gatesn/scandal/branches` -> empty (`[]`), no commits or branches exist locally or on `origin`.
- `gh repo view gatesn/scandal --json name,isPrivate,defaultBranchRef,url` -> `{"defaultBranchRef":{"name":""},"isPrivate":true,"name":"scandal","url":"https://github.com/gatesn/scandal"}`.
- `git remote -v` -> `origin https://github.com/gatesn/scandal.git` (fetch/push).
- `.git/HEAD` -> `ref: refs/heads/main`; `.git/refs/heads` empty; `.git/refs/remotes` absent; `.git/config` has `branch.main.remote=origin` and `branch.main.merge=refs/heads/main`. **`develop` does not exist locally or on `origin`**.
- `git config --list --show-origin`:
  - `/etc/gitconfig` sets `user.name=Antigravity`, `user.email=noreply@github.com`, `credential.https://github.com.helper=/usr/local/libexec/antigravity-devbox/git-credential-github-token`.
  - `/home/antigravity/.gitconfig` overrides with `user.name=Nicholas Gates`, `user.email=1928052+gatesn@users.noreply.github.com`, resets `credential.https://github.com.helper=` and sets `credential.https://github.com.helper=!'/opt/antigravity/plugins/github/skills/github/scripts/gh' auth git-credential`.

### 1.2 Toolchain, Installed Tools, Hardware & Cargo Cache
- **Rust toolchain (`rustup show` / `--version`)**:
  - `rustc 1.100.0 (0ef1bc386 2026-11-09)`
  - `cargo 1.100.0 (3acc79c0c 2026-11-05)`
  - `rustfmt 1.11.0-stable (0ef1bc3860 2026-11-09)`
  - `clippy 0.1.100 (0ef1bc3860 2026-11-09)`
  - `RUSTUP_HOME=/opt/rustup`, `CARGO_HOME=/opt/cargo`. Only `stable-x86_64-unknown-linux-gnu` is installed (no nightly toolchain).
- **Empirical `rustfmt` test against `vortex/rustfmt.toml`**:
  - Running `rustfmt --config-path vortex_rustfmt.toml` (both with and without `RUSTC_BOOTSTRAP=1`) prints 8 warnings (`Warning: can't set ... unstable features are only available in nightly channel` for `normalize_comments`, `format_macro_matchers`, `format_macro_bodies`, `imports_granularity`, `group_imports`, `format_generated_files`, `condense_wildcard_suffixes`, `unstable_features`) and leaves `use crate::z; use anyhow::Result; use anyhow::{Context, bail}; use std::sync::Arc;` unsorted across groups / unsplit (sorted alphabetically only).
  - Vortex `.github/workflows/ci.yml:27, 291` runs `cargo +nightly-2026-11-13 fmt --all --check`.
- **Installed vs Missing Tools**:
  - **Installed**: `/usr/bin/valgrind` (`valgrind-3.22.0`), `/usr/bin/cg_annotate`, `cc`/`gcc`/`g++` (`13.3.0`), `clang`/`clang++` (`18.1.3`), GNU `ld` (`2.42`), `cmake` (`3.28.3`), `ninja` (`1.11.1`), `make` (`4.3`), `pkg-config` (`1.8.1`), `python3` (`3.12.16`), `go` (`go1.24.3 linux/amd64`), `gdb`, `objdump`, `curl`, `wget`, `jq`, `gh` (authenticated as `gatesn`, HTTPS, `index.crates.io` returns `HTTP/2 200`).
  - **NOT installed**: `cargo-nextest`, `samply` / `cargo-samply`, `toxiproxy` / `toxiproxy-server` / `toxiproxy-cli`, `perf`, `lld`, `mold`, `protoc`, `flatc`.
- **Hardware / Kernel**: `Linux devbox 6.18.65 #1-NixOS ... x86_64`, `nproc = 2`, RAM `7.8Gi` (`7.2Gi` available) + `8.0Gi` swap, disk `/` `98G` (`85G` free), `/proc/sys/kernel/perf_event_paranoid = 2`.
- **Cargo cache**: `/home/antigravity/.cargo` does not exist. `/opt/cargo` contains only `bin/` (rustup symlinks) and `env` — **no `registry/cache`, `git/db`, or `git/checkouts` exist yet**.

### 1.3 `vortex-data/vortex` Baseline at `abf3b3aaf7e5978f3d8700039669816aadf6632a`
- Commit `abf3b3aaf7e5978f3d8700039669816aadf6632a` (`2026-12-03T22:24:01Z`, `"Leave the target file untouched when the edition rejects a Python write (#12698)"`).
- Root `Cargo.toml` (`[workspace.package]` & `[workspace]`): `edition = "2024"`, `rust-version = "1.95"`, `resolver = "3"`, `license = "Apache-2.0"`. `rust-toolchain.toml` specifies `channel = "1.100.0"`. `.cargo/config.toml` sets `-C force-frame-pointers=yes` on unix (CI `.github/workflows/ci.yml:30-31` adds `-fuse-ld=mold`, which is NOT installed here).
- **Exact Workspace Dependency Versions (`Cargo.toml` -> `Cargo.lock`)**:
  - Arrow/Parquet: `arrow-array`, `arrow-buffer`, `arrow-cast`, `arrow-data`, `arrow-ipc`, `arrow-ord`, `arrow-row`, `arrow-schema`, `arrow-select`, `parquet`, `parquet-variant`, `parquet-variant-compute` = `"60.1.0"` (`60.2.0` in `Cargo.lock`; `58.4.2` also present transitively via DataFusion/Iceberg). `vortex` does not use the monolithic `arrow` crate.
    - Note on crates.io native benchmark opponents: `orc-rust 0.9.0` depends on `arrow ^59.0`, `arrow-ipc ^58.0`; `iceberg 0.11.0` depends on `arrow-* ^58.4` and `parquet ^58.4`.
  - Storage/Async: `object_store = { version = "0.14.2", default-features = false }` (`0.14.2` in lock), `futures = { version = "0.3.31", default-features = false }` (`0.3.34`), `tokio = { version = "1.52" }` (`1.54.1`), `bytes = "1.11.1"` (`1.12.2`).
  - Sync/Atomics/Concurrency: `parking_lot = { version = "0.12.3", features = ["nightly"] }` (`0.12.5` in lock; `0.13.0` transitive). Verified `parking_lot-0.12.5.crate` + crates.io metadata for `parking_lot_core 0.9.12` and `lock_api 0.4.14`: `nightly` is an empty/no-op feature in `0.12.5` (zero `#[cfg(feature = "nightly")]` blocks in `parking_lot-0.12.5`), though `scandal` itself should omit `nightly`. `arc-swap = "1.9"`. `loom` is NOT in `vortex/Cargo.toml` (only `0.7.3` in `Cargo.lock`, matching crates.io newest `0.7.3`).
  - Data Structures/Hashing/Serialization: `roaring = "0.11.4"` (`0.11.5`), `flatbuffers = "25.2.10"` (`25.12.19`), `smallvec = "1.15.2"` (`1.16.6`), `bitvec = "1.0.1"`, `bit-vec = "0.10.1"`, `memchr = "2.8.1"`, `hashbrown = "0.17.1"` (`0.17.2`), `rustc-hash = "2.1.1"` (`2.1.3`), `ahash` is NOT in `vortex/Cargo.toml` (`0.8.12` transitive in lock; crates.io newest `0.8.15`). `vortex-utils::aliases::hash_map::HashMap` aliases `hashbrown::HashMap<K, V, hashbrown::DefaultHashBuilder>`.
  - Codecs/Compression/Benches: `fastlanes = { version = "0.8.3", features = ["runtime"] }`, `alp = "0.0.6"`, `fsst-rs = "0.7.0"`, `onpair = "0.4.1"`, `zstd = { version = "0.14.3", default-features = false, features = ["zdict_builder"] }`, `divan = { package = "codspeed-divan-compat", version = "6.0.0" }` (`6.1.0` in lock; upstream `divan` on crates.io is `0.1.21`), `rstest = "0.26.1"`, `tempfile = "3"`, `thiserror = "2.0.3"`, `tracing = { version = "0.1.41", default-features = false }`.
- **Exact `vortex-*` Crates, Paths & Features at `abf3b3aaf`**:
  - **`vortex-dtype` and `vortex-scalar` DO NOT EXIST as standalone crates**; both live inside `vortex-array` (`vortex_array::dtype`, `vortex_array::scalar`).
  - In `vortex/Cargo.toml` `[workspace.dependencies]`, all published `vortex-*` crates specify `default-features = false`. Key crates:
    - `vortex-file` (`./vortex-file`): `default = ["wasm-bindgen"]`; features: `object_store` (enables `vortex-io/object_store` + `tokio`), `tokio`, `wasm-bindgen`, `zstd`, `tensor`.
    - `vortex-layout` (`./vortex-layout`): `default = ["wasm-bindgen"]`; features: `_test-harness`, `tokio`, `wasm-bindgen`.
    - `vortex-io` (`./vortex-io`): no default features; features: `object_store`, `tokio`, `wasm-bindgen`. At `abf3b3aaf`, `vortex-io::request` contains ONLY `IoRequestId`, `IoTarget { segment: SegmentId }`, `IoIntent`, `IoRequest`, `IoBatch`, `IoOwnerId`, `Completion`, `IoSource`, `IoService`, `IoConsumer`, `IoSlot`; `CoalesceConfig` lives in `vortex-io/src/read_at.rs`.
    - `vortex-array` (`./vortex-array`): no default features; features: `arbitrary`, `canonical_counter`, `table-display`, `_test-harness`, `_test-harness-hegel`, `serde`, `unstable_row_fns`. `ArrayRef::addr()` exists at `vortex-array/src/array/erased.rs:139`; `WeakArrayRef` / `downgrade()` / `has_weak_refs()` / `CanonicalSlots` do NOT exist.
    - `vortex-expr` (`./vortex-expr`): no default features; features: `arbitrary`.
    - `vortex-mask` (`./vortex-mask`): no default features; features: `serde`.
    - `vortex-error` (`./vortex-error`): no default features; features: `flatbuffers`, optional `object_store`, `tokio`.
    - `vortex-buffer` (`./vortex-buffer`): no default features; features: `arrow`, `memmap2`, `serde`, `warn-copy`.
    - `vortex-scan` (`./vortex-scan`): no default features; uses `arrays::shared::Shared` for `Dict` value sharing (`vortex-layout/src/layouts/dict/mod.rs:123-128`).
    - `vortex-utils` (`./vortex-utils`): no default features; features: `dyn-traits`, optional `dashmap`.
    - Also present: `vortex-compute`, `vortex-session`, `vortex-edition`, `vortex-metrics`, `vortex-arrow`, `vortex-functions`, `vortex-btrblocks`, `vortex-compressor`, `vortex-cloud`, `vortex-index`, `vortex-table`, `vortex-ipc`, `vortex` (`./vortex`, `default = ["files", "parquet-variant", "wasm-bindgen", "zstd"]`), and `./encodings/*`.

### 1.4 Open Vortex PRs `#12594` and `#12625`
- **PR `#12594` (`ngates/io-scheduler`, OPEN, head `d4ff3b6bf2e436f96b713f6d0e18dafc5a9727f0`, base `11bd6041132e3237cc08c4ff72b9c3f4d1a52da6`, 56 files)**:
  - **New/Modified Files**: Adds `vortex-io/src/request/{coalesce.rs, object.rs, scheduler.rs}`, `vortex-io/src/runtime/io_stream.rs`, `vortex-io/src/segments/read_at.rs`, `vortex-io/src/open.rs`; rewrites `vortex-io/src/request/mod.rs`, `vortex-io/src/segments/{file.rs, slot.rs}`, `vortex-io/src/session.rs`, `vortex-scan/src/execution/{io.rs, mod.rs, retain.rs, driver.rs, cache.rs}`; deletes `vortex-io/src/segments/read/{driver.rs, mod.rs, request.rs}`.
  - **Key Types & Methods**:
    - `request/object.rs`: `ObjectId(pub u32)`, `ObjectIdentity { location: Arc<str>, version: Option<Arc<str>>, scope: Arc<[u8]> }` (`unique(kind)`), `ObjectSpec { identity, open: Option<Arc<dyn Openable>>, concurrency, coalesce: Option<CoalesceConfig>, len: Option<u64> }` (`ObjectSpec::read_at`).
    - `request/mod.rs`: `ByteRead::{Range { offset, len, alignment }, Suffix { len }}` (`Eq`/`Hash` ignore `alignment`), `ReadTarget { object, read }`, `IoIntent::{Fetch, Prefetch, Announce}`, `IoRequest { intent, request: IoRequestId, read: ByteRead }`, `ReadResult { bytes: BufferHandle, object_len: Option<u64> }`, `Completion`.
    - `request/coalesce.rs`: `coalesce` / `coalesce_into` iteratively grows both ways over offset-sorted `wanted` within `config.distance`, aligning start down (`align_down(start, max_alignment)`), bounded by `config.max_size`, skipping too-large neighbors without stopping.
    - `request/scheduler.rs`: `PhysicalReadId(pub u64)` packing `(object << 32) | read`; `PhysicalRead { id, identity, open, read }`; `IoScheduler` (`register`, `registration`, `unregister`, `scope`, `session`, `take_reads(&self, max, out)`, `complete(&self, id, result)`, `flush(&self, &mut IoSession)`) using `registry: RwLock<Registry>`, `formable: Mutex<VecDeque<Arc<ObjectShard>>>` + `formable_len: AtomicUsize`, per-object `ObjectShard { id, spec, demand: Mutex<Demand> }`.
    - `IoScope` (`Drop` -> `scheduler.drop_scope` over `touched: Mutex<HashSet<ObjectId>>`) and `IoSession` (swap-buffer staging `submits`/`flushing`, `releases`/`releasing`, `arrived`, `spare_pending`, `local` for immediate `Held` completions; `submit`, `withdraw`, `flush`, `poll_completions`, `release`, `bytes_held`).
    - **Verified Gaps to Harden in `scandal::io`**:
      1. `Demand::seeds: BTreeMap<u64, ByteRead>` keys strictly by registration `seq` (`u64`), treating `Prefetch` identically to `Fetch` (`scheduler.rs:416-419, 752, 919-926`) and having no `Pioneer` priority.
      2. `member_bytes` (`scheduler.rs:966-969`) cuts `host.slice_unaligned(start..end)` (or `read.bytes.slice(start..end)`) from the coalesced `ByteBuffer`, and `EntryState::Held(delivered)` (`scheduler.rs:199, 674, 891-893`) retains that slice whenever `!entry.interests.is_empty()` (`Announce`/`Prefetch`) — pinning the entire coalesced buffer backing!
      3. `IoScheduler` has no global byte budget / `SegmentBudget` integration (only per-object `spec.concurrency` and per-session `bytes_held` accounting).
      4. `IoStream` / `ReadDispatcher` (`runtime/io_stream.rs`) still spawns one async task per `PhysicalRead` (which `scandal`'s host/sans-IO loop avoids).
- **PR `#12625` (`ngates/scan-canonical-slots`, OPEN, head `86391ab7513dc2118c8f14c6bee5a5cb34864af7`, base `fdb9507c04e2939724aa39c298653a8ea3fd3b49`, 18 files)**:
  - **Key Changes**:
    - Adds `vortex-array/src/executor/canonical_slots.rs`: `CanonicalSlots(Arc<Mutex<Entries>>)` holding `HashMap<usize, Entry { array: WeakArrayRef, canonical: Option<ArrayRef> }>` keyed by `array.addr()`, lazily pruning dead weak refs at `entries.len() >= prune_at.max(MIN_PRUNE_LEN)` (`MIN_PRUNE_LEN = 64`), with `register(&self, &ArrayRef)`, `is_registered`, `get`, `slot`, `fill`.
    - Adds `WeakArrayRef`, `ArrayRef::has_weak_refs()`, `ArrayRef::downgrade()` in `vortex-array/src/array/erased.rs`.
    - Hooks `canonical_slots: Option<CanonicalSlots>` into `ExecutionCtx` (`with_canonical_slots`, `canonical_slots`) and `ArrayRef::execute_until_done` in `vortex-array/src/executor/mod.rs`: checks `slots.slot(&current_array)` **after** Step 2a parent kernels (`stack_execute_parent`) and **before** Step 2b child kernels (`try_execute_parent`); substitutes `Slot::Filled(canonical)` if already decoded, or records `fills_slot_of` on `Slot::Empty` and fills on `done_canonical && current_builder.is_none()`.
    - Removes `Shared` array wrapping in `vortex-scan` (`Share`, `TakeSource`, `ValueCache`); `TakeSource` keeps `(values.dtype().is_utf8() || values.dtype().is_binary()) && values.len() >= 1024 && codes.len().saturating_mul(16) < values.len()` on bare encoded `values` and canonicalizes `values` once on dense takes via `cx.exec()`.
  - **Critical Difference vs `abf3b3aaf`**: At `abf3b3aaf`, `vortex-array` has NO `CanonicalSlots`, NO `ExecutionCtx::with_canonical_slots`, and NO `ArrayRef::downgrade()`/`has_weak_refs()`.

---

## 2. Logic Chain

1. **Git Branch Initialization (`gatesn/scandal`)**: Because `Observation 1.1` shows unborn `HEAD -> refs/heads/main`, `.git/config` tracking `main`, and zero branches on `origin`, Phase 0 initialization cannot simply `git checkout develop`; it must explicitly switch the unborn branch (`git checkout -b develop` and unset/ignore `branch.main.*`), commit with `-s`, and `git push -u origin develop` (so GitHub also sets `develop` as the default/initial branch).
2. **`rustfmt.toml` & `clippy` Config Adjustments**: Because `Observation 1.2` proves `rustfmt 1.11.0-stable` warns on and ignores `vortex`'s nightly `rustfmt.toml` options (contrary to `ORIGINAL_REQUEST.md:26`), copying `vortex/rustfmt.toml` verbatim would emit 8 warnings per run and fail to enforce `group_imports`/`imports_granularity`. `scandal/rustfmt.toml` should use stable 2024 options (`style_edition = "2024"`, `use_field_init_shorthand = true`). Similarly, because `lld`/`mold` are absent (`Observation 1.2`), `scandal/.cargo/config.toml` must NOT pass `-fuse-ld=mold` or `-fuse-ld=lld` (keep only `-C force-frame-pointers=yes` for profiling if desired).
3. **Tooling & Resource Constraints**: Because `Observation 1.2` confirms `nextest`, `samply`, `toxiproxy`, and `perf` (`perf_event_paranoid = 2`) are missing and `nproc = 2` / `RAM = 7.8 GiB` with empty `/opt/cargo`: (a) run tests with `cargo test`, (b) use `valgrind --tool=cachegrind` + `cg_annotate` (already installed) for instruction/cache/branch profiling, (c) keep `ThrottledObjectStore` + in-process Rust TCP/HTTP fault proxy as primary S3/network harnesses unless `toxiproxy` is built via `go` (`1.24.3`), and (d) avoid `--all-targets`/heavy LTO during rapid iteration on 2 vCPUs and set `CARGO_NET_GIT_FETCH_WITH_CLI=true` on initial fetch into `/opt/cargo`.
4. **Dependency Alignment with `abf3b3aaf`**: Because `Observation 1.3` shows `vortex` uses `edition = "2024"`, `arrow-*` & `parquet` `"60.1.0"` (`60.2.0` lock), `object_store = "0.14.2"`, `futures = "0.3.31"`, `tokio = "1.52"`, `roaring = "0.11.4"`, `flatbuffers = "25.2.10"`, `bytes = "1.11.1"`, `rustc-hash = "2.1.1"`, `hashbrown = "0.17.1"`, `parking_lot = "0.12.5"` (`nightly` is a no-op in `0.12.5`, omit in `scandal`), and folds `dtype`/`scalar` into `vortex-array`, `scandal` must depend on `vortex_array::{dtype, scalar}` (never `vortex-dtype`/`vortex-scalar`), match `arrow-*`/`parquet` `60.x` and `object_store` `0.14.2`, use `default-features = false` on `vortex-file`/`vortex-layout` to avoid `wasm-bindgen`, and anticipate an Arrow `58`/`59` vs `60` boundary when benchmarking `orc-rust 0.9.0` or `iceberg 0.11.0` in Phase 2. Note also `divan`: `vortex` uses `codspeed-divan-compat` `"6.0.0"`, while standalone `scandal` can choose either upstream `divan = "0.1.21"` or `codspeed-divan-compat = "6.1.0"`.
5. **Adapting PR `#12594` and PR `#12625` onto `abf3b3aaf`**:
   - Because `Observation 1.4` shows PR `#12594` is unmerged (`vortex-io @ abf3b3aaf` lacks `IoScheduler`, `ByteRead`, `ObjectSpec`, `IoSession`, `IoScope`), `scandal::io` must own the entire `ByteRead` / `ObjectSpec` / `IoScheduler` / `IoSession` / `IoScope` / `coalesce` implementation (never importing from `vortex_io::request`, only reusing `vortex_io::CoalesceConfig` if helpful or defining its own), hardening `Demand::seeds` with `(Priority::{Pioneer, Demand, Prefetch}, seq)` and `member_bytes` / `EntryState::Held` with Detach-on-Retain (`slice.len() * 4 < backing.capacity()`).
   - Because `Observation 1.4` shows PR `#12625` is unmerged and hooks directly inside `vortex-array/src/executor/mod.rs` (`ExecutionCtx::canonical_slots`, `ArrayRef::downgrade()`), `scandal` cannot pass `CanonicalSlots` into `vortex_array::ExecutionCtx` against pinned `abf3b3aaf`. Instead, `scandal`'s `Dict` / `MorselRunner` layer must own `CanonicalSlots` (keyed by `ShareId` / `ArrayRef::addr()` + explicit cache lifetime, since `ArrayRef::downgrade()` is `pub(crate)` only in `#12625`), evaluate compressed-domain scalar functions directly against bare `values` (so `LIKE` over `FSST`/`OnPair` still hits `execute_parent` kernels!), and lazily populate/reuse the cached canonical `values` array in `CanonicalSlots` for dense `DictArray` takes, fallback evaluations, and Arrow/host export.

---

## 3. Caveats

- **No live `cargo fetch` / `cargo check` executed yet**: Per survey constraints, `/home/antigravity/gatesn/scandal` was kept completely untouched, so transitive Cargo resolution of `scandal` + `vortex-file @ abf3b3aaf` has not yet been compiled in `/opt/cargo`.
- **`parking_lot 0.13.0` tarball**: Only `parking_lot 0.12.5` source was unpacked; for `0.13.0` (transitive in `Cargo.lock`), crates.io API confirmed `parking_lot_core 0.10.0` has `"nightly": []` and `lock_api 0.5.0` has no `nightly` feature.
- **`vortex-file/src/v2` vs `scandal` Format Lowering**: Inspected `vortex-file` manifests, `lib.rs`, `file.rs`, `open.rs` (`#12594`), and `footer/mod.rs` listing, but did not inspect internal FlatBuffer schema details inside `vortex-file/src/footer/deserializer.rs` or `vortex-layout/src/layouts/*` (covered by Survey Agent 1/3).

---

## 4. Conclusion

1. **Initialize `gatesn/scandal` explicitly onto `develop`**: switch unborn `HEAD` to `develop`, remove `branch.main.*` config entries, commit with DCO `-s` (`Nicholas Gates <1928052+gatesn@users.noreply.github.com>`), and push `develop` to `origin`.
2. **Author Phase 0 manifests cleanly for this VM**:
   - `Edition 2024`, `rust-version = "1.95"`, `resolver = "3"`.
   - Stable `rustfmt.toml` (`style_edition = "2024"`, `use_field_init_shorthand = true` — omit nightly `group_imports`/`imports_granularity`/`normalize_comments`).
   - Do not use `-fuse-ld=mold`/`lld`; use `valgrind --tool=cachegrind` + `cg_annotate` for profiling; use `cargo test` (`nextest` absent).
   - Pin `vortex-*` crates at `git = "https://github.com/vortex-data/vortex", rev = "abf3b3aaf7e5978f3d8700039669816aadf6632a"` with `default-features = false` (enabling `tokio`, `object_store`, `zstd` as needed), use `vortex_array::{dtype, scalar}` (not `vortex-dtype`/`vortex-scalar`), align `arrow-*`/`parquet` at `60.2.0` (`"60.1"` / `"60.2"`), `object_store` `"0.14.2"`, `futures` `"0.3.31"`, `tokio` `"1.52"`, `roaring` `"0.11.4"`, `flatbuffers` `"25.2.10"`, `bytes` `"1.11.1"`, `parking_lot` `"0.12.5"` (NO `nightly`), `loom` `"0.7.3"`, `divan` (`"0.1.21"` or `codspeed-divan-compat` `"6.1.0"`), `rustc-hash` `"2.1.1"`, `hashbrown` `"0.17.1"`, `ahash` `"0.8.15"`.
3. **Own hardened `scandal::io` and `scandal` `CanonicalSlots` without expecting PR `#12594` / `#12625` symbols in `vortex-*`**:
   - Build full `IoScheduler` + `ByteRead` + `ObjectSpec` + `IoSession` + `IoScope` + `coalesce` inside `scandal::io`, adding `(Priority::{Pioneer, Demand, Prefetch}, seq)` seed ordering, Detach-on-Retain on `member_bytes` / `EntryState::Held`, and `SegmentBudget` integration.
   - Build `CanonicalSlots` inside `scandal` (keyed by `ShareId` / `ArrayRef::addr()`) applied at `scandal`'s `Plan::Dict` eval/take/export boundary rather than via `vortex_array::ExecutionCtx::with_canonical_slots` (which does not exist at `abf3b3aaf`).

---

## 5. Verification Method

Run these read-only checks to independently verify every observation:
1. **Git & remote state**:
   ```bash
   git -C /home/antigravity/gatesn/scandal status
   git -C /home/antigravity/gatesn/scandal config --list --show-origin
   git -C /home/antigravity/gatesn/scandal ls-remote origin
   gh api repos/gatesn/scandal/branches
   ```
2. **Toolchain, `rustfmt` behavior & `/opt/cargo`**:
   ```bash
   rustc --version && cargo --version && rustfmt --version && cargo clippy --version
   valgrind --version && which cg_annotate cargo-nextest samply toxiproxy-server perf mold lld || true
   ls -la /opt/cargo && nproc && free -h && df -h /
   ```
   (Invalidation condition: if a nightly toolchain or `nextest`/`samply`/`toxiproxy` is installed later, update tooling assumptions.)
3. **Pinned `vortex-data/vortex` baseline & PRs**:
   ```bash
   gh api "repos/vortex-data/vortex/contents/Cargo.toml?ref=abf3b3aaf7e5978f3d8700039669816aadf6632a" --jq .content | base64 -d | sed -n '85,365p'
   gh pr view 12594 -R vortex-data/vortex --json state,headRefOid,files
   gh pr view 12625 -R vortex-data/vortex --json state,headRefOid,files
   ```
   (Invalidation condition: if the team bumps `rev` past `abf3b3aaf` or merges PR `#12594`/`#12625` and re-pins, re-verify `Cargo.toml` versions and whether `CanonicalSlots` / `IoScheduler` landed upstream.)
