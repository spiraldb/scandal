# Dispatch Log — `teamwork_preview_sub_orch_m0a`

## 2026-12-04T04:05:10Z — From Parent `65837a6f95cb2e725c2356fc6845a94a`
You are the Sub-Orchestrator for Sub-Milestone M0a (Features F1–F2: Repo, Tooling, Workspace & Core Plan IR) of `vortex-scandal`, running a single-cycle Explorer -> Worker -> Parallel Verification Wave -> Gate loop under M0 Sub-Orchestrator (`65837a6f95cb2e725c2356fc6845a94a`).

Scope:
- **a. Explore**: 3 parallel explorers (1 `teamwork_preview_spec_miner` + 2 `teamwork_preview_explorer`s) inspecting Vortex `abf3b3aaf` exports/features + `codspeed-divan-compat` vs `divan`, workspace/CI/lint/rustfmt/cargo details, and `crates/scandal/src/lib.rs` + `plan/` (`mod.rs`, `traits.rs`, `zoned.rs`, `dict.rs`) + minimal forward stubs + `crates/scandal-bench` skeleton.
- **b. Implement**: 1 `teamwork_preview_worker` switching unborn `main` -> `develop`, creating workspace manifests/configs/docs/CI, pinning Vortex `abf3b3aaf` (`default-features=false`, `CARGO_NET_GIT_FETCH_WITH_CLI=true`), implementing `crates/scandal` (`lib.rs`, `plan/`, forward stubs) and `crates/scandal-bench` skeleton, verifying `cargo check` across `--all-features`, `--no-default-features`, `--features vortex,parquet`, and `cargo fmt --all -- --check` (skipping local `cargo clippy`).
- **Parallel Verification Wave (`c`, `d`, `e`)**: 2 independent `teamwork_preview_reviewer`s (ONLY 1 runs full `--all-features` workspace check + `fmt --check`), 2 `teamwork_preview_challenger`s with isolated temp probes in `TMPDIR`, 1 NON-SKIPPABLE `teamwork_preview_auditor` labeled `"intermediate milestone audit"` with exact sub-scope paths.
- **f. Gate & Push**: Commit `-s` on `develop`, `git push -u origin develop`, verify clean git status and 0 `.agents/teamwork/` inside repo, write Hard `handoff.md`, notify `65837a6f95cb2e725c2356fc6845a94a`.
