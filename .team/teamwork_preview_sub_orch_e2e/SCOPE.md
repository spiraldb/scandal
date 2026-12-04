# SCOPE — E2E Testing Track (`vortex-scandal`)

## 1. Architecture & Testing Philosophy
- **Opaque-Box, Requirement-Driven Verification**: All E2E tests treat `scandal` through its public driver/crate/CLI/benchmark/HTTP-proxy contracts (`Scan`, `Splitter`, `SemiJoin`, `Merge`, `enum Plan` + 6 plug-in traits, Arrow `RecordBatch` / Vortex `ArrayRef` emission, Cargo workspace manifest/feature flags, `SimObjectStore`, `ThrottledObjectStore`, `scripts/toxiproxy.sh`) rather than private internals.
- **Independent Reference Oracles**: Never assert against tautological self-mocks. Compare against:
  1. Single-threaded brute-force / scalar Rust reference evaluators (over synthetic & skewed `0%..100%` inputs).
  2. Independent native readers (`parquet-rs`, `vortex-file` V1/V2, `arrow-*` compute/record-batch semantics, and Phase 2 `orc-rust`/`iceberg-rust`).
  3. Virtual-clock deterministic telemetry (`SimObjectStore` exact GET count, byte amplification, RTTs) & RSS / peak `SegmentBudget` counters.
  4. Cargo workspace / `rustfmt --check` / symbol-surface checks (verifying zero naked `pub fn`s in `lib.rs`, zero VTables, explicit enums, stable `rustfmt`).
- **Progressive Testability Across `M0`–`M5`**:
  - Tests are staged behind milestone/crate gates (`#[cfg(feature = "...")]` or dedicated integration test binaries) so E2E verification compiles and validates each landed milestone (`M0` -> `M1` -> `M2` -> `M3` -> `M4` -> `M5`) incrementally as `feat/e2e-suite` rebases/merges onto `develop`.
- **Efficiency Rules (User Directive)**:
  - NO local `cargo clippy` runs.
  - NO trivial getter/setter/boilerplate unit tests.
  - High-signal, table-driven / parameterized Rust tests in `crates/scandal/tests/` and `crates/scandal-bench/tests/`, deterministic seeded generators, fast Tier-0/1 iteration (`1–15s`).

## 2. Feature & Requirement Mapping (`F1`–`F18`, `R1`–`R20`, `S0`–`S9`)

| Feature ID | Milestone Gate | Primary Verification Channel | Tier 1 (>=5) | Tier 2 (>=5) | Tier 3 Pairwise | Tier 4 Scenarios |
|---|---|---|---|---|---|---|
| **F1** Workspace, Tooling, `develop` & Public Surface | `M0a` | Cargo metadata / `rustfmt --check` / API surface compile tests | 5+ | 5+ | `F1+F2`, `F1+F13/F14` | W1, W8 |
| **F2** Concrete `enum Plan` & 6 Plug-In Traits IR | `M0a` | Public IR integration tests (6 traits, `Zoned`/`Dict`/`Sparse`) | 5+ | 5+ | `F2+F5`, `F2+F9` | W1, W5, W7 |
| **F3** Pure Sync Selection & Ordering Kernels | `M0b` | Differential prop tests (`RowSet`, `Evidence`, `Cursor`, `Coalescer`) | 5+ | 5+ | `F3+F8`, `F3+F11` | W2, W4, W8 |
| **F4** Pure Sync Sorted & Merge Kernels | `M0b` | Differential prop tests (`ZoneGallop`, `CompressedProbe`, `KeyRuns`, `LoserTree`) | 5+ | 5+ | `F4+F12`, `F4+F11` | W9 |
| **F5** Query Compilation & Symbolic Stat Pruning | `M0b` | Public compiler tests (`falsify`/`satisfy`/`eval`, Float `±0.0`, `ExactConstant`, `Dict` pushdown) | 5+ | 5+ | `F5+F14`, `F5+F9` | W1, W2, W6 |
| **F6** Hardened Sans-IO `IoScheduler`, `IoSession`, `IoScope`, `ReadBatch` | `M1` | `SimObjectStore` + `IoScheduler` E2E tests (Detach-on-Retain, Pioneer priority, $O(1)$ `ReadBatch`) | 5+ | 5+ | `F6+F7`, `F6+F15` | W4, W6, W8 |
| **F7** Relaxed Segment-Only `SegmentBudget` & `SegmentCache` | `M1` | Tight-budget E2E tests (2 MiB, Pioneer overshoot, >75% prefetch decline, LRU eviction) | 5+ | 5+ | `F7+F8`, `F7+F9` | W3, W4, W8 |
| **F8** Concurrency & Ordered Delivery (`Waiter`, `FlightTable`, `OrderBuffer`) | `M1` | Loom `S0` + multi-worker E2E tests (`SpanGuard`, `RowLimit`, initiator-abort) | 5+ | 5+ | `F8+F11`, `F8+F10` | W1, W8 |
| **F9** `MorselRunner`, `ColumnCache`, `CanonicalSlots`, `Chunking`, `ListPack` | `M2` | In-memory & E2E `Scan` tests (EWMA, `Dict`, `Chunking::Aligned`, `ListPack` Small/Large/Giant) | 5+ | 5+ | `F9+F13`, `F9+F10` | W2, W3, W5 |
| **F10** Parameterized Pushdown Aggregates & `Worker::Drop` RAII | `M2` | Cross-engine aggregate parity tests (`SUM`/`MIN`/`MAX`/`FIRST`/`LAST`/`GROUP BY`) + drop cleanup | 5+ | 5+ | `F10+F13/F14`, `F10+F5` | W1, W2, W7 |
| **F11** Driver 1 `Scan`, `Splitter`, `DynamicFilter`, `ThrottledObjectStore` | `M2` | `Scan` (`OrderMode`, `RowSet` point lookups, `DynamicFilter`) + `Splitter` + `ThrottledObjectStore` | 5+ | 5+ | `F11+F6`, `F11+F16` | W1, W4, W8 |
| **F12** Multi-Driver Core Proof: `SemiJoin` & `Merge` | `M2` (`M5` full) | `SemiJoin` (`ProbeProgress`, `KeyStream`, `seek_hint`) & `Merge` (`MergeProgress`, `PassthroughZone`) | 5+ | 5+ | `F12+F4`, `F12+F7` | W9 |
| **F13** Vortex (`core2025.05+`) Format Lowering | `M3` | Unmodified Vortex file E2E (`FileStatistics` $O(K)$, `Variant`, `Dict`, `ListPack`, Arrow/Vortex parity) | 5+ | 5+ | `F13+F9`, `F13+F15` | W2, W3, W4, W5 |
| **F14** Parquet (v1/v2) Format Lowering & `ShreddedPack` | `M3` | Unmodified Parquet E2E (`ColumnIndex`, `Sbbf`, `ShreddedPack`, dict gating, float/v1 stats, encodings) | 5+ | 5+ | `F14+F5`, `F14+F10` | W1, W3, W4, W5, W6 |
| **F15** Tier-1 Dataset Gen & Standalone Head-to-Head Benchmarks | `M4` | `scandal-bench` E2E verification (`gen.rs`, `standalone_vs_native`, `sim_cloud` parity + GET/byte metrics) | 5+ | 5+ | `F15+F13`, `F15+F14` | W1, W2, W3, W4 |
| **F16** Rung-2 Network Fault Proxy & Cachegrind Profiling (`S8`) | `M4` | `scripts/toxiproxy.sh` / HTTP Range fault proxy + `S8` recovery + `LIMIT 100` + `DynamicFilter` | 5+ | 5+ | `F16+F6`, `F16+F11` | W8 |
| **F17** Phase 2 Format Extensions: Iceberg Pos-Deletes (`S6`) & ORC (`OrcGroup`) | `M5` | Iceberg v2/v3 pos-deletes + eq-delete rejection + ORC multi-stripe 1-RTT block cache | 5+ | 5+ | `F17+F12`, `F17+F7` | W6, W7 |
| **F18** Adversarial Stress/Chaos Gates (`S0`–`S9`) & Full E2E | `M1`–`M6` | Consolidated `S0`–`S9` chaos/stress suites + memory/GET/correctness gates | 5+ | 5+ | `F18+F8`, `F18+F17` | W1–W9 |

## 3. Sub-Milestones & Execution Plan
1. **Phase A — Independent Analysis & `TEST_INFRA.md` Publication** *(Active Now, Zero Repo Edits)*
   - Spawn 3 read-only Spec Miner / Explorers to audit `F1`–`F18`, `R1`–`R20`, `S0`–`S9`, Tier 1/2/3/4 test tables, and oracle architecture.
   - Author `/home/antigravity/.agents/teamwork/TEST_INFRA.md`.
   - Verify `TEST_INFRA.md` via Reviewer + Auditor gate for completeness, non-tautological oracles, and strict adherence to repo-isolation rules.
2. **Phase B — Sub-Milestone `T1`: Worktree Bootstrap, Oracle Harness & Core E2E Foundation (`M0`–`M2`)** *(Blocked until `M0a` pushes `develop`)*
   - Create isolated worktree `/home/antigravity/gatesn/scandal-e2e-wt` on branch `feat/e2e-suite` from `develop`.
   - Implement reusable opaque-box E2E harness, brute-force/native comparison oracles, `F1`–`F12` Tier 1 (>= 60 cases) & Tier 2 (>= 60 boundary/negative cases), plus core `S0`/`S9` & driver pairwise tests as `M0`–`M2` land on `develop`.
   - Gate via Explorer -> `teamwork_preview_test_writer` -> 2 Reviewers + 2 Challengers + 1 Auditor.
3. **Phase B — Sub-Milestone `T2`: Format, Benchmark, Fault-Proxy & Phase 2 E2E Completion (`M3`–`M5`) + `TEST_READY.md`** *(Depends on `T1` + `M3`–`M5`)*
   - Rebase/merge `feat/e2e-suite` onto updated `develop` as `M3`, `M4`, `M5` land.
   - Implement `F13`–`F18` Tier 1 (>= 30+ additional -> total `>= 90`), Tier 2 (>= 30+ additional -> total `>= 90`), Tier 3 (`>= 18` pairwise combinations), Tier 4 (`>= 9` real-world E2E workloads), and full `S0`–`S9` verification.
   - Gate via Explorer -> `teamwork_preview_test_writer` -> 2 Reviewers + 2 Challengers + 1 Auditor.
   - Commit cleanly on `feat/e2e-suite` with DCO `-s`, push `origin feat/e2e-suite`, publish `/home/antigravity/.agents/teamwork/TEST_READY.md`, write Hard `handoff.md`, and report to parent `b0de5239067c96dab9cf05b4457a8d2a`.

## 4. Interface Contracts (Phase A <-> Phase B <-> Implementation Track)
- **Shared Coordination Files**:
  - `/home/antigravity/.agents/teamwork/TEST_INFRA.md` (published Phase A; read by Implementation Track & `M6`)
  - `/home/antigravity/.agents/teamwork/TEST_READY.md` (published Phase B completion; consumed by `M6` Tier 1–4 execution)
- **Git & Worktree Contract**:
  - Implementation Track commits on `/home/antigravity/gatesn/scandal` (`develop`).
  - E2E Testing Track works strictly inside `/home/antigravity/gatesn/scandal-e2e-wt` (`feat/e2e-suite`), pulling/rebasing from `develop` cleanly after milestones land, never editing `/home/antigravity/gatesn/scandal` directly.
