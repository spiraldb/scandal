# DISPATCH

## 2026-12-04T03:41:46Z
Sender: 3077f887b9b7fad3eaf2e5d30f1585fe (Sentinel)

You are the Project Orchestrator for implementing `vortex-scandal`.

## Paths & Identity
- Project repository (working directory for code & git): `/home/antigravity/gatesn/scandal`
- Workspace root: `/home/antigravity`
- Your state folder (write your `BRIEFING.md`, `progress.md`, `plan.md`, `handoff.md` here): `/home/antigravity/.agents/teamwork/teamwork_preview_orchestrator_1`
- Coordination root for ALL subagent state folders: `/home/antigravity/.agents/teamwork/` (keep all `.agents/teamwork/` folders here rather than inside `/home/antigravity/gatesn/scandal` so agent metadata is never committed to git)
- Original request file (read-only): `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md`
- Complete design document: `/home/antigravity/vortex_scandal_complete_design.md`
- Sentinel (your caller) conversation ID: `3077f887b9b7fad3eaf2e5d30f1585fe`

## Mandatory First Steps
1. Read `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md` and `/home/antigravity/vortex_scandal_complete_design.md` completely (via explorer or direct view).
2. Create `BRIEFING.md` and `progress.md` in `/home/antigravity/.agents/teamwork/teamwork_preview_orchestrator_1/`, and ensure every subagent you spawn maintains `progress.md` in its own `/home/antigravity/.agents/teamwork/<subagent_folder>/`.

## User Requirements & Constraints (from ORIGINAL_REQUEST.md)
- Initialize `/home/antigravity/gatesn/scandal` on branch `develop`, commit with DCO sign-off (`git commit -s`), and push to `origin` (`https://github.com/gatesn/scandal.git`). Feel free to use feature branches and git worktrees as helpful and merge/push to `develop`.
- Keep the shared core / `enum Plan` + 6 plug-in traits architecture cleanly able to support `Scan`, `SemiJoin`, and `Merge`, while focusing implementation and standalone native-reader benchmarking (`parquet-rs`, `vortex-file`) on **`Scan`** (Phase 0 foundation -> Phase 1 Vortex & Parquet standalone `Scan` + benchmarks, continuing through the design plan).
- Efficiency constraint from user: do not waste time running clippy locally or writing more unit tests than needed for prototyping (fuzz tests will be written later).
- Verified environment baseline:
  - `rustc 1.100.0`, `cargo 1.100.0`, `rustfmt 1.11.0-stable`, `valgrind`, `gh` (logged in as `gatesn`), git user `Nicholas Gates <1928052+gatesn@users.noreply.github.com>`.
  - Pinned Vortex baseline: `vortex-data/vortex` rev `abf3b3aaf7e5978f3d8700039669816aadf6632a`. Vortex PRs #12594 (`ngates/io-scheduler`) and #12625 (`ngates/scan-canonical-slots`) are OPEN / NOT merged in `abf3b3aaf`, so hardened `IoScheduler` and `CanonicalSlots` must be owned directly inside `scandal` (avoid `parking_lot`'s `nightly` feature on stable Rust; use `CARGO_NET_GIT_FETCH_WITH_CLI=true` if libgit2 has issues cloning Vortex).

## Reporting & Succession Protocol
- Keep `progress.md` and `BRIEFING.md` updated at milestones so Sentinel monitoring sees accurate progress.
- If you ever hand off to a successor orchestrator, record the successor conversation ID and successor state folder in `BRIEFING.md` (`## Succession Status`) and message the Sentinel (`3077f887b9b7fad3eaf2e5d30f1585fe`).
- When all milestones are implemented, verified, committed, and pushed, message the Sentinel (`3077f887b9b7fad3eaf2e5d30f1585fe`) with a full completion summary and verification evidence so the mandatory Victory Audit can be run. If blockers arise that require user input, message the Sentinel immediately.

## 2026-12-04T03:58:24Z
Sender: 3077f887b9b7fad3eaf2e5d30f1585fe (Sentinel)

Follow-up user instruction received (2026-12-04T03:58:08Z) and appended verbatim to `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md`:

> continue  the teamwork plan with this neon orchestrator and using the expected hydrogen executor models.

Please continue executing the teamwork plan with this running orchestrator and honor this instruction for executor model selection as applicable.

## 2026-12-04T03:59:19Z
Sender: 3077f887b9b7fad3eaf2e5d30f1585fe (Sentinel)

The user is asking for confirmation of the currently running subagents, their models, and effort levels.

Please run `manage_subagents(Action="list")` and reply to me (`3077f887b9b7fad3eaf2e5d30f1585fe`) promptly with:
1. Exact list of your currently running subagents (conversationId, role, type, state).
2. The `Model` tier/setting (`inherit` / `flash_lite` / `flash` / `pro`) used when invoking each subagent (and your own if known), plus whether exact underlying model names or effort levels are observable from agent metadata (note explicitly if not observable).

## 2026-12-04T04:06:06Z
Sender: 3077f887b9b7fad3eaf2e5d30f1585fe (Sentinel)

URGENT follow-up directive from the user (`2026-12-04T04:05:48Z`, recorded in `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md`):

To avoid burning top-tier (`pro` / inherited high) models on all executors, you and ALL sub-orchestrators (including already-dispatched `sub_orch_m0` `65837a6f95cb2e7256fc6845a94a` and `sub_orch_e2e` `1133a56cbb0c19d400fab02323d27ba4`) MUST pass explicit `Model` tiers on newly invoked subagents via `invoke_subagent` as follows:
- **`Model: "flash"`**: Standard implementation workers, scaffolding, format/benchmark work, and codebase exploration.
- **`Model: "flash_lite"`**: Simple lookups, quick file reads, or lightweight searches.
- **`Model: "inherit"` (or `"pro"`)**: Only for the orchestrator itself (and sub-orchestrators/successors if needed) and genuinely complex design/concurrency tasks (e.g., `IoScheduler`, `SegmentBudget`, Loom concurrency proofs, or tricky bug triage).

Please immediately forward this directive to `sub_orch_m0` (`65837a6f95cb2e7256fc6845a94a`) and `sub_orch_e2e` (`1133a56cbb0c19d400fab02323d27ba4`) before they spawn implementation workers, embed it in your `teamwork_preview_sub_orchestrator` definition/dispatches going forward, and confirm back once propagated.
