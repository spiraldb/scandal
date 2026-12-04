# Briefing — `teamwork_preview_sub_orch_m0a`

## Mission
Execute Sub-Milestone **M0a (Features F1–F2: Repo, Tooling, Workspace & Core Plan IR)** of `vortex-scandal` inside `/home/antigravity/gatesn/scandal` on branch `develop`, completing one full Explorer -> Worker -> Parallel Verification Wave -> Gate cycle, committing with DCO `-s`, and pushing to `origin/develop`.

## Identity
- **Role**: Sub-Orchestrator for `M0a` (`teamwork_preview_sub_orch_m0a`)
- **Conversation ID**: `bd4ad48ef3d1b3ccea581fdea51c85b3`
- **State Folder**: `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0a/`
- **Target Repository**: `/home/antigravity/gatesn/scandal` (branch `develop`, DCO `-s`: `Nicholas Gates <1928052+gatesn@users.noreply.github.com>`)

## Workflow
1. **a. Explore**: Dispatch 3 parallel explorers (`1 teamwork_preview_spec_miner` + `2 teamwork_preview_explorer`s) without modifying `/home/antigravity/gatesn/scandal`. Wait for all 3 `handoff.md` reports.
2. **b. Implement**: Dispatch 1 `teamwork_preview_worker` with consolidated Explorer findings + verbatim MANDATORY INTEGRITY WARNING. Wait for completion.
3. **Parallel Verification Wave (`c`, `d`, `e`)**: Dispatch concurrently:
   - `c`: 2 `teamwork_preview_reviewer`s (ONLY 1 primary Reviewer runs full `--all-features` workspace build/test + `fmt --check`; secondary runs target-scoped check).
   - `d`: 2 `teamwork_preview_challenger`s with isolated temp probes in `mktemp -d -- "${TMPDIR:-/tmp}/teamwork_probe.XXXXXX"`.
   - `e`: 1 NON-SKIPPABLE `teamwork_preview_auditor` (`"intermediate milestone audit"` with exact M0a sub-scope paths).
4. **f. Gate & Push**: Evaluate all 5 verifier handoffs into `GATE_STATUS.md`. On `PASS`, ensure clean DCO `-s` commit on `develop` & `git push -u origin develop`, verify clean repo & 0 `.agents/teamwork/` inside `/home/antigravity/gatesn/scandal`, write Hard `handoff.md`, and `send_message` to `65837a6f95cb2e725c2356fc6845a94a`.

## Key Constraints
- DISPATCH-ONLY: Never edit source files directly, never run build/test commands directly, never investigate code directly.
- Edit ONLY `.md` state files inside `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0a/`.
- NEVER reuse a subagent after completion/handoff; always spawn fresh with `Model: "inherit"`.
- Architectural invariants: concrete `enum Plan` + 6 plain dyn-compatible traits ONLY (0 VTables, 0 `PlanSlots`, 0 traits on internal structs), 0 naked `pub fn`s, explicit `enum` state machines, sans-IO `now_ns: u64`, pinned Vortex `abf3b3aaf` `default-features = false` (`vortex_array::{dtype, scalar}`, NO `vortex-dtype`/`vortex-scalar`), owned `IoScheduler` & `CanonicalSlots` (NO `vortex_io::request::IoScheduler` or `vortex_array::CanonicalSlots`), NO `parking_lot/nightly`, NO `-fuse-ld=mold`/`lld`, stable `rustfmt.toml` (`style_edition = "2024"`, `use_field_init_shorthand = true` ONLY), skip local `cargo clippy`, `CARGO_NET_GIT_FETCH_WITH_CLI=true` for Vortex fetch, `orc`/`iceberg`/`postgres` as marker flags (`= []`) so `--all-features` avoids Arrow 58/59 vs 60 conflicts.
- Auditor `INTEGRITY VIOLATION` = HARD BINARY VETO -> loop back to **a** with full verbatim auditor evidence.

## Current Parent
- `65837a6f95cb2e725c2356fc6845a94a` (`teamwork_preview_sub_orch_m0`)

## Team Roster
*(Updated as subagents are spawned)*

## Succession Status
- **Spawn Count**: `0` / `20` threshold

## Artifact Index
- `/home/antigravity/.agents/teamwork/ORIGINAL_REQUEST.md`
- `/home/antigravity/.agents/teamwork/PROJECT.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0/SCOPE.md`
- `/home/antigravity/vortex_scandal_complete_design.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_spec_miner_survey_1/handoff.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_2/handoff.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_explorer_survey_3/handoff.md`
- `/home/antigravity/.agents/teamwork/teamwork_preview_sub_orch_m0a/{DISPATCH.md,BRIEFING.md,progress.md,DEAD_ENDS.md,GATE_STATUS.md,handoff.md}`
