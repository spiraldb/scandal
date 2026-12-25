**Make descent resumable at a batch boundary.** Give the batch the unfinished part of each column walk. Use the same descent routine before and after filtering, and price advancing a walk by the dependent wait it removes and the bytes it risks. Keep the three existing frontiers. No format API change.

## What I verified

Paths below are relative to `crates/scandal-next/src` and `docs/next`.

`Cursor::new` already puts filter columns first. But `cut` requires a leaf from every column, and `descend` records `Refine::Declined` before evaluation (`explore.rs:410–426,478–524,770–805`). `Batch::register` can subsequently defer bytes, but cannot reconsider that decision (`batch.rs:85–109`).

The earlier experiment that simply chose coarse output made Parquet-like scans 3.4× slower on NVMe. The ignored test still requests 160,000 unnecessary bytes (`rounds/dispatch.md:7–10,155–165`, `tests/pruning.rs:198–232`). Both halves of the change belong together.

## Proposed mechanism

Build on D38's private columns. Extract the existing column walk and add one alternative to its parts.

```rust
struct Walk {
    field: usize,
    path: Vec<(Visit, Option<Refine>)>,
    // existing lookahead and crossing handles
}
struct Part { rows: Range<u64>, body: Body }
enum Body {
    Private(Leaf, Work),
    Cut(Arc<Slot>),
    Deferred(Box<Walk>),
}
```

A deferred part retains its exact physical interval, path, declarations and any shared boundary handles. It owns no reservation or outstanding request merely by existing. A column can contain several such parts because a batch can join groups.

- **One owner.** Only the worker claiming the explorer or batch advances its walks. Extract `Cursor::advance` from `cut` and `Column::descend`. It takes bounded `Ahead`, active fields, conditions and `Later`, and returns progress or needs. The batch supplies `Ahead` over its current `Known`. Preserve `Visit::refined` validation and existing optional fallback. Stop **before** committing a coarse choice, building unnecessary children or requiring an unopened node.
- **One stage concept.** Use today's `Option<ConditionId>` for the next eligible condition or projection. Compute its fields and `Known::open(id)` once for admission and execution. Every other column, including a second filter's, can advance opportunistically. Keep joint resident evidence available across fields. Preserve `must_follow`, partial decoded coverage and previously proven rows that projection will need (`condition.rs:199–207`, `batch.rs:220–275,322–339`).
- **Cuts.** Only active walks supply boundaries, agreement, minimum bytes and actual first-stage demand. Retain the 32K candidate and 4 MiB targets, estimate deferred width from observed bytes/row for joining, and decline unknown-width joins initially. On resumption use the same cutting loop. If newly discovered leaves exceed the target, return `Outcome::Split` with prefix and remainder. Split knowledge, walks, decoded coverage and `Later` at one physical coordinate. Publish both atomically under the scan lock, retaining the original ordering position. An indivisible large leaf still opens once. No new limit accounting (`explore.rs:519–590`, `scan.rs:925–1023`).
- **Sharing.** Before publishing either side of an unresolved cut, give both an occurrence-local boundary handle. Intern only crossing children by parent occurrence and child ordinal, including field and validity edges. First claimant constructs the child outside the lock. Publish one refinement choice and one crossing slot to every overlapping live walk, including the uncut suffix. Either worker can initiate progress. Never read both coarse and refined payloads. Release entries as walks pass or disappear. Interior leaves remain private. A shared decision must account for the other slices still possible, never mistake a batch cut for rejection.

For D39, use the same mechanism after translating surviving parents through offsets. Monotone mappings permit the two boundary handles per pending field already demonstrated in `rounds/listcuts.md:13–59`. Keep element knowledge private. Arbitrary views lack that bound.

**Deletes** remain mandatory for surviving rows. Apply resident ones immediately. A cold delete cell can wait behind infallible conditions, using the same price as a deferred column. Resolve it before any fallible evaluation, certainty for LIMIT, or output, including empty projection. Drop it on empty survivors. D27 makes this safe (`evidence.rs:152–155,193–198`, `batch.rs:74–78,131–140`).

## One price

Choose the feasible alternative minimizing

\[
E[\text{additional physical bytes}]
+r\,E[\text{exposed dependent wait}].
\]

Compare whole now, index now with payload later, and waiting for the mask before choosing. Deduplicate shared inputs across the entire wave. Count a saved wait once.

For an indivisible `x` bytes wanted with probability `p`, advance when \(p rL_{\rm exposed}>(1-p)x\). After filtering, refine when expected untouched payload exceeds incremental index bytes plus the exposed additional wait. Lance's index is already an input to its whole leaf (`mini_block.rs:190–216`).

Use `Ledger::passing` for rows and `useful` for physical coverage (`ledger.rs:208–255`). Extend the latter with nonempty frequency and observed finer-run coverage by field and outstanding guards. Estimate touched runs by intersecting the mask with known cuts, otherwise use observed run widths and surviving clusters. Learn from actual demand even when nothing was fetched.

My cold-start choice is zero speculative credit for standalone unopened dependencies and deletes until a nonempty observation, retaining the existing half prior for described payloads. Otherwise even the ignored 8 KB chunk can be bought prematurely.

Subtract independent ready work divided by consumption from the exposed delay. Require an immediately free permit or a profitable join. D42 also needs a single-request rate estimated from lightly queued transfers. Today's aggregate rate cannot identify it (`reviews/codex-depth.md:11–34,332`). Reconsider before issue.

## Numerical predictions

These are estimates from the reports and saved traces. Waves count dependencies with sufficient permits, excluding common opening work. Requests are counted separately.

| Case | Decision and expected physical work |
|---|---|
| Lance `cb_user` | 100/10M rows hit 76/77 pages. Wait for masks, refine both outputs. **199.30 → 24.09 MB** before gaps. I summed the archived indexes using today's 16 KiB grouping. Selected payload becomes 3,779,200 B versus the old reader's 747,616 B. Two waves → three, or two with early indexes. About 432 requests before joining versus 232 measured (`rounds/formats.md:55,192`, `scandal-next-lance/src/page.rs:71–82`). |
| Lance table, zero survivors | Skip projected footer and deletes. **5 → 3 reads**, 346,236 → approximately 264,292 B assuming a 65,536 B tail and 16,408 B bitmap. Two parallel waves → two, five serial reads → three (`rounds/lancetable.md:85–99`). |
| Nested Parquet | A hidden point mask should select 2/40 x pages and 1/20 y pages. The measured coarse and indexed fixtures give **1,483,420 → 70,151 B**, 2 → 3 reads. They differ in indexing and id pruning, so these are reference endpoints. Two waves → three for a cold index, two if resident. The measured sorted point already succeeds (`rounds/pqnested.md:33–44`). |
| DataFusion Q6 | Advance adjacent bodies once group demand is learned. At 300 KB per local latency, a 647 KB price chunk needs 68.3% probability. **267 − 146 dictionary reads − 22 splits = 99** achievable requests, approximately 48.58 MB unchanged. Two or three dependent waves per group → one. Cold groups may miss (`rounds/dfstats.md:43–60`, `rounds/datafusion.md:39`). |
| Object store | At 90 MB/s and 30 ms, `cb_range`'s four extents total 153,302 B. Even risking all requires only 5.4% usefulness. Join 72+304 B and advance the other named ranges. **153,302 B unchanged**, four observed post-footer stages → one or two, saving 60–90 ms without tails (`reviews/codex-depth.md:175`, `rounds/objstore.md:140–145`). |

Controls should preserve `cb_full` at 22,349,127 B and 31 GETs, Vortex's sorted range at 705,108 B and six reads, and a dispersed 90%-passing filter touching every output run at unchanged bytes and waves (`rounds/objstore.md:56`, `rounds/formats.md:94`). The last is a proposed control.

## Landing order and gates

Estimated changed production lines, assuming D38.

1. `reads.rs` 80, `resolve.rs` 100, `evidence.rs` 70. Make live demand authoritative. Recompute waits after proofs, preserve required errors through `More`, withdraw queued siblings, retain issued identity and charges. Gate on the counterexamples in `reviews/codex-evidence.md:11–134` and `codex-runs.md:9–117`.
2. `explore.rs` 160, `batch.rs` 110. Extract the walk and unified stage. Delete unconditional all-column descent and separate first-wave speculation. Gate on D23, guarded errors and unchanged eager scans.
3. `explore.rs` 160, `scan.rs` 60, `resolve/column.rs` 60. Crossings and recuts. Gate on reverse completion, cancellation, one construction/open and bounded live handles. Charge each stage once, including lending and retained arrays. Preserve `Starved`, then adopt D44's `NeedMemory` and host-authorized overrun.
4. `policy.rs` 70, `ledger.rs` 60, `reads.rs` 40. Replace `speculate`, `has_spare` and head-only refinement surcharges with the comparison above.

**Refutation study.** Extend `tests/sim/{driver,study}.rs` by roughly 300 lines. Compare current, always early, always late and adaptive on held-out seeds, varying clustering at equal selectivity, permits, single-request caps, tails, memory, LIMIT and tightening TopK. Measure drained elapsed time, stalls, bytes, rereads and peak backing memory. Reject the rule if it loses over 5% on controls, misses the 25 MB Lance target, or cannot remove two remote waits without extra payload. Require differential and Loom gates independently.

Read-only review. No edits, builds, tests or subagents.