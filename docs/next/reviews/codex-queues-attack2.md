**I would block this revision.** It still admits wrong results and deadlocks. The biggest simplification is to separate having a key from needing a shared, independently scheduled slot.

`Q` means `docs/next/queues.md` at `2634b859`, `A` the earlier `codex-queues-attack.md`, `S` `crates/scandal-next/src`, `P` `crates/scandal-next-parquet/src`, `C` `crates/scandal-next-core/src`. **Sure** follows from the text or types. **Guess** depends on implementation. I read only. No builds, tests, edits or subagents.

**Owner check.** Lines 7–9, 13 and 15 remain unsatisfied below. Lines 10–12 have queues, meters, persistent roles and an actual I/O stage. I leave their choice rule unjudged. Line 14 holds for futures, although several transitions are missing. Lines 16–17 have a proposed falsification experiment whose workload misses the ordinary wide scan (`Q:49–75,195–200`).

### 1. Sure — Wrong results still fit the API

`ask(key_A, said_A, || recipe_B)` installs B under A on a miss. Every subsequent comparison succeeds. `slot_A.complete(value_B)` remains legal too, contrary to ruling 5. `Codec: Eq` cannot back `dyn Codec` as written (`Q:31–48,135–137,187`).

Give each typed declaration a handle within its declaring node occurrence. Derive the recipe and key together. Only consuming its token can execute and publish it. Delete `Said`, handwritten cell ordinals and codec equality. Preserve typed binding (`S/plan.rs:48–92,231–285`).

### 2. Sure — Formats still choose work

`Unopened` displaces the choice between coarse and refined reading. The example couples offset and column indexes, assumes `page_ends` before parsing offsets, forces lookup on every page and offers dictionary evidence without establishing complete encoding. `More` can serialize already-known inputs. Captured children and evidence callbacks can still decode outside slots, as footer zones do today (`Q:28–36,116–134`, `P/file.rs:47–49,68–80`, `P/chunk.rs:111–119`).

Restore independent refinement and evidence. Restrict `More` to newly discovered prerequisites. Make opening a `Cell<Opened>`. A leaf declares plain decoding with its lookup inputs and optionally codes decoding with its dictionary cell. The engine chooses among applicable forms sharing a dictionary and keys the chosen form. Delete separate `Open` machinery and the selection heuristic in `P/chunk.rs:300–324`.

### 3. Sure — The selection key lacks a producer

Filter F makes `{0,2,3}`. Evidence or `recheck` removes 0. Same leaves, range and `under=F` now retrieve three values for two rows. The prose requires another mask slot, but neither operation creates one. `Judge(cell,range)` also lacks predicate, field and bound identity. A proof of `x≥0` cannot answer `x>0` (`Q:37–44,66,138–140`).

Key each immutable selection intersection, including deletes, and retain its identity through retries. Key judgments by their bound condition and generation. Preserve the actual ledger and predicate ordering (`S/batch.rs:131–140,224–230`).

### 4. Sure — Physical ranges and eviction lack ownership

A covers `[0,8)`, B requests `[4,12)`. The new flight covers `[8,12)`. Nothing specifies its keyed slot, two-piece assembly or which arrival completes B. Revision enforcement is unspecified. A weak byte result can expire before its woken consumer runs. Conversely replacing a dictionary while another consumer holds it frees nothing and permits a second copy (`Q:40–48,70–73,145–149`).

Key physical extents by pinned revision. Bind slices explicitly. Pin results through consumption, evict only unheld values and charge backing allocations once.

### 5. Sure — A later cut changes where a key lives

Ask for a region-local run, then cut through it. Both children now search the ancestor. The original attempt remains below. Two batches covering opposite halves of one page need one opening and distinct selected decodes (`Q:141–149,188`).

Anchor openings permanently at physical declarations. Let consuming `Region::split` transfer crossing handles before publishing either child, as `S/explore.rs:664–708` does.

### 6. Sure — `Gone` has no working transition

Ordinary `park` versus `complete` is sound under the stated lock. Now park A on B and drop B’s token. `complete` returns A, but `Drop` has no specified enqueue destination. Even if resumed, A retains B’s failed attempt and line 79 propagates it. `More` can also name its own key, parking the sole token on itself (`Q:42–48,77–81,103–108`).

Reject dependency cycles. Route abandonment through normal settlement. Delete `Gone` unless a live consumer explicitly rebinds and retries.

### 7. Sure — Failure still waits behind unrelated work

Park on Z. Required K fails. Z never arrives. K’s landing wakes only its parked tokens. Line 79 is unreachable for this consumer. Retrying K also leaves existing users holding the old attempt. Optional evidence failures have no distinct treatment (`Q:70,78–83,172–179`).

Propagate failure immediately along required edges, consume optional failures as unknown, and defer only under ordered limits. Keep incremental proofs (`C/settle.rs:35–63`, `S/tests/incremental.rs:80–90`).

### 8. Sure — Refusal and landing can strand the head

B’s dictionary read is refused. Head H subsequently needs it. Nobody drains `refused`, and the original read’s rows need not include H. Separately, the last flight lands with all rings empty. Landing processing sits inside the packet loop (`Q:61–75,170–171`).

Make landings independently runnable. Retry refusals on credit, new demand and watermark changes. Derive debt transitively from current users (`C/answers.rs:176–185`).

### 9. Sure — Closure does not withdraw work

Tighten after exploration. I/O still submits the obsolete span. Close its region while another flight runs. Its arrival can resume a recipe against retired rows. No ordinary EOF transition is specified (`Q:66–83,147–149,166–169`).

Revalidate live demand at issue and settlement. Retain physical charges through landing. Close rows once, including address gaps, and end when no rows remain.

### 10. Guess — Hundreds of slots per batch

Assume one filter, 104 late outputs, one run each, scattered matches. At 1,024 rows/page, `1−.99^1024` exceeds 99.99% page coverage. Nearly all 16 GB can be needed.

Read/open/decode plus Explore, Filter and Batch give **318 slots**, plus 32 footer slots per scan. With eager consumers, 212–315 token wakes, 848–951 lock acquisitions counting ask, completion and parking alone, and roughly 742–845 allocations with ordinary `Arc` and fresh nonempty vectors (`Q:39–48,85–86,151–162`).

Random completion gives `H₁₀₅≈5.24` wakes for one join. Reverse completion gives **105 wakes and 5,670 input checks**. Keep private keyed results inline in the region. Allocate shared slots only for actual sharing.

The packet guard, terminal recheck, independent dictionary maker, undelivered watermark and removal of the parent back-reference genuinely fix earlier defects (`A:7–43`). They do not establish progress.

**Do not build it.**