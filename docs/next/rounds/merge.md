# Merge above ordered scans

**Keep merge above ordered scans. Independent scans cannot enforce a
single hard memory limit for this streaming merge.** They can share a link
and workers. Last-write-wins and whole-group passthrough work with public
interfaces and bounds supplied by the caller.

## Design before the experiment

Try to disprove that independent ordered scans suffice. Start with ascending non-null
integer keys, unique in each input. A kernel loser tree sees the first row of each
live input. On equality the newest input wins and all ties advance. Never treat a
missing batch as end of input. Compare key and payload with a flat stable sort and
deduplication. The operator owns ordering, the scan owns reads.

Drive missing heads from one fixed pool of execution contexts. Route each read by
input and read ID through one simulated device. Stop stepping inputs with a batch.
Try dividing a single budget between scans and measure their combined issued
bytes and retained rows. If an admission rule leaves a missing head, no free
credit and no completion that can help, report that state. Then let one missing
head make progress and measure the excess. A soft exception per input might be
too expensive even when each input alone fits.

For compaction, try caller-supplied sorted bounds on whole visible groups. A
strict gap to every competitor permits returning the original source plan and
physical half-open range before reading the group. Decode overlapping groups.
Test equality at a boundary. Never reconstruct a physical range from filtered
batch length. Separately, tighten an advisory lower bound between batches,
recheck at the operator and compare with dropping rows there alone.

Use the simulator's paged format and link. Compare reads, bytes, peak working
data and rounds with draining the same inputs one at a time. Count a round as
one wave of requests sharing latency. No elapsed machine times.

## What the interface exposes

The prototype is in `crates/scandal-next/tests/sim/merge.rs` and
`merge/host.rs`. It uses only public interfaces. The older implementation's
contracts are in `crates/scandal/src/merge/driver.rs:50–53`, `window.rs:91–102` and
`state.rs:68–81`. The tournament uses the pure kernel loser tree.
A synchronous replacement callback can drain all ties before it needs another
batch because keys are unique within a run. Rebuild the tree on refill.

`Scan::stats` exposes queued and unread bytes and a historical peak. It does
not expose current live charges. The host therefore accounts for issued bytes
until opening plus complete retained arrays of (key, payload) pairs, even
after consuming a prefix. This is a peak of working data at host boundaries.
It excludes metadata, codec temporaries, the test oracle and the receiving
sink. Adding independent historical peaks would give a misleading total.

## Results

Two simulated workers, one simulator object-store device, no jitter. Each worker
can run many scans, one caller per scan. Route by (input, read ID) because file
and request numbers repeat. Run missing heads to a batch or idle, then issue
a wave and deliver all completions. A real pool can enqueue an input on demand
or wake and return the worker on idle. No worker waits for a particular input.
The simulation tests multiplexing and counts waves, with no claim about CPU
scaling or optimal latency.

The writer supplies exact key bounds and resident footers. Each group has 64
rows, two adjacent 1,096-byte pages and no deletes. The serial baseline gives
each scan the whole budget and drains it before opening the next. Merge gives
each scan budget/k and gates dispatch across them. Peak and budget are bytes.
The last column counts waves forced over budget. Each pair is **serial / merge**.

| Inputs | Budget | Reads each way | Bytes each way | Peak | Rounds | Forced |
|---|---:|---:|---:|---:|---:|---:|
| 4 identical key sets | 32,768 | 32 | 70,144 | 17,536 / 26,304 | 4 / 3 | 0 / 0 |
| Same | 6,144 | 32 | 70,144 | 4,384 / 5,264 | 16 / 24 | 0 / 0 |
| Same | 3,072 | 32 | 70,144 | 2,192 / 5,264 | 32 / 32 | 0 / 24 |
| 5 interleaved, ties, unequal lengths | 32,768 | 30 | 65,760 | 17,536 / 21,920 | 5 / 9 | 0 / 0 |
| Same | 3,072 | 30 | 65,760 | 2,192 / 6,288 | 30 / 30 | 0 / 28 |
| 4 disjoint, reverse input order | 32,768 | 32 | 70,144 | 17,536 / 26,304 | 4 / 9 | 0 / 0 |
| 2 touching and overlapping | 32,768 | 5 | 10,960 | 8,768 / 10,960 | 2 / 1 | 0 / 0 |

**Progress.** At 3,072 bytes one 2,192-byte read fits. Its batch retains
1,024 bytes. The next head needs 2,192 and only 2,048 remain. No flight can
return credit and emitting a row could miss a newer duplicate. The host
detects this state and admits one missing input anyway. Three pinned batches
plus the last read explain the 5,264-byte peak. This excess grows with k.
At 6,144 bytes the four reads cannot fit together but taking turns works.
Static shares also cost rounds by shrinking lookahead.

This is a counterexample for retaining one batch per input. A hard cap below
the working set requires the operator to spill, reread, reduce fan-in or
reject the merge. A scan budget alone cannot reclaim an exported batch.
The host gate uses whole queued requests in these fixtures. It cannot in
general see expansion, pinned dictionaries or future coalescing gaps.
Each scan independently exempts its first task (`scan.rs:649–685`).

**Compaction.** A second loser tree orders the groups by lower bound.
Transitive overlap includes equality. A singleton visible group emits the
source index, original `Arc<Plan>` and physical range from `Concat.row_ends`.
The oracle checks pointer identity and expands copies only to compare rows.
All 32 disjoint groups passed through with zero reads, bytes, decoded values,
working data bytes and rounds. For keys 0–255 against 127–190, groups 0 and
3 passed through. Groups 1 and 2 and the competitor cost 3 reads, 6,576
bytes, 384 decoded values, 6,576 peak bytes and one round. This measures the
decision to copy. It excludes a writer's eventual copy cost.

`Batch.start` names a region, so filtering can leave holes inside it. Decide
before scanning, with the same full schema and a visibility proof. Here the
source is a dense file of direct structs without deletes. An opaque plan alone
does not supply key order or accessible extrema (`condition.rs:410–420,549`).
A writer also needs a route from source identity to the pinned file revision.

**Skipping.** A full union cannot discard a prefix merely because another
input starts later. The skip test models a consumer that explicitly needs
only keys ≥900 after taking 0–63. Install a dynamic `id >= X` at open, raise
X between batches and recheck returned rows. With 4,096 bytes and resident
zones, host-only filtering took 16 reads, 35,072 bytes and 16 rounds. Hinting
took 3 reads, 6,576 bytes and 3 rounds at the same 2,192-byte peak. That saves
13 whole groups or 28,496 bytes. The group containing 900 still has to travel.
At 65,536 bytes both variants had issued all 16 reads before the first
batch arrived. Both took one round and peaked at 35,072 bytes. The hint
saved zero bytes. For a consumer likely to jump, limit dispatch before
the jump. A seek after dispatch cannot recover those bytes.

**Limits.** This tests the newest-wins policy and non-null integer rows.
All inputs project both columns, including superseded payloads. For four
identical runs, 24 losing payload pages cost 26,304 bytes. The old engine
can select winners before payload I/O. A key floor alone cannot express
an arbitrary set of winning rows. No real files, writing, deletes, null
ordering, payload combination or OS worker contention were tested.

## Verification

Ran the four simulator tests with the Ohm toolchain, offline and three build jobs.

```sh
cargo +ohm test --profile ci -p scandal-next --test sim merge:: -- --nocapture --test-threads=1
```

The first compile caught an unbound dynamic expression. Binding it to the
source dtype fixed the test harness. All comparisons passed, including the
payload of every winner. No engine defect was fixed. No changes to `scan.rs`,
`evidence.rs` or any production code.

The separate repository check passed all 2,000 seeds (0–1,999), with
6,250 variants executed and zero skipped. It covers the existing engine.
Ohm refused to share `custom-labels` even with both trust settings unset.
With those settings unset and Ohm defaults disabled, this succeeded.

```sh
SCANDAL_CASE_START=0 SCANDAL_CASE_COUNT=2000 SCANDAL_CASE_DIR="$PWD/target/ordered-cases" \
  cargo +ohm -Zohm-defaults=no test --profile ci -p scandal --test generated_execution generated_cases -- --exact --nocapture
```

## Core changes needed

No merge state, copy output, worker pool or key seek is needed inside the
core for this slice. If callers cannot supply bounds, expose resident zone
bounds for planning. Matching the old winner-only payload reads would also
need sparse source-row selection or deferred projection.

- For a shared memory guarantee, allow scans to draw from one host grant.
  Charge backing allocations through export (D32 and runs step 5). Let the
  operator designate one missing input for progress when a soft limit is
  acceptable. For a hard limit, report insufficient credit to the operator
  so it can change strategy without waiting forever.
