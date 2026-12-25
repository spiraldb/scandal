**I would hold this change for one wrong-row regression.** The address scheme itself looks sound. The new evidence weighting can change whether the engine observes a stored delete. I also found problems with the memory measurements and the Parquet example.

I reviewed `8acfb57b...7d863d46`. The checkout lacks D16–D26 and the primitives reviews, so I read those at `8e5fbe08`. All findings below are from reading and tracing the code. I ran no builds or tests.

## Findings

Paths below are relative to `crates/`.

### 1. High — The new evidence weighting can return a deleted row

`scandal-next/src/ledger.rs:57–75`, `evidence.rs:185–192,211–216`, `explore.rs:144,357–370`

**Verified.** The ledger weights an observation by its candidate count, but credits it with proofs covering the entire node. The new cap changes the relative weight of observations even for exact counts. A condition proven true above a struct removes its unprojected field from exploration. Deletes on that field are then invisible.

**Failing input inferred from the code.** Use one worker, `Fixed(0)`, zero read latency, two eight-byte columns, `SELECT y WHERE x > 0`, and three consecutive structs. Let M = 2²⁰.

- A has 4M rows. Its resident zone for `x` decides nothing.
- B has 4M rows. A resident delete on the parent removes its last 3M rows. Its own zone proves `x > 0` false everywhere.
- C has 1,000 rows, all with `x = 1`. Its zone costs 24,000 bytes to fetch and proves the condition true. Its `x` leaf has a resident delete for local row zero.

At C, the base estimates approximately 4M/5M = 80% decided. This branch estimates approximately 4M/2M = 200%. A established 16 bytes per row. The base declines the zone because the estimated saving is 12,800 bytes. This branch admits it because the estimate is nearly 32,000 bytes.

The base visits `x` and removes row zero. This branch skips `x` and returns that row.

The underlying field-delete problem predates the diff. **The change in result for this particular input comes from the diff.** Field deletes are expressly permitted by `docs/next/DESIGN.md:62`.

**Smallest fix.** Remove `CONSULTED_ROWS` and exclude unknown-size observations from row-weighted learning. Count decisions only over the candidates tested. For correctness independently of policy, put deletes on the enclosing row node and prevent fields from declaring them.

### 2. Medium — The memory measurement excludes the directory itself

`scandal-next/src/plan.rs:264–272`, `scandal-next/tests/addresses.rs:33–48,145–165`

**Verified.** The test constructs every footer cell, the directory and any catalog before resetting `LIVE`. Subsequent frees of those allocations still subtract from the counter.

**Consequence.** With 100,000 files and `LIMIT 1`, the engine already holds 100,000 cells and their inputs, plus 800,000 bytes of row ends, before measurement starts. The reported 2.7 MB in `docs/next/rounds/directory.md:40` cannot establish total live memory. The counter can also go negative.

**Smallest fix.** Start accounting before constructing the cells. Report plan construction and incremental scan memory separately. For prefix scans, allow lazy footer construction through the existing `Children` mechanism.

### 3. Medium — The Parquet example opens every file before scanning

`scandal-next-parquet/examples/directory.rs:50–57,78`

**Verified.** The example opens and retains every file descriptor, then indexes the first footer without checking that one exists.

**Failing inputs.** An empty directory panics. A directory exceeding the descriptor limit fails before producing any rows. An unreadable final file prevents an ordered `LIMIT 10` that the first file could satisfy.

**Smallest fix.** Handle an empty listing explicitly. Keep paths and lengths, and open files when servicing reads, with bounded descriptor retention. The example's footer counts currently omit this eager work.

### 4. Low — The scaling test supplies false catalog evidence

`scandal-next/tests/addresses.rs:128–131,155–159,192–198`

**Verified.** The codec returns `1` for every row. The catalog claims every even-numbered file contains only `0`. The test expects half the rows for `a = 1`.

**Consequence.** With two files, the test accepts ten rows although decoding both produces twenty matches. It cannot establish that catalog pruning preserves results.

**Smallest fix.** Decode the file's parity, matching the catalog, and compare against the independently computed result.

## Checked and found sound

- **Address arithmetic.** `STRIDE`, `MAX_FILES` and `locate` agree. Exactly 2⁴⁰ rows fit. Larger refinements fail. The maximum directory has a representable exclusive end. `scandal-next/src/plan.rs:254–276`, `explore.rs:302–307`.
- **Empty files and evidence over padding.** The parent remainder is saved before refinement. Shrinking intersects both candidates and proofs with the actual extent. An empty result exits before constructing a cursor. `explore.rs:138,171–179,187–203`, `known.rs:45–50`.
- **Delete coordinates.** For visited nodes, local deletes are clipped and shifted by their node's base. Gaps between files do not become delete ordinals. `evidence.rs:56–64`, `known.rs:36–38`, `batch.rs:117–124`.
- **Ordered limits and failed footers.** Certainty comes from cut batches. Later errors wait behind earlier positions and can be discarded when the limit is satisfied. I found no new hang or premature limit completion. `batch.rs:64–68`, `scan.rs:608–631,692–746`.

The concept I would delete first is **`CONSULTED_ROWS`** (`policy.rs:33–35`). An address reservation supplies no observation of row cardinality. Keeping it out of the ledger removes the arbitrary cap and preserves the meaning of its measurements.