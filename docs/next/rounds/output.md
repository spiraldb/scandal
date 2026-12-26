# Host boundary on ngates/sn-owner

Base ff587944. Both devices accept a wave of owned reads. A bank can submit
that wave through one function after releasing the locks. No device trait needed.
The seam worktree lacked switch.md. Read the design from commit 042828c8.

## Ownership

Bank::new(memory, slots, submit) accepts a nonblocking closure over a device.
Capture the DuckDB pool or Tokio Local/Remote. Keep shutdown and wake dispatch
with the host. The DuckDB worktree was read only. Its host will need to pass
the pool when constructing the bank, remove manual submits and timestamp next.

A worker returns Did for an issue. Read and Tokio packet completion return ().
One submitter per bank drains committed waves outside the locks, including
reentrant rejection. A dropped read refills using its issue time, without
sampling a landing interval. The receiver must outlive all issued reads.
No new public type or execution concept. See [core-owner.md](../core-owner.md).

## Regressions

- Ignoring the old completion result left a sleeping peer without a flight.
  Cover normal completion, silent loss, synchronous rejection and a real
  Tokio local read after dropping its originating scan.
- Single takes left the host rate unchanged. Pollers arriving out of timestamp
  order could also move its sample backwards. Both paths now sample at handoff.
- The five judge hosts check wake permits, outputs, weak allocation witnesses,
  flights, the limit plus one region per worker and zero credit at teardown.
  The paused host probes for idle after three batches, then drains to completion.
  The abandoning host drops at three and lands the outstanding reads.
- A waiting batch per worker stops fresh exploration. That alone missed charged
  private packets, which could keep decoding without revisiting the gate.
  A full bank ends the packet. Handoff must refund before choosing wakes.
- In ordered seed 74 a lone worker decoded row 11 before row 10 arrived.
  Both values then needed 16 bytes against 4 plus 9. Defer the later decode
  and keep read admission independent. The allowance is checked on streams
  with known footprints. Opaque recipes still report weight after allocation.
- In seed 14708 a rejected submission immediately produced a new flight.
  The judge now collects that flight before auditing bank credit.
- The scripted drop host can now have a wake and no outstanding read.
  It verifies that wake and checks the exact dropped span even on a join.

## Checks

Ohm 1.100.0-18, ci and release with release LTO off and 16 codegen units.
Reader tests used DUCKDB_BIN=/tmp/duckdb-cli/duckdb after an initial run
without the CLI. Used -Zohm-defaults=no and unset both trust variables for
the custom-labels dependency. Logs are under target/edge.

Passed 108 active core tests with counts, six Loom models at two preemptions,
14 Tokio device tests and 2,000 generated_cases (6,250 executions).
20,000 each generated_scan and generated_reference. Parallel 2,000 each at
2, 8 and 32 workers. For both pull and push, 5,097 healthy pairs with one
slot and again with generated slot counts.
Slow host 2,048 cases including private packets with and without reads.
Keep, abandon and fifty scans 1,024 each. Four concurrent pollers 256 cases.

Arrow, DuckDB, Lance, Parquet including nested, and Vortex against Serial
at 1, 2, 8 and 32 workers passed with reader defaults, then again with
SCANDAL_CASE_COUNT=8 after the single-worker change. The planner ownreview
target compiled only. The DuckDB device in the other worktree was inspected
only. No timing runs, formatting, Clippy, whole-workspace build or commits.
