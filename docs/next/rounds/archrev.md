# Cursor review at e4c96b3bd

**Hold the trunk merge.** One unused declaration changes the answer. A second reproducer loses the only targeted wake.
References use paths under `crates/scandal-next/src` unless prefixed. C = `crates/scandal-next-core/src/cursor`,
D = `lattice/device`, P = `lattice/cursor`, H = `scan/host.rs`, F = `crates/scandal-next-datafusion/src`,
U = `crates/scandal-duckdb/adapter/src/table_scan`. O and J are `/mnt/nvme/scandal-next/docs/next/{owner,duel-joint}.md`
respectively. Other Markdown paths start at `docs/next`. X and A are `/mnt/nvme/sn/share/docs/next/rounds/c23-bytes.md`
and `/mnt/nvme/sn/spike/docs/next/rounds/async.md`, incoming work, credited separately. M = **must change before
merging to trunk**, S = **should change**, L = **leave**. Questions refer to the owner's lines (O3).

## Counterexamples and the smallest ownership changes

**M · Bind bytes at declaration.** Nearest listing wins, including revision (plan/objects.rs:9–25).
Using `crates/scandal-next/tests/contracts/deletes.rs:35–56,93–117,282–291`, project one child
`group_in(1,0)` listing 1 as “other”, under a concat with host object 1 “parent”. Both hold four i32s.
Without a hold I got [4,5,6,7] from other. Adding only `.holding(&blob(0..16))` above it gave [0,1,2,3]
from parent. The existing shadow tests use distinct spans or a lent trailer (same file:315–343).
Holding seeds a weak key even with no user. A matching numeric span picks that key, then pointer equality
routes it upstairs (D/plan.rs:28–35,53–60,81–98). Bind each need to (object with revision, range) before
flattening, including held cell dependencies. Keep the local ordinal only for parser arguments. Checking
the child's name alone would break the genuinely inherited delete blob (deletes.rs:319–331, P/pages.rs:497–507).

**M · Make a parked seat own its registration.** Two seats, one page, targeted ring. Step 0 to Idle,
pull, step 1 to Idle, drop 0, complete the read. Only bit 0 rang. Polling 1 manually returned Continue.
Drop pools the closure still armed (H:400–403), publication wakes the lowest bit and stops
(C/mod.rs:94–119,193–204). H:109–110 requires repoll, yet H:299–302 and C/mod.rs:28–29 allow departure.
This is an API trap for targeted hosts (U/next.rs:319–324), not a demonstrated DataFusion hang
(H:325–328, F/host.rs:56–60). On return to pool, disarm and pass on pending work, including a ring
already consumed, as in C/reads.rs:45–52. Recheck all progress sources, including the front (D/mod.rs:239–251,304–308).
Keep arm then recheck. Race drop against publish and seat reuse with just one remaining poller.
