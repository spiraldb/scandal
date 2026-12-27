# Joined 12

The baseline bed6b2a8b merges f889dc894 into 6139106aa. A reordered Top-N walk
claims its physical stretches in partition order before visiting them by
bound. Dictionary inputs use the same object and revision as page inputs.

## Memory

Planning uses growth only to size a refill. The strip grant, crossing
page grant, and planner's memory wait are gone. Pull pays for the physical
read. A longer range has to fit including its gap. Returned reads refund.
Slices hold the whole read, even if a host keeps a zero-copy result.
A page maker estimates added bytes, then exchanges the estimate for
retained array buffers. The queue shares these charges and pays for new
output buffers through pop. Copies retained after pop belong to the host.

DataFusion scans share by pool, DuckDB scans by buffer manager. Each
uses the stated limit. This is a bank for scans, with no reservation in
the host allocator. First head needing credit wins, even if another
scan holds the whole ordinary allowance. Handoff, repayment or leaving
reopens borrowing. Outstanding bytes still count. Pull and decode
refusals subscribe to returns across scans. Stats report bank peak
and current debt.

The reservation state went away, but the type count grew. Book puts
debt, waiters and live buffer extents under one bank lock. Paid attaches
the charge to the read backing. A delayed decode uses the same Resume
as other deferred work. A page or queued batch keeps references to its
buffers, adding a lookup and storage for those references.

## Checks

128 seats and one byte, staggered columns. First pulls were 2, 1, 2
bytes, formerly one read of 128. One seat with a crossing payload,
a later decision and another crossing advice page finished on one byte.

Ohm passed the library (354), cursor integrations (72 including the
20,000-file test), core and list (24), formats and tables (189),
DataFusion (46), serial DuckDB workspace (383) and Loom (37 with all
three log checks). Four cursor generators and generated_execution
passed 2,000 cases each. Counts overlap and exclude ignored tests.

Eight workers, Ohm release both sides, LTO off, 16 codegen units.
bed6b2a8b → 3f1ce0a5b. Five alternating pairs per query in one quiet
session. Medians, peak process RSS from GNU time. All answer hashes matched.

| Host | Case | CPU ms | Wall ms | Reads | Peak MB |
|---|---|---:|---:|---:|---:|
| DF | V-T6 | 107.7 → 105.5 | 33.9 → 32.7 | 89 → 91 | 135.1 → 136.1 |
| DF | P-T1 | 635.8 → 668.0 | 101.3 → 105.0 | 160 → 159 | 218.9 → 220.3 |
| DF | V-C20 | 2996.7 → 3098.4 | 385.7 → 401.8 | 2698 → 2615 | 311.2 → 320.1 |
| DF | V-C23 | 716.2 → 728.0 | 219.2 → 233.4 | 1032 → 1015 | 251.1 → 252.0 |
| DF | P-C24 | 762.5 → 788.2 | 132.2 → 139.2 | 409 → 417 | 224.3 → 237.6 |
| DF | V-T18 | 739.9 → 755.6 | 141.0 → 140.2 | 140 → 135 | 278.7 → 283.7 |
| Duck | V-T6 | 100.7 → 101.8 | 24.7 → 25.2 | 50 → 49 | 134.8 → 134.7 |
| Duck | P-T1 | 601.5 → 614.8 | 90.7 → 93.6 | 135 → 122 | 244.2 → 244.8 |
| Duck | V-C20 | 2490.1 → 2527.9 | 323.0 → 328.9 | 2258 → 2282 | 297.8 → 308.8 |
| Duck | V-C23 | 727.1 → 690.0 | 132.7 → 127.7 | 1018 → 997 | 218.8 → 222.8 |
| Duck | P-C24 | 659.2 → 696.1 | 93.8 → 98.9 | 372 → 372 | 209.3 → 207.8 |
| Duck | V-T18 | 522.3 → 536.0 | 90.7 → 94.0 | 116 → 117 | 267.5 → 272.1 |

The largest CPU increase was Duck P-C24 (+5.6%). DF P-T1 (+5.1%)
and V-C20 (+3.4%) exceeded the earlier 3% target. The largest wall
increase was DF V-C23 (+6.5%). RSS rose on ten of twelve pairs.

Peak charged / allocated MB, three eight-worker cursor replays per case,
each checked against the comparison engine. Each pair is one replay.

| Replay | First | Second | Third |
|---|---:|---:|---:|
| V-hits | 306.5 / 546.0 | 306.5 / 623.4 | 332.3 / 521.7 |
| P-hits | 471.9 / 513.8 | 465.8 / 521.0 | 421.0 / 476.6 |
| P-T18 | 18.2 / 35.9 | 18.2 / 33.5 | 20.0 / 35.5 |

Peaks need not coincide. The bank counts reads and array backing
capacities. Visible length stands in for unknown capacity. It omits
planner structures, decoder scratch and host work. A size correction
can exceed the estimate. This cannot enforce a hard allocator limit.
