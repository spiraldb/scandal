# D89 under today's gate

**Keep the pressure override. The forecast misses eight.** With one unit per claim, LIKE needs
11.55 / 12.72 shared updates per group at 8 / 32 workers. Four go to device slots alone.
The allowance helps small scans. It barely helps wide Parquet when recipes incur debt.

1q checks at dispatch. Enter when withheld output charges are nonzero and the bank is over
half drawn. Leave at a quarter drawn or immediately when those charges drain. In between,
take the earliest ready region across files, stopping at an earlier live blocked flight as in
1p. Outside pressure retain home preference and the existing head safeguards. Issue, grants,
splitting, wakes and concurrency stay as in 1. A late, abandoned flight cannot block the head.

Median ms within sessions. First used 75% / 50%. Final marks leave half the bank for running work.

| Session and scan | Workers | D77 | Home | Always | Pressure |
|---|---:|---:|---:|---:|---:|
| first, full Parquet | 8 | 671 | 1165 | 715 | 787 |
| first, full Vortex | 8 | 186 | 222 | 173 | 180 |
| second, full Parquet | 8 | 591 | 1026 | 716 | 887 |
| second, full Vortex | 8 | 175 | 190 | 180 | 180 |
| wide32, full Parquet | 32 | 743 | 1169 | 616 | 602 |
| wide32, LIKE | 32 | 254 | 250 | 278 | 250 |
| controls, LIKE | 8 | 297 | 296 | — | 283 |
| controls, four columns | 8 | 26.4 | 25.6 | — | 26.5 |
| controls, single file | 8 | 129 | 127 | — | 123 |

At 8, pressure recovered only part of the Parquet gain. Park fell from 5240 to 4131 worker-ms
in second, against 2746 always. Only 27 of 36 resumes used pressure in the count run.
Vortex's second gain is marginal. No measurable control loss with the final rule.
First showed LIKE 319 vs 278 below pressure. The five control rounds did not reproduce that loss.
Full Parquet read 709,408,349 B in 36 requests. Vortex wanted 554,572,752 B in a median
2145 vs 2165 home in second. D77 took 1891. Ordering doesn't restore cross-region joins.

[All scans and counters](quota.csv). Use verify below. Each pair is 8 / 32 per **natural claim**
before cuts. Peak MB includes unused credit. The exact and model peaks use identical events.

| Scan | Units | Exact updates | Allowance updates | Exact MB | Model MB | Stripe edits | Slot updates |
|---|---:|---:|---:|---:|---:|---:|---:|
| LIKE | 1465 | 12.13 / 11.95 | 1.06 / 0.96 | 52 / 94 | 59 / 119 | 0 | 4.14 / 3.93 |
| Hits 1% | 900 | 16.38 / 16.01 | 5.91 / 5.94 | 405 / 485 | 409 / 508 | 0 | 3.97 / 3.98 |
| Hits full | 36 | 201 / 281 | 190 / 267 | 1588 / 2027 | same | 0 | 2 / 2 |
| Vortex lineitem | 229 | 8.00 / 7.40 | 0.17 / 0.28 | 6 / 8 | 12 / 28 | 0.42 / 0.10 | 2 / 1.99 |
| Vortex full | 4 | 1942 / 2509 | 1361 / 1432 | 1322 / 1148 | same | 1455 / 1887 | 140 / 188 |

Full Vortex closed 32 / 69 pieces, so 170 / 83 balance updates per piece.
Debit grants and debt locally, reads at the parked home. Draw max(shortfall, 1 MiB).
A park keeps live charges only. Refund to the freeing worker, directly to the bank off-worker.
Flush a worker above 2 MiB spare and at shutdown. At 75% reserved recall spare on draws,
return refunds immediately and draw exact shortfalls. Count one return per nonempty allowance.
Head borrowing remains unconditional. The model recalls spare before settling a draw.
Exact admission is unchanged. A distributed recall would still need a progress rule.
256 KiB (ac) cost 6.18 / 6.14 LIKE updates but only 1.3 / 6.6 MB extra. Counts perturb order.

Match source revision and intersecting offsets against asks before lookup, More and parks.
Four stripe edits per issued piece with slot reach outside its region. No private overlap across
regions or repeat wanted pieces in verify. Skipping shared lookup adds zero duplicate demands
on this trace. Keep local keys and promote on cuts. This assumes the same joins and excludes padding.
Parquet dictionaries and page indexes belong to a column chunk and cross only intra-group cuts
here. No Parquet group split. File footers span units but were warm. Vortex hits_0 CounterID
uses one seven-entry dictionary for two code chunks. GoodEvent has one million-row segment.
Full Vortex shared 1455 / 1887 of 2501 pieces including 233 / 324 cells, touching 1319 / 1706
reads. Lineitem shared 24 / 6 segments across cuts. Reach belongs to the slot today. A format
that names the same bytes through unrelated local slots needs a common byte reach first.

Take only the issue wave that fits. Release per landing batch, so no read waits for held slots.
Holding until the last reply instead costs two edits per wave but at recorded issue points
551 / 595 full Vortex reads no longer fit 128 slots. Zero elsewhere in verify, 61 on LIKE 32
in more. This counts conflicts with recorded completions fixed. Never reserve future waves.

| LIKE updates per group | 8 | 32 | Serialization |
|---|---:|---:|---|
| Claim | 1 | 1 | supply cursor |
| Balance | 1.06 | 0.96 | bank |
| Slot take + return | 2.07 + 2.07 | 2.04 + 1.89 | device |
| Hungry up + down | 0.74 | 1.94 | idle count |
| Delivery advance | 0.17 | 0.10 | ordered cursor |
| Stripe and shared submitter | 0 | 0 | private |
| Landing + new head posts | 2.07 + 0.17 | 2.05 + 0.10 | destination inbox |
| Resume transfer | 1.18 | 1.64 | victim |
| Output publication | 1 | 1 | per result |
| Total, of which common words | 11.55 / 7.12 | 12.72 / 7.93 | distinct counters |

Of 3023 resumes at 32, 2408 moved. Only 18 forced, 1257 owners running, 500 notified,
61 asleep, 572 between turns. Only two thieves had ready work at home. 1505 had a park
of their own. Dispatch prefers stealing ready work to claiming fresh supply. Exploration was
eligible on 813 transfers. A wake reserves nothing. Workers trade places as replies arrive.
A balanced scan doesn't imply balanced ready queues. Three other migrations were fresh.
Even free transfers and balance leave 10.12. Every LIKE unit still claims, takes slots,
needs a landing post and publishes output. Direct submission removes the shared submitter.
Exclude host sends (3051 at 32), retries and reference counts. End and export cost two per scan.

213 scans matched D77 Arrow values. Same fixtures and host as stall, plus policy's 100-file
1% and SF10 Vortex column. Ohm 1.100.0-18 defaults off, release LTO off, 16 codegen units,
lattice join-policy with join-counts. quiet.sh capped at 108 s, three alternating rounds,
five controls. Timings at 86a93309 and 2807ffa7. QUOTA=1048576 POLICY=0,1q at 55f4fc8e
for verify. Only untimed diagnostics serialize observations of off-gate refunds.
SCENARIO_POLICY=1q passed 5000 scan, 1000 parallel each at 2/8/32, core and policy tests,
and 2000 generated_cases. No new engine concurrency. Loom was not run.
