# Feeding the cursor

A = 5ab8a297f, B = f2b1773ac, F = feed. Private Ohm releases, node 1 under quiet.sh,
three alternating pairs per comparison, medians. Only the cursor arms of short.py and
duel --cursor, 8 workers unless marked. Answers agreed. Raw runs, ablations and per-range
traces are in /mnt/nvme/sn/bench/feed. Compare times within each pair only.

| Query | reads A→B | MB | A→B ms | minor faults k | reads A→F | A→F ms |
|---|---:|---:|---:|---:|---:|---:|
| DuckDB V-C22 | 2783→4233 | 2293→2295 | 415→447 | 93→83 | 2741→2741 | 389→361 |
| DataFusion V-C20 | 1522→4721 | 1831→1830 | 316→331 | 45→27 | 1670→1483 | 356→293 |
| P-C20 | 1141→1141 | 2074 | 1326→1448 | 322→389 | 1141→1141 | 1271→1258 |
| P-T1 | 113→223 | 52 | 88→110 | 32→28 | 120→141 | 97→103 |
| P-T6 | 239→214 | 48 | 55→59 | 20→25 | 239→239 | 56→52 |
| P-top ×1 | 114→166 | 46→79 | 159→280 | | 114→114 | 159→156 |

## Where it went

One separate trace each. Median kB, μs from first wanting turn to issue / issue to start /
service, median already out, then summed worker ms in steps / after Idle and opening /
testing / reducing. The turn starts before publication. Gaps include help and waking.
Role totals match turns by time and are approximate. Major faults had median zero in SQL.

| | kB A→B | μs A→B | out | busy / idle | open / test / reduce |
|---|---:|---:|---:|---:|---:|
| V-C22 | 805→618 | 1457/82/358→2244/80/265 | 0→0 | 2158/458→2871/360 | 390/1171/224→501/1709/243 |
| V-C20 | 824→321 | 262/844/370→34/41/120 | 6→3 | 1921/309→1787/539 | 221/1350/117→209/1159/115 |
| P-C20 | 837→837 | 512/147/309→15/120/270 | 0→2 | 9574/151→9480/2498 | 7782/1420/130→7869/1339/72 |
| P-T1 | 879→333 | 371/1202/363→221/218/124 | 3→3 | 511/60→477/152 | 326/18/153→312/16/136 |
| P-T6 | 127→190 | 369/414/110→83/1422/112 | 2→7 | 240/41→217/63 | 171/47/16→173/27/12 |
| P-top ×1 | 279→520 | 141/80/78→19/35/138 | 0→0 | 160/5→246/26 | 116/9/10→183/25/10 |

* V-C20 had the same 4757 fragments. Of 3430 neighbours within 63 B read separately,
  2072 split in one issue, 34 were earlier, 653 came by start, 607 during service, 64 later.
  Removing only the worker share took 4717→2857 reads, batching planning alone 4695→3654,
  disabling idle issue 4726→4728. A share can strand part of a page. It buys no runnable turn.
* V-C22 had 999 share cuts and 532 gap cuts. Removing the share alone saved 870 reads
  but little time. Pricing each test alone changed the first test from 0 to 2 on nearly every
  stretch. Test 0 then cost 3299 vs 1648 μs. On dense input charge for the surviving
  continuation too. Ranking just by rejection there took 4208→3688 CPU ms in isolation.
* P-C20 still opened 900 pages. A Tokio budget can span many long decodes. Yielding each
  multi-partition turn on the prototype took 1364→1183 ms and P-T6 56→52. On B, reverting
  only to the old yield cadence took V-C20 357→295 and P-T6 59→52. P-T6 also queued up
  to 75 reads vs 15. Charging queue time back to demand can amplify a backlog.
* P-T1 had 123 share cuts. Removing the cut alone halved reads without saving time.
  Reverting only helper eligibility took 104→96 ms. B's small / large quartile medians were
  93 / 399 kB in 37 / 164 μs. The cached copy has a real slope. The fitted gap was zero
  on 73 of 188 reads. No consistent penalty after switching roles (P-C20 median open
  5619 μs staying, 4860 switching). Allocator warmth and the remaining P-T1 CPU cost are unresolved.
* P-top ×1 opened 76→128 pages over the same 180 stretches. Counting a runnable turn
  as refill delayed the second page from handoff 1 to 12. The first replay bound at row
  15824 then left too few candidates to tighten it quickly. Undoing only cuts, order, byte
  price or footer lead kept 79 MB. Removing only the extra refill from F restored 114→166 reads.

## Host pull rule

1. Let W be workers, R ready turns, U and C measured worker ns per turn and per landed read.
2. T is the larger of mean wait and mean outstanding age plus the measured cost to take a turn.
3. Reserve W turns. Extra = ceil(max(0, WT − max(0,R−W)U) / C), zero before samples.
4. Before the first hint allow one replacement at risk. Offer max(0,W−R) + extra less in flight, bounded by slots, wants and grants.
5. Plan for T plus measured planning time. Publish a refill together unless its decision could cancel the next stretch.
6. At next_read drop dead wants, order by object and offset, fund and return one. Recompute before another.
7. Reach = busy bytes/ns × max(mean wait, RU/W). Keep adjacent fragments of the same page together.
8. Cross gaps up to the next fragment size and the larger of setup-equivalent bytes and one turn's movement in bytes.
9. Split grouped work only while the next piece saves more time than a measured handoff after allowing for ready work.

This branch still drives the existing bank. Host pull, late cancellation and one-at-a-time charging belong to sn-host-io.
