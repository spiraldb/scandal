# Feeding the cursor

A = 5ab8a297f, B = f2b1773ac, F = 96eb2f36f. Private Ohm releases, node 1 under quiet.sh.
Medians over three alternating pairs (five for isolated grain tests). Cursor-only copy of short.py and
duel --cursor, 8 workers unless marked. Answers agreed. Raw runs, ablations and per-range
traces in `/mnt/nvme/sn/bench/feed`. See `ranges/{told,ab}.*.csv` for both neighbours.
Compare times within a pair only. Treat differences under 5% as noise.

| Query | reads A→B | MB | A→B ms | minor faults k | reads B→F | B→F ms | A→F ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| DuckDB V-C22 | 2783→4233 | 2293→2295 | 415→447 | 93→83 | 4236→2715 | 466→364 | 397→371 |
| DataFusion V-C20 | 1522→4721 | 1831→1830 | 316→331 | 45→27 | 4501→1432 | 344→305 | 317→304 |
| P-C20 | 1141 | 2074 | 1326→1448 | 322→389 | 1141 | 1532→1346 | 1345→1313 |
| P-T1 | 113→223 | 52 | 88→110 | 32→28 | 201→92 | 103→96 | 98→96 |
| P-T6 | 239→214 | 48 | 55→59 | 20→25 | 212→141 | 63→53 | 51 |
| P-top ×1 | 114→166 | 46→79 | 159→280 | — | 166→114 | 283→153 | 162→156 |

All five SQL times were within 5% of A or faster. CPU still rose 15% on V-C20
against A and 10% on P-C20 against B. P-top ×1 fell from 79 to 46 MB against B.

## Where it went

One separate trace each. Median kB, μs from first wanting turn to issue / issue to start /
service, median already out, then summed worker ms in steps / after Idle and opening /
testing / reducing. The turn gives an upper bound on lead. Idle gaps include help and waking.
Role totals match turns by time and are approximate. Major faults had median zero in SQL.

| | kB A→B | μs A→B | out | busy / idle | open / test / reduce |
|---|---:|---:|---:|---:|---:|
| V-C22 | 805→618 | 1457/82/358→2244/80/265 | 0→0 | 2158/458→2871/360 | 390/1171/224→501/1709/243 |
| V-C20 | 824→321 | 262/844/370→34/41/120 | 6→3 | 1921/309→1787/539 | 221/1350/117→209/1159/115 |
| P-C20 | 837→837 | 512/147/309→15/120/270 | 0→2 | 9574/151→9480/2498 | 7782/1420/130→7869/1339/72 |
| P-T1 | 879→333 | 371/1202/363→221/218/124 | 3→3 | 511/60→477/152 | 326/18/153→312/16/136 |
| P-T6 | 127→190 | 369/414/110→83/1422/112 | 2→7 | 240/41→217/63 | 171/47/16→173/27/12 |
| P-top ×1 | 279→520 | 141/80/78→19/35/138 | 0→0 | 160/5→246/26 | 116/9/10→183/25/10 |

* V-C20, same 4757 fragments. Of 3430 neighbours within 63 B, 2072 split in one issue,
  34 were earlier, 653 came by start, 607 during service, 64 later. Removing only the
  worker share took 4717→2857 reads, batching alone 4695→3654, disabling idle issue
  4726→4728. Dividing bytes among workers assumes a partial page can run. It cannot.
* V-C22, 999 share cuts and 532 gap cuts. Removing the share saved 870 reads but little
  time. Pricing tests alone put SearchPhrase (2) before Title LIKE (0) almost everywhere. Test 0 took 3299 vs 1648 μs.
  On dense input charge for continuing after a cut. Ranking by rejection alone there took
  4208→3688 CPU ms.
* P-C20, same 900 opens. Counting turns misses how long a decode keeps a woken partition waiting. Yielding on multi-seat
  turns alone took 1364→1183 ms on the prototype, P-T6 56→52. B with A's yield cadence
  took V-C20 357→295 and P-T6 59→52. P-T6 queued up to 75 reads vs 15. Issue-to-landing includes that queue, so asking for more to cover it can lengthen it.
* P-T1, 123 share cuts. Undoing these halved reads without saving time. Undoing helper
  eligibility alone took 104→96 ms. A helper copying a large cached read also defers decoding.
  Cached copies cost 37/164 μs for 93/399 kB, but the fit
  allowed no gap on 73/188 reads. The byte slope looks plausible but setup alone misses the cost of another turn. No consistent switching penalty (P-C20 median open
  5619 μs staying, 4860 switching). Allocator effects remain unresolved.
* P-top ×1 opened 76→128 pages across 180 stretches. Counting a turn as refill delayed
  page two from handoff 1 to 12. The bound at row 15824 left too few candidates to tighten
  quickly. Undoing cuts, order, byte price or footer lead separately kept 79 MB. Removing
  just the extra refill on the prototype reproduced the regression, 114→166 reads.

## Host pull rule

1. Let W be workers, R ready turns, U and C measured worker ns per turn and per landed read.
2. T = max(mean wait, mean outstanding age) + measured cost to take a turn.
3. Reserve W turns. Extra = ceil(max(0, WT − max(0,R−W)U) / C), zero before samples.
4. When expecting a first hint cap extra at one until it arrives. Offer max(0, max(0,W−R) + extra − in flight), subject to free slots, wants and grants.
5. Plan for T plus measured planning time. Publish a refill together unless its decision could cancel the next stretch.
6. At `next_read` drop dead wants, order by object and offset, fund and return one. Recompute before another.
7. Reach = max(busy bytes/ns × max(mean wait, RU/W), setup ns / marginal ns per byte). No cap before landing. Keep adjacent inputs of one page together.
8. Gap ≤ min(next fragment bytes, max(setup-equivalent bytes capped by observed read size, bytes moved in one turn)).
9. Before survival is known, offer together only if columns join and each run serves a test.
10. Split grouped work only while the next piece saves more time than a handoff after allowing for ready work.

This branch still drives the existing bank. Host pull, late cancellation and one-at-a-time charging belong to sn-host-io.

## Replays and limits

Median ms, pinned cases, --delay-ms or equivalent trace delay on A and B. A backported --cursor.

| Replay | A→F local | A→B 1 ms | B→F 1 ms | A→B 30 ms | B→F 30 ms |
|---|---:|---:|---:|---:|---:|
| P-top ×1 | 162→156 | 177→266 | 273→178 | 1373→2924 | 1531→582 |
| P-top ×8 | 40→35 | 54→46 | 44→43 | 164→370 | 289→327 |
| V-T18 | 17→16 | 19→15 | 16→17 | 136→99 | 100→75 |
| P-T6 | 31→33 | 38→46 | 44→35 | 149→249 | 313→135 |

At 30 ms P-top ×8 used 522→268 CPU ms and 106→49 MB but lost wall time.
The role of reader concurrency remains open. At ×1 the next hint still arrives late.
Reads rose 144→190, MB 61→96 and CPU ms 244→372. B varied from 1.36 to 2.93 s.

## Perturbations and gaps

* Cold demand and first grouped split ×0.1 / ×10, rounded up and bounded by available
  seats for groups, unseen rejection .05 / .95. SQL ms in table order 372/366, 331/322,
  1331/1334, 99/104, 53/57. Replay P-top ×1 160/157 (114 reads both), ×8 36/39.
  P-T6 still took 198/141 SQL reads and V-C20 incurred 176k/226k minor faults.
  The starting guesses still matter.
* 10. Never / always offering whole changed P-T6 from 284→123 reads but 58→77 ms.
  Waiting for the first sample cost 13 waves with 16 readers on the 30 ms link. Offering both runs
  together let adjacent columns join. The small start still split 194 vs 98 reads until
  reach allowed the measured setup. Now 98 both, 148/130 ms. Local replay 34/33 ms.
* 18. Fixed 6553 / 655360 rows gave 915/12 handoffs. Measured V-T18 still moved
  18.4/14.1 ms with both cold changes. Isolated first split 16/14, cold demand 12/14
  (91 CPU ms both), handoff price 13.9/13.1. The first wave still matters.
* 27, 29. Estimated selectivity 2% / 100% gave P-T1 106/108 ms, P-T6 60/62.
  Prior alone gave P-T6 64/63 and P-top ×1 166 reads both. Joins untested.
* 28, 46. No named prefix or competing hints. Resident tests cover two 10% filters
  yielding 10% or zero instead of 1%, and both orders of two late bounds on one column.
  The first ID only labels the gate. Both hints applied.
* 35. P-top never uses the positioned aggregate leaf. Ten positions spaced 100k apart
  touched 65,530 / 655,360 / 1M rows at virtual page sizes 6553 / 65536 / 655360.

34 cursor, 51 core and 9 host lifetime tests passed. All three cursor generators ran
2,000 cases each. No broader suites.
