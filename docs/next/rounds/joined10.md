# Joined 10

Ported 7c5df4f70 onto 705b388d8. Only next_read takes wants. The first engine
keeps its decisions. Paired omissions before host changes in /mnt/nvme/sn/bench/j10
gave these reasons for the rules in feed.md.

* 1–4. Ignoring ready work raised P-T1 from 165 to 212 reads. Counting the next
  turn as spare raised P-top ×1 from 114 to 168 reads. Without the hint cap
  P-top ×8 at 1 ms read 72 vs 55 MB.
* 5–8. One stretch per refill raised V-C20 from 1,588 to 2,512 reads, zero gap
  to 4,700. Keep the measured gap. Drop separate reach, outstanding age and
  planning price. Omitting each took 348, 345, 338 vs 353 ms on repeat.
* 9. Wait for survival. Offering adjacent payload early reread DuckDB block
  159744 on seed 50. Waiting read 917,504 bytes once. P-T6 at 30 ms took
  269 vs 266 ms over five rotations.
* 10. Price handoffs. One piece per worker helped V-T18 (14.6 vs 15.9 ms,
  unsplit 19.4) but hurt P-T1 on both hosts (115 vs 102 ms, 95 vs 86)
  and DuckDB V-C13 (1,246 vs 1,122).

## Remaining assumptions by numbers.md row

4 doubles or halves speculation to learn even at one worker. 10 uses zero
empty stretches until wasted bytes have a price. 18 starts with seats until
the first group sample. 19 keeps the 64 Ki row floor for export cost.
24 guesses a 64 KiB trailer before knowing its length. 27 assumes 20% for
the optimizer before reading. 28 multiplies survival without joint samples.
29 gives unseen tests half a rejection in one row. 34 uses one seat for few
winners. 35 bounds generated positions at 64 Ki rows. 45 inlines two needs
to save allocations. 46 labels a gate by its first unpriced hint, applying all.
33, 42, 48 default to 1 GiB, eight reads and one worker without host limits.
36 bounds a lone partition's poll at eight steps for runtime fairness.

## Eight-worker SQL and replays

Base = 5ab8a297f, 9 = 705b388d8, 10 = fb1dfa97c. Medians of three rotations
under quiet.sh. SQL includes first and native. All 36 answer hashes matched
within query. Replays check the first engine. Raw samples and comparison.csv
are in `/mnt/nvme/sn/bench/j10/measured`.

Wall ms / CPU ms / reads / decimal MB. Every SQL loss over 5% to either base
or 9, plus the six requested queries. d = DuckDB, f = DataFusion.
Replay names give workers, query and added ms.

| Query | Base | 9 | 10 | vs base | vs 9 |
|---|---:|---:|---:|---:|---:|
| dVT9 | 124.4/848/254/71.0 | 111.2/740/267/71.0 | 117.9/789/263/71.0 | -5.2% | +6.0% |
| dVC23 | 144.2/829/851/371.6 | 154.1/960/1165/685.7 | 163.5/990/1272/671.8 | +13.3% | +6.1% |
| fPT1 | 101.9/624/119/52.3 | 109.6/684/222/52.3 | 95.4/620/155/52.3 | -6.4% | -13.0% |
| fPT6 | 58.2/299/223/48.2 | 67.1/361/264/48.2 | 56.8/333/272/48.2 | -2.3% | -15.4% |
| fPC24 | 145.7/840/437/129.4 | 158.6/960/431/127.3 | 145.9/856/440/131.7 | +0.1% | -8.0% |
| fVC2 | 95.1/567/421/67.5 | 108.4/676/446/67.5 | 103.3/563/395/67.5 | +8.7% | -4.7% |
| fVC13 | 1422.9/10234/875/537.2 | 1495.5/10708/1003/536.6 | 1430.5/10104/852/536.6 | +0.5% | -4.3% |
| fVC20 | 389.9/2677/1754/1830.8 | 374.3/3370/2302/1829.2 | 369.5/2839/1517/1829.2 | -5.2% | -1.3% |
| fVC23 | 196.6/724/985/438.5 | 283.1/1459/1493/867.3 | 241.4/1109/1373/666.9 | +22.8% | -14.7% |
| r/1/P-top/0 | 150.5/165/114/46.1 | 166.6/203/114/46.1 | 156.1/162/114/46.1 | +3.7% | -6.3% |
| r/1/P-top/1 | 188.1/165/114/46.1 | 213.6/248/146/62.2 | 344.4/310/174/84.7 | +83.1% | +61.2% |
| r/1/P-top/30 | 1919.0/326/172/84.4 | 637.2/355/168/83.3 | 1455.9/373/186/93.9 | -24.1% | +128.5% |
| r/8/P-top/0 | 38.8/276/138/56.8 | 41.2/316/148/62.3 | 33.4/259/148/62.3 | -13.9% | -18.9% |
| r/8/P-top/1 | 49.8/347/162/75.5 | 57.1/415/164/79.5 | 51.9/332/142/59.9 | +4.2% | -9.1% |
| r/8/P-top/30 | 909.8/258/128/50.8 | 201.4/290/128/50.8 | 339.4/276/122/49.1 | -62.7% | +68.5% |
| r/8/V-T18/0 | 15.7/88/6/14.9 | 12.2/93/41/14.9 | 14.4/102/10/14.9 | -8.3% | +18.0% |
| r/8/V-T18/1 | 18.8/86/6/14.9 | 17.8/100/20/14.9 | 20.2/115/14/14.9 | +7.4% | +13.5% |
| r/8/V-T18/30 | 135.3/90/6/14.9 | 75.2/106/20/14.9 | 77.5/105/14/14.9 | -42.7% | +3.1% |

P-T1 saved 67 reads and 64 CPU ms against 9. It still handed over 620 partial
rows vs 196 at base, down from 1,568 in the worker-only split trial. P-T6
recovered on wall time but 49 extra reads of the same 48 MB and 34 more CPU
ms remain against base.
P-C24 matched base with three extra reads and 2.3 MB more. CPU fell by
104 ms and minor faults by 10k against 9.

Latency remains expensive. At 1 ms P-top ×1 read 85 vs 62 MB at 9.
The untrimmed port also read 87 MB. At 30 ms ×8 took longer than 9 despite
six fewer reads. The base varied from 193 to 910 ms there.

V-C2 handed over eight rows in every version. Its wall loss against base
has no corresponding read or CPU increase. The ranges overlapped (85–104
vs 96–109 ms). V-C13 came within 1% with 23 fewer reads and 130 fewer CPU ms.
V-C20 saved 785 reads and 531 CPU ms against 9. Minor faults fell from 108k
to 72k, still above base's 31k. Its base wall time ranged from 319 to 402 ms.

Final verification covers cursor suites and four generators at 2,000, core,
all formats and tables forced to cursor, Vortex join-counts, DataFusion,
DuckDB workspace and Loom. Same nine cursor gaps as joined8. No opt-in
fixtures, 2,000-file DuckDB sweep, mixed 20k, formatting or clippy.
