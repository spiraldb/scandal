# Immediate reads in resident_scaling

**The 15–35% slowdown did not reproduce.** From 9e52d505 to b4532ec3, pooled wall medians
changed by −3.8% to +6.4%. Every case changed sign across rounds. A small cost remains plausible.
In 24 within-round comparisons (two allocators × two layouts × two worker counts × three rounds),
15 were slower, median +4.2% (−19.0% to +14.7%), CPU +2.0%, voluntary switches +7.3%,
reads +0.6%, bytes −0.1%. These are ratios of three-scan medians within each round.
Even byte-identical controls differed by 5.0% (3e29fcfd vs 9e52d505) and 6.4% (913a57ac vs
57784af5) in median absolute wall change. No single commit explains the reported loss.

Three quiet.sh windows from /mnt/nvme/sn/bench/readreg (45, 75, 76 s including freeze and thaw).
One shuffled pass per allocator per window, reversing both orders in round two, reshuffling in three.
All eight worktrees supplied their own scaling.rs and engine. Unchanged dependencies reused.
Stock rustc 1.100.0 release via cargo +ohm, LTO off, 16 codegen units, four jobs. glibc mmap/trim
thresholds 10⁹/10¹¹, or the hostapi mimalloc.so. Each process warmed each case once then ran three
scan/direct pairs, checking 16 Mi output rows per scan. Added per-worker counts and printed stats
after timing. Raw logs and scripts remain in the benchmark directory.

Reads columns give page rows × workers. Groups have 128K rows for 16K pages and 8K for 8K.
Each cell gives **wall ms [p25–p75] CPU ms / voluntary switches / reads / MiB read**.
Independent medians across nine measured scans. CPU and switches sum the timed worker threads.
MiB = 1,048,576 bytes. Coalesced spans can include gaps beyond the 256 MiB payload.

## glibc

| Revision | 16K × 8 | 16K × 16 | 8K × 8 | 8K × 16 |
|---|---:|---:|---:|---:|
| 3e29fcfd | 28.0 [27.3–28.7] 190/1926/3464/262.00 | 26.3 [25.9–27.8] 279/5158/3292/265.75 | 34.3 [33.1–34.8] 230/2387/3468/289.00 | 30.4 [28.0–32.6] 318/5032/3292/302.62 |
| 9e52d505 | 26.3 [24.3–28.3] 178/1690/3492/262.50 | 26.0 [25.0–27.1] 271/5446/3272/266.50 | 32.8 [32.7–35.5] 220/2439/3500/287.38 | 30.8 [29.6–31.8] 323/5781/3360/298.25 |
| 913a57ac | 29.5 [29.1–30.0] 202/1962/3456/261.75 | 26.5 [26.2–27.2] 288/5376/3296/266.50 | 37.4 [36.7–37.8] 250/2923/3880/263.88 | 30.6 [29.1–31.5] 336/5510/3360/299.88 |
| 57784af5 | 26.8 [24.5–28.8] 185/1634/3448/261.00 | 25.0 [24.6–27.3] 278/4773/3296/264.75 | 36.9 [34.7–38.4] 251/2674/3860/265.00 | 30.3 [27.9–33.0] 354/4273/3312/301.00 |
| 9014aa40 | 30.1 [29.8–30.1] 204/1999/3496/261.75 | 26.4 [26.0–26.8] 290/5260/3312/265.50 | 36.1 [35.8–38.3] 242/2730/3772/270.75 | 29.8 [29.3–30.3] 334/5070/3304/301.12 |
| ec6299c6 | 28.8 [27.7–29.8] 193/2257/3472/262.00 | 27.3 [25.7–27.4] 284/5302/3256/264.50 | 33.9 [33.6–35.4] 221/2713/3472/287.62 | 31.6 [31.2–32.3] 326/6097/3316/299.25 |
| 593139c4 | 25.9 [22.4–29.7] 173/1929/3440/262.25 | 26.5 [25.3–27.6] 277/5115/3288/265.25 | 33.6 [29.0–37.7] 220/2931/3520/283.75 | 30.9 [28.1–32.4] 316/5997/3340/300.38 |
| b4532ec3 | 28.0 [25.9–29.6] 187/2121/3448/261.50 | 27.7 [22.9–28.3] 279/5831/3312/266.00 | 31.6 [28.8–35.0] 208/2529/3548/282.88 | 31.7 [27.5–33.4] 333/5567/3276/304.00 |

## mimalloc

| Revision | 16K × 8 | 16K × 16 | 8K × 8 | 8K × 16 |
|---|---:|---:|---:|---:|
| 3e29fcfd | 26.9 [26.4–27.0] 181/1890/3388/263.50 | 27.2 [26.2–28.0] 275/5337/3256/266.25 | 31.9 [30.3–34.6] 210/2053/3336/294.00 | 31.2 [28.8–31.7] 317/5673/3180/307.62 |
| 9e52d505 | 26.4 [25.5–27.2] 180/1741/3380/262.25 | 26.5 [26.1–26.8] 280/4751/3288/265.50 | 32.3 [31.7–37.3] 215/2140/3296/298.62 | 30.4 [29.1–33.1] 325/5547/3244/305.00 |
| 913a57ac | 27.5 [27.1–28.7] 192/1798/3392/262.50 | 26.6 [26.0–27.2] 277/4782/3280/263.50 | 29.9 [27.1–31.7] 203/2227/3552/278.50 | 29.7 [29.1–30.8] 323/5606/3228/303.50 |
| 57784af5 | 26.4 [25.2–27.4] 182/1599/3444/262.00 | 26.8 [25.5–29.5] 300/4803/3300/264.00 | 30.3 [28.7–32.0] 216/1456/3752/269.62 | 29.3 [28.7–30.7] 311/5776/3220/304.25 |
| 9014aa40 | 27.1 [26.2–27.9] 185/1723/3436/261.50 | 26.7 [26.2–26.9] 284/5630/3264/266.00 | 31.3 [30.5–32.0] 211/2231/3508/283.00 | 29.4 [29.1–30.7] 324/5454/3152/307.50 |
| ec6299c6 | 28.5 [28.1–28.9] 189/2008/3408/262.50 | 27.2 [26.1–27.8] 289/5232/3272/264.50 | 34.0 [32.1–35.8] 228/2277/3316/294.50 | 30.8 [29.5–31.9] 314/6078/3260/302.50 |
| 593139c4 | 27.7 [26.7–28.1] 182/1963/3372/262.00 | 26.3 [25.5–28.9] 291/4071/3276/265.50 | 33.4 [32.8–35.6] 226/2418/3336/293.25 | 31.0 [30.7–32.6] 319/6188/3264/303.25 |
| b4532ec3 | 28.0 [27.3–28.3] 185/2123/3392/262.50 | 27.4 [26.9–28.3] 285/5890/3280/266.75 | 33.8 [33.5–35.8] 227/2404/3368/291.88 | 31.0 [28.9–31.7] 332/5184/3212/305.00 |

## What changed

Perf refused task-clock (paranoid 4). Separate diagnostic passes in windows two and three used
the same cases and allocators. Comparisons below use the 16 corresponding round medians.

- 5dc73aee issues reads before claiming work. Making the old host drain reads first changed
  median wall time +1.2%. With glibc at 16K × 8, the actual host change cut idle steps from
  237 to 14 despite condition wait returns rising from 7 to 14. Idle steps fell in all 24 pairs.
  The 14 wait returns are few beside 2,121 voluntary switches.
- be887634 stops each vector at the first task boundary (reads.rs, Reads::take). At 16K × 16
  glibc, 647 nonempty vectors became 828 for 3,272 vs 3,312 reads, still 1,024 output batches.
  Across the 24 pairs vectors rose 20.9%. Imposing this boundary alone on 9e52d505 raised
  vector count 18.3% but changed wall time −0.2%. Removing it on b4532ec3 cut vectors 12%,
  with wall −8.3% on mimalloc but +10.6% on glibc and about 2% more reads on both.
- The same commit tries the scan lock before settling a completion that wakes nobody.
  With the lock counters backported to the old engine, scan lock acquisitions rose in all 16
  comparisons (+20.5%), but summed wait changed −24% to +34% (median +5.6%, up in nine).
  Trying early settlement first on b4532ec3 changed wall −6.8% on mimalloc and +3.0% on glibc.
  Both variants ran after the main pass, so block effects could explain their common direction.
- 8K Lends did improve. At 8 and 16 workers glibc went from 27.3 to 17.3 and 22.6 to 15.5 ms,
  mimalloc from 27.7 to 17.8 and 21.2 to 13.4. Zero reads and bytes. glibc idle steps fell
  from 475/583 to 14/23. 00eb5ec0 brought in exploration without the link cap for resident data.

The smallest candidate is to try settled_early before try_lock when no waiter woke, retaining
the last completion's lock. It can delay admission based on link updates. The measurements
do not justify that trade. Production code is unchanged. I did not run the crate suite or oracles.
