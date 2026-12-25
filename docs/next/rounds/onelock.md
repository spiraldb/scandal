# D49 — one lock around a scan, c5358862

**Reject a single scan-wide mutex as a general 5% solution.** With one reader completing immediately, the first clear loss over 5% is at **16 workers** for both 1K-page layouts and 120K pages, **8** for dictionaries, **1** for files and More. Every higher tested count also fails.

Two marginal misses changed sides in 15 extra repetitions. Wide at 8 went from 93.1 to 95.8% of direct, Dict at 1 from 94.99 to 96.1%. Small at 16 repeated at 93.6%. Large at 1 and 8 repeated at 96.6 and 95.9%.

This prices the whole owner including queues, handoff and parking. W measures acquisition separately. At 32, Files workers spend 90.5% parked while the reader waits 30.9% for the mutex. Even Wide loses 24% with the mutex held only 17.7%.

## Work and controls

[Standalone Rust](../../../tools/onelock/README.md), four 4-byte columns. Workers spin outside the lock, prepare needs and return results while claiming work. The core holds up to 512 positions, shared cells, missing counts, an address queue joining adjacent runs up to 1 MiB, a position heap, input charges and ordered results. One reader completes a read and takes the next under the same mutex.

Large and Small use 1K pages in 128K and 1K groups. Each 16K-row batch has four runs of 16 pages. From BOARD 606–615 and rounds/runs, 34/87 ms explore and ~104 ms direct over 1,024 batches give 33/85 µs explore and 100 µs decode. Private page work never enters the owner.

Wide is one 120K-row page per column, 5 + 600 µs scaled from the fast integer case. Dict adds four 4 KiB cells per Large group, shared across eight batches. More uses Large with 33 µs exploration, a 25 µs all-pass filter, late projection, then a 4 KiB discovery after 2 µs and a 75 µs resume. Its extra waves together add 4.60 crossings at one worker.

Files uses 10,000 ten-row objects as in tests/addresses.rs, each with a 1,000-byte footer then four adjacent 40-byte runs. The 1 + 2 + 2.5 µs CPU split is an estimate. The controls below vary it.

## Measurements

X is all mutex acquisitions per output batch including idle checks. H50/H99 are ns held per crossing. U is % elapsed held. W and I are % worker time acquiring and parked. D is % reader time acquiring. R is physical reads/batch. These describe core, with one completion per crossing. As the queue builds, coalescing cuts X for non-file layouts. At 32, Large joins runs down to 0.30 reads/batch versus 3.64 in the engine (3,728 reads per 16 Mi rows).

Rates in thousands of equivalent batches/s use the row counts above. Raw runs identical private stages with input tokens ready and an atomic cursor. Engine runs ordered scandal-next with the scaling test's Packed decoder, real arrays, zeroed backing, adaptive cuts and inline replies. Its rate gives machine context only. The experiment omits array traffic, real parsing, policy, failures and cancellation.

Columns after engine show % of raw throughput. Base is core. IO returns up to 16 reads together. Four also exchanges up to four work items. Parts uses IO with up to eight contiguous parts, one mutex and reader each. Split adds four-item packets to parts. Parts concatenate in order after joining, an optimistic bound without global streaming pressure.
Local resolves immediate reads inside the worker crossing. Both adds four-item packets. In flat, one worker takes the lock for several workers and hands out packets of four. Fused uses local with separate parts. These require immediately available bytes.

```text
shape  w    X  H50  H99    U    W    I    D    R |    raw    core  engine |  base    IO  four parts local  both  flat split fused
Large  1 6.90  194  1226  1.5  0.1  0.0  0.2 3.92 |    7.50    7.15    5.47 |  95.4  95.3  98.4  95.3  99.3  99.5  99.2  98.2  99.4
Large  8 3.57  693  4366 20.4  5.0  0.6 14.3 1.33 |   59.88   57.68   11.43 |  96.3  96.4  97.9  95.1  98.0  98.6  96.8  97.9  98.8
Large 16 2.38 1599  6210 36.3 25.8  4.3 42.4 0.34 |  119.60   81.72   13.60 |  68.3  87.5  95.9  95.8  96.8  98.2  94.8  97.5  98.1
Large 32 2.42 1740  7220 46.2 46.6 13.8 69.1 0.30 |  221.61   88.46   11.87 |  39.9  41.0  59.3  88.3  87.8  94.5  84.6  90.6  86.9
Small  1 7.00  219  1431  1.3  0.1  0.0  0.2 4.00 |    5.39    5.23    4.04 |  96.9  97.7  98.7  96.8  99.5  99.6  99.6  98.6  99.5
Small  8 4.75  402  2406 11.7  0.8  0.1  2.7 2.22 |   43.10   42.00    8.59 |  97.4  97.4  98.4  96.4  98.5  99.1  97.8  98.7  99.2
Small 16 3.38  651  3799 25.8  3.4  0.2 19.1 1.20 |   86.01   81.39   11.54 |  94.6  95.3  97.3  95.8  98.4  98.5  94.0  98.0  98.7
Small 32 2.46 1625  6587 47.3 31.5 12.5 66.9 0.30 |  159.62   93.23   10.70 |  58.4  57.0  80.6  93.4  95.1  93.2  87.4  95.0  92.3
Wide   1 4.86  322  2014  0.4  0.2  0.0  0.1 2.53 |    1.65    1.64    1.10 |  99.4  99.2  99.5  99.2  99.9  99.8  99.7  99.5  99.8
Wide   8 4.05  613  4603  5.2  5.4  0.7  6.4 2.02 |   13.21   12.30    5.31 |  93.1  98.3  97.6  99.0  99.5  99.4  98.8  99.4  99.7
Wide  16 4.07  645  4541  9.6 10.2  2.1 11.7 2.00 |   26.38   22.93    5.39 |  86.9  95.5  93.9  98.6  99.3  99.1  96.9  97.1  98.1
Wide  32 4.20  704  5373 17.7 18.1  8.9 26.9 2.01 |   50.20   38.14    5.31 |  76.0  78.0  86.0  93.2  98.0  96.5 123.6 102.0  95.8
Dict   1 7.46  261  2610  2.7  0.2  0.0  0.3 4.47 |    7.50    7.12    4.27 |  95.0  95.2  97.8  94.9  98.9  99.1  99.1  97.8  99.0
Dict   8 2.74 1830  8974 30.3 13.0  2.0 29.8 0.72 |   59.85   47.29    8.62 |  79.0  93.0  96.4  94.9  96.1  97.8  95.5  97.7  98.8
Dict  16 2.35 2416 10772 46.2 35.8  5.7 50.2 0.31 |  119.53   65.67    7.59 |  54.9  59.9  86.5  93.1  92.4  95.8  89.1  96.7  96.5
Dict  32 2.40 1903 12855 46.3 58.1 13.5 66.5 0.30 |  222.88   68.52    5.81 |  30.7  30.0  43.8  87.0  58.9  81.3  72.2  88.7  87.9
Files  1 5.93  282   913 16.7 16.4  0.0  4.6 2.00 |  172.10   94.15   44.53 |  54.7  50.6  64.6  48.4  89.4  90.0  88.4  63.3  89.5
Files  8 7.89  606  3726 39.7 22.7 61.8 35.6 2.00 | 1339.22   76.17   32.34 |   5.7  12.2  16.2  39.5  13.5  26.8  17.6  54.8  75.2
Files 16 8.66  582  3619 39.5 11.4 80.1 32.7 2.00 | 2611.94   55.13   24.14 |   2.1   4.5   6.3  25.1   7.1  12.4   8.3  37.1  45.0
Files 32 8.72  600  4023 38.7  5.4 90.5 30.9 2.00 | 3356.34   51.70   17.32 |   1.5   2.9   2.7  23.6   4.8   7.6   6.0  31.6  32.8
More   1 11.50  429  1362  3.8  0.5  0.0  0.4 5.00 |    7.37    6.70    3.08 |  90.9  91.1  97.3  91.0  99.2  99.4  99.0  97.3  99.0
More   8 7.31  592  2725 27.8  6.5  0.1 16.5 2.58 |   58.83   53.63    8.01 |  91.2  91.3  95.7  91.4  96.0  98.0  95.4  96.0  98.2
More  16 4.87 1266  5408 44.7 36.3  8.7 53.2 0.50 |  117.50   62.94    9.76 |  53.6  75.1  91.3  90.8  90.7  96.7  87.0  94.5  95.7
More  32 6.09 1181  6111 47.0 44.4 29.3 48.7 0.29 |  215.85   54.17    8.38 |  25.1  26.3  42.2  82.6  57.2  86.5  58.3  85.8  84.8
```

## What pays

- At 16, IO suffices for Small and Wide. Large needs four too. With resident bytes, both clears 95% for Dict and More. With a separate reader, Dict needs split and More reaches only 94.5% with split. At 32, local suffices for Wide and barely for Small. Large tops out at 94.5%, Dict 88.7% and More 86.5%. Flat gives no reliable gain. Wide's 123.6% reflects a noisy control whose slowest run took 1.49× its fastest.
- The tiny files still miss the target even with a separate part per worker at eight. Joining the four ranges before locking gave 56.6/7.3/2.8/2.0% at 1/8/16/32, or 91/78/47/38% with fused. At 20 µs private work per file, core gave 81/18/9/4%, both 97/76/40/21%.
- A pipelined ≥100 µs delay with IO on short scans gave 95/94/87/57% for Large, 51/10/4/2% for Files and 93/88/65/27% for More against ready raw inputs. These include exposed latency.
- At 64, doubling raw 32 throughput at unchanged measured lock ns/batch demands **235/163/49/330/5233/405%** of one mutex in table order. Four needs 136/93/31/209/3056/215%, both 69/47/19/131/1259/110%. Above 100% is impossible at that cost. Below it leaves handoff and queueing unpriced. No 64-worker timing.

## Reproduction and checks

Three quiet.sh slots from /mnt/nvme/sn/bench/onelock, 32 logical CPUs, Ohm 1.100.0-18 optimized, LTO off, 16 codegen units, six build jobs, scaling-test glibc settings. CSVs there. The second slot hit its 265 s limit during the extra More variants. The third reran that whole subset.

Ratios of median elapsed times with rotated order, nine uninstrumented runs, five for flat/split/fused against their own raw control, five warm engine samples, three short delay runs. Separate medians of three traced scans use Instant just outside acquisition and inside both lock boundaries. Short scans use 1,024 batches (Wide 256), sustained runs multiply by 1/4/8/12 at 1/8/16/32. Files always uses 10,000.

Every replay checked ordered checksum, total input bytes and zero outstanding charges. The reverse-delivery test with late dictionary users passed. All 144 engine scans checked row count and increasing output positions. No engine edits or full engine suite.
