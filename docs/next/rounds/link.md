# Link estimate

Base 6ec9f704. The reference to hostapi.md was unavailable. The local oracle includes
1054099 in reading_ahead_does_not_evict_metadata. That test checks scan results
and memory accounting. slow_link_replaces_disk_preset checks the link itself.

The old estimator requires the queue to reach the estimated bandwidth times the
estimated latency before accepting a lower rate. A large preset and a long first
read can raise the threshold faster than the queue grows.

## Measurement

Run `cargo +ohm test -p scandal-next --test sim -- --ignored --exact study::link_study --nocapture`.
Both policies and all fixed windows start at LOCAL_DISK (100 us, 3 GB/s). The
simulator overlaps delays then serializes transfers. Seed 1, eight workers, no
jitter, 64 MiB budget, six columns with 64 KiB padding per page and four pages
per file. Full uses 64 files and up to 128 concurrent requests. Small uses two
files and at most two concurrent requests. The fixed comparison minimizes virtual
elapsed time over 64 KiB through 256 MiB in factors of four.

## Seed 1054099

Before changing the estimator, slow_link_replaces_disk_preset failed its initial
upper bound of 100 MB/s. Truth is 50 MB/s and 30 ms, or 1.50 MB. The simulator
jitters each delay over 15 to 45 ms. The test now checks rate within 10%, delay
inside that interval and a peak target below the budget.

| Policy | MB/s | ms delay | Final / max target MB | Peak MB | Virtual ms | Reads | MB read | MB wasted |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Base | 3000 | 198.71 | 1073.74 / 1073.74 | 83.51 | 1803.64 | 78 | 83.576 | 0.927 |
| New | 50 | 18.19 | 2.62 / 2.62 | 78.91 | 1820.67 | 96 | 83.058 | 0.409 |
| Best fixed with new estimator | | | 4.19 / 4.19 | 47.27 | 1782.58 | 97 | 83.059 | |

The new target ends at 1.75 times the true bandwidth-delay product. Elapsed
time rises 0.94% and is 2.14% above best fixed (oracle::slow_link_windows).
The old target hit the budget but the scan never allocated a GiB. A smaller
target alone did little for this seed's peak. Read count rose 23%.

## What changed

Only the published initial pair comes from the preset. Each successful read
contributes its length divided by time since the later of issue and previous
delivery. Idle time before issue cannot enter it. Tied or reordered callbacks
use that read's own duration with a one ns denominator floor. A host that
queues a read after accepting it or delays reporting completion cannot be
distinguished from the device with these timestamps.

A read issued since the round boundary and now completed advances the boundary.
Keep the maximum of this and the preceding four-round block. Two individual
rounds lost the peak among the last few tiny reads of 1054099 and ended at
4.26 MB/s. Four rounds per block retained it. The shortest observed duration
less the transfer of that read gives the delay. If the rate cannot explain
even that transfer, use the whole duration. An isolated read alone cannot
identify both. The minimum tracks a low delay under jitter and can stay low
after a permanent increase in latency. Bursts of callbacks can overstate rate.

The target still uses twice delay times the lower of delivery and consumption
plus a share for the workers the device can feed, capped by memory. Keep at
least one batch in that share. Without it, at 100 us and 300 MB/s the target
fell to 119 KB, leaving gaps between batches and raising time 7.3%. At 1 ms
and 30 MB/s the same thing happened. The one-batch floor lets the next read
start while the last of the previous batch is outstanding.

## Controlled results

All 50 constant links finished within 0.32% of true bandwidth and 0.1% of
delay. This is an ideal serialized pipe with exact timestamps. The small
scan had just five reads, with enough overlap to time transfers. It still
took up to 2.80 times best fixed. Learning after the first delivery cannot
undo the initial small batches. Four full and seven small cases missed 1.15.
The same fixed windows won with both estimators, with identical time and peak.

Across 52 cases elapsed time changed by −38.6% to +2.4%. Peak memory rose
29% at 10 ms and 3 GB/s and 18% at 10 ms and 30 or 300 GB/s. These three
finished sooner. On the 100x speedup read count rose 8.9% (962 to 1048).
All runs transferred the same 100,986,880 or 3,155,840 bytes for their table.
On the slowdown the previous short read still sets the delay to 122 us
instead of 100 us. On the speedup the new target ends at 1.19 MB after
peaking at 14.21 MB, down from 67.11 MB on the old policy.

An arrow in a measurement runs from old to new. Single numbers agree to
the shown precision. The last two full rows change true rate at 16.777216
and 1677.7216 ms respectively. BDP is final device bandwidth times base
delay. Target is the final policy target with workers still present. Peak
is the scan's high water mark of accounted bytes. Times are virtual.
MB is decimal throughout, MiB binary.

### Full

| True us | True MB/s | Measured us | Measured MB/s | BDP MB | Target MB | Peak MB | Time ms | Best fixed MiB | Fixed ms | Fixed peak MB | New / fixed |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 30 | 70132 → 1 | 30 | 0.00003 | 4.214 → 0.3945 | 4.339 → 3.945 | 3366 | 1 | 3366 | 1.183 | 1.000 |
| 1 | 300 | 7014 → 1 | 300 | 0.0003 | 4.268 → 0.3951 | 4.339 → 3.945 | 336.8 | 1 | 336.8 | 1.183 | 1.000 |
| 1 | 3000 | 702.3 → 1 | 3000 | 0.003 | 4.806 → 0.598 | 5.128 → 3.945 | 33.86 | 1 | 33.86 | 1.183 | 1.000 |
| 1 | 30000 | 7.781 → 1 | 36639 → 29993 | 0.03 | 3.405 → 3.188 | 5.523 → 3.945 | 6.504 | 1 | 6.494 | 1.183 | 1.002 |
| 1 | 300000 | 1.267 → 1 | 325165 → 299055 | 0.3 | 3.196 → 3.188 | 3.945 | 6.392 | 16 | 6.372 | 17.36 | 1.003 |
| 10 | 30 | 70141 → 10 | 30 | 0.0003 | 4.214 → 0.3951 | 4.339 → 3.945 | 3366 | 1 | 3366 | 1.183 | 1.000 |
| 10 | 300 | 7023 → 10 | 300 | 0.003 | 4.273 → 0.4005 | 4.339 → 3.945 | 336.8 | 1 | 336.8 | 1.183 | 1.000 |
| 10 | 3000 | 711.3 → 10 | 3000 | 0.03 | 4.86 → 0.652 | 5.128 → 3.945 | 33.87 | 1 | 33.87 | 1.183 | 1.000 |
| 10 | 30000 | 14.92 → 10 | 34187 → 29993 | 0.3 | 3.633 → 3.476 | 5.917 → 3.945 | 6.514 → 6.515 | 4 | 6.505 | 4.339 | 1.002 |
| 10 | 300000 | 10.37 → 10 | 257830 → 299055 | 3 | 3.488 → 3.476 | 3.945 | 6.401 | 16 | 6.381 | 17.36 | 1.003 |
| 100 | 30 | 70231 → 100 | 30 | 0.003 | 4.22 → 0.4005 | 4.339 → 3.945 | 3367 | 1 | 3367 | 1.183 | 1.000 |
| 100 | 300 | 7113 → 100 | 300 | 0.03 | 4.327 → 0.4545 | 4.339 → 3.945 | 336.9 | 1 | 336.9 | 1.183 | 1.000 |
| 100 | 3000 | 801.3 → 100 | 3000 | 0.3 | 5.4 → 1.192 | 5.523 → 3.945 | 33.96 | 4 | 33.96 | 4.339 | 1.000 |
| 100 | 30000 | 121.5 → 100 | 30504 → 30000 | 3 | 7.042 → 6.354 | 9.073 → 7.101 | 6.574 → 6.731 | 4 | 6.595 | 4.339 | 1.021 |
| 100 | 300000 | 99.52 → 100 | 56866 → 299736 | 30 | 6.339 → 6.354 | 7.101 | 6.652 → 6.654 | 16 | 6.471 | 17.36 | 1.028 |
| 1000 | 30 | 71131 → 1000 | 30 | 0.03 | 4.274 → 0.4545 | 4.339 → 3.945 | 3367 | 1 | 3367 | 1.183 | 1.000 |
| 1000 | 300 | 8013 → 1000 | 300 | 0.3 | 4.867 → 0.9945 | 5.128 → 3.945 | 337.8 → 338.4 | 4 | 337.8 | 4.339 | 1.002 |
| 1000 | 3000 | 1701 → 1000 | 3000 | 3 | 10.8 → 6.592 | 11.44 → 8.679 | 35.53 → 35.06 | 4 | 35.14 | 4.339 | 0.998 |
| 1000 | 30000 | 1070 → 1000 | 28761 → 30000 | 30 | 37.38 → 35.14 | 37.87 → 38.26 | 9.084 → 8.974 | 64 | 7.746 | 66.27 | 1.159 |
| 1000 | 300000 | 1006 → 1000 | 37476 → 299985 | 300 | 35.32 → 35.14 | 37.87 → 38.26 | 9.54 → 8.732 | 64 | 7.921 | 66.27 | 1.102 |
| 10000 | 30 | 80131 → 10000 | 30 | 0.3 | 4.814 → 0.9945 | 5.128 → 3.945 | 3376 → 3382 | 4 | 3376 | 4.339 | 1.002 |
| 10000 | 300 | 17013 → 10000 | 300 | 3 | 10.27 → 6.394 | 11.44 → 7.101 | 350.9 → 347 | 16 | 347.4 | 17.36 | 0.999 |
| 10000 | 3000 | 10701 → 10000 | 3000 | 30 | 64.8 → 60.59 | 47.34 → 61.14 | 68.08 → 52.79 | 64 | 44.45 | 66.27 | 1.187 |
| 10000 | 30000 | 10057 → 10000 | 4305 → 30000 | 300 | 67.11 | 56.81 → 67.06 | 53.35 → 32.78 | 64 | 22.79 | 66.27 | 1.438 |
| 10000 | 300000 | 9991 → 10000 | 4098 → 299985 | 3000 | 67.11 | 56.81 → 67.06 | 52.82 → 35.21 | 64 | 24.38 | 66.27 | 1.444 |
| 100 | 3000 → 30 | 801.3 → 121.9 | 3000 → 30 | 0.003 | 5.4 → 0.4018 | 5.523 → 3.945 | 1715 | 16 | 1701 | 17.36 | 1.009 |
| 100 | 30 → 3000 | 72400 → 100 | 3000 | 0.3 | 67.11 → 1.192 | 46.94 → 15.78 | 1697 → 1696 | 4 | 1696 | 4.339 | 1.000 |

### Small

| True us | True MB/s | Measured us | Measured MB/s | BDP MB | Target MB | Peak MB | Time ms | Best fixed MiB | Fixed ms | Fixed peak MB | New / fixed |
|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 1 | 30 | 4361 → 1 | 3000 → 30 | 0.00003 | 26.76 → 0.3945 | 3.156 | 105.4 | 1 | 105.4 | 1.183 | 1.000 |
| 1 | 300 | 220.1 → 1 | 300 | 0.0003 | 0.1913 → 0.3951 | 3.156 | 10.72 | 1 | 10.72 | 1.183 | 1.000 |
| 1 | 3000 | 22.91 → 1 | 3000 | 0.003 | 0.7295 → 0.598 | 3.156 | 1.252 | 1 | 1.252 | 1.183 | 1.000 |
| 1 | 30000 | 3.192 → 1.001 | 29999 → 30000 | 0.03 | 3.258 → 3.188 | 3.156 | 0.3055 | 4 | 0.3055 | 3.156 | 1.000 |
| 1 | 300000 | 1.22 → 1.001 | 299964 → 299985 | 0.3 | 3.195 → 3.188 | 3.156 | 0.2124 | 4 | 0.212 | 3.156 | 1.002 |
| 10 | 30 | 4370 → 10 | 3000 → 30 | 0.0003 | 26.81 → 0.3951 | 3.156 | 105.4 | 1 | 105.4 | 1.183 | 1.000 |
| 10 | 300 | 229.1 → 10 | 300 | 0.003 | 0.1967 → 0.4005 | 3.156 | 10.73 | 1 | 10.73 | 1.183 | 1.000 |
| 10 | 3000 | 31.91 → 10 | 3000 | 0.03 | 0.7835 → 0.652 | 3.156 | 1.261 | 1 | 1.261 | 1.183 | 1.000 |
| 10 | 30000 | 12.06 → 10 | 28358 → 29998 | 0.3 | 3.542 → 3.476 | 3.156 | 0.3258 | 4 | 0.3258 | 3.156 | 1.000 |
| 10 | 300000 | 9.874 → 10 | 116326 → 299708 | 3 | 3.472 → 3.476 | 3.156 | 0.239 | 4 | 0.239 | 3.156 | 1.000 |
| 100 | 30 | 4460 → 100 | 3000 → 30 | 0.003 | 27.35 → 0.4005 | 3.156 | 105.5 | 1 | 105.5 | 1.183 | 1.000 |
| 100 | 300 | 319.1 → 100 | 300 | 0.03 | 0.2507 → 0.4545 | 3.156 | 10.82 | 1 | 10.82 | 1.183 | 1.000 |
| 100 | 3000 | 120.6 → 100 | 2836 → 3000 | 0.3 | 1.244 → 1.192 | 3.156 | 1.464 | 4 | 1.464 | 3.156 | 1.000 |
| 100 | 30000 | 98.73 → 100 | 11633 → 29998 | 3 | 4.593 → 6.354 | 3.156 | 0.5958 | 4 | 0.5958 | 3.156 | 1.000 |
| 100 | 300000 | 96.54 → 100 | 16864 → 299708 | 30 | 6.244 → 6.354 | 3.156 | 0.509 | 4 | 0.509 | 3.156 | 1.000 |
| 1000 | 30 | 5360 → 1000 | 3000 → 30 | 0.03 | 32.75 → 0.4545 | 3.156 | 106.4 | 1 | 106.4 | 1.183 | 1.000 |
| 1000 | 300 | 1416 → 1000 | 3000 → 300 | 0.3 | 9.09 → 0.9945 | 3.156 | 12.84 | 16 | 12.31 | 3.156 | 1.043 |
| 1000 | 3000 | 1022 → 1000 | 3000 | 3 | 6.723 → 6.592 | 3.156 | 4.164 | 16 | 2.843 | 3.156 | 1.464 |
| 1000 | 30000 | 982.5 → 1000 | 3000 → 29998 | 30 | 6.487 → 35.14 | 3.156 | 3.296 | 16 | 1.897 | 3.156 | 1.738 |
| 1000 | 300000 | 978.5 → 1000 | 3000 → 299708 | 300 | 6.463 → 35.14 | 3.156 | 3.209 | 16 | 1.802 | 3.156 | 1.781 |
| 10000 | 30 | 14360 → 10000 | 3000 → 30 | 0.3 | 67.11 → 0.9945 | 3.156 | 126.6 | 16 | 116 | 3.156 | 1.092 |
| 10000 | 300 | 10416 → 10000 | 3000 → 300 | 3 | 63.09 → 6.394 | 3.156 | 39.84 | 16 | 21.31 | 3.156 | 1.870 |
| 10000 | 3000 | 10022 → 10000 | 3000 | 30 | 60.72 → 60.59 | 3.156 | 31.16 | 16 | 11.84 | 3.156 | 2.631 |
| 10000 | 30000 | 9982 → 10000 | 3000 → 29998 | 300 | 60.49 → 67.11 | 3.156 | 30.3 | 16 | 10.9 | 3.156 | 2.780 |
| 10000 | 300000 | 9979 → 10000 | 3000 → 299708 | 3000 | 60.46 → 67.11 | 3.156 | 30.21 | 16 | 10.8 | 3.156 | 2.797 |

## Jittered workloads and regressions over 3%

The controlled sweep understates the cost of using a minimum. With 50% to
150% jitter the minimum heads toward half the mean. Two such delays can
leave the pipe short. Full scans on object storage took **27% longer** by
median paired time, and many small files on the slow device took **17%
longer** with the preset. Tightening top k took 22% less on NVMe and 32%
less on the slow device with the preset, with less waste. There was no
slowdown over 3% for either lookup workload.

I also tried raising GAIN from two to three. The object full scan then lost
only 1.9%, but the larger first wave cost 16.9% on the slow selective filter
and 13.5% on its ordered limit with the preset. The filter read 17% more
bytes. In the controlled matrix three rounds also cost 3.4% at 1 ms
and 30 GB/s, and raised peak memory up to 42% over baseline.
With the correct estimate the slow filter lost 4.2%, and small files
lost 4.4% on object storage and 5.6% on slow with the preset. I kept two
to limit speculative work when the host's guess is high.

Paired tuning seeds 1 through 12, STUDY_ADAPTIVE=1 and STUDY_RAW, same
estimator instrumentation on each build. This compares adaptive against
adaptive. Only the controlled sweep and seed study swept all fixed windows.
The following rows include every workload with even one seed over 3% slower
or a median paired time or byte change over 3%. Times and bytes are new
divided by old. Pair is the median of seed ratios, medians is the ratio of
median times. Waste is median MB. Object and NVMe start with correct presets.

### Changing link

| Workload | Link | Start | Pair | Medians | Worst | Seed | Bytes | Waste MB |
|---|---|---|---:|---:|---:|---:|---:|---:|
| full scan | object/10 | both | 1.075 | 1.074 | 1.214 | 9 | 1.000 | 0.00 → 0.00 |
| full scan | object/50 | both | 1.067 | 1.066 | 1.073 | 11 | 1.000 | 0.00 → 0.00 |
| full scan | object x10 | preset | 1.168 | 1.176 | 1.220 | 5 | 1.000 | 0.00 → 0.00 |
| full scan | object x10 | correct | 1.178 | 1.175 | 1.200 | 12 | 1.000 | 0.00 → 0.00 |
| selective filter | nvme/10 | both | 0.992 | 1.003 | 1.045 | 11 | 1.000 | 0.00 → 0.00 |
| selective filter | nvme x10 | correct | 0.986 | 0.976 | 1.025 | 4 | 0.957 | 1.18 → 0.00 |
| selective filter | object x10 | correct | 1.065 | 1.062 | 1.222 | 9 | 1.019 | 5.33 → 5.62 |
| ordered limit | object x10 | correct | 0.997 | 1.009 | 1.072 | 2 | 0.998 | 2.17 → 2.37 |
| tightening top k | nvme/10 | both | 0.676 | 0.684 | 0.954 | 4 | 0.761 | 20.42 → 5.03 |
| tightening top k | object/10 | both | 0.709 | 0.713 | 0.953 | 4 | 0.834 | 70.01 → 47.06 |
| tightening top k | object/50 | both | 0.671 | 0.683 | 0.959 | 4 | 0.827 | 70.01 → 47.65 |
| tightening top k | nvme x10 | preset | 0.724 | 0.730 | 0.887 | 4 | 0.456 | 66.29 → 7.40 |
| tightening top k | nvme x10 | correct | 0.892 | 0.873 | 0.962 | 3 | 0.729 | 26.04 → 6.81 |
| tightening top k | object x10 | preset | 0.983 | 0.985 | 1.047 | 1 | 0.928 | 76.16 → 64.82 |
| tightening top k | object x10 | correct | 0.987 | 0.976 | 1.034 | 10 | 0.893 | 43.21 → 34.92 |
| many small files | object/10 | both | 1.030 | 1.030 | 1.149 | 9 | 1.000 | 0.00 → 0.00 |
| many small files | object/50 | both | 1.021 | 1.022 | 1.100 | 9 | 1.000 | 0.00 → 0.00 |
| many small files | object x10 | preset | 1.058 | 1.054 | 1.087 | 5 | 1.000 | 0.00 → 0.00 |
| many small files | object x10 | correct | 0.993 | 0.996 | 1.051 | 4 | 1.000 | 0.00 → 0.00 |

### Lookahead

| Workload | Link | Start | Pair | Medians | Worst | Seed | Bytes | Waste MB |
|---|---|---|---:|---:|---:|---:|---:|---:|
| full scan | object | both | 1.271 | 1.270 | 1.361 | 12 | 1.000 | 0.00 → 0.00 |
| full scan | slow | preset | 1.103 | 1.103 | 1.117 | 9 | 1.000 | 0.00 → 0.00 |
| full scan | slow | correct | 1.109 | 1.109 | 1.139 | 12 | 1.000 | 0.00 → 0.00 |
| selective filter | slow | correct | 1.023 | 1.020 | 1.065 | 9 | 1.021 | 2.96 → 2.96 |
| ordered limit | slow | correct | 0.998 | 0.999 | 1.038 | 8 | 1.000 | 2.40 → 2.40 |
| tightening top k | nvme | both | 0.783 | 0.784 | 0.971 | 4 | 0.768 | 20.13 → 5.03 |
| tightening top k | object | both | 0.918 | 0.928 | 1.073 | 7 | 0.828 | 68.73 → 47.65 |
| tightening top k | slow | preset | 0.678 | 0.683 | 0.918 | 7 | 0.664 | 66.29 → 23.97 |
| tightening top k | slow | correct | 0.888 | 0.887 | 0.966 | 12 | 0.880 | 15.98 → 8.29 |
| many small files | object | both | 1.086 | 1.090 | 1.163 | 6 | 1.000 | 0.00 → 0.00 |
| many small files | slow | preset | 1.170 | 1.195 | 1.210 | 12 | 1.000 | 0.00 → 0.00 |
| many small files | slow | correct | 1.153 | 1.159 | 1.194 | 8 | 1.000 | 0.00 → 0.00 |

### Refined

| Workload | Link | Start | Pair | Medians | Worst | Seed | Bytes | Waste MB |
|---|---|---|---:|---:|---:|---:|---:|---:|
| parquet-like | nvme | correct | 0.985 | 0.996 | 1.042 | 9 | 0.974 | 0.53 → 0.00 |
| parquet-like | object | correct | 0.983 | 1.008 | 1.051 | 3 | 0.998 | 11.78 → 11.58 |
| parquet-like | slow | correct | 0.868 | 0.799 | 0.933 | 5 | 0.887 | 5.39 → 2.33 |

### Wide filter

| Workload | Link | Start | Pair | Medians | Worst | Seed | Bytes | Waste MB |
|---|---|---|---:|---:|---:|---:|---:|---:|
| wide filter | object | correct | 1.047 | 1.052 | 1.117 | 11 | 1.000 | 73.81 → 73.81 |

## Checks

Ohm, jobs 4, worktree target, offline. The simulated oracle passed 9,999
cases of seeds 0–9999 in one invocation. Seed 3762 hit the harness's
60-second timeout with no overlapping freeze. It passed alone, so all
10,000 seeds have passed. In the isolated comparison that seed took
17,290 reads and 83,018 steps against 16,661 and 80,247 before. Reread
bytes went from 0 to 56,160 and metadata reparses from 1 to 1,194. The
estimator does not prevent this extra work under a 1 MiB budget.

`cargo +ohm test -p scandal-next` passed with 90 tests and 10 ignored.
The existing ignored D23 test remains unchanged. No real device, held-out
study seeds, release builds or legacy engine tests were used. The oracle
commands were `SIM_CASES=10000 cargo +ohm test -p scandal-next --test sim -- --exact oracle::oracle` and the same with `oracle::oracle_on_threads`.

The threaded invocation passed 9,982 of 10,000 with 18 timeouts. The machine
froze for 84 seconds near seed 3000. The harness lists only the first 12
timeouts (2953 through 3002). Seeds 2900–3019 all passed after thawing.
I repeated 3000–9999 in groups of 1000 to cover the unprinted seeds. Seed
3762 timed out in the 60-second wrapper again. A temporary direct test of
`run_case(3762, Host::Threads)` passed with all checks, 18,069 reads, 59,287
steps and 947 reparses. The wrapper in the tree is unchanged.

## Dispatch blocker for the reads.rs merge

**Threaded seed 4093 can hang with this estimator.** The grouped retry
caught it, then three of three isolated retries. Three isolated runs with
the original estimator passed. It uses a fixed 1024-byte window and one
worker. Measurements still change gap bridging and speculative reads.
The estimator exposes a bug in withdrawing reads. No scheduling change
is included in this worktree, per the separate merge.

I traced `Reads::take` selecting task 15 before withdrawing its run.
Task 36 is next, so the same-task check breaks. The worker returns idle
with 202,596 bytes queued, no read in flight and no ready task. There
is nobody to wake it. Compare against the first flight actually issued.
I tested this temporary change, then removed it. All three threaded reruns
passed (406–411 reads against 199–201 on the old estimator).

```diff
-        let mut first = None;
         let mut guard = self.inner.lock();
         let inner = &mut *guard;
         while flights.len() < max && !inner.closed && let Some(&(Urgency { at, .. }, seed)) = inner.queue.first() {
-            if *first.get_or_insert(at) != at {
+            if flights.first().is_some_and(|first| first.at != at) {
                 break;
             }
```

This deterministic test in `src/tests/slots.rs` failed before that change
(zero flights instead of one) and passed with it.

```rust
#[test]
fn withdrawing_first_does_not_strand_the_next_task() {
    let reads = Reads::new(LinkEstimate::LOCAL_DISK, None);
    let slot = |offset| reads.cell(Cell::<()>::new(vec![metadata(offset)], |_| unreachable!()).erase());
    let (first, next) = (slot(0), slot(900));
    ask(&reads, &first, Class::Required, 15);
    ask(&reads, &next, Class::Required, 36);
    drop(first);
    let flights = reads.take(1, 0, 0);
    assert_eq!(flights.len(), 1);
    assert_eq!(flights[0].at, 36);
}
```
