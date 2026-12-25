# Worker affinity experiment

The host keeps one hint per worker. Handover ends the step after exploration. It allows the same worker to claim again on the next step. The decision to keep affinity depends on quiet-machine timing.

## Reproduction

Run in this worktree. These are local Ohm checks with the round's release overrides. The last command is for the orchestrator on a quiet machine. Omit the counter feature for timing. For reportable production timings follow the round's stock release toolchain rule.

```bash
(
  set -eu
  test -x "${RUSTUP_HOME:-$HOME/.rustup}/toolchains/ohm/bin/rustc"
  . /mnt/nvme/sn/ohm-env.sh
  export CARGO_BUILD_JOBS=6
  export CARGO_TARGET_DIR="$PWD/target"
  export CARGO_PROFILE_RELEASE_LTO=off
  export CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
  cargo +ohm test --release -p scandal-next --test sim --no-run --message-format=json |
    python3 -c 'import json,sys,shutil; shutil.copy2(next(x["executable"] for x in map(json.loads,sys.stdin) if x.get("executable") and x["target"]["name"]=="sim"), "target/oracle")'
  for mode in Off Adjacent AdjacentAndSticky Handover; do
    SIM_MODE=$mode SIM_CASES=5000 target/oracle --exact oracle::oracle oracle::oracle_on_threads --nocapture --test-threads=1
  done
  export MALLOC_MMAP_THRESHOLD_=1000000000
  export MALLOC_TRIM_THRESHOLD_=100000000000
  export CASES=1k,32k,wide,dict,filter
  export MODES=Off,Adjacent,AdjacentAndSticky,Handover
  THREADS=1,8,32 REPEATS=1 cargo +ohm test --release -p scandal-next --features role-counters --test scaling -- --ignored --nocapture
  CASES=32k THREADS=1 REPEATS=1 cargo +ohm test --release -p scandal-next --test scaling -- --ignored
  # Quiet machine only
  THREADS=1,8,32,64,128 REPEATS=9 cargo +ohm test --release -p scandal-next --test scaling -- --ignored --nocapture
)
```

Each repeat runs every mode with a rotating start. Timing prints median, minimum and maximum in ns across repeats. The harness replaces the direct comparison and immediate-read and ordered variants with resident lending throughout. It checks output lengths. The two oracles check row semantics against their reference, including the existing allowances for cancellation, errors and unordered limits.

All cases have 16 Mi rows and 128 Ki rows per group. The first two have four packed columns. The other cases have 1 Ki rows per page. Wide uses 32 separate buffers with four patterns repeated. Dict decodes byte codes using one shared 256-entry cell per group. Filter keeps the first 1,280 rows of each group, or 0.977%, and projects all four columns.

Off retains the original choice. The other modes prioritize a ready head and try the physical end of the last batch when choosing among ready batches. Sticky also defers new exploration when another explorer is active and work is ready, unless this worker last explored or the frontier is the head. An inline batch counts as decoding. Handover uses adjacency without stickiness. All three revert to Off for ordered, limited or dynamic scans.

## One instrumented pass

At 32 workers, summed over five cases, Adjacent raised same-worker adjacent batch starts from 6 to 1,054. The scan still took 6,079 locks against 6,108 for Off. Sticky lost more than half that adjacency and woke workers 444 times against 308 for Adjacent. Handover cut role changes to 1,023 from 1,251 for Off, yet took 6,666 locks. At one worker Handover added exactly 640 acquisitions, one per lost inline continuation.

Two surprises complicate interpretation. Even one worker got much more adjacency with the hint. Prioritizing the runnable head changes the order of work before the keyed lookup matters. And filtering kept 163,840 rows yet borrowed the full 256 MiB. These data show identical lending across modes, but do not establish that pruning is equally good on files with evidence or real I/O. No mode has passed the quiet-machine gate yet.

Every run issued zero reads and read zero bytes through the transport. Resident spans and bytes were constant for every mode and worker count.

| Case | Lends | Bytes lent |
|---|---:|---:|
| 1k | 65536 | 268435456 |
| 32k | 2048 | 268435456 |
| wide | 524288 | 2147483648 |
| dict | 16384 | 16777216 |
| filter | 65536 | 268435456 |

Adjacent counts batch claims at the previous physical end on this worker, including batches with no surviving output. Inline counts direct transitions from exploration into a newly ready batch. Switches count transitions in either direction between exploration and batch work. Locks count scan state acquisitions. Wait columns sum acquisition latency in nanoseconds over workers, including uncontended overhead and preemption. Registry covers Reads.inner. Wakes count host callbacks. Idle counts empty steps returning Idle. Continue can represent productive work. The machine was busy, so the wait sums are diagnostic only.

```text
case workers mode outputs adjacent inline switches locks scan_ns registry_ns wakes idle
1k 1 Off 512 130 128 255 1153 113892 143 0 0
1k 1 Adjacent 512 511 128 255 1153 106414 73 0 0
1k 1 AdjacentAndSticky 512 511 128 255 1153 99176 60 0 0
1k 1 Handover 512 511 0 255 1281 113084 73 0 0
1k 8 Off 512 4 128 249 1172 21458972 2085 12 12
1k 8 Adjacent 512 297 128 248 1172 21163226 1848 12 12
1k 8 AdjacentAndSticky 512 96 128 253 1174 43535440 1370 14 14
1k 8 Handover 512 5 0 241 1302 6884283 2562 14 14
1k 32 Off 512 1 128 237 1237 560579435 9972 53 53
1k 32 Adjacent 512 223 128 240 1237 563533006 6224 53 53
1k 32 AdjacentAndSticky 512 80 128 243 1264 621868769 7449 80 80
1k 32 Handover 512 2 0 210 1367 842797763 6956 55 55
32k 1 Off 512 130 128 255 1153 103512 220 0 0
32k 1 Adjacent 512 511 128 255 1153 107899 224 0 0
32k 1 AdjacentAndSticky 512 511 128 255 1153 98468 139 0 0
32k 1 Handover 512 511 0 255 1281 102403 145 0 0
32k 8 Off 512 2 128 250 1169 41565594 2010 9 9
32k 8 Adjacent 512 233 128 250 1171 54686289 1394 11 11
32k 8 AdjacentAndSticky 512 224 128 252 1170 47756929 1776 10 10
32k 8 Handover 512 2 0 248 1297 24548346 1562 9 9
32k 32 Off 512 1 128 243 1221 501234169 7235 37 37
32k 32 Adjacent 512 187 128 247 1221 198061516 6854 37 37
32k 32 AdjacentAndSticky 512 32 128 248 1236 509759532 5536 52 52
32k 32 Handover 512 0 0 209 1353 570756006 5132 41 41
wide 1 Off 512 130 128 255 1153 183846 36 0 0
wide 1 Adjacent 512 511 128 255 1153 234563 38 0 0
wide 1 AdjacentAndSticky 512 511 128 255 1153 256980 47 0 0
wide 1 Handover 512 511 0 255 1281 227392 57 0 0
wide 8 Off 512 4 128 248 1174 143260377 652 14 14
wide 8 Adjacent 512 279 128 248 1174 34474211 1142 14 14
wide 8 AdjacentAndSticky 512 122 128 251 1173 108199826 695 13 13
wide 8 Handover 512 3 0 241 1300 10806161 934 12 12
wide 32 Off 544 2 160 305 1366 2217661634 4429 86 86
wide 32 Adjacent 537 193 153 292 1346 7761507704 6155 87 87
wide 32 AdjacentAndSticky 512 56 128 244 1299 140136184 7441 115 115
wide 32 Handover 525 1 0 215 1438 39540707 5904 74 74
dict 1 Off 512 130 128 255 1153 59503 48 0 0
dict 1 Adjacent 512 511 128 255 1153 58909 35 0 0
dict 1 AdjacentAndSticky 512 511 128 255 1153 79580 40 0 0
dict 1 Handover 512 511 0 255 1281 64039 36 0 0
dict 8 Off 512 0 128 248 1173 696791 840 13 13
dict 8 Adjacent 512 267 128 248 1174 513359 768 14 14
dict 8 AdjacentAndSticky 512 102 128 251 1174 488261 763 14 14
dict 8 Handover 512 4 0 245 1302 543539 842 14 14
dict 32 Off 512 0 128 229 1254 74393655 3801 70 70
dict 32 Adjacent 512 216 128 227 1253 23306141 6294 69 69
dict 32 AdjacentAndSticky 512 174 128 227 1277 30170835 7201 93 93
dict 32 Handover 512 30 0 187 1368 35143106 6736 56 56
filter 1 Off 128 130 128 255 898 73143 41 0 0
filter 1 Adjacent 128 511 128 255 898 56448 43 0 0
filter 1 AdjacentAndSticky 128 511 128 255 898 56752 42 0 0
filter 1 Handover 128 511 0 255 1026 62527 44 0 0
filter 8 Off 128 2 128 248 926 445091 846 14 14
filter 8 Adjacent 128 269 128 248 924 518097 1061 14 14
filter 8 AdjacentAndSticky 128 149 128 251 931 395258 894 17 17
filter 8 Handover 128 9 0 241 1053 389158 872 14 14
filter 32 Off 128 2 128 237 1030 124282631 12659 70 70
filter 32 Adjacent 128 235 128 234 1022 147343874 8136 62 62
filter 32 AdjacentAndSticky 128 137 128 241 1098 46377865 7433 104 104
filter 32 Handover 128 0 0 202 1140 51457420 5858 62 62
```

## Checks and limits

With the same environment as above, `cargo +ohm test -p scandal-next --no-fail-fast` passed 60 library and six integration tests. Six ignored. The sole failure was the known `a_chunk_that_describes_itself` at pruning.rs line 231, with 160,000 output bytes read before filtering. Left unchanged.

Both oracles passed seeds 0 through 4,999 in every mode. Read totals include fault and cancellation cases. Thread scheduling varies. Handover adds steps, which also changes when step-based cancellation lands.

| Mode | Simulated passed | Simulated reads | Threaded passed | Threaded reads |
|---|---:|---:|---:|---:|
| Off | 5000 | 328508 | 5000 | 292120 |
| Adjacent | 5000 | 327980 | 5000 | 293376 |
| AdjacentAndSticky | 5000 | 327980 | 5000 | 292670 |
| Handover | 5000 | 327913 | 5000 | 291653 |

The 60 counter cells and one-repeat timing smoke at one worker with 32K pages passed. I did not run 64 or 128 workers, full timing repeats, stock release builds, real storage, or the old engine's generated cases. The remaining decision needs a reproducible 10% gain at 32 or more workers with no single-worker, read or pruning regression.

## Timing and result

Ohm release build without LTO, 16 physical cores (32 hardware threads, two sockets), other builds frozen, variants interleaved. Raw output in `data/roles-*.txt`. The code is on `ngates/sn-roles` and is not merged.

Preferring the batch after the last one, **alone**, against today. Median wall time:

| Case | 1 | 2 | 8 | 32 | 64 | 128 |
|---|---:|---:|---:|---:|---:|---:|
| 1k | -1% | -37% | -24% | -16% | -3% | -3% |
| 32k | -2% | -1% | -2% | -4% | -5% | -3% |
| dict | -1% | -29% | -27% | -34% (least: -9%) | -6% | -6% |
| filter | -1% | -28% | -27% | -13% | -2% | -2% |
| wide | -1% | -23% | -21% | -12% | -1% | 0% |

- **Kept**: that hint. No case is slower at any count.
- **Dropped: a ready head before exploring.** Together with the hint, two workers became 6 to 25% slower than today in four of five cases, where the hint alone makes them 23 to 37% faster. By itself it helps two workers in two of three cases and nobody from four up.
- **Dropped: preferring to explore after exploring.** It loses most of the gain and wakes more.
- **Dropped: handing over between exploring and decoding.** 13 to 23% slower at 8 workers and 12 to 19% slower at 32 in every case but 32k, which does not change much.

## What limits scaling now

Against a loop that decodes the same pages directly, with the hint. Ratio of wall time (paired median):

| Rows in group, page | Bytes from | 1 | 2 | 8 | 16 | 32 |
|---|---|---:|---:|---:|---:|---:|
| 128K, 16K | lent | 1.14 | 1.23 | 1.23 | 1.34 | 1.44 |
| 128K, 1K | lent | 1.87 | 1.97 | 2.53 | 2.04 | 1.99 |
| 8K, 8K | lent | 1.30 | 1.31 | 1.87 | 1.43 | 1.52 |
| 1K, 1K | lent | 2.51 | 2.57 | 3.97 | 3.76 | 3.61 |
| 128K, 16K | reads that complete at once | 1.29 | 1.63 | 2.36 | 3.62 | 5.23 |
| 128K, 1K | reads that complete at once | 2.20 | 3.89 | 5.34 | 5.60 | 5.07 |
| 8K, 8K | reads that complete at once | 1.44 | 1.64 | 2.45 | 2.80 | 3.58 |
| 1K, 1K | reads that complete at once | 2.90 | 4.27 | 5.35 | 6.16 | 6.11 |

- With reads, 1K pages take 213 ms on one worker and 185 ms on two. CPU per batch doubles from 114 to 245 us and each batch blocks four times. The hint does not help. The registry is the suspect: its lock covers work for every leaf.
- With 1K groups and lent bytes, 8 workers take 2.9 times the CPU of direct decoding and 4.0 times the wall time, so workers also wait for the frontier.
- The decoder here is far cheaper than a real one (about 0.8 us for a page of 1K rows), so these are worst cases.
