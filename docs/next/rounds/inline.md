# Inline leaf state experiment

**Update from a quiet machine: both steps work.** The conclusions below were written from a busy machine, where the stalls do not appear. With every other job stopped, 14 scans per cell (base / leaf / pack, glibc; mimalloc for comparison):

| Group | Host | Workers | glibc CPU ms | glibc switches per batch | mimalloc CPU ms | mimalloc switches per batch |
|---|---|---:|---|---|---|---|
| 128K | Lends | 2 | 242 / 206 / 182 | 3.45 / 1.93 / 0.20 | 169 / 162 / 183 | 0.00 / 0.00 / 0.00 |
| 128K | Lends | 8 | 414 / 337 / 270 | 7.31 / 4.49 / 0.47 | 279 / 243 / 270 | 0.04 / 0.04 / 0.04 |
| 128K | Reads | 2 | 335 / 302 / 286 | 3.98 / 2.87 / 1.85 | 212 / 209 / 213 | 0.02 / 0.02 / 0.02 |
| 128K | Reads | 8 | 565 / 514 / 452 | 10.29 / 8.72 / 7.08 | 387 / 363 / 380 | 4.43 / 4.67 / 4.40 |
| 1K | Lends | 2 | 222 / 220 / 243 | 0.00 / 0.00 / 0.00 | 198 / 202 / 207 | 0.00 / 0.00 / 0.00 |
| 1K | Lends | 8 | 337 / 364 / 377 | 0.05 / 0.11 / 0.04 | 317 / 314 / 326 | 0.04 / 0.04 / 0.04 |
| 1K | Reads | 2 | 376 / 332 / 335 | 2.90 / 1.90 / 1.78 | 259 / 251 / 253 | 0.02 / 0.02 / 0.01 |
| 1K | Reads | 8 | 602 / 607 / 514 | 9.92 / 8.91 / 7.08 | 433 / 476 / 453 | 5.11 / 5.94 / 5.40 |

With lent bytes the allocations of leaves are the whole cost: without them glibc is as good as mimalloc. With reads, two causes remain: other objects of a read that cross threads (at two workers), and waits that do not depend on the allocator (four to five per batch at eight workers).

**Packing removes most remote frees. It did not consistently bring glibc down to mimalloc's switch counts.** The page plan and slot each account for exactly one free per leaf, on the same worker as each other. Moving the description alone halves the dominant count. Packing slots by column cuts remote frees on reads by about 90% relative to baseline. It does little for two-worker read switches beyond moving the description. At eight workers it helps most on 128K groups with lent bytes. Keep the plan move as the first experiment for a quiet rerun. I would discard this packing implementation.

**The quiet-machine effect remains unverified.** On this busy host even the unchanged 128K/1K case at two workers gave 0.025 and 0.019 voluntary switches per batch (lent and reads). The [earlier study](data/groups-allocators.txt) saw 4.04 and 10.98. Different worker overlap, allocator history and the harness may matter. Here the scan runs with counters, zeroed input, no interleaved direct decode and other jobs running. Switches count all causes of blocking. These data cannot show that the earlier 4–11 stalls are gone. No other jobs were frozen for this experiment.

## Every exploration allocation freed during batch execution

Base 97ed8b63, 16 Mi rows, four columns, 1K pages, 65,536 leaves per scan. One two-worker stack census per case. Each entry gives **total frees / remote frees**. Sizes are requested bytes, excluding the tracer header and allocator rounding. Zero means the site did not survive to batch execution at that size.

| Allocation site | Bytes | 128K lent | 128K reads | 1K lent | 1K reads |
|---|---:|---:|---:|---:|---:|
| scaling::plan page closure, Arc of Plan | 208 | 65536 / 20480 | 65536 / 22376 | 65536 / 0 | 65536 / 27128 |
| resolve::Slot::new from Column::leaf | 312 | 65536 / 20480 | 65536 / 22376 | 65536 / 0 | 65536 / 27128 |
| Batch::build, Vec of ColumnLeaves | 128 | 512 / 160 | 1026 / 350 | 513 / 0 | 1028 / 425 |
| Column::take in Explore::region, Vec of LeafRef | 160 | 0 | 8 / 4 | 4 / 0 | 16 / 4 |
| same | 320 | 0 | 4 / 0 | 0 | 0 |
| same | 640 | 0 | 4092 / 1396 | 0 | 4096 / 1696 |
| same | 1280 | 2048 / 640 | 0 | 2048 / 0 | 0 |
| scan entry BTreeMap leaf node | 4152 | 21 / 5 | 0 | 0 | 0 |
| scan entry BTreeMap internal node | 4248 | 21 / 5 | 0 | 0 | 0 |

There is no separate Dep or Need allocation to remove. The one span fits in the existing SmallVecs (two input Needs, one input Dep, empty likely lists). Opening the packed values allocates on the decoder. The registry can free member lists on issue, outside this table.

1. **Leaf** consumes the page visit and unwraps its unique plan. Shared plans clone the leaf. The page plan dies on the explorer and the surviving slot grows from 312 to 424 bytes. The census found 65,536 of these slots per scan and zero surviving page plans.
2. **Pack** moves unique slots at registration into a buffer owned by the batch column. Handles contain a shared pointer and index so read delivery still works. The explorer now frees the individual slot allocations. The census found a 440-byte owner and 408 bytes per slot in a contiguous buffer (usually 6,528 or 13,056 bytes) per packed column. LeafRef grows from 40 to 48 bytes. Singletons stay separate, including 16 slots in the 1K reads stack run. There are still temporary per-leaf allocations on the explorer.

## Cumulative changes

Each triple is **base / leaf / pack**. Remote frees count exploration allocations freed on another worker during batch execution per input leaf, median of three traces without stacks. Handoffs vary between runs, especially with two workers. Counting all frees during batch execution including local ones gives about 2.04 / 1.04 / 0.10 per leaf lent and 2.08 / 1.08 / 0.20 with reads. The 1K lent case already returned batches to their explorers.

Switches are voluntary per output batch, CPU is summed worker milliseconds per scan. Each is a separate median of seven scans after one warmup per cell, tracing compiled out. The mimalloc control uses the same executable for each stage.

| Group | Host | Workers | Remote frees/leaf | glibc switches/batch | mimalloc switches/batch | glibc CPU | mimalloc CPU |
|---|---|---:|---|---|---|---|---|
| 128K | Lends | 2 | 0.6133 / 0.3633 / 0.0385 | 0.0254 / 0.0273 / 0.0098 | 0.0020 / 0.0020 / 0.0020 | 287.3 / 282.5 / 277.9 | 325.5 / 298.4 / 278.1 |
| 128K | Lends | 8 | 1.2711 / 0.6277 / 0.0583 | 0.2031 / 0.1426 / 0.0742 | 0.0332 / 0.0293 / 0.0410 | 364.2 / 319.6 / 306.2 | 393.8 / 365.2 / 332.6 |
| 128K | Reads | 2 | 0.2901 / 0.1624 / 0.0315 | 0.0185 / 0.0136 / 0.0156 | 0.0010 / 0.0010 / 0.0039 | 318.0 / 305.0 / 310.1 | 328.9 / 308.4 / 299.4 |
| 128K | Reads | 8 | 1.4857 / 0.7027 / 0.1207 | 0.1323 / 0.0837 / 0.0721 | 0.0156 / 0.0214 / 0.0438 | 377.1 / 349.7 / 346.5 | 361.9 / 367.4 / 358.7 |
| 1K | Lends | 2 | 0.0000 / 0.0000 / 0.0000 | 0.0019 / 0.0019 / 0.0019 | 0.0019 / 0.0019 / 0.0019 | 379.8 / 367.5 / 372.5 | 363.6 / 382.2 / 341.1 |
| 1K | Lends | 8 | 0.0000 / 0.0000 / 0.0000 | 0.0214 / 0.0195 / 0.0195 | 0.0234 / 0.0195 / 0.0195 | 436.9 / 395.3 / 424.1 | 396.2 / 411.1 / 393.9 |
| 1K | Reads | 2 | 0.4931 / 0.2378 / 0.0468 | 0.0253 / 0.0165 / 0.0175 | 0.0010 / 0.0010 / 0.0019 | 434.6 / 394.6 / 395.9 | 385.0 / 407.6 / 387.0 |
| 1K | Reads | 8 | 1.6306 / 0.8001 / 0.1538 | 0.1337 / 0.0941 / 0.0933 | 0.0144 / 0.0163 / 0.0346 | 484.1 / 431.9 / 472.7 | 455.8 / 462.4 / 441.8 |

Including other free phases, 128K reads at eight workers had 1.553 / 0.764 / 0.183 remote frees per leaf. At two workers those were 0.314 / 0.185 / 0.061. Remaining transfers include work in issue and completion. At 1K/1K eight-worker reads, packing increased glibc CPU from 432 to 473 ms relative to leaf alone. Copying state, larger handles and retaining locks and reference counts all cost work. The experiment cannot separate those costs.

Lent runs issued no reads. All read cells had median 268,435,456 bytes. Median glibc reads for 128K groups were 4100 / 4100 / 4098 at two and 4054 / 4067 / 4053 at eight. For 1K groups they were 4112 / 4110 / 4104 and 4118 / 4148 / 4091. Concurrent coalescing varied. At eight workers packed 128K reads reached 49,152 extra bytes with glibc and 8,192 extra with mimalloc.

## Scope and verification

A real version should construct private leaves directly in column storage. Keep the run's delivery result separate, promote crossing leaves before publishing either side and keep shared cells independent. This experiment packs only wholly unique columns. A handle keeps all its sibling slots alive, which can retain discarded requests, bytes and charges through pruning or cancellation. Verify prompt withdrawal, memory limits, single open across cuts and retry after refinement before using this design. The existing monitors remain. No change to the scheduling policy.

With the build settings below, SIM_CASES=2000 and `--lib --test scaling --test sim --no-fail-fast`, the scaling regression and six simulator tests passed including the simulator, threaded and naive oracles. 61 library tests passed. The known D23 test `a_chunk_that_describes_itself` still failed with 160,000 bytes before filtering against zero expected. No Loom, full physical study, old engine generated cases, stock-toolchain timing or workspace run. This is a throwaway prototype for unshared scaling leaves.

## Method

Run on Linux in this checkout with Ohm, the release profile with LTO off and 16 codegen units. No wall-time comparisons. Use the same command with INLINE_TRACE=1 at build time to enable the ownership census. With that binary set STACKS=1 at run time for a separate two-worker allocation stack census. The site rows give group, host, free phase (2 batch, 1 exploration, 0 other), requested bytes, local count, remote count and PCs relative to the executable for addr2line -Cf. For mimalloc run the cost executable directly with LD_PRELOAD=/mnt/nvme/sn/bench/hostapi/mimalloc.so.

```sh
(
  set -e
  test -x "${RUSTUP_HOME:-$HOME/.rustup}/toolchains/ohm/bin/rustc"
  . /mnt/nvme/sn/ohm-env.sh
  export CARGO_BUILD_JOBS=4 CARGO_TARGET_DIR="$PWD/target"
  export CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
  export MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000
  cargo +ohm test --release -p scandal-next --features counters --test scaling inline_cost -- --ignored --nocapture
)
```

Exploration includes registration and publication. Batch execution includes opening, decode, release and advancement. The census prefixes allocations with the explorer's worker ID and optionally the allocation stack. Reallocation counts as a free and an allocation. Counts stop when workers exit and exclude host setup and teardown. Cost builds forward straight to System including realloc. Each scan checks sorted output ranges cover the input exactly once.

For a quiet repeat on this machine the saved binaries are `/tmp/inl-{base,leaf,pack}.cost.bin` and `/tmp/inl-{base,leaf,pack}.trace.bin` while those temporary files remain. Run each with `inline_cost --ignored --nocapture` and the allocator variables above. Lines beginning with `cost` give group Ki rows, host, workers, zero-based repeat, batches, CPU ms, voluntary switches/batch, local and remote frees during batch execution, then remote frees in all phases. Only trace builds populate the last three fields. The worktree contains the packed variant.
