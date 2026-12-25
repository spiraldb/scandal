# Group exploration measurements

## Reproduction

Run each cargo command in the following subshell, replacing the command at the end.

```sh
(
set -e
test -x "${RUSTUP_HOME:-$HOME/.rustup}/toolchains/ohm/bin/rustc"
. /mnt/nvme/sn/ohm-env.sh
export CARGO_BUILD_JOBS=6 CARGO_TARGET_DIR="$PWD/target" CARGO_PROFILE_RELEASE_LTO=off CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16
MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000 cargo +ohm test --release -p scandal-next --features counters --test scaling group_counters -- --ignored --nocapture
)
```

The counters feature is off by default. The host installs a nanosecond clock on each worker and merges thread-local totals after the drive loop. Wait includes acquisition, hold ends just before unlock. Both include scheduling delays. The benchmark scans 16 Mi rows and four columns three times per cell. Denials use the first applicable reason in order of required bytes, outstanding grants, limit, memory and ready queue. An empty frontier is counted separately.

## Step 1

Both mechanisms appear. At one worker, the 128K/1K scan with 65,536 leaves spends 11.31 ms registering and issuing under the registry lock against 3.07 ms for 8K/8K with 8,192 leaves at almost identical read counts. The 1K/1K case also spends 11.09 ms. Registry waits grow at high concurrency, especially on issue. The small waits at two workers do not explain the CPU increase there.

With no reads at 1K/1K, the median worker totals include 64 grant denials at eight workers and 177 at sixteen. Ready depth was zero and frontier depth one on these calls. The same happens at 8K/8K. At 128K/1K the ready queue instead suppresses exploration and idle workers usually see an empty frontier.

Each column is a median of three runs. CPU and all lock times are sums over workers in ms. Wall ms are indicative only. The last five triples are acquisition count, wait and hold. Idle depth and explorer sums are over idle calls. Peak counts explorers. Only worker decisions count, excluding notification checks.

```text
Group/page Host W CPU Wall Batches Peak Reads Bytes Empty Required Grant Limit Memory Ready Admit Idle SumReady SumFront SumExpl Scan_N Wait Hold Reg_N Wait Hold Issue_N Wait Hold Done_N Wait Hold Other_N Wait Hold
128K/1K Lends 1 268.45 269.32 512 1 0 0 4 0 0 0 0 380 128 0 0 0 0 1153 0.13 2.22 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
128K/1K Reads 1 304.66 304.66 1024 1 4092 268435456 2 1022 0 0 0 0 1023 0 0 0 0 8187 0.52 5.56 1023 0.08 3.77 4092 0.2 7.54 4092 0.24 0.72 1 0.0 0.0
128K/1K Lends 2 454.92 249.8 512 2 0 0 11 0 0 0 0 375 128 2 0 0 1 1156 0.28 3.52 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
128K/1K Reads 2 427.79 232.14 1026 2 3841 268435456 5 1023 0 0 0 0 1025 2 0 0 1 7947 0.73 5.94 1025 0.35 3.83 3866 2.33 10.95 3841 1.71 0.58 1 0.0 0.0
128K/1K Lends 8 490.94 89.81 512 7 0 0 38 0 0 0 0 360 128 14 0 0 7 1174 6.14 4.08 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
128K/1K Reads 8 618.51 115.63 1027 8 3451 268435456 29 1014 0 0 0 0 1026 17 0 0 8 7578 20.2 9.95 1026 24.9 5.15 3843 96.45 20.18 3451 53.11 0.9 1 0.0 0.0
128K/1K Lends 16 463.53 60.54 512 11 0 0 76 0 0 0 0 338 128 30 0 0 15 1198 90.91 4.71 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
128K/1K Reads 16 718.75 114.06 1027 13 3281 269512704 54 1009 0 0 0 0 1018 36 0 0 21 7408 67.35 13.04 1018 110.55 7.26 3930 451.88 26.27 3281 276.42 1.17 1 0.0 0.0
8K/8K Lends 1 97.38 97.89 513 1 0 0 0 0 0 0 0 0 513 0 0 0 0 1540 0.1 1.59 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
8K/8K Reads 1 99.96 100.44 1026 1 4104 268435456 2 1023 0 0 0 1 1026 0 0 0 0 8209 0.39 2.56 1026 0.04 0.88 4104 0.15 2.19 4104 0.15 0.34 1 0.0 0.0
8K/8K Lends 2 199.44 100.28 513 2 0 0 2 0 0 0 0 0 513 2 0 0 2 1543 1.36 2.58 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
8K/8K Reads 2 192.95 97.25 1028 2 3802 268435456 5 1023 0 0 0 2 1028 2 0 0 1 7914 1.43 6.85 1028 0.41 1.92 3849 2.16 5.16 3802 1.43 0.55 1 0.0 0.0
8K/8K Lends 8 174.24 23.94 513 7 0 0 12 0 68 0 0 0 513 80 0 68 211 1627 11.19 4.86 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
8K/8K Reads 8 271.45 57.15 1036 8 3547 290390016 19 1017 0 0 0 0 1036 11 0 0 5 7700 70.96 10.94 1036 23.03 2.56 3962 65.05 8.4 3547 40.71 0.69 1 0.0 0.0
8K/8K Lends 16 198.0 37.42 513 4 0 0 22 0 123 0 0 0 513 148 0 123 457 1703 159.69 4.28 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
8K/8K Reads 16 320.94 56.67 1043 9 3152 320077824 56 1010 0 0 0 0 1043 38 0 0 3 7366 197.12 12.9 1043 55.36 3.03 3749 212.69 9.82 3152 115.31 0.76 1 0.0 0.0
1K/1K Lends 1 390.5 390.93 513 1 0 0 0 0 0 0 0 0 513 0 0 0 0 1540 0.14 3.89 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
1K/1K Reads 1 402.23 402.1 1026 1 4104 268435456 2 1023 0 0 0 1 1026 0 0 0 0 8209 0.51 7.09 1026 0.13 3.68 4104 0.21 7.41 4104 0.19 0.72 1 0.0 0.0
1K/1K Lends 2 401.9 243.89 513 2 0 0 2 0 0 0 0 0 513 2 0 0 1 1543 0.29 4.26 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
1K/1K Reads 2 608.17 326.1 1028 2 3985 268435456 5 1024 0 0 0 2 1028 2 0 0 1 8100 1.03 8.86 1028 0.47 4.85 4001 2.47 12.82 3985 1.44 0.81 1 0.0 0.0
1K/1K Lends 8 490.77 123.26 513 6 0 0 10 0 64 0 0 0 513 73 0 64 335 1620 95.13 5.0 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
1K/1K Reads 8 644.35 171.3 1044 8 4050 268435456 19 1017 0 0 0 12 1044 10 0 0 3 8238 80.39 11.54 1044 41.99 5.45 4312 187.2 19.21 4050 54.24 0.85 1 0.0 0.0
1K/1K Lends 16 605.75 116.72 513 10 0 0 33 0 177 0 0 0 513 217 0 177 1788 1772 105.34 7.53 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
1K/1K Reads 16 801.11 171.67 1048 13 4124 268435456 61 1013 0 0 0 5 1048 41 0 0 13 8373 280.59 18.78 1048 176.89 7.61 4490 660.65 22.64 4124 229.23 1.01 1 0.0 0.0
```

## Step 2

A grant is a forecast. The scan now remembers whether the last nonempty cut with a lender needed any transport. The callback alone cannot tell us this because it can miss. When all of that cut was here and no required bytes are outstanding, the link does not limit concurrent grants. Memory, ready depth and the worker count still do. Missing required bytes restore the normal check. This is a scan-wide prediction, so a mixed cache can still mispredict. Ordered output, a limit or advice keeps the original horizon and the head exception.

The existing claim path splits an opened concat at a child boundary near 32K rows and exposes the suffix before running the prefix. The explorer now advances the same parent visit past each surviving child. It keeps the parent position for retry on a deferred error. The cursor fills compatible batch columns directly, moving leaves and retaining a reference for a crossing leaf. Leaf observations accumulate until the explorer publishes, the fields change, or a consumer of the ledger needs them (conditions or a struct split). The existing publication path registers the batches in one wave. A parked child returns its unused grant for independent scans with a lender, even before the first residency sample, and competes for a new one when ready. Its reads remain charged.

### Regression checks

- `lent_prefix_leaves_work_for_another_explorer` failed before the admission change. While the second group was paused, the next worker failed to output the prefix starting at 33 × 1024 under a one-byte window. It passed after the change.
- `a_parked_group_leaves_its_resident_siblings_runnable` failed before returning parked grants. Only 0 and 1024 were delivered while metadata for 2048 was outstanding. After the fix 3072 also ran and 2048 completed once the read arrived. I extended this test to park both 0 and 2048. Before fixing cold start it delivered nothing. With the fix it delivered 1024 and 3072 before either read and the correct remaining rows afterward.

### Other commands

Use the same subshell above for each command.

```sh
cargo +ohm test -p scandal-next --test scaling lent_prefix
cargo +ohm test -p scandal-next --lib a_parked_group
cargo +ohm test -p scandal-next --features counters --test scaling
cargo +ohm test -p scandal-next --no-fail-fast
SIM_CASES=10000 cargo +ohm test --release -p scandal-next --test sim oracle -- --nocapture
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg loom" cargo +ohm test --profile ci --locked -p scandal-next --features loom --lib loom_ -- --format=pretty --color never >/tmp/groups.loom 2>&1
scripts/check-loom-log.sh /tmp/groups.loom tests::models
STUDY_PHYSICAL=1 cargo +ohm test --release -p scandal-next --test sim study -- --ignored --nocapture --test-threads=1 > /tmp/groups.phys0
# Repeat on the changed code with /tmp/groups.phys1
for i in 0 1; do
  grep '^physical ' /tmp/groups.phys$i | sort > /tmp/groups.sorted$i
done
diff -u /tmp/groups.sorted0 /tmp/groups.sorted1
```

## Checks and limitations

The default-feature crate run still fails the known D23 test `a_chunk_that_describes_itself`. It expected zero output-column bytes before the filter ran and saw 160,000, both before and after. I left that requirement intact. All nine Loom models passed and the CI log check succeeded. I used the target-scoped Loom flag with the same worktree target. No stock-toolchain timing, held-out study seeds, format benchmarks, workspace build, formatting, Clippy or steps 3–5. No changes in plan.rs or resolve.rs. The only changes in reads.rs identify registry lock operations.

## Step 2 measurements

On the first repeat, which overlapped the oracle and study runs, lent 1K/1K at eight workers used 454.84 CPU ms, 191.69 indicative wall ms, eight peak explorers, zero grant denials and eight idle calls. This was before the cold-start parked-child change, which this all-lent workload never exercises. I repeated the matrix after the other checks finished. The machine was shared throughout. The baseline also overlapped other work. Treat even CPU differences cautiously.

At 1K/1K lent, eight workers went from 491 to 444 CPU ms, peak explorers from six to eight, grant denials from 64 to zero, and idle calls from 73 to 12. At sixteen workers, 606 to 534 CPU ms, ten to fourteen explorers and 177 to zero denials. The final eight-worker wall indication was 63.4 ms versus 123.3 here before. This does **not** establish a material gain against the review's 64 ms reference. Stop for orchestrator timing.

### What got worse

Immediate reads at 1K/1K took 819 versus 644 CPU ms at eight workers and 959 versus 801 at sixteen. The eight-worker median bridged more gaps (308,150,272 total bytes versus 268,435,456), unlike the first repeat, which read 268,435,456. The 8K/8K immediate-read case also transferred more at eight and sixteen workers and cost more CPU at one and eight. At 128K/1K two-worker reads cost 451 versus 428 CPU ms. Concurrent registration and issue timing varies. No registry scheduling changes were made. The counter timings themselves also have a cost.

The deterministic studies matched in **all 5,820 cases** on tuning seeds 1–12, including simulated elapsed time. Both sides totalled 5,686,561 reads and 963,456,055,662 bytes. The final rerun used suffix 2 in place of 1 in the comparison commands. Both simulator and threaded oracles passed 10,000 cases each. The same filter also ran the naive reader for 10,000 cases and the repeatability test. The crate run had 61 passing unit tests, one passing scaling regression and six passing simulator tests in addition to the known failure.

```text
Group/page Host W CPU Wall Batches Peak Reads Bytes Empty Required Grant Limit Memory Ready Admit Idle SumReady SumFront SumExpl Scan_N Wait Hold Reg_N Wait Hold Issue_N Wait Hold Done_N Wait Hold Other_N Wait Hold
128K/1K Lends 1 242.92 265.38 512 1 0 0 4 0 0 0 0 380 128 0 0 0 0 1153 0.12 2.0 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
128K/1K Reads 1 265.76 274.44 1024 1 4092 268435456 2 1022 0 0 0 0 1023 0 0 0 0 8187 0.53 4.44 1023 0.08 3.63 4092 0.19 6.43 4092 0.18 0.68 1 0.0 0.0
128K/1K Lends 2 344.22 180.12 512 2 0 0 8 0 0 0 0 378 128 2 0 0 1 1156 0.17 2.47 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
128K/1K Reads 2 451.35 245.78 1026 2 3783 268435456 5 1023 0 0 0 0 1025 2 0 0 1 7889 0.93 6.94 1025 0.41 3.98 3812 2.75 12.11 3783 2.06 0.73 1 0.0 0.0
128K/1K Lends 8 403.24 100.4 512 7 0 0 32 0 0 0 0 366 128 14 0 0 7 1174 52.34 4.0 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
128K/1K Reads 8 588.26 146.91 1027 8 3507 268435456 30 1014 0 0 0 0 1026 21 0 0 7 7630 38.32 10.4 1026 28.21 5.14 3841 137.6 18.3 3507 83.0 0.96 1 0.0 0.0
128K/1K Lends 16 428.96 96.85 512 10 0 0 67 0 0 0 0 344 128 29 0 0 15 1197 327.93 5.6 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
128K/1K Reads 16 439.87 160.1 1010 9 3404 268500992 54 983 0 0 0 0 996 40 0 0 24 7528 243.11 8.54 996 211.62 5.03 3916 987.76 14.84 3404 327.68 0.75 1 0.0 0.0
8K/8K Lends 1 100.69 101.4 513 1 0 0 0 0 0 0 0 0 513 0 0 0 0 1540 0.11 1.69 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
8K/8K Reads 1 129.76 130.5 1026 1 4104 268435456 2 1023 0 0 0 1 1026 0 0 0 0 8209 0.45 3.64 1026 0.07 1.22 4104 0.2 3.14 4104 0.18 0.45 1 0.0 0.0
8K/8K Lends 2 134.82 67.76 513 2 0 0 2 0 0 0 0 0 513 2 0 0 2 1543 0.48 3.51 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
8K/8K Reads 2 172.08 86.71 1028 2 3793 268435456 6 1024 0 0 0 1 1028 2 0 0 1 7905 1.29 6.17 1028 0.38 1.76 3847 2.12 4.59 3793 1.22 0.51 1 0.0 0.0
8K/8K Lends 8 150.65 20.96 513 6 0 0 10 0 0 0 0 0 513 10 0 0 11 1557 12.39 4.55 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
8K/8K Reads 8 282.88 53.2 1035 8 3442 295305216 24 1020 0 0 0 0 1035 18 0 0 6 7602 48.71 11.33 1035 16.74 2.84 3887 60.83 9.1 3442 46.23 0.75 1 0.0 0.0
8K/8K Lends 16 177.94 22.04 513 10 0 0 21 0 0 0 0 0 513 21 0 0 44 1576 138.94 5.86 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
8K/8K Reads 16 313.24 47.79 1044 11 3012 326828032 59 992 0 0 0 0 1044 37 0 0 23 7207 140.25 11.14 1044 47.41 2.83 3651 169.48 8.87 3012 103.25 0.74 1 0.0 0.0
1K/1K Lends 1 289.83 291.15 513 1 0 0 0 0 0 0 0 0 513 0 0 0 0 1540 0.13 2.83 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
1K/1K Reads 1 313.44 313.62 1026 1 4104 268435456 2 1023 0 0 0 1 1026 0 0 0 0 8209 0.45 4.77 1026 0.09 3.36 4104 0.18 5.89 4104 0.17 0.6 1 0.0 0.0
1K/1K Lends 2 311.78 155.98 513 2 0 0 2 0 0 0 0 0 513 2 0 0 1 1543 0.23 3.22 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
1K/1K Reads 2 464.14 242.21 1029 2 3962 268435456 5 1023 0 0 0 2 1029 2 0 0 1 8082 0.73 6.7 1029 0.27 3.84 3975 1.72 9.61 3962 1.13 0.63 1 0.0 0.0
1K/1K Lends 8 443.92 63.4 513 8 0 0 12 0 0 0 0 0 513 12 0 0 12 1559 5.3 4.81 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
1K/1K Reads 8 819.29 146.32 1044 8 3439 308150272 34 1023 0 0 0 9 1044 29 0 8 15 7646 31.42 14.34 1044 30.97 6.1 3766 104.9 23.44 3439 67.21 1.02 1 0.0 0.0
1K/1K Lends 16 534.48 39.4 513 14 0 0 20 0 0 0 0 0 513 20 0 0 49 1575 32.04 6.86 0 0.0 0.0 0 0.0 0.0 0 0.0 0.0 1 0.0 0.0
1K/1K Reads 16 959.12 111.62 1064 16 4102 268435456 51 1038 0 0 0 9 1064 37 0 0 8 8405 20.95 14.95 1064 98.68 6.46 4709 386.21 24.6 4102 323.66 1.4 1 0.0 0.0
```

## Timing on a quiet machine, and the allocator

Raw output in `data/groups-allocators.txt`: this branch with glibc's allocator and with mimalloc, 9 repeats, other builds frozen.

- **Lent 1K groups are faster.** 43 ms at 8 workers, 35 at 16 and 36 at 32, where the core before the host API and this change took 64, 58 and 56 (`rounds/roles.md`). At 1 and 2 workers about the same.
- **The allocator is what stops two workers on 1K pages**, not a lock of the engine. A page's state is allocated by one worker and freed by another, and glibc then locks the first one's arena. A batch blocks 4 times with lent bytes and 11 with reads under glibc, and 0.00 and 0.06 times under mimalloc. Wall time falls from 311 to 182 ms with reads, and does not fall with lent bytes (144 to 152). The answer that does not depend on the host's allocator is state inside the batch (D38).
- **Reads that complete at once are slower since the host API**: 128K/1K at 8, 16 and 32 workers 95, 87 and 92 ms, before 73, 60 and 60 (hint off); 8K/8K at 8 workers 45 ms, before 28. Batches block 5 to 15 times. Lent bytes do not show this, so it is in issuing, completing or notifying, and it is open.
