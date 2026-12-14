# Predicate evidence and Parquet scheduling windows

Keep bounded morsels. Use physical row identity to decide which predicates
still need work, and let each column map those rows to its own pages. In this
experiment the measurable I/O win came from **excluding unused columns when
choosing scheduling cuts**. The core changes alone preserved physical counts
in every case. The Parquet change can stand on its own.

## Which work disappeared?

The control is develop at `39deda78`. The engine build adds shared predicate
progress and acquisition planning (#166 and #168). The tip also changes the
Parquet window choice (#169). All three ran the same fixture with the same
30 ms object-store setting and an in-memory control.

Each pair below compares control with tip using the in-memory profile.
The engine column would repeat the control for every physical metric.
The [raw trials](predicate-work.csv) include the object-store profile as well.

| Layout | Output rows | Range reads | Bytes transferred | Nonempty drains | Repeated page decodes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Aligned | 27,840 | 180 → 180 | 495,120 → 495,120 | 123 → 123 | 0 → 0 |
| Misaligned | 27,840 | 288 → 180 | 1,042,112 → 558,960 | 196 → 123 | 236 → 40 |
| Satisfied | 15,360 | 60 → 60 | 312,816 → 246,960 | 4 → 4 | 36 → 0 |
| Clustered | 1,920 | 6 → 4 | 37,044 → 16,464 | 1 → 1 | 5 → 0 |
| Scattered | 1,920 | 192 → 120 | 841,664 → 433,680 | 101 → 63 | 164 → 40 |
| Shared | 27,840 | 288 → 180 | 1,042,112 → 558,960 | 196 → 123 | 236 → 40 |
| Dictionary | 27,840 | 289 → 181 | 850,952 → 437,592 | 197 → 124 | 164 → 40 |
| Asymmetric | 240 | 288 → 180 | 967,664 → 558,960 | 196 → 123 | 200 → 40 |
| Wide | 240 | 360 → 360 | 3,817,520 → 3,817,520 | 244 → 244 | 140 → 140 |

The misaligned control cut 96 windows on a wide unused string column.
The tip cut 60 on the projected row ID. Both touched 260 distinct data
pages. Decoding them 496 vs 300 times produced 1,032,192 vs 552,960 bytes
of uncompressed page bodies. The remaining repeats show where non-anchor
pages still cross windows. A demanded wide predicate kept the same anchor
and all 140 repeats. A scheduling decision cannot guarantee decoder reuse.

The dictionary case spent exactly 61 codec calls and 19,508 bytes of codec
output in both builds. The avoided decodes were on uncompressed pages.
[Decoder counts](predicate-pages.csv) come from separate instrumented runs.
The timing runs only count range intersections with indexed data pages.

## Time and retention

Medians in milliseconds across six trials on a shared Linux Intel Xeon host.
The first batch includes materializing its arrays. Small differences are
descriptive and may reflect host noise.

| In-memory case | CPU control / engine / tip | Wall control / engine / tip | First batch control / engine / tip |
| --- | ---: | ---: | ---: |
| Aligned | 125.97 / 127.96 / 125.47 | 125.91 / 127.98 / 125.59 | 4.95 / 5.15 / 5.15 |
| Misaligned | 199.93 / 202.97 / 126.95 | 200.26 / 202.96 / 126.50 | 4.76 / 4.86 / 4.87 |
| Wide | 266.94 / 268.42 / 262.91 | 267.37 / 268.14 / 262.88 | 5.28 / 5.56 / 5.42 |

With the 30 ms object-store profile, the misaligned scan delivered its first
batch in 148.81 / 150.22 / 93.79 ms and finished in 187.33 / 189.43 /
119.08 ms with memory-backed delivery. Charging 30 ms per nonempty drain
(18 / 18 / 12) gives **727.33 / 729.43 / 479.08 ms** for serial rounds.
The estimate excludes bandwidth, overlap and queueing. See the
[concurrent trials](predicate-locality.md) for overlapping 30 ms waits.

The host accountant peaked at 4 MiB in every run and returned to zero on
drop. Maximum sampled segment bytes for the misaligned object-store case
fell from 899,972 to 475,116. Sampling after dispatch can miss short peaks.
Neither measure captures total process memory.

## What to pursue

* Treat live rows minus valid positive proofs as outstanding demand for a
  WHERE conjunct. Rejections narrow the shared selection. Dynamic acceptance
  expires with its generation. Preserve nullable ancestor and nested row
  mappings. Projected nullable Booleans and arbitrary negation need richer
  truth information.
* Keep the worker's direct execution paths and bounded scheduling. The
  acquisition tests isolate a benefit the file matrix does not exercise.
  Proving one of two 1 KiB pages changes the price of a 300-byte index
  relative to direct evaluation. A projected input still needs its values.
* Prefer local comparisons of avoidable physical reads. Clustered and
  scattered each return 6.25% of rows, yet need 4 vs 120 reads on the tip.
  Full satisfaction removes both filter reads even when output remains.
  Retain the existing predicate order heuristic until a competing policy
  shows lower end-to-end cost on matched inputs.
* Before allowing early output for independently proven rows, measure
  fragmentation, ordering, parallelism and repeated decodes under a memory
  budget. The next comparison should vary worker count and default window
  sizes, use real delayed I/O and include an expensive compressed expression.
  This single-worker Parquet experiment cannot predict those effects or
  establish a speedup for Vortex.

## Reproduction

The three measured revisions were `39deda78`, `afc0db12` and `d9c07b5b`.
In a disposable checkout at each revision, install the same pre-handoff
test and set the simulated object-store preset before compiling.

```sh
git show 3b4a498a:crates/scandal-parquet/tests/predicate_work.rs > crates/scandal-parquet/tests/predicate_work.rs
sed -i '/pub const DEFAULT_OBJECT_STORE_RTT_NS:/s/= [0-9_]*;/= 30_000_000;/' crates/scandal/src/kernel/late_mat.rs
```

The run used Ohm 1.100.0-16, the CI profile and two package overrides. From a trusted
development shell configured as in the repository instructions, run

```sh
cargo +ohm --config 'profile.ci.package.scandal.opt-level=3' \
  --config 'profile.ci.package.scandal-parquet.opt-level=3' \
  test --profile ci --locked -p scandal-parquet --test predicate_work \
  -- --ignored --exact predicate_work --nocapture
```

For the recorded trials, build each binary with `--no-run` and run it with
`--ignored --exact predicate_work --nocapture` pinned to the same CPU (27 here). Rotate builds
through all six permutations. Each invocation emits 18 `work,` rows.
The CSV labels those rows by trial and build. Thread CPU comes from
`/proc/thread-self/schedstat` where available.

Each file has 30,720 rows in one row group. Indexes are resident, the data
cache starts cold and one ordered worker scans with a 256-row target. All
columns have 512-row pages for Aligned. Otherwise the projected ID, a, b
and unused column use 512, 384, 256 and 320 rows per page respectively,
with 512 for dictionary-encoded Zstd b. The usual filter is
`a > 0 AND b > 0`. Wide replaces b with a 96-byte string compared to
`'m'`. Shared also projects a. The fixture checks page starts, ordered
output values, reservation release and absence of reads of the unused column.

To reproduce the decoder trace separately, save the patch from this branch
before switching to the control and tip revisions. Apply
[`predicate-pages.patch`](predicate-pages.patch) with `git apply` in a
disposable checkout containing the test. Run only that test and keep the
`decode,` rows. The patch records successful fast decodes by file offset,
counts dictionary pages separately and fails on fallback reads. Its
synchronized event log invalidates timing measurements. Production builds
contain no trace hooks.
