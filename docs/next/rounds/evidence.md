# Cursor evidence

No new kind of evidence or test. Membership is a zone table with its declaring
row range. The chosen test can buy a table, install it in the file proofs and
choose again. One stretch tries an unknown source if even paying the exposed
trip costs less than its possible saving. Later offers use the observed fraction
decided for that condition, column and kind. A miss that decides nothing stops
further paid trials for that generation, even if later groups would differ.

A refinement changes the inputs of an open. Keep the same outer slot and use
the selected children inside it. Price bytes still missing plus the part of a
trip queued bytes cannot cover. Initially the live rows bound the possible
saving. After the first index, estimate covered pages from its mean width.
Uneven pages can fool that estimate. Admission still reserves the coarse size.

Step 1, 6d3db8834 → this branch. DataFusion Parquet cursor, eight workers.
Both compare binaries built with Ohm 1.100.0-18, defaults disabled, release,
16 codegen units, LTO off. Medians of three alternating pairs in one quiet.sh
session using short.py's run.invoke. All answer hashes matched within each query.

| Query | Reads | Bytes | CPU ms | Wall ms |
| --- | ---: | ---: | ---: | ---: |
| C20 | 1141 → 1141 | 2073527812 → 2073527812 | 10360 → 10762 | 1278 → 1356 |
| C23 | 597 → 589 | 451490361 → 458210825 | 1817 → 1869 | 629 → 629 |
| C24 | 433 → 425 | 128429000 → 120256698 | 820 → 740 | 135 → 131 |
| T6 | 239 → 262 | 48156947 → 48158902 | 303 → 297 | 53.3 → 53.8 |

C24 saved 6.4% of bytes. C20 wall rose 6.1%. T6 spent 23 extra reads
for 1,955 more bytes. An earlier T6 CPU regression prompted checking the
smaller of page and survivor counts when estimating coverage.

With SCANDAL_NEXT_ENGINE=cursor, all 29 cursor and four core tests passed,
including 2,000 cases each for generated_cases, generated_cases_on_device and
generated_heaps. All nine shares checks and four damaged-file tests passed.
Three new range tests verified full and one-row scans at 0.1×, 1× and 10×
local latency with identical reads and bytes across guesses, separated pages,
Bloom exclusion, one trial across four groups keeping everything, and skipping
both optional reads when a trip costs more than the chunk.

Parquet differential passed 21 including the unchanged membership test.
The documented list fallback still fails the leaves_opened assertion after
returning the right count. exact_reads was ignored without its external fixture.
No Loom, full workspace, or steps 2–3.

<details><summary>Earlier D33 round</summary>

# Incremental evidence (D33)

A rejecting table now ends a scan while another read is still in flight. A proof that leaves every candidate alive can also withdraw the remaining requests for its filter column. This changes exploration only. A data batch still waits for all its inputs. An issued read may finish after the scan ends.

## Reproduction

On 3e29fcfd all five new tests in `src/tests/incremental.rs` failed with `cargo +ohm test -p scandal-next --lib incremental`.

| Separate arrivals | Before | After |
|---|---|---|
| A rejects every row while B stalls | Idle | Done without B |
| A holds on both pages, only C projected | Second 8-byte table issued | One queued request withdrawn, only 800 bytes of C follow |
| B arrives, then A excludes the second page | Stalled in drain | Reads 400 bytes of C with the third table still out |
| C then A together disprove A < C | Idle | Done without B |
| Values, then zero null count without min or max | Reads 800 bytes of A | Skips A, same 100 output rows |

The sixth test failed on the first implementation. Dropping an offer still left its 8-byte index queued when the plan declared the index with `holding`. Both withdrawal tests now check 16 bytes initially queued and one request withdrawn.

## How it works

- `Visit::look` moves finished sources from pending to ready. Only newly informed conditions run, against the ready tables of the offer. Zones run before values. New null counts can strengthen a values proof. The ledger credits additional decisions without counting the same tested rows again. Findings still go through the existing root clipping and knowledge paths.
- The visit checks which candidates still lack each proof, including facts learned in this pass. Pending sources with no remaining use lose their requests. An explorer waiting for evidence can resume at the first event. A single event and parking each count once, whichever happens first. A slow source drops stale subscriptions on resubscription.
- The previous hold was a strong reference to the slot even before it had a value. This made a declaration indistinguishable from a request in the registry. The cell table now tracks the number of declarations and retains only the completed value. The last declaration releases it outside the lock. A live request for the same cell still owns its slot. This is why the change also touches `resolve.rs` and `reads.rs`. The host API and proof compiler are unchanged.

## Simulator

Debug builds with Ohm and four build jobs. The same simulator counters ran on the base and the change. Each study used `STUDY_SET=held-out STUDY_ADAPTIVE=1` and its own `STUDY_RAW` file. This covers seeds 1001–1024, the short set of adaptive estimates and the 64 KiB fixed window. Each comparison pairs the same workload, link, setting and seed. Times are sums on the virtual clock. A wake counts when a previously parked worker steps after a step notification. An idle wake means that call returned Idle, which can include work done internally before parking again.

The first version used read priority to decide when to wake. Optional refinements have evidence priority too. In the refinement study that changed 122 of 288 runs and increased bytes in 29, despite a total saving of 5,667,316 bytes. Only waits with an actual evidence offer now wake early.

| Study | Runs | Reads | Bytes | Virtual ns | Idle wakes / wakes |
|---|---:|---:|---:|---:|---:|
| Lookup | 288 | 672 | 132,773,760 | 8,412,900,005 | 72 / 2,506 |
| Wide filter | 144 | 121,933 | 27,374,502,024 | 1,679,949,571,853 | 88,754 / 220,840 |
| Refinement | 288 | 46,356 | 34,049,396,682 | 453,298,662,801 | 17,616 / 53,046 |
| Lookahead | 1,440 | 1,610,412 | 231,760,489,482 | 4,139,305,070,878 | 396,249 / 882,610 |
| Changing link | 1,800 | 1,626,478 | 293,893,266,252 | 7,471,487,736,164 | 588,925 / 1,320,223 |

All five raw study files match byte for byte across 3,960 paired runs. The studies use resident zone tables. The randomized oracle also exercises remote evidence.

## Oracle

The simulated oracle used seeds 0–9999. The baseline hit the harness timeout on seed 4524. It passed alone, and its counters are added to the other 9,999 here. The change passed all 10,000 together.

| Counter | Base | D33 | Change |
|---|---:|---:|---:|
| Reads | 938,917 | 935,072 | −3,845 |
| Bytes | 234,122,021,786 | 234,370,017,065 | +247,995,279 (+0.106%) |
| Virtual elapsed ns | 7,173,375,955,123 | 7,153,938,981,117 | −0.271% |
| Simulated worker ns | 217,402,225,416 | 217,425,039,150 | +0.010% |
| Steps | 1,340,426 | 1,359,517 | +19,091 |
| Idle wakes / wakes | 115,376 / 611,063 | 113,687 / 618,894 | 18.88% to 18.37% |
| Cases with bytes read twice | 4,085 | 4,139 | +54 |
| Cases with metadata parsed twice | 909 | 1,080 | +171 |

The randomized cases show a cost that the five studies miss. There are more steps and more total bytes despite fewer reads. Some cases reread data. Those counts alone cannot attribute the byte increase. The simulated worker clock includes the probe and per-step cost, so it does not measure all Rust CPU instructions. The waste counters agreed in all comparable cases. Injected failures reached 252 cases after the change and 251 before. Both runs had 784 cancellations and 1,677 cases with no eligible row.

## Checks

- Both oracles passed seeds 0–9999. The threaded run passed 9,999 together and hit the harness timeout on seed 4524. That seed passed separately with 42,750 reads and 71,801 steps.
- The library passed 95 tests with the existing D23 regression ignored. All five address tests passed. Seven regular simulator tests passed together. The naive reader hit the harness timeout on seed 172 and passed all 300 cases on a separate rerun. No doctests. The ignored resident scaling benchmark was not run.
- All nine Loom models passed under the target-scoped loom flag and the log passed `scripts/check-loom-log.sh`. The new parking race explored four interleavings.
- The reader build refused to share custom-labels even with both Ohm trust variables unset. The retry used those settings with `cargo +ohm -Zohm-defaults=no test --profile ci` and four build jobs. All eight Parquet tests passed, including 2,000 seeds each for single-file and multi-file differential tests.
- The extended Vortex run was terminated by SIGTERM during the randomized comparisons. All six tests passed when the same Ohm-built test binary ran with the default counts of 300 flat and 60 nested files. The 2,000-case Vortex run is unverified.

</details>
