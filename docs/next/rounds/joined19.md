# Joined 19

* a39146741 merges a4d339acb. Keep gather's prefix, scatter and
  delete coordinates, the revision check and one live range index.
* 00a3eec65 merges 7ae25cf47. Prune's picker prices every proof
  against finishing the stretch. Queued and flying bytes can hide
  the first wait. Only queued bytes beyond one trip can hide the
  dependent wait. The shared decoder separates direct inputs from
  dictionary domains. Incremental zone judgement retains key order.
* A physical pull still prices scattered gaps at live depth. The
  picker asks that same gap function whether dictionary entries
  separate from codes. Grow a priority pull backwards too, subject
  to credit, live ranges and the same gap and size limits.
  Keep the pre-assembly split and record prune's sample denominator.
* The new mean-size accessor initially read throughput in the shared
  link layout. The one-worker footer test caught eight pulls instead
  of five. Corrected and checked against the mean of two known reads.
* Removed TRIAL_SHARE, ENTRY_ROWS and BATCH_ROWS. The optional
  dictionary sort compares two entry probes per comparison against
  a code lookup per row. Only RUN_BYTES (16 KiB, grouping neighbouring
  runs) remains in policy.rs. Learning starts at half a hit per trial
  and retries at successive odd credits. Host defaults remain one
  worker, eight reads, 1 GiB and unbounded batch size. Link priors
  are 100 µs at 3 GB/s local and 30 ms at 1 GB/s remote.

## 21fbfa376 against 00a3eec65

Ohm release at eight workers. All 65 on each host and format, two
more alternating pairs for the 82 of 260 comparisons whose first CPU,
reads or bytes changed by over 10%. All 848 answers matched the stored
hash and each other for the same host, format and query.

Sums of query medians, using the single pair where it stood.

| Set | CPU | Reads | Bytes |
|---|---:|---:|---:|
| TPC-H | +2.1% | +19.2% | +0.04% |
| ClickBench | −0.8% | −2.1% | +0.15% |
| Both | −0.7% | −0.5% | +0.14% |

* TPC-H Parquet reads rose 33.5% in DataFusion and 21.6% in DuckDB.
  Most extra requests were column and offset indexes with no payload
  saved. In a DataFusion T9 trace none of 137 maps decided any rows.
* Vortex C22 pulled URL earlier. Bytes rose 19.6% and 16.6%.
  C23 saved 52% and 46% of bytes, 41% and 36% of CPU respectively.
* DuckDB Vortex C33 and C34 have no tests. Reverting just pruning's
  demand changes in a diagnostic build brought reads from 1636 and
  1651 to 1355 and 1336, near the original 1354 in both.

Raw samples and summary.csv in bench/j15plan/j19results. Per-query
losses, trace evidence and limits of attribution in bench/j15plan/prune-losses.md.
Targeted tests passed (112 plus 11 link, one ignored microbenchmark),
all five generators at 2,000 cases and 20 Loom models. No full suites
or clippy.
