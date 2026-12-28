# Joined28

On joined27, merged joined25, c23p, faults, faraway through f369ebd4d
and adapters through a5eab4798. The candidate is 5a982f159.

* Joined25 cuts every batch in the scan. A dropped partition leaves
  untaken rows for other partitions. There is no private Arrow tail.
* Joined25 counts rising edges in bitmap words for unit pages and can
  visit wider pages directly. No second run counter or T4p merge.
* Kept c23p's grouped key slots and views. For ranked projections I
  compared its packed field with joined25's lazy fields on the same
  merged tree. The latter pass selected rows to page planning and can
  overlap provisional payloads with the last key read. Five DuckDB C23
  pairs gave CPU ratios 0.886 Parquet and 0.967 Vortex. Median Parquet
  bytes fell from 371 to 310 MB. Kept joined25 and both layout tests.
* The shared suffix request uses the pinned revision and charges memory
  on supply. The link sees the original transfer once.
* DataFusion refuses a local fetch on a shared scan and deduplicates
  post-pass filters before Top-N can attach. DuckDB keeps scanning past
  a row limit when the host must still check an unsupported hint.

Eight workers, ab.py. Faults / joined27 on DataFusion Vortex C21 gave
0.966 CPU on dq10 (five pairs) and 0.999 on all files (three pairs).
The single-worker loss did not reproduce.

Candidate CPU / reference at eight workers. Each cell gives Parquet then
Vortex. One pair per comparison, three for Parquet C21 and for Parquet
C23 against joined25. Selected the faster of joined25 and joined27 per
case, including c23p for C23 and C36. All full answers on both arms
matched stored hashes. Logs under bench/j15plan/j28 use alt for 5a982f159.

| Host | Query | joined26 | Faster parent | Parent P / V |
|---|---|---|---|---|
| DuckDB | C23 | .536 / .583 | 1.014 / .943 | 25 / 25 |
| DuckDB | C28 | 1.013 / .950 | 1.008 / .963 | 25 / 27 |
| DuckDB | C36 | .967 / .843 | .977 / .915 | 27 / c23p |
| DuckDB | T9 | .991 / 1.000 | 1.029 / 1.032 | 27 / 27 |
| DuckDB | T20 | .957 / 1.020 | .953 / .953 | 25 / 27 |
| DataFusion | C21 | 1.052 / .974 | 1.050 / 1.018 | 25 / 25 |
| DataFusion | T6 | .897 / .957 | .918 / .962 | 25 / 25 |

Parquet C21 used 1.004 times joined27 CPU in three pairs, about 2.41 GB
on each side. The gap to joined26 predates this merge. I did not isolate
its cause. Vortex C21 was within 2% of the faster parent.

Targeted scheduler, gather, read, group, format and host checks passed,
including the dropped partition, repeated filter, and two lazy layout
tests. Generated Top-N passed 2,000 cases under the fuzz profile.
Clippy passed on touched libraries. Full suites left to integration.
