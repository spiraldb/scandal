# Predicate evidence qualification

**Retain the existing EWMA order and scheduling windows.** The bounded
alternative missed its target even against orders it could reach. The
dictionary experiment is available per scan and remains off by default.
The cache lifetime change is independent of both policies.

| Decision | Measurement | Disposition |
| --- | --- | --- |
| [Fixed acquisition controls](baseline.md) | Eight domains, best fixed 20 waves, per-domain 16 | There is headroom at unchanged physical cuts. |
| [Replay and ownership](../../SCAN_TESTING.md#stream-completion-and-transfer-settlement) | Five fault controls and reductions, separate final acknowledgement and last alias | Check settlement when asserting that all transport charges are gone. The old CI log cannot identify its last owner. |
| [Dependency bookkeeping](scaling.md) | 43–47% less CPU on the three plain 64-filter scans, all nine physical controls unchanged | Keep the reverse dependencies, inline proof and residual-based retention. |
| [Scoped dictionary evaluation](dictionary.md) | All-match skips 28,672 codes, 12–29% lower wall time in the repeat | Keep opt-in for eligible static dictionaries. [Repeat attribution](repeats.md) gives no reason to add a shared decoded-page cache. |
| [Order selection](order.md) | 29.43% of held-out gap closed, 32.78% against the reachable reference | Both fall short of 50%. Leave the score in the experiment. |
| [Parquet](parquet.md) | 700 delayed runs, 76 diagnostics, separate engine chunk and hard-limit checks | At four workers smaller windows often win first output but lose completion. The long startup tail rules out a universal recommendation. |
| [Vortex](vortex.md) | Resident, buffered NVMe and delayed reads over independent zone and segment cuts | Pressure causes repeat transfers and less concurrency. Compare the native split controls before interpreting latency. |
| [SQL hosts](hosts.md) | DataFusion and DuckDB, same SQL across native and Scandal readers | Judge each query, format and host independently. |
| [Public object store](taxi.md) | DataFusion on public S3 and verified buffered NVMe copies | Small external sample, no latency model. |

## Release and rollback

The host owner constructing a `Scan` controls the dictionary experiment.
An isolated canary may use
`ScanOptions::new().with_partial_dictionary_evaluation(true)` on a known
eligible input. Apply it to the existing options if the scan has other
settings. For a rollback disable it on new scans. Let existing scans
finish or cancel through the normal host lifecycle, then drain the
transport before asserting zero active credit. The
[rollback test](../../../crates/scandal/tests/partial_dictionary.rs)
uses the same resident arrays with pending reads and reversed completions
under both settings. It checks buffer coverage and values. Disabling the
opt-in restores decoding of 28,672 unresolved codes in the all-match case.
The fixture supplies placeholder bytes. No real format canary or deployed
host configuration change was made.

No alternative ordering or window policy is installed. Both settings
already run the merged policies. Skipping optional evidence is independent
and would not undo either decision. A regression in the unconditional
bookkeeping change requires reverting that change or rolling the binary
back to the replay baseline. Keep the matched control build for that
purpose.

Stop a canary immediately for a wrong value, stalled progress or an
unexplained hard-limit or accounting violation. Investigate reproducible
slowdowns above 3% in sustained dense controls or 5% in first output.
Require a targeted 10% improvement or a demonstrated scaling fix before
expanding exposure. Compare native readers only with matching outputs.
A fast isolated result cannot compensate for losses on another format.

## Recheck the measurements

From this directory run `python3 verify.py` for fixed-order bytes, matched
physical controls, CPU, dictionary work and the public sample. Run
`python3 order.py` for the held-out analysis and dispatch audit.
Each linked study describes its own observation interval, raw samples
and reproduction. Process RSS, active transfer credit, retained segment
bytes and host reservations describe different owners. None substitutes
for the others. All simulated remote runs use a 30 ms round trip.
