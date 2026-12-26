# Row evidence from host advice

On joined5 (c0767b8c) both hosts already supply Wanted::Candidates.
The split-enabled owner still returned 6,001,215 lineitem rows on DF Vortex T9.
The lattice priced optional metadata but had no row alternative at emit.
No row residual was bound, and learning ignored such an answer.

An infallible snapshot now competes with emit and metadata once the
required predicates have covered a projection. It adds its marginal bytes
and observed test cost. Rejections save other output work, handoff
(3 ns per field) and a host probe estimated at the test rate.
A paid key at break-even gets a trial unless delivering helps tighten rank.
The ledger learns rejection and cost per scan and generation.
Only exclusions settle. An evaluation key prevents retesting survivors
until a new generation arrives. Opening projected inputs reprices the
choice before decode, including a bound published during the read.

DF Vortex T9 now hands over 319,404 lineitem rows on both arms.
DuckDB Vortex T4 hands over 202,087 rows on both after the single-key trial.
DuckDB Parquet T2 exposed a wait for dictionary size with no subscription
when the codes landed first. After the fix all 20 Parquet joins passed
the DuckDB three-way count run.

Coverage includes sparse multicolumn rechecks, dropping an unselective
probe, late arrival during I/O, tightening during an earlier probe and
out-of-order dictionary reads. SCANDAL_CASE_COUNT=2000 generated_cases
passed 6,250 executions.
