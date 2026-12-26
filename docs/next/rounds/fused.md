# Fused sums

On joined5 (c0767b8c), DataFusion T1 Parquet at one took 11,375 M new-core
scan instructions, 6,182 M in DecimalMath. The first engine gives the group
kernel bound expressions on original inputs. The new core evaluated arguments
first. Both now use Slots::fused, including one run for scalar decimal sums.
It interns price × (1 − discount) once per 512 rows. Bounds on every operation
and the longest group prove i64 or i128 safe, including precision-39 carriers.
Nulls and unproved ranges retain ordinary accumulation. Export uses host widths.
Reducing a dictionary once across code pages cut T1 output from 252,840 to
42,140 bytes. Scalar cuts preserve whole-page proofs and ignore filter-only zones.

SF1 TPC-H and 100 ClickBench files (C is zero-based), DF DataFusion, DU DuckDB,
P Parquet, V Vortex. Each pair is first engine / new core (new / owner).
CPU and wall are query ms, medians of three paired rounds after warmup under
quiet.sh, Ohm release without LTO, 16 CGUs, glibc mmap/trim 10^9/10^11.
Ir is millions of guest instructions in scan steps on separate Valgrind runs.
A local VEX counter tracks step entry/return per thread (11,373 M vs 11,375 M
Callgrind on the base). Scheduling under instrumentation can differ from native.

Generated seeds 0–1999 passed, 6,250 executions. Group kernels 65 passed,
one ignored. Random grouped/scalar cases compare both scans and plain arithmetic.
