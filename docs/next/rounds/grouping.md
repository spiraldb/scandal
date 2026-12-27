# Grouping across dictionary boundaries

The first engine and new core share the kernel. Both previously discarded completed
partials when their bytes exceeded compressed input. The planner now weighs saved host hashes,
probes and state merges against the cost of gathering run heads.
A region slice keeps the codes. Runs compare codes within each dictionary and
values at boundaries. Scattered keys hash one representative per local code
to unify domains. We price the tuple table first. A DuckDB C16 profile found
the new core hashing dictionary entries just to abandon an oversized table.

T18 also exported join inputs. A projected key can now reject candidates
before decoding other columns. Both sides use the lookup cost learned per generation.
Survivors still need the host check. Hidden columns cause no extra reads.

Ohm release, three alternating pairs per case via quiet.sh, both glibc settings
from onecpu.md. Temporary driver counters summed scan rows. All answers matched.
Cells give median millions of rows first/new and process CPU new/first.
DF is DataFusion and DU is DuckDB. ClickBench used all 100 Vortex files.
V18 and P18 are TPC-H 18 SF1 on Vortex and Parquet.

| Host | Query | 1 | 8 | 32 |
|---|---|---|---|---|
| DF | C15 | 22.89/22.47 1.017 | 22.89/22.47 1.012 | 22.89/22.47 0.984 |
| DF | C16 | 31.91/30.45 1.027 | 31.92/31.13 1.003 | 31.96/31.34 1.080 |
| DF | C17 | 31.91/30.45 1.005 | 31.91/30.90 1.104 | 31.91/31.74 1.063 |
| DF | C35 | 25.29/23.03 0.985 | 25.29/23.03 1.024 | 25.29/23.03 1.047 |
| DF | V18 | 1.65/1.65 0.983 | 1.65/1.65 0.874 | 1.65/1.65 0.849 |
| DF | P18 | 1.65/1.65 1.049 | 1.65/1.65 0.905 | 1.65/1.65 0.922 |
| DU | C15 | 22.89/22.47 1.042 | 22.89/22.47 1.088 | 22.89/22.47 1.070 |
| DU | C16 | 31.91/30.45 0.981 | 31.94/31.19 1.050 | 31.94/30.61 1.023 |
| DU | C17 | 31.91/30.45 0.978 | 31.94/31.32 1.027 | 31.92/31.42 1.003 |
| DU | C35 | 25.29/23.03 1.005 | 25.32/23.03 1.011 | 25.29/23.03 1.041 |
| DU | V18 | 1.65/1.65 1.016 | 1.65/1.65 1.226 | 1.65/1.65 0.982 |
| DU | P18 | 1.65/1.65 1.205 | 1.65/1.65 1.321 | 1.65/1.65 1.251 |

Rows within 10% in 36/36. CPU at most 1.10 in 31/36. Misses were DF C17 at 8,
DU V18 at 8 and DU P18 throughout. At 8 DF C16 used 1,169/1,406 reads and
538.2/537.2 MB. DU P18 used 212/362 reads and 50.0/43.1 MB for 1,650,487/1,650,681 rows.
In a DU P18 profile the integer grouping loop accounted for 22/891 and 27/1,123 samples.
A discarded gather trial cut retained output to 39 MB but still missed CPU.
The remaining CPU gap is unresolved.

Passed 48 randomized null and alias cases with one to three independently chunked keys
against plain grouping, 64 kernel tests, 614 core tests and 2,000 generated seeds
(6,250 variants). One ignore per suite in kernel and core. Excluded known D23 failure.
Owner mode passed 34 DF host tests, 7 DU integrations and 5 native I/O tests.
Both serial SQL files matched at 1 and 8. With object names supplied, the extra DuckDB
reader differential tests passed 8/8 by default and 6/8 in owner mode. Reread and
deleted-extrema checks fail. Owner stats leave bytes_bridged and leaves_opened at zero.

## Grouping on joined6
One `Goal::Advice`, `Slots::tested` and a generation snapshot cover plain and dictionary inputs.
Defer a probe for coalescing only if other bytes remain. The new test failed before this fix.
Ohm 1.100.0-18 defaults off, quiet.sh, three alternating pairs after warmup, medians.
All 50 answers matched. Grouping handoffs were 91.07–100% of first in 36/36. Five of 12 top-k cases exceeded 110%.
Passed 656 library, 168 core, 35 DF, 141 DU, 216 adapter, 7 consumer, 6,250 generated runs and 60 serial pairs.
At 8, T18 and C17 show owner wall/CPU change vs first (= within 5%). C24–26 show owner/first rows/CPU/bytes.

| Host | T18 | C17 | C24 | C25 | C26 |
|---|---|---|---|---|---|
| DF V | +101.8%/−20.6% | =/= | .091/1.237/.802 | 1.247/.440/.997 | .116/.625/.709 |
| DF P | +83.9%/= | =/= | 1.696/.958/.746 | 29.403/1.081/1.000 | .043/.832/.698 |
| DU V | +25.8%/+14.5% | −5.0%/= | .031/1.695/.895 | 2.018/.789/.998 | .422/2.096/.765 |
| DU P | =/+5.8% | =/+11.6% | 4.636/1.240/.920 | .020/1.217/1.000 | .012/1.109/.893 |
