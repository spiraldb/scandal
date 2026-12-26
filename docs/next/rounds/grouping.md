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
One Goal::Advice competes before output. Slots::tested and the generation snapshot
cover plain and dictionary inputs. Only fully projected tests discount input work.
