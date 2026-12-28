# Sharing a scan with skew

A further worker must save more row time than dispatch costs. At file
description the available workers share the open and expected stretches,
and each cut pays for testing, assembly and delivery. At delivery the ready
queue gives the competing work, the row count is exact and the tests are paid.
Both calls use the same per-operation timings and dispatch measurement
(initially 1 ns per row operation, 1 µs per turn).
The lane budget rounds down at file description. Six equal stretches on
eight workers take just as long split into twelve half-stretches in two
waves, even before paying for the extra handoffs.
At delivery only the current projection is being split. Each queued task
reserves one seat and the same price applies to the remaining seats.

Each decoded page remembers one answer per stable infallible unary condition.
Three passing tests on 68 rows count 204 values tested, even with four
stretches sharing one page. A projection takes the survivors out of the
mutable selection under the advice lock. A neighbour asking for a shared page
now sees no demand from that stretch. Only the last worker releases inputs,
including when an output parks for credit. Ordered delivery and prefixes keep
their sequence. Workers take host batches or ranges by surviving rank.

On DuckDB Vortex C39, three stretches held 406,063, 194,225 and 122,400
survivors. With five queued tasks the largest can use three workers.
With one worker on that stretch the query took 317 ms in a diagnostic run.
The other extreme is SF1 Q88. The plan has 32 scans and 24 hash joins,
including eight scans of store_sales. In five diagnostic rounds, allowing
early cuts to split six stretches into twelve took 140 ms against 115 ms
with early cuts off. Turning off only the late cuts took 138 ms.
All decoded 208 pages and delivered 68,767 rows. Summed read time was
22–27 ms across runs.
Q52 had the same six stretches, three scans, two joins and 47 decoded pages.
Overcommitting increased reads from 30 to 39 and CPU from 73 to 88 ms.
The wall loss did not repeat consistently.

DuckDB Vortex, eight workers. Median wall / CPU relative to each baseline.
Five rounds in fresh processes, rotating the first arm, 15 rounds for C39
(113–217 ms, median 130). All hashes matched. Raw runs in bench/skew/review/ready.

| Query | trunk | joined38 |
|---|---:|---:|
| C36 | 0.80 / 0.96 | 0.53 / 0.96 |
| C39 | 0.82 / 0.97 | 0.44 / 0.88 |
| Q26 | 0.43 / 0.62 | 1.00 / 1.13 |
| Q50 | 0.56 / 0.85 | 0.94 / 0.91 |
| Q88 | 1.04 / 1.11 | 0.83 / 0.94 |
| Q52 | 1.08 / 1.11 | 1.05 / 0.96 |

Five alternating ab.py pairs gave wall ratios of 0.83 and 0.64 against
trunk for C36 and C39, respectively, and 0.47 and 0.36 against joined38.
