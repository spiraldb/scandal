# Cost model

Row selectivity alone cannot order filter conditions. Testing rows and assembling output scale with surviving rows, whereas reading and decoding a column scale with pages whether one row survives or twenty thousand.

ScanDAL prices every scheduling choice in expected nanoseconds added or saved. A wrong price costs time and never changes the result: required conditions are still tested where no fact settled them, while advisory [runtime filters](runtime-filters.md) may be skipped because the host rechecks surviving rows.

## Ordering conditions

For each condition we track four per-stretch quantities: `c` is the share of tested rows removed, `e` is the share of [stretches](../reference/glossary.md#stretch "A range of rows in a file that is filtered together.") left empty, `P` is page read and decode time, and `R` is row test time.

For required tests and ranked advice, a Laplace prior starts both rates at `0.5`:

```text
c  =  (rejected + 0.5) / (tested + 1)
e  =  min(c, (cleared + 0.5) / (cleared + nonempty + 1))
```

Here `tested` and `rejected` are cumulative row counts, `nonempty` counts trials leaving at least one row, and each empty residual adds `tested / full` to `cleared`, weighting it by its share of the full stretch so clearing one row in a thousand barely shifts `e`. For priced unranked advice, once a trial has run and host cost is known or observed `c` is zero, we drop the prior to `rejected / tested` and `min(c, cleared / (cleared + nonempty))` because probes fund exploration. History is keyed by condition version, so tightening to a new version resets all counters.

Assuming independence, expected time per stretch is:

```text
T  =  Σ ( Pᵢ · (1 − e₁)⋯(1 − eᵢ₋₁)  +  Rᵢ · (1 − c₁)⋯(1 − cᵢ₋₁) )
```

Output delivery forms the final term, paying output pages on surviving stretches and assembly on surviving rows. On a shared column, the first condition pays its page cost and the second sees zero.

For two freely reorderable conditions on disjoint columns, condition 1 goes first when:

```text
e₁·P₂ + c₁·R₂  >  e₂·P₁ + c₂·R₁
```

When all remaining conditions are unguarded, disjoint, and have `e = c`, this reduces to [Hellerstein and Stonebraker](https://doi.org/10.1145/170035.170078) and we sort by `(P + R) / c`. Otherwise, pairwise swaps can cycle when `e ≠ c`, inputs can overlap, and fallible conditions such as division or checked casts must follow their earlier guards. In general, we insert each condition before delivery at the legal position minimizing `T`, keeping guarded conditions behind their guards.

Clustered values, such as dates or bulk loads, push `e` toward `c`, while scattered values keep `e` near zero. Table 1 evaluates the two-condition rule for a cheap condition with `P = 3 ms`, `R = 0`, `c = 0.9` and a slower one with `P = 5 ms`, `R = 1 ms`, `c = e = 0.8`.

| Passing rows of cheap condition | Cheap `e` | Saved by cheap | Saved by expensive | Runs first |
| --- | ---: | ---: | ---: | --- |
| Spread across every stretch | 0.0 | 0.9 ms | 2.4 ms | Expensive |
| Gathered in one stretch of ten | 0.9 | 5.4 ms | 2.4 ms | Cheap |

*Table 1. How data layout reverses condition order with the same selectivities and costs.*

We compute the order again for every stretch.

## The price of a read

We price a read as transfer time, unhidden round-trip latency, and CPU time divided across effective workers:

```text
bytes / throughput
  +  latency × max(1 / spans, new_reads / D)
  +  CPU_time / W
```

Here `spans = max(1, remaining stretches)` counts open stretches plus those expected in unopened files, and `new_reads` counts fresh physical requests not in memory or in flight. Effective workers are `W = min(workers, spans)`. Effective read depth is `D = max(1, min(depth, parallel))`, bounded by current read depth and useful storage concurrency from [I/O scheduling](io.md). Until the first read drains, `D = ∞`, so `new_reads / D` is zero.

The `1 / spans` term spreads a round trip across remaining stretches, while `new_reads / D` charges each fresh request for one concurrent storage slot. With one stretch left, `spans = 1` and `W = 1`, so it pays the full round trip and full CPU time even on eight workers. Latency, throughput, and concurrency come from [completed reads](io.md), and CPU time from earlier stretches. Subscribing to an in-flight read adds zero to `new_reads` and pays only its remaining wait, while bytes in memory cost nothing.

## Optional facts

A Bloom filter, page index, or separate dictionary is an optional [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") fetched only when expected saving exceeds its `price` per covered stretch. Rejecting a stretch skips this condition and earlier steps, saving `reject`, while later steps would have been skipped anyway. Accepting skips only this condition, and a miss still saves prepaid shared inputs. A stretch joining an in-flight shared fact pays only extra exposed latency over the next test.

A cold fact starts with a `0.5` rejection prior, after which observed rejection, acceptance, and miss rates weight those three outcomes. When observed rates do not cover `price`, credit and debt schedule probes:

```text
credit  =  1  +  age × saving / (saving + price)
debt    =  (tries + 1)² / (successes + 1)
```

Here `saving = reject − price`, `age` is stretches since the last try, `tries` is completed tries, and `successes` sums settled row shares across prior tries, with a full stretch counting as 1. Once `credit >= debt`, we fetch the fact if `p · reject > price` at `p = credit / (credit + debt)`.

Suppose `price = 1 ms` and `reject = 4 ms`, so `saving = 3 ms`. After `tries = 2` failed tries with `successes = 0`, `debt = 9`. At `age = 10`, `credit = 1 + 10 × 3 / 4 = 8.5 < 9`, so we skip it. At `age = 11`, `credit = 9.25 >= 9`, giving `p = 9.25 / 18.25 ≈ 0.507` and `p · reject = 2.03 ms > 1 ms`, so we try it again.

Because `debt` grows quadratically in `tries`, tries for a useless fact grow with the cube root of stretches scanned: at `price = saving / 3`, five tries in 100 stretches and under sixty in 100,000.

## Limits

Conditions are assumed independent, so overlapping filters overstate the second's saving. Within one condition version, cumulative `c` and `e` adapt slowly when layout shifts mid-scan. Because `e` depends on stretch size, a Parquet stretch starting as a [whole row group](overview.md#limits) rarely empties.

Source: [`price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`ledger.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs).
