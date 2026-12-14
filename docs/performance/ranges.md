# Range grouping

The scheduler supplies ranges in index order within one placement,
checks session eligibility and looks up alignment. The coalescing kernel
folds extent, useful coverage and maximum alignment into a tentative
span. Distance still uses the committed span. Pending identities are
emitted in order only when a candidate qualifies. Rejection for excessive
size leaves the tentative span alone. The second direction starts with
the committed span and a new coverage frontier at the seed. Only dispatch
can accept the offer and commit members.

Each direction inspects each candidate once and stages it at most once.
Sparse drains can still repeat the search for every seed. For n pending
neighbors that all miss density within the distance and size limits, the
old attempt visited n² candidates including repeated prefix walks. The
new attempt visits n. A drain drops from the sum of squares to the sum
of integers. Staging uses O(n) scratch. The count control replays actual
dispatch order, counts eligibility calls and infers logical staging
from emission. It projects the old 4,096-neighbor sparse tail after
checking the first attempt and all smaller cases. Drain times below
were measured in full.

The frozen oracle compares membership, order, extent and alignment. The
reverse direction still undercounts some overlaps and can stop before
a long earlier range. The interval oracle checks the lower bound. Valid
ranges must be covered. A preexisting limitation remains for an invalid
request whose exclusive end overflows u64. Saturation can shorten the
physical read. The regression case records that behavior separately.

## Measurements

[Paired results](ranges.csv) use the scheduler from d7659a9 with controls
at ce9dd75 and the production sweep from ac3dfa5d. Separate test changes
added stock presets, warmed small drains and checked the inclusive density
boundary. These measurements predate the port of the sweep to the current
scheduler. The table covers the original four synthetic layouts. They use
1 MiB distance and size limits and a zero unconditional gap. This stresses
the density check. Stock settings accept 15-byte gaps unconditionally.
No stock-policy speedup is inferred.

| Work | Original | Sweep |
| --- | ---: | ---: |
| Sparse attempt, 4,096 neighbors | 27.50 ms | 171 µs |
| Reverse sparse attempt, 4,096 | 20.74 ms | 163 µs |
| Mixed attempt, 4,096 | 27.46 ms | 201 µs |
| Dense attempt, 4,096 | 183 µs | 182 µs |
| Dense attempt, 8 | 487 ns | 510 ns |
| Sparse drain, 512 | 79.12 ms | 5.11 ms |
| Sparse drain, 4,096, single observation | 37.59 s | 306 ms |
| Reverse sparse drain, 4,096, single observation | 28.29 s | 296 ms |

All 16 full-drain cases preserved read counts and bytes. The widest
sparse layouts issued 4,097 one-byte reads. Dense and mixed each issued
one read of 4,097 and 131,072 bytes respectively. At eight neighbors,
the dense attempt cost 23 ns extra and the first sparse drain rose from
93 to 103 µs. Small drain timings include scheduler initialization and
were variable. The later small-drain warmup removes that first use from
future samples.

Six randomized ABBA or BAAB blocks after two warmups excluded the two
longest sparse drains. Process CPU fell from 1.699 s to 84 ms, wall from
1.700 s to 85 ms and peak RSS stayed at 21,020 KiB. The adversarial
cases dominate this matrix. Software CPU sampling at 499 Hz attributed
97% of baseline samples to grouping. The candidate profile included the
two long drains and exposed index lookup and alignment work. The two
profiles used different mixes. No lost samples were reported and the
largest main workload thread gaps were 6.0 and 4.0 ms. These synchronous
controls contain no storage latency.

Raw records on scandal-gcp are in `target/performance/070d211/raw/sweep-r1`,
`raw/r{0,1}-ranges-full.csv`, `raw/r1-counts.txt` and
`traces/r{0,1}-coalescing.*`. Use the [dispatch](dispatch.md) build flags
with the scandal library test target and the tokio feature. Pass
`--prefix range --keys layout,n,phase --metric ns` to scripts/paired.py.
Set SCANDAL_FULL_DRAIN=1 to include both 4,096-neighbor sparse drains.
The ignored controls are coalescing_cost and coalescing_counts. Run with
`--ignored --nocapture --test-threads=1`.
