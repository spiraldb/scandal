# What reaches the host

Prediction before sampling. Q18 pays for short runs and widening sums,
Q15 builds a second table for little reduction, C19 copies strings and
validity, and Q6 should be close on the same compressed input.

Eight workers, SF1 or 10M hits. A separate diagnostic counted frequencies
of 64-bit tuple fingerprints per input batch and unique fingerprints per
worker for the life of the scan. Estimates ignore possible collisions.
Singletons are rows alone in their group within this batch.

| DuckDB | rows | singletons | batch groups | runs | worker groups |
|---|---:|---:|---:|---:|---:|
| Q15 P | 225954 | 142592 | 181066 | 225933 | 74096 |
| Q15 V | 225954 | 176189 | 200038 | 225933 | 74873 |
| Q18 P | 6001215 | 214190 | 1500032 | 1500032 | 1500031 |
| Q18 V | 6001215 | 214214 | 1500075 | 1500075 | 1500053 |
| C19 P | 10000000 | 2996725 | 4925737 | 5211522 | 4924475 |
| C19 V | 10000000 | 2997438 | 4926565 | 5211549 | 4923611 |

Q15 batches contain 63% or 78% singleton rows. Keeping a worker table
would eliminate another 59% or 63% of batch groups, about 67% of raw
rows. That belongs to the new core. On Q18 and C19 the same table saves
under 0.1% of batch groups. C19 has substantial local clustering.

DataFusion Vortex Q15 runs the grouped scan twice. Including warmup,
903,816 input rows yielded 800,137 batch groups and 295,519 worker
groups. Singleton share 78.0%. A worker table would remove 63.1% of
batch groups or 67.3% of singleton states. Counts depend on assignment.

## Same-session cross-check
Short runs disagreed on the size of some gaps. The assumption that five
individual observations suffice was weak. We alternated a48218a9 and
this build in five blocks, each with its own off control. Below are
changes from off, ratio of median process CPU. Each block ran five
pairs per TPC-H query, one per C19. No times compared across sessions.

| DuckDB | previous P | new P | previous V | new V |
|---|---:|---:|---:|---:|
| Q15 | −2.3% | −4.1% | +22.8% | +12.4% |
| Q18 | +0.4% | −7.6% | +11.9% | −1.9% |
| C19 | +2.8% | +3.1% | +17.9% | +13.0% |

C19 V ranged from parity in the shorter [pairs](aggregate-cpu.csv) to
a loss here. The new profile shows 25 signed 64-bit scatter samples,
no HUGEINT adds, 189 in run detection and 298 initializing validity
of 4,143 total. It still emits 6.28M states. Q15 V emits 225,954 states.
The new Q18 V profile has 157 samples finding boundaries and 123 in
ordered_sum out of 2,777. No i64→i128 BigCast samples remain.
