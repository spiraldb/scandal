# Uniform text keys on Parquet

The 797 vs 600 CPU ms row in [keys](keys.md) used current Scandal's
SortedProbe. Local file, ten row groups, 10,485,760 rows, 1,024 keys
stratified by rank with seeded jitter, alternate misses. Both arms checked
all 512 projected IDs. One cold trace per build, including open below.
Read joins vary with measured link cost. The earlier timing table excluded open.

| Work | SortedProbe | Scan before | Scan after |
|---|---:|---:|---:|
| Footer and group stats, reads / bytes | 1 / 524288 | 1 / 65536 | 1 / 65536 |
| Additional index reads / bytes | 0 | 5 / 58377 | 7 / 57099 |
| Key reads / bytes including dictionary | 650 / 61709052 | 13 / 61512003 | 13 / 61512003 |
| ID reads / bytes including dictionary | 476 / 44112569 | 51 / 44883118 | 37 / 46073133 |
| Total reads / bytes per key | 1.101 / 103853 | 0.068 / 104025 | 0.057 / 105183 |
| Key pages inflated per key | 0.635 | 0.679 | 0.618 |
| ID pages inflated per key | 0.461 | 0.922 | 0.461 |
| Ordered search comparisons per key | ~26.7 | 1030.4 | 30.4 |

No Bloom filters. The probe's tail covers the indexes. Scan's covers offset
indexes and part of the column indexes. Ten dictionaries per column cost
886,021 key bytes and 10,486,310 ID bytes in each cold run. Probe page
counts use zones and read extents, comparisons replay its gallop on page
boundaries. Scan counts actual inflations and ordered comparisons. In
addition scan checks 9,967 prefixes per key to prove order and handles
151 dictionary rows per key by ordinary membership. The probe assumes
order. Payload reads perform no key comparisons.

When a dictionary was late the scan threw away decoded pages. Ask for
inputs together and defer inflation until prerequisites arrive. This took
695 key and 944 ID page inflations to 633 and 472. An unpriced merge
trial alone used 1,027,128 comparisons. Price both walks per comparison
until both have samples. Decode equal-length PLAIN records at independent
offsets while checking every length, order and UTF-8.

Three paired ab.py rounds, median CPU ratio after / before, one worker.
Uniform text 0.833, clustered text 0.950, uniform integers 0.928.
Against SortedProbe directly, uniform text still costs 1.124 times as
much CPU. Scan builds 16-byte views with validation where the probe can
use four-byte offsets. No special lookup decoder.

Second batch with the same file version took 65 reads / 94,967,091 bytes.
No footer or index reads. Nine embedded key dictionaries previously
bypassed the store. Naming their exact ranges takes repeated physical
dictionary parses to zero. Whole chunks still bring 796,805 dictionary
bytes with the data. Typed arrays are rebuilt per bind.
