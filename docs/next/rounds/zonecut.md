# Vortex cuts on the SQL hosts

Baseline c0767b8c includes sn-hostserial and sn-slicefix. Hostserial can give
away Concat groups, but Lattice::divide still refuses scalar aggregates within
a struct. Output::cover ends every scalar result at the first table boundary,
even when that table only served the filter. After the first partial, through
also blocks division even if none of the answers covers the remaining rows.

Measure SF1 T1–22 and all 100 ClickBench Vortex files with eight partitions.
Rank C queries by summed positive eight-worker wall loss across the two hosts
on ngates/sn-suite. Count live claims on present and region leases on owner.

First screen on DataFusion matched all 65 answers. Over 5% behind on wall,
13/16 prior T losses and 20/23 C losses persisted. Rechecking the worst 15.
The [paired counts](zonecut.csv) include turn counts and provisional causes from suite-wall.
T6 made 733 scalar batches vs 46. Of 4,696 idle turns, 4,695 saw both queues empty.
C2 reached eight owners yet made 12,177 partials vs 1,500. C7 cut across rejected keys.
T1 reached eight but read 137 times vs 13. In a separate trace 118 gaps were four bytes.
The read fix prices the padding on private required runs against both adjacent pieces
and caps each padded run at one slot of memory. No change to burst or head priority tests.
