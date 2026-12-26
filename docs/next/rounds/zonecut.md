# Vortex cuts on the SQL hosts

Baseline c0767b8c includes sn-hostserial and sn-slicefix. Hostserial can give
away Concat groups, but Lattice::divide still refuses scalar aggregates within
a struct. Output::cover ends every scalar result at the first table boundary,
even when that table only served the filter. After the first partial, through
also blocks division even if none of the answers covers the remaining rows.

Measure SF1 T1–22 and all 100 ClickBench Vortex files with eight partitions.
Rank C queries by summed positive eight-worker wall loss across the two hosts
on ngates/sn-suite. Count live claims on present and region leases on owner.
