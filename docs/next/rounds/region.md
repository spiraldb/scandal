# Region

Baseline b90160f5 has 6,754 lines under scandal-next/src, including comments and blank lines,
excluding tests/ and test-only items. Ohm refused custom-labels sharing, so builds use
-Zohm-defaults=no with both trust opt-ins unset, ci profile and core opt-level 2.

Before integration both tests passed, including 300 randomized packed files. Temporary mutations
failed separately and were removed. 110 shifted without clipping and returned 17..110 for 17..20.
111 skipped pending deletes with zero columns and kept 6 rows instead of 3. 114 ended the left
half at the next live row, producing 10..16 and 13..20. 147 gave withdrawal 10..20 instead of
10..12 plus 16..17. These were planted failures, not reproductions on unmodified Base3.
