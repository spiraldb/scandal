# Directories: rows as addresses (decision 7 of T8)

## Does `RowSet` cost by ranges or by span?

By ranges. `row_sets_cost_by_ranges_and_not_by_span` in `crates/scandal-next/tests/addresses.rs` builds sets over 200 files as ranges, as few points and as many points, once with the files 2^23 rows apart and once 2^40. It runs union, difference, intersection, shift, mask and intersect by rank on every pair of representations and compares bytes allocated.
