# Remote reads

## Predictions

* COUNT should expose independent footer reads up to device pressure, like a projection.
  With 20 objects and 64 slots all first requests should fit before any returns.
* When a suffix needs a contiguous prefix, learning its size should save one GET
  on subsequent similar files, with no change for the first wave.
* Independent segments should overlap while a guard waits. When the exposed
  trip costs more than the expected wasted bytes, starting output bytes alongside
  the test should shorten chains without starting an uncovered decode.
* I expect the largest gains on counts and Vortex predicates. The target is at
  most eight of 56 remote comparisons over 5% slower, within 1 GiB of charge.

A directory can cut before its first footer for every emit. The planner test
exposes 19 successive cuts before the first count. A reduction already selected
over dense rows keeps its coverage and running extremum. The last address
owns the empty identity. All 171 lattice tests passed.
