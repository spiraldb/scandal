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

Parquet and Vortex declare a trailer with its known end. An ordinary Span
requires exactly the stated bytes, so only these parsers opt into a wider
suffix. The lattice remembers the largest contiguous extension requested by
More in this scan, capped by the next object's size. The three-file test
took four reads instead of six. Simultaneous cold requests cannot learn
from one another.

The core exposes the device slots left after queued demand. At a common
segment end an outstanding test can leave its suffix to the next worker.
If the last guard needs a trip, the lattice compares the marginal bytes
at risk with the trip on surviving batches. A Fetch operation on a keyed
cell pins only the spans. An open would parse data before coverage. The
region never subscribes to the fetch result. The ordinary open reuses the
pins if the guard passes. Planner library and simulation checks passed.

The first hits Vortex LIKE trace still shows 21 disjoint GETs on one file.
I expected independent segments to run together. The output and filter
boundaries can disagree, and a dictionary decision inside one segment
still serializes its neighbours. Predict fewer waits by exposing the
independent input spans across those boundaries while retaining the exact
decode selections.

I expect ranked scans to start their trailers in one wave. The host bound
can eliminate outputs but cannot arrive from a job waiting only for its
file description. Counting only prospective outputs against the ranked
worker wave should preserve the existing four-output test.

Prediction for marginal pricing. On a cold filter with a 5,000-byte
exposed trip and a 4,096-byte output, both reads should start. The guard
itself is owed on both paths and cannot raise the risk to 8,192 bytes.

For ranked files I expect the lattice to use the free file minimum as
soon as the footer is present, even before advice has a bound. Otherwise
a first data read can go out for a file already worse than the new
threshold. Expect fewer such reads on lineitem Top 100.

Speculative bytes must leave errors on the ordinary dependency path.
Predict a rejecting guard can finish even if a projected child is
unavailable, including when only the child knows its object names.
