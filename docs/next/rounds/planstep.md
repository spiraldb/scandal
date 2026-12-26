# Per-region planning

## Prediction before measurement

Hits 1% should need two description cells, two opens, two decodes, one test
and a pack. I expect at least one extra expression result, over 100 planner
allocations and ten frontier turns per group. I expect at least 30 slot
lookups and ten selection clones, but fewer than one marginal transfer quote
per group. I expect the price of repeatedly placing pages, indexing small
layouts and returning through coverage to exceed expression splitting on hits.

On lineitem I expect a dictionary wrapper on each projected column, a separate
entry array before an entry test, and a second expression result for its gather.
I expect optional page evidence trials to explain extra reads but few recipes.
Reusing the bound predicate, wiring direct inputs to their consumer and avoiding
repeated layout construction should reduce planner CPU and leave codec counts
and answers unchanged. I expect the residual cost of core dispatch and physical
opening to prevent all six pairs reaching 5% through planner changes alone.

## Additional prediction

The serial Callgrind trace attributes 1.05 million inclusive instructions
to selection fingerprints. I expect copies made before the first hash to
walk the same sparse runs again. I also expect a two-column layout to
allocate more than 20 times because three temporary vectors mirror the
submitted layout. Sharing the digest on non-contiguous selections and
writing slots once should remove that work without changing any key.

## Dictionary prediction

Removing the three intermediate results brought lineitem LIKE down to 36,803
recipes, with 5,860 repeated expression lookups. I expect a bound split to
require only two lookups in a sequence of identical groups. I expect each
held cell to retain a full copy of all its siblings and a deferred Parquet
table to require a forwarding cell after decoding. Sharing the frame and
building the dictionary in the decoding cell should remove the quadratic
reference counts and one recipe per table. Page and decoded value charges
must stay separate.
