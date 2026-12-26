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

## Single page prediction

Hits 1% makes 1,800 page opens for 1,800 packed chunks. I expect the
Parquet parser to wrap each single page in a redundant concatenation,
requiring extra placement, visits and address probes. Returning the only
page directly after validating the chunk should reduce those costs and
leave page selection and reads intact.

A fixed filter and a direct pack should each be able to borrow the recipe
compiled when the query was bound. I expect at least two avoidable allocations
on each such turn for a closure and a temporary vector of input IDs.

## Diagnosis

The merged count for hits at 1% was 9,072 turns over 900 groups. It made
8,136 successful values including 1,800 evaluations and 900 emits. The same
pass recorded 128,178 planner allocations, 25,122 selection clones, 39,400
work-table operations, 74 offers, 34 transfer quotes and zero expression
lookups. On lineitem LIKE the corresponding figures were 17,806 turns,
41,198 values, 4,395 evaluations, 1,465 emits, 540,097 allocations, 79,207
selection clones, 214,580 work-table operations, 3,315 offers, 257 quotes
and 5,860 expression lookups. These are scan totals including ancestors.

The first tests failed with two evaluations for a plain test, three for a
paid gather and an extra decode each to forward the entry array and assemble
the output dictionary. Fresh leaves probed addresses 258 times for 32 fields.
Clones of a sparse selection rewalked 4,096 runs. Sixteen dictionaries
required 64 expression lookups. With 24 held cells, each acquired 25 more
references. Sharing one frame per field regressed the 105-field allocation
test to 249 allocations. Sharing the declarations alongside the existing
counter avoids that allocation.

The machine denied perf. Callgrind failed in the multiworker clock path.
A zero-clock serial replay of hits_0.parquet at 1% worked. Inclusive
instruction counts for nine groups before the changes were 1,531,101 in
Lattice::next, 242,304 in project, 165,471 in learn, 151,449 in add and
150,833 in choose. The fingerprint path outside the planner took 1,047,663.
At 2332fce8 those figures were 1,459,361, 224,026, 165,422, 121,555,
147,642 and 516,253. This replay includes diagnostic instrumentation.
