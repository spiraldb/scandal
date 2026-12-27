# Top-N in the scan

`Wanted::TopN` takes a nonempty prefix of infallible order keys, direction
and null placement per key, float order, completeness, limit and offset.
It applies to root projections. The host sorts the candidates and applies
offset and limit. A complete order returns up to limit + offset rows.
An incomplete order includes all ties at that boundary. Limit zero takes none.

Each worker keeps an ordered set of encoded tuples and their positions.
Once full it can tighten a shared inclusive tuple by compare-and-swap.
The tuple is a dynamic condition in the existing evidence lattice. Catalog,
zone and page tests can reject rows. Available bounds on leading fields
also order visits. A fallible WHERE disables publication so that skipping
a losing file cannot hide an error. No format changes.

The last ranking turn merges the worker sets. A stretch retires as soon
as it loses its last candidate. Survivors use the same projection slots,
key pages and open file. An early projection still waits for selection
before delivery. Ranking releases admission credit before that wait.

The scan estimates final passing rows N from the share seen so far.
Under random arrival, a local candidate after m passing rows survives
with probability p = min(1, max(m, limit + offset) / N). For n candidates
on a page it estimates the chance of skipping it as (1 - p)^n. It counts
shared unread inputs once and prices transfer, measured decode and the
uncovered share of a trip on the scan link. Clustering and ties can skew
this estimate. Memory is soft. An incomplete order can retain every row.

## Checks

The full-sort oracle ran 2,000 cases covering one to eight workers, filters, deletes, sparse
positions, file groups, offset, large limits and incomplete orders.
Separate tests cover concurrent workers, mixed keys, strings, nulls, NaNs
and signed zeros. With eight catalog entries tied on the leading key,
one read reaches the winner. With four successive improvements the scan
reads each key page once and only the last payload page.

## Host boundary

Base 00a3eec65 includes 2feff0540. Adapters still use their previous paths.
NextExec protects its own fetch against incoming dynamic filters. A fetch
on FilterExec, a coalescer or HashJoinExec above it can still pass one down.
Fetching the first of [1, 2] before joining to {2} must return nothing.
Pushing the join filter below that fetch returns 2. The shared RestoreFetch
guard needs to recognize NextExec subtrees. SortExec already blocks incoming
filters. No host measurements yet.
