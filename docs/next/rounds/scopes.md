# Scopes
Wanted seam changes, smallest first
1. Borrow Inputs.values and Inputs.bytes as slices. Every nonempty owned Vec costs a fresh allocation.
2. Let next fill a reusable Slots list. The bench below gives it prebuilt asks.
3. Give Scope flat inputs and spans with ranges in SlotSpec. Today the frontier allocates vectors
   per declaration, then the core moves them into flat storage and pays to free the vectors.

Token::new takes a Region, facts and an opaque row token. Token::drive drains runnable slots and reports
one round to next. Sink queues tokens, supplies time, cuts or consumes the rows and takes requests.
Return each waiter once through land. No scan, reads, output, head checks or name registry.
The region owns the slot array. Flat input edges link asked users. A cut moves each scope to an Arc
held by the intersecting children. A shared slot's first asker starts one maker. Later hits take no
lock. A weak link to the maker's listeners avoids cycles with parked regions. A shared publication
counter orders results across cuts. Only shared makers increment it. Local slots use a local sequence.
Equal repeats report once per region. A repeated list with nothing left to report is Stuck.
As in serial, a cut with outstanding asks is Stuck. Key collisions are checked among the region's
asks. Detecting serial's KeyTwice across disjoint siblings would need history outside held scopes.
Ready weights are currently ignored. Accounting remains for integration.

Ohm release, LTO off, 16 codegen units, example scopes, --features counts first.
Resident recipes, no spans. Counts include token construction, three rounds and drop, exclude building
the frontier arguments. Total allocations include reallocations and the required recipe argument Vecs.

| slots | recipes | locks | wakes | total alloc | Inputs | remaining |
|---|---|---|---|---|---|---|
| 9 | 9 | 0 | 3 | 8 | 6 | 2 |
| 318 | 318 | 0 | 3 | 216 | 212 | 4 |

Two scopes and a cut cost 12 allocations at either width (159 or 318). Each worker count returned
1,600 correct regions for 40 dictionary makes. All siblings use the same slot, spread across workers.
One quiet.sh session on node 1, three alternating rounds, median summed thread CPU, 12,800 regions
per worker count per round, after cuts. Local builds page arguments on each worker, central on one.
Direct calls the same recipes in declaration order on worker-local arguments with a ready dictionary.

| workers | local ns/region | central ns/region | direct ns/region |
|---|---|---|---|
| 1 | 3826 | 4173 | 2462 |
| 16 | 9230 | 28823 | 2502 |
| 32 | 9549 | 31287 | 2401 |

Expected flat CPU and at most 40 ns/slot on 105 columns. Both missed, as did total allocations.
Removing shared locks on hits was insufficient. Placement of arguments matters, the remaining growth
is unexplained. Wide took 230.1 ns/slot. Even direct took 88.3 including disposal of owned arguments.
40 counts-enabled scope tests passed including 2,000 generated DAGs, plus two target-scoped Loom
models for park vs landing and publication vs subscription. No integrated scan or full trial run.
