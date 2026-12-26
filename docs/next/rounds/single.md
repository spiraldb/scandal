# One worker on Parquet

## Prediction before measuring

I expect the same decompressor and physical code decoders at equal page
coverage, and one LIKE on the entries per dictionary on lineitem. I suspect
the cost between decoding and using codes, especially validation or expansion
of a grouped argument, exceeds the difference in the kernels themselves.
I expect three partial rows per full mixed group, fewer where the flags
are constant. I expect hits to spend proportionally more in string matching,
and the sorted half filter to spend almost nothing in the actual comparison.
I expect planning to exceed 60,000 instructions per group on both dictionary
queries. I will compare inclusive calls under a zero-clock scan, excluding
file setup and the result oracle, before deciding which work to delete.

## First trace and next prediction

I predicted expansion or a different grouped kernel. Both engines actually
call try_eval_dict_key_group_by and sum_dict 49 times, with identical self
counts for each. The extra sum instructions are outside those loops. I will
keep the kernel and change how it gets its arguments.

I predicted that LIKE would run once per table. It does on hits. The planner
then copies the evaluated bitmap into a vector of booleans and back, and
computes a rank index even when no immediate child can supply a cut. I
expect borrowing the mask and postponing rank selection to reduce planner
instructions on both LIKE queries, with unchanged keys and code calls.
For grouped output I expect binding the argument recipe and key ordinals
once, and submitting independent descriptions together, to cut repeated
pricing and output construction.

The serial engine spends 3.62 million instructions on lineitem LIKE and
404 thousand on hits walking selections to hash them. Work, declaration
and range already distinguish unrelated requests. I predict cardinality
and bounds suffice for the hash bucket, with full set equality resolving
ties. The cost of equal-size selections with the same endpoints is the
risk. The common case should lose both the walk and the digest allocation.

## Allocation prediction

Binding grouped inputs once and releasing the direct fields together reduced
sum planner work from 18.70 to 11.49 million instructions. All 49 batches
still have three partial rows in each engine. In the second trace the two
engines copy the same amount in the u32 code decoder. Extra memcpy calls
come from growing planner vectors, moving candidates and counters. I expect
reserving space for the known run, avoiding the intermediate input vector
and discarding unpriceable offers before copying them to lower allocation
and planner counts, without changing the selected work.

## Arrival order

I predicted unchanged codec calls at eight workers. Sum actually took
4,634 versus 2,930. Serial delivered both descriptions together and
missed the case where one arrived early. Early release walked each leaf
separately. A fully covered run of fresh leaves needs the same decode
address on either arrival order. I expect 2,930 calls again.
