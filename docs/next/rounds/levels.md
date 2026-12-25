# Nested Parquet levels

A path compiles optional and repeated thresholds. Intersect runs directly,
counting physical ranks even on rejected rows. No level arrays or value
decode. Packed runs still need bit inspection. A carry holds the next parent
and previous definition. Offset zero of a piece extends the prior list.
Entries include empty and absent ancestors. Null counts include these markers.
Neither count gives element length or parent nulls in general.

## Declaration for the keyed core

Use a parent window bounded by common row cuts across the requested leaves.
An offset index proves cuts. V2 row counts give cuts by prefix sum from a
known start. For unindexed v1, depend on the preceding carry and keep the
last row open until the next repetition zero or chunk end. Never split its
ownership. Sibling page numbers need not match.

In that window declare each page range by object, revision and extent, then
one opening and one levels result per physical leaf page. The declaration,
page span and immutable parent selection at first demand identify the result.
Cover all still possible parents of that page. Carry is an explicit input.
Pin across cuts. Later subsets gather by rank from this result, so predicates
and output decode levels once per leaf page. Give those gathers their own
selection keys. The engine drops handles by scope and prices anchor choices.
Align siblings in parent order and verify common bounds and validity.

Refine to List once child lengths are exact. Child 0 holds P+1 bounds,
1 the elements, 2 optional validity. Map elements are a Struct of key and
value. Struct validity and all shared bounds use one anchor leaf. Each
other leaf still needs its own levels for deeper nulls and physical ranks.
Length and null tests need no values. Element demand maps through ranks to
value ranges or Dict codes. A compressed v1 page still costs an opening.
The engine alone prices evidence, lifts results and starts projection when
covered. Emit, queue policy and worker roles are unchanged.

## Checks and CPU
Ohm 1.100.0-18 with -Zohm-defaults=no for custom-labels, release LTO off,
16 codegen units. lib, nested and levels passed. LEVEL_CASES=20000 checked
474,772 v1/v2 pages against shipped nested_pages + Arrow and Arrow's file
reader, depth 1–4, PLAIN i32, 0/0.1/50/99.9/100%. Split v1 rows synthetic.
files::million matched full Arrow output for 1M values, required v2 lists.
Means 1/8/64 gave 1,333,624/1,007,183/1,000,113 entries. Median thread CPU
ms new vs shipped 62.66/18.33, 14.33/10.67, 3.00/8.67 (quiet.sh, five
alternating triples, D13). Short runs pay per-run dispatch and extra bounds
copies. loc.py 1041 → 1380 (+339). No plan integration or workspace suite.
