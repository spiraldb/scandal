# Nested Parquet levels

A path compiles optional and repeated thresholds. One loop intersects the
streams. HybridRleDecoder reads headers. One-bit literals stay in words,
wider literals use parquet-rs BitPacking in batches of up to 64. Joint
repeats longer than a word carry a count. Masks mark parent and child
starts, validity and present values. Count physical ranks and validate
repetitions even for rejected rows. No page-sized level arrays or values.
Entries and nulls include markers for empty or absent ancestors.

## Declaration for the keyed core

Use common parent cuts across leaves. Offset indexes prove cuts, as do V2
row counts by prefix sum from a known start. For unindexed V1 depend on
the preceding carry (next parent and previous definition). Keep the last
row open until repetition zero or chunk end. Offset zero of the next piece
extends its last list. Sibling page numbers need not match.

Declare each page by object, revision and extent, then one opening and one
levels result per physical leaf page. Key by declaration, page span and
immutable parent selection at first demand. Cover all possible parents.
Carry is an explicit input. Pin across cuts. Later subsets gather by rank
with their own selection keys. Align siblings and verify shared bounds
and validity. The engine prices anchors and drops handles by scope.

Refine to List once lengths are exact. Child 0 holds P+1 bounds, 1 the
elements, 2 optional validity. Map elements are a Struct of key and value.
One anchor leaf gives shared bounds and struct validity. Other leaves
still need levels for deeper nulls and physical ranks. Length and null
tests need no values. Compressed V1 still needs an opening.

## Checks and CPU
loc.py 1380 → 1440 (+60). No plan integration or workspace suite.
Ohm 1.100.0-18, -Zohm-defaults=no, release LTO off, 16 codegen units.
lib, nested and levels passed. LEVEL_CASES=20000 matched Arrow across
474,772 V1/V2 pages at five densities. files::million matched filtered
Arrow for 1M required V2 i32 values. Shipped uses RowSelection at 0.1%
and full decode plus Arrow filter at 50%. Median thread CPU ms, new / shipped
(quiet.sh, D13, five alternating rounds of 20 sparse or 5 other decodes).

| Mean | 0.1% | 50% | 100% |
|---|---:|---:|---:|
| 1 | 1.90 / 2.20 | 27.00 / 32.59 | 14.00 / 18.39 |
| 8 | 2.30 / 2.70 | 10.20 / 14.60 | 6.80 / 11.60 |
| 64 | 0.85 / 0.85 | 2.80 / 8.80 | 2.80 / 8.40 |
