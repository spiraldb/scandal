# Incremental choice

Control 0d753103, with the isolated probe files removed. All four zero-clock
counts match the reference. Predictions before edits, in thousands of Ir saved
per visited region, inclusive of updates. Measure the real choose, including
Candidate construction, and the full Lattice::next.

| Change | LIKE | Half | Sum | Hits |
|---|---:|---:|---:|---:|
| Keep selections and relevance | 16 | 1 | 4 | 3 |
| Share missing inputs | 3 | 0 | 1 | 0 |
| Skip inactive or forced work | 30 | 1 | 13 | 3 |
| Dense rank and bound comparisons | 0 | 4 | 0 | 0 |

The first assumes reuse of half the relevance and count walks plus guard
selections. The second assumes overlap in about half of unpaid walks.
The third targets option construction, growth, dropping and repeated quotes.
The fourth targets four fifths of Half's 5k per region in ZoneTable::compare.
The ordinary LIKE group already skips split_at.

Eligibility cut LIKE 322,891 → 294,075, Half 138,367 → 135,279,
Sum 226,154 → 219,814 and Hits 127,375 → 120,871. On LIKE the field
checks fell from 15,804 to 4,004 and choose from 12,688 to 9,167 each.
The active interval needs both selections and field relevance. Knowing the
count alone would leave repeated mask construction in discovery and release.

The first input implementation raised LIKE to 302,227 and Sum to 226,819.
An instrumented counts run saw 921 nonempty input walks in LIKE and 523 in
Sum, with **zero** hits within any one decision. Group seven repeats the same
spent TreeZones and ColumnZones between landings. Each individual tree walk
is distinct. Retaining a separate allocation per nested cell doubled the cost
of discovering them. The planner must still check for a possible joint proof
on identical ordered spans even when both individual returns are zero.

One flat buffer for nested inputs gives 297,705 / 135,554 / 223,507 / 121,121.
That still adds 3,630 / 275 / 3,693 / 250. Sharing helps the shared-cell
regression, but these four cases need to avoid constructing the spent offers.
Core library 23 passed. Generated execution passed 2,000 seeds and 6,250
executions without skips.

Guard retirement and pricing borrowed offers before cloning gave 285,690 /
135,599 / 214,208 / 116,162. LIKE saved 12,015 against 30k. Of 44,910
remaining in choose, missing cells are 10,113 (two possibly joint offers),
and vector growth still costs 6,974. In group seven the only surviving
dictionary offer pays 6,008 Ir in the allocator alone. Half has just
470 Ir per region in candidate lists to begin with, mostly at the mixed group.

With the first purchase inline and a zero-byte joint check, 278,017 /
134,786 / 210,628 / 115,263. Relative to flat inputs the savings are
19,688 / 768 / 12,879 / 5,858. LIKE choose fell to 5,281. Growth in
placement partly offsets the allocator saving. The control shows a further
9,337 in Hits comparisons, so the same 80% prediction there would save 7.5k.

Typed bound arrays and dense cuts give 278,350 / 131,482 / 210,813 /
107,793. ZoneTable::compare on Half fell from 5,028 to 1,161 and on
Hits from 9,315 to 1,714. The scalar oracle over missing claims and
overlapping maps and the dense cut across a gap both pass.
