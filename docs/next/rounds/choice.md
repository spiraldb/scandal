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
