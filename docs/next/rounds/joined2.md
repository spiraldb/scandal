# Joined reads and retained choices

On 43a4e82a the four shape counts runs passed. The planner returned
1,720,620 LIKE rows, 2,999,666 Half rows, three Sum keys and 9,999 Hits rows.
The three review suites passed 6 + 2 + 19 active tests before merging.
The new chooser and the offer walk share one Missing per decision. It borrows
the current slots at each walk because placement can add declarations in between.
Row eligibility changes on learning, settlement, tightening and cutting.

## Replay and cost

Temporary hooks recorded each choice, prerequisite and dependency, each slot
with its selection, ordered asks, byte offers and probabilities, source and
revision, fetch spans and closes. All four traces and counts matched 43a4e82a
byte for byte. Each counts run checks ordered arrays or merged sums.
The new test prices a rejected map and an offered packed chunk on the same
bytes. Both appear in the decision but the input set is quoted once.

Callgrind 3.22, shape.md command, separate uninstrumented release builds
(Ohm 1.100.0-18, defaults disabled, LTO off, 16 units). Inclusive Ir under
Lattice::next per visited region. Turns are dumps, one per call.

| Case | 43a4e82a | 75b50371 | 9aed623a | Turns choice → merged | Merged reads / bytes |
|---|---:|---:|---:|---:|---:|
| LIKE | 387545 | 278483 | 293476 | 606 → 708 | 208 / 3384072 |
| Half | 143968 | 131603 | 132691 | 164 → 164 | 54 / 619029 |
| Sum | 68534 | 210379 | 57297 | 306 → 1298 | 208 / 2174827 |
| Hits | 140397 | 107669 | 112392 | 94 → 96 | 18 / 8404067 |

LIKE, Half and Hits visit 49, 26 and 9 regions. The extra guard walk
(prepare) costs 11093 Ir per LIKE region and 5049 per Hits region.
Half has no extra asks. Sum visits 294 regions on both joined versions
versus 49 on choice. Grouped gathers stop at the first compatible chunk.
Total Sum Ir is 20.15M / 10.31M / 16.85M in table order.

Core passed 24 tests. Generated execution passed 2,000 seeds, 6,250
executions and zero skips.

## DuckDB at 32 workers

I alternated order over 32 pairs on SF1 lineitem, projecting fields 4–10,
two readers, 128 slots and 1 GiB. The fixed control restores the old
starting boundary from 9409f4c3 on the merged code. All 64 runs gave
6,001,215 rows, 49 batches, 2,879 recipes and 61,079,552 bytes.
The fields are still unopened at sizing. Both plans use the natural groups.

Peak bank charges in decimal MB (median and range) were 548 (433–644)
fixed and 561 (443–731) dynamic. Dynamic was higher in 21 of 32 pairs.
Median paired change +4.3%, bootstrap 95% interval about 0 to +10.8%.
I could not reproduce a stable 17% penalty. A smaller one remains possible.
In six additional pairs the highest gate samples had 17–32 workers active,
56–61 MB of reads, 289–465 MB of values including grants, and 81–167 MB
of outputs. Workers reserve credit from the learned weight while earlier
outputs wait for delivery. Peak charge tracked concurrent values and grants
(r = .94) much more closely than read bytes (r = .39).
