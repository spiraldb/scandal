# Joined reads and retained choices

I merged 75b50371 into 43a4e82a at 9aed623a. The scan owns one kernel
context. The chooser and ahead share one Missing per decision. Each walk
borrows the current slots because placement can add declarations in between.
A new test checks that a rejected map and conditional packed offer share
one quote. Joined asks do not change eligibility. Learning, settling,
tightening and cutting still invalidate answers. Pending deletes overlay them.

## Replay against 43a4e82a

Temporary hooks recorded choices, prerequisites, dependencies, ordered slot
asks and selections, byte offers with probabilities, source and revision,
fetch spans and closes. The four traces and counts matched byte for byte
(850 choices, 2,710 slot asks, 488 fetches). Each run checked ordered arrays
or merged sums. Results were 1,720,620 LIKE rows, 2,999,666 Half rows,
three Sum keys and 9,999 Hits rows. The same comparison passed for all
27 active review tests including 460 choices, 758 asks and 203 keyed reads.

## Instructions per visited region
Callgrind 3.22, shape.md command, default features, no hooks. Ohm 1.100.0-18
release, defaults disabled, LTO off, 16 units. Each turn counts inclusive
Ir under Lattice::next once.

| Case | 43a4e82a | 75b50371 | 9aed623a | 52bca3be | Turns choice → final | Final reads / bytes |
|---|---:|---:|---:|---:|---:|---:|
| LIKE | 387545 | 278483 | 293476 | 285520 | 606 → 708 | 208 / 3384072 |
| Half | 143968 | 131603 | 132691 | 130193 | 164 → 164 | 54 / 619029 |
| Sum | 68534 | 210379 | 57297 | 55839 | 306 → 1298 | 208 / 2174827 |
| Hits | 140397 | 107669 | 112392 | 106415 | 94 → 96 | 18 / 8404067 |

LIKE, Half and Hits visit 49, 26 and 9 regions. Seeking once as the end
moves saved 2,498 Ir on Half, which has no extra asks. Only LIKE exceeds
choice (+7,037). Six extra reads and 12 more slot asks require another
guard walk. Its prepare costs 11,125 Ir per region. Grouped gathers stop
at the first compatible chunk. Sum visits 294 regions versus 49 on choice,
so its total Ir is higher (16.42M vs 10.31M, down from 20.15M on 43a4e82a).

## Filtered Vortex at one worker

A covered direct pack can end where every column ends if its outstanding
transfer fills the exposed round trip. Only surviving output pages count.
The sparse test withheld the last read across staggered pages. It failed
before the change and now delivers two survivors, then the third.
SF1 Q1 (shipdate <= day 10471, fields 4–9) still returned 5,916,591 rows
in 200 reads of 39,801,532 bytes. Six runs took 8–12 batches instead of one.
Peak bank charge fell from 155.6 MB to 75–103 MB (median 85).
Current unfiltered bank peaks include a cold grant sized for 6,001,215 rows
(413–429 MB total, 43–115 MB live). Holding the link at its local prior
gave 12 batches and median live charges of 39 MB unfiltered, 73 MB filtered.
Cutting before the filter still took 73 MB and raised recipes from 288 to 310.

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

## Checks

Planner passed 589 including roundsreview (19), plus lattice_review (6)
and ownreview (2). The ordered empty-projection test stayed ignored.
Mixed passed seeds 0–1,999 with and without paging. Core passed 24.
Generated execution passed 2,000 seeds (6,250 runs, no skips).
Differentials passed for DuckDB (8), Lance (10), Parquet (20) and Vortex (16).
Both file-specific exact_reads probes passed separately on SF1 l_linenumber.
Workspace check with all targets passed with existing warnings.
