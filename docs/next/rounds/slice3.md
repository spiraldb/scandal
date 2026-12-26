# Pricing a cut before opening

On slice2 one worker opened all 339 row-bearing leaves of hits full at eight workers.
The first and last opens were 24.21 ms apart. The first decode started 27.76 ms after
the first open. All seven peers parked for at least 24.05 ms each. One spent 0.14 ms
issuing reads. Two readers served the file.

## Simulated lineitem full at 32 workers

In a slice2 replay, three independent footer GETs unlocked 74 data GETs. Zero data GETs
needed another data GET to find their bytes. Only 64 could start before a completion,
leaving ten waiting for slots. At 140 ms the last file got a single 99,709,480 byte GET.
It took the ordinary 30 ms plus 997 ms at the simulator’s 100 MB/s per connection.
The only delayed GET finished at 261 ms. Grouping serialized a file on one connection
even though all its offsets were known.

## Policy

For dense direct projections the planner tests each distinct end once. It prices unopened
crossings as slices when some crossing work is independent. When every unknown crossing
covers the entire region and there are no known crossings, it budgets for the pack waiting
on the same decode. The ordinary required opens can then establish cheaper boundaries.
Descendants use the fraction of shared decodes that needed materialization to price serial
rows and extra views. Known leaves use their actual cuts. No new format declarations.

An early crossing has one full decode key. Fixed inputs allow the decoder to open it too.
Anywhere arrays stay encoded. Whole pages and frames crossed before their boundaries
were known materialize once. The children slice the result. No read buys just a price.
