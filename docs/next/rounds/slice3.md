# Pricing a cut before opening

On slice2, I marked actual leaf opens in the worker timeline (hits full, 8 workers).
One worker did all 339. First to last was 24.21 ms and the first decode
started 27.76 ms after the first open. All seven peers parked for at
least 24.05 ms each. One spent 0.14 ms issuing reads. Two readers served the file.

## Simulated lineitem full, 32 workers

In a slice2 replay with 77 GETs, three independent footer reads unlocked
74 data reads. No data read needed another data read to find its bytes.
Only 64 could start before a data completion, leaving ten waiting for
slots. The last file got one 99,709,480 byte GET at 140 ms. It took
the ordinary 30 ms plus 997 ms at the simulator's 100 MB/s per connection.
The one delayed GET finished at 261 ms. Grouping can serialize a file
on one connection even with all its offsets known.

## Cut policy

A dense direct projection can spend on a crossing before it asks for bytes.
If every unknown crossing spans the entire region, budget for whole pages.
Otherwise start with cheap slices. Descendants share the first estimate
until a shared decoder sees a real encoding. The measured fraction that
requires materialization weights the serial rows and the extra view.
A known leaf still uses its own answer. No new format declarations.

A crossing gets one full decode key regardless of the guess. Fixed inputs
let that recipe do the open too. Cheap arrays stay encoded for slicing.
Whole pages and frames whose boundaries were unknown materialize once.
If the estimate refuses the first cut, the ordinary required opens can
still show that an interior cut pays. No read is added to learn a price.
