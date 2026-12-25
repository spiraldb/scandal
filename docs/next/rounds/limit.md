# Ordered LIMIT 10

## Trace before changes

I logged the queue and flights in Reads::take, and issue, first byte and transfer finish in the simulator. Seed 1, object, adaptive, times in virtual ms. The footer is 9,019 bytes and the ID page 66,008.

|Workers|File 0 read|Issued|First byte|Done|
|---:|---|---:|---:|---:|
|1|footer|0.001173|19.157116|19.166135|
|1|ID|19.174257|34.772604|34.838612|
|8|footer|0.001085|22.077798|22.086817|
|8|ID|22.092449|51.029327|51.095335|

No other read delayed either transfer. At 1 GB/s each took exactly its length in ns from first byte. With eight workers all 34 footer requests went out by 0.005714 ms, file 0 first. Files 28, 20, 4 and 1 asked for ID pages before file 0's footer arrived. The ID page for file 0 was alone in the queue with 25 of 64 slots occupied. Every request here was Required, even the footers that were speculative from the query's perspective. No class inversion. I left dispatch and shared-cell promotion alone.

The driver draws worker costs and request jitter from one RNG. More workers and different issue sequences change which draws reach the two reads. Their latency draws increased by 2.921 and 13.339 ms. The scan finished at 34.889 vs 51.147 ms. Eight workers with Fixed(0) already took 60.892 ms for the same two reads as one worker. This seed cannot support a latency win from removing excess reads.

## Reproduction

Before changing policy, tightened the directory test for eight workers on object. The no-filter check failed with 34 instead of 1 and the filtered check for fewer than 96 failed with 96. The simulator checks output against the table.

## Admission

An explorer that waits for a footer counted for nothing, so the byte window kept admitting files under a limit. Now, in a limited scan **without conditions**, the first unopened file is expected to meet the limit, and later ones to have the mean rows of those opened so far, empty ones included. The announced 2^40 addresses are never used. A first file that is too small costs one more round trip.

With conditions an unopened file still counts for nothing. An estimate from the matches seen so far was built and dropped: over 24 seeds of the object store's jitter with one match in 1,000 rows it read 16% fewer bytes and took 16% longer.

Eight adaptive workers on the object profile, before and after:

| Filter | Jitter | Mean footers | Mean bytes | Mean virtual ms |
|---|---|---:|---:|---:|
| none | off | 34, 1 | 570,639, 75,027 | 60.3, 60.1 |
| none | 24 seeds | 34, 1 | 603,643, 75,027 | 60.9, 58.8 |

With a filter the numbers are those of before. A single seed says little: 10 of the 24 got slower, by up to 43%, because other draws of the jitter meet the two reads that matter.

The dispatch order is unchanged. No read delayed the head here, though a class still precedes the position in the queue.

## Checks

The table above comes from the first version, whose rule without conditions was the same until a file is open. The version kept here: crate tests, 10,000 simulated and 10,000 threaded oracle cases. The five studies were compared on the first version only: 7,740 pairs, all identical, because none of them has a limit over unopened files.
