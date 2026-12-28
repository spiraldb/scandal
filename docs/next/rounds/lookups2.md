# Independent reads and announced batches

Same inputs, projections, warm plans and single driver as [lookups](lookups.md).
The host allows 128 simultaneous requests and supplies the delay and rate
before the first turn. A 30 ms trip covers 3 MiB on one stream.

Allocation stacks from 10,000 random Lance positions show 48,338 of 140,902
calls in mini-block decoding across 696 Gather blocks. Another 8,170 build
the two vectors in chunk splitting. Work scales with chunks revisited.

## Admission

With 10,000 sorted keys Parquet starts one 32,055-byte read at zero.
No other request leaves until 30.3 ms of idle time. Then 16 leave over
the next 30 ms of idle time, followed by 18, 24 and 5. CPU interleaves
with waits. Timed separately the 64 requests form eight successive trips.
Vortex starts with a 104-byte request alone. The host's latency is available
but the worker refill counts zero extra reads before the first landing.
The trip offer in price.rs compares tests and their evidence. Ordinary
projected fields wait until a survivor needs them.

Before the first landing, use the host's rate for one transfer and overlap
independent transfers up to the host limit while CPU is idle. After that
use measured drain. With a trip underway a projection page can bid for spare
capacity alongside the tests, including when finer addresses could become
available later. Only survivors require decoding. Admission alone put all
32 files in flight but left four trips for Parquet k10000.

[Counts, CPU and wall](lookups2.csv) use the controls from the first table.
The controls and Next use different clocks as in that experiment. In five
ab.py pairs k1 retained the merged proof gain (P −35%, V −52% CPU).
For sorted 100 local CPU ratios were 1.008 and 1.004, distant 1.124 and
1.020. More payload travels on misses, up to 38.8 vs 3.3 MB for vplain u1.
A lone cold test still waits for survivors. Vortex k1 loses a trip.
Parquet k10000 wall crossed the native time on repeat (88 vs 110 ms).

|Distant|Keys|Merged ms|Next ms|Merged trips|Next trips|Control ms|
|---|---|---:|---:|---:|---:|---:|
|parquet|k1|63|63|2|2|S 67|
|parquet|k100|256|93|8|2|P 97|
|parquet|k10000|261|119|8|2|P 95|
|vortex|k1|63|63|2|2|V 48|
|vortex|k100|133|64|4|2|V 65|
|vortex|k10000|146|75|4|2|S 92|
|parquet|u1|125|40|4|1|P 96|
|parquet|u100|198|81|6|2|P 99|
|parquet|u10000|191|98|5|2|P 110|
|dict|u1|146|48|4|1|P 140|
|dict|u100|196|94|6|2|P 162|
|dict|u10000|190|138|5|2|P 143|
|vplain|u1|156|58|4|1|V 160|
|vplain|u100|210|118|4|2|V 172|
|vplain|u10000|185|119|4|2|V 221|
|vdict|u1|117|65|3|1|V 168|
|vdict|u100|191|118|4|2|V 184|
|vdict|u10000|224|143|5|2|V 232|
|vortex|u1|129|39|4|1|V 79|
|vortex|u100|158|66|5|2|V 82|
|vortex|u10000|172|83|5|2|V 154|

DataFusion 30 ms, eight workers, same hashes. Successive waits from the
request intervals, including open, and wall ms on the shared machine.

|Query|Parquet trips|ms|Vortex trips|ms|
|---|---|---|---|---|
|T9|23→20|1385→1391|18→17|1067→1137|
|T20|21→20|978→964|20→18|788→770|
|C41|6→4|240→171|6→5|254→218|
