# The first flight on C41

Cold 10M hits, eight DataFusion workers. Full decision logs at
/mnt/nvme/sn/bench/faraway/trace.C41.{v,p}.cursor, made with tracebuild
on 2014a240a. Each pick identifies file and stretch. Terms give the test,
column, visits, first bytes, price in ns per visit and rejection estimates.
Bids give offsets and lengths, paid and overlap flags, step cost including
its trip, additional exposed wait, residual, learned rates and base.
Expected saving is base minus bid. None means declined. Fetch names
subscriptions and req gives physical start and finish in microseconds.
Tracing perturbs the order among workers. Times below are from this trace.

* Real dependency. The suffix locates the remaining footer (233,020 or
  911,199 bytes). The footer locates the data and evidence considered here.
* No separate format or queue barrier found before first data. Both
  formats supplied the addresses. The picker commits one alternative
  per stretch. Its only combined alternative pairs a new map with its
  own column's page over multiple visits. It cannot express an
  independent test beside a map. The queue received only the winner.
* Initial link was remote, 30 ms and 1 GB/s. Bind discarded its link
  and timed a memory clone as the suffix GET. Parquet's first short
  landings then gave 32.95 ms and 310 kB/s, making a half MB chunk
  look very expensive. Discovery can measure latency but these bytes
  fit inside the 3 MiB burst, so cannot identify sustained bandwidth.
