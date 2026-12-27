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

## Where the wait enters

Vortex. EventDate was already settled. CounterID, IsRefresh,
DontCountHits and URLHash remained. All four cold cuts and rejection
rates were 0.5. With 20 visits, the 30 ms trip contributed 1,500 µs
per visit. The exact terms were 1,500, 1,566, 1,536 and 4,449 µs
(first bytes 952, 65,700, 35,636 and 2,948,656). The best exact
continuation began with CounterID and cost 3,223 µs.

| First alternative | Bytes | Step µs | Residual µs | Saving µs |
|---|---:|---:|---:|---:|
| CounterID entries | 604 | 1500 | 1500 | declined |
| CounterID zones | 1244 | 1500 | 1500 | declined |
| with page | 2196 | 1500 | 0.33 | 0.10 |
| IsRefresh zones | 176 | 1500 | 1566 | declined |
| with page | 65876 | 1503 | 62 | 31.20 |
| DontCountHits zones | 556 | 1500 | 1536 | declined |
| with page | 36192 | 1502 | 34 | 16.90 |
| URLHash entries | 524452 | 30524 | 32922 | declined |
| URLHash zones | 19916 | 1501 | 4449 | 110.61 |
| with page | 1494244 | 1575 | 4375 | 41.50 |

The other 19 stretches joined the winner. The second estimated zero
step and zero exposed wait, saving 1,761 µs. A pending proof is treated
as paid and its miss still needs a later exact read. No bid covered
both those zones and CounterID. The map ran alone from 105 to 139 ms.
At 33.93 ms and 884 MB/s the first stretch then declined the remaining
maps, each about 33.93 ms against a 64.10 ms base. Three stretches
requested CounterID, two DontCountHits and 15 waited on the 604-byte
dictionary already flying. Stretch 8 priced that wait at zero and
predicted 16.98 ms saved. Its 420-byte DontCountHits page started
at 176 ms. Neighbouring 80-byte pages followed different winners.

Parquet. Six surviving groups had one visit each. No offset/column
index pair was offered. The 14 Bloom offers were each 47 bytes.
Groups 4 and 9 chose CounterID (108 and 75 bytes), groups 5–8 IsRefresh
(3539, 3537, 3664, 3554). The other exact terms were DontCountHits
(4958–10939 bytes) and URLHash (495999–622500). From 0 to 14402
bytes queued, each Bloom paid 29.986–30 ms, plus its fallback on
a miss. Additional exposed wait was zero. Group 4's exact base was
56.317 ms. A cold half-hit probe cost 30.000 + 28.158 ms, losing
1.842 ms. All declined. Data started at 100–105 ms. After the first
landings group 4 bought DontCountHits membership at 21.395 ms with
68.242 ms residual, saving 6.288 ms against 466.566 ms.

Price::offer charges a trip whenever the step adds bytes. The queue
discount is transfer time, only 14 µs at 14 KB here. Finish::exposed
is an extra penalty for waiting on paid work when the head is ready.
Neither prices a common start for two independent bids. Making another
subscription without pricing it would bypass the picker. No change to
prices or scheduling. The ignored test an_independent_zone_map_can_ride_the_first_test
gets [0] instead of [0, 100] with two slots, one exact byte and one
zone byte guarding a 500 KB page. Confirmed by explicitly running it.

## After retaining discovery measurements

Files keeps the discovery link. A supplied suffix uses memory credit
without a second timing sample. Each remote scan starts from its
estimate with separate flight counts. Local scans keep their existing
prior. A metadata-only HEAD does not supply a transfer rate.

One run per cursor cell. Times in ms, requests including discovery,
bytes, mean in flight, idle before last completion and tail. Same
harness as faraway.md. All 16 answers matched. C41 still started with
the same flights. No remote speedup established.

```text
cell                  wall  CPU    R  H      bytes mean idle tail
after2.C21.p.cursor   1585   2671  164  0  148577940  33.4   51   22
after2.C21.v.cursor   2061    765  257  0  198169624  40.6   26   18
after2.C23.p.cursor   2268   3357  215  0  224249683  18.4   41   28
after2.C23.v.cursor   3298   1173  741  0  325831212  55.3   51   36
after2.C33.p.cursor   1419   6355   84  0  126362696  14.0   33  122
after2.C33.v.cursor   1797   4115  231  0  172033984  28.1   19   74
after2.C41.p.cursor    336    119   30  0    4939566   2.9   46   12
after2.C41.v.cursor    405    116   52  0    6363868   4.3   41   18
after2.T14.p.cursor    932    712  173  0   70037839  29.4   59   10
after2.T14.v.cursor    639    220   49  0   43878328   7.6   68   11
after2.T3.p.cursor    1082    865  238  0   65791746  12.4   73   15
after2.T3.v.cursor     750    397  111  0   49836192   7.3   68    7
after2.T6.p.cursor     649    556  205  0   48157077  19.7   30    6
after2.T6.v.cursor     432    186   88  0   34602112  10.2   22    8
after2.T9.p.cursor    1528   1964  267  0  100861811  12.6  126   35
after2.T9.v.cursor    1332   1369  258  0   71361488  11.7  247   48
```

Local ab.py -w 8 CPU after/before, Vortex and Parquet respectively,
C41 1.002 and 0.926, C21 0.949 and 1.031, T9 0.962 and 0.964.
C21 Parquet repeated for five pairs gave 0.962. No reproducible
regression. Scripts local and repeat beside the logs. Bind, proof and
DataFusion read tests passed and 2,000 evaluation cases passed.
