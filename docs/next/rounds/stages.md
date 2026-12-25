# D61 on threads

Keep D61. Neither counting only flights nor interrupting decode gave a clear overall win.
Stage counts packets per lane. Give each worker, device producer and host a lane.
Pass View::next the marks of each role's output, omitting blocked roles. Check claims under their own locks.
After a claim or publication use fresh wake decisions. Register before the last look at queues and end.
Keep SleepKey through park, retain early wakes, drive selected workers again and broadcast on end (64 workers plus host).
The CPU ring answers below_low(workers) directly. One wave cancels the measured gap on both sides.

## Finish and time on cores

Three alternating rounds per case with Ohm release, quiet.sh on 16 hardware threads. Larger pools oversubscribe.
Cells give median D61 / fixed for finish and summed thread schedstat. A dash suppresses wall differences under 10% after rounding.
Fixed minimises median finish among every assignment at 1, 2, 4 and 8 workers (7 partitions at 2, 35 splits at 8).
At 16 and 32 only the split minimising peak counted work over all positive allocations was timed.
Each role has dedicated workers from four up. Pairs use the same split per scan, later finish and summed costs.

| Case | 1 | 2 | 4 | 8 | 16 | 32 |
|---|---|---|---|---|---|---|
| Local | –/1.01 | .61/1.00 | .35/.92 | .90/.98 | .84/.93 | 1.30/1.25 |
| Local heavy | –/1.00 | .52/1.00 | .26/1.00 | .65/.99 | –/1.01 | 1.10/1.03 |
| Store | 1.21/1.03 | 1.22/1.00 | 1.21/.95 | 1.24/1.01 | 1.24/1.02 | –/1.46 |
| Store heavy | 1.13/1.00 | .74/1.00 | .68/.99 | 1.18/1.02 | 1.23/1.02 | –/1.03 |
| Slow host | –/1.01 | –/1.02 | –/1.00 | –/.98 | –/.99 | –/1.03 |
| Eight slots | 1.27/1.03 | .64/1.03 | .56/1.12 | 1.16/1.33 | –/1.59 | –/1.94 |
| Burst | –/1.01 | .60/.98 | .30/.93 | .78/1.01 | –/1.01 | 1.42/1.22 |
| Pair | 1.27/.97 | 1.23/.96 | –/.88 | 1.25/1.18 | –/1.44 | –/1.73 |

Eight workers, D61 / best fixed. Moves and requested wakes (including host and end) per worker packet.
Idle sums parked worker ms while input was queued, including backpressure. Each delivery takes four packets,
one for resident inputs. Counted work in µs is 6 explore, 3 issue, 3 landing, 40 or 400 decode, 10 move, 1 or 200 host.

| Case | Fixed E/I/L/C | Core ms | Moves | Wakes | Idle ms |
|---|---|---|---|---|---|
| Local 100 µs, 64 slots | 1/1/1/5 | 140/143 | .014/0 | .068/.229 | 1/22 |
| Local heavy | 1/1/1/5 | 226/227 | .041/0 | .181/.313 | 1/120 |
| Store 30 ms, 128 slots | 1/1/1/5 | 38/37 | .072/0 | .083/.331 | 940/711 |
| Store heavy | 1/1/1/5 | 229/225 | .084/0 | .156/.398 | 825/672 |
| Slow host | 1/2/4/1 | 138/141 | .021/0 | .057/.497 | 750/137 |
| Eight slots | 1/2/1/4 | 214/161 | .675/0 | .281/.525 | 209/213 |
| Burst | 1/1/1/5 | 116/116 | .026/0 | .113/.229 | 1/36 |
| Pair | 2/2/1/3 | 85/73 | .191/0 | .186/.198 | 1044/1183 |

## Where it misses

- Read cover counts flights, landings and ready CPU packets at measured decode drain. Burst opens exploration
  on the first decode of 1,024 resident packets. At four workers all decoded with no flight for 9.5 ms with
  no reads queued and 6.9 ms with reads queued in aggregate. Flights alone removed the latter. Checking
  flights at CPU boundaries removed both. Finish tied because ready work covered refill. Both trials stay in the example.
- A scan switching halfway from 100 µs to 30 ms held all 64 slots for 114 ms with warm reads outstanding
  in one eight-worker run. Bank drains its waiter list on landing. The next draw can take the slot before
  the peer retries. In the other two runs the warm scan escaped early and the cold tail needed another wave.
- Before any landing, mean flight is zero. With 1 ms service per worker and 5 ms extra cover, eight workers
  issue 48 of 128 slots. Both variants still pay a fifth store wave for 512 reads. Slow host parking is intentional.

Run target/release/examples/stages 3, also STAGES_SWEEP=1 with arguments 3 2 and 3 8.
Raw runs in /mnt/nvme/sn/bench/stages/{measured,sweep2,sweep8}.csv. Delivery uniqueness and slot return checked.
Three stage tests and three CI Loom models passed with log verification. The existing present bridge failed
generated_contracts on 29/128 cases (see rules.md). Other crate tests passed. No new scan integration or format runs.
