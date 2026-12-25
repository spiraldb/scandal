# D61 on threads

Keep D61. Give each worker, device producer and host a lane. Pass View::next the marks of each
role’s output, omitting blocked roles. Check claims under their locks. Recheck wakes after a claim
or publication. Register before the last look, keep SleepKey through park and broadcast on end.
For CPU cuts, below_low(workers) compares packet counts because one wave cancels the gap.

## Store startup

Start mean flight at host latency. The example’s reads carry zero bytes, so bandwidth adds no
transfer time. After one worker wave of landings publish the measured mean including that wave.
At eight workers the initial decode gap is 1 ms / 8. The old issue high mark covered 1 + 5 ms,
or 48 packets. A 30 ms prior raises low to 31 ms and high to 36 ms, enough for all 128 slots.

512 reads, eight workers. Medians for 40 / 400 µs decode. Finish is relative to the fastest
fixed split by median finish, 1/1/1/5 for both. Core ms sum thread schedstat.

| STAGES_LATENCY_US | Issued before first landing | Finish / fixed | Core ms |
|---|---|---|---|
| Old zero start | 49 / 48 | 1.24 / 1.18 | 38 / 227 |
| 7500 | 110 / 109 | 1.24 / 1.16 | 38 / 228 |
| 30000 | 128 / 128 | 1.00 / .97 | 39 / 233 |
| 120000 | 128 / 128 | 1.00 / .97 | 39 / 230 |
| Fixed | 128 / 128 | 1 / 1 | 38 / 227 |

Keep the prior. It saves the fifth trip at 4, 8 and 16 workers. At 1 and 2 it starts only
36 and 65 reads. At 32 even zero fills the device. A fourfold underestimate still costs a
trip at 4 and 8. Overestimating cannot exceed the slot cap. Read and delivery counts agree.

## Two scans sharing 64 slots

For core, take scandal-next-core/src/bank.rs (201 → 199 lines, unchanged Teller). Bank.queued
orders scans by first refusal. Front.waiting holds each scan’s callers. The first slots − taken
scans own a grant each. Account::landed extends that prefix under lock and wakes the new owner’s
callers. fly consumes the grant on success. end passes it on. This replaces the even-share check
and broadcast. A memory refusal retains the grant until credit, debt or end.

Eight workers per scan, 512 reads each, both starting at 100 µs. One switches to 30 ms halfway.
Keep FIFO for handoff. Across five alternating pairs the first draw after notification lost
125/579 times before and 0/341 after. Warm median finish fell 93%, summed core ms went 88 → 84.
Later median finish rose 21% as the cold tail took another wave. FIFO protects a waiting scan
only at return. The cold scan can still fill every slot before the warm scan asks again.
Total ms holding all slots with warm reads unissued went from 0/114/111/113/0 to 0/28/113/0/0.

## Eight slots at eight workers

D61 keeps a role while it has input and room. Eight slots give just one wave. At 40 µs per
decode the wave drains faster than the 100 µs trip. Issue blocks and the downstream queues
empty. Median decisions leaving a role saw blocked input 5,169 times and a high mark only 19.
There were 5,485 moves in 8,192 packets (.670), 2,017 across parks. With 64 slots there were 190.
The earlier .675 × 8,192 × 10 µs budgets 55 core ms against the reported 214 − 161 = 53.
Here D61 used 215 core ms versus 155 for best fixed 1/1/2/4. Omitting only the example’s
move burn kept .569 moves per packet but used 162 core ms. Finish still trailed fixed by 11%.
Blocking explains the switches. The synthetic charge explains most of the core cost.

One quiet.sh session, Ohm release, three alternating rounds except five adaptive pairs, all 35
eight-worker splits. Instrumented example, session.py and results.csv in /mnt/nvme/sn/bench/stages/returns.
Delivery uniqueness and slot returns checked. Earlier burst trials in ../sweep8.csv gave no clear win.
Three stage tests, 62 scenarios including 20,000 generated pairs and three verified CI Loom models
passed. The existing bridge still fails generated_contracts on 29/128 cases. No scan or format runs.
