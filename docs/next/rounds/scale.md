# Scaling the cursor

bed6b2a8b → b69eeeeaf, Ohm release, two sockets × eight cores × SMT2.
32 uses all hardware threads. R replays the leaf with one OS thread per seat,
blocking reads and targeted unparks. F runs full SQL with DataFusion partitions.
Totals cover V-T6, V-sparse and V-T18 (grouped lineitem replay) at SF10,
P-T1 at SF30, V-C20 over 100 hits files and P-top over 20 (recorded replay
bounds, SQL breaks ties on SearchPhrase).

CPU per input row relative to each build's one worker uses the same six inputs,
summed worker CPU for R and process CPU including planning for F. Separate
probes measure thread CPU ms holding/acquiring history, wants and landing sums
(includes clock overhead), failed CAS in update loops + RCU retries
(excludes library internals and one-shot checks), sleep returns per landed byte slot / per output batch, and pieces
taken by another seat / all takes. The maker of a continuation subscribed it.

|Workers|CPU ×|Held/acquire ms|Retries|Wakes/page, batch|Foreign/all|Reads/MB|
|---|---:|---:|---:|---:|---:|---:|
|R 1|1.00→1.00|66/39→85/51|0+0→0+0|0.000/0.00→0.000/0.00|0/49154→0/49163|8143/4454→8101/4458|
|R 8|1.16→1.46|78/49→96/61|0+140→3+227|0.013/0.06→0.025/0.08|44177/51668→44143/53630|7039/4471→7068/4468|
|R 32|2.07→1.53|101/118→116/125|8+325→5+169|0.077/0.44→0.084/0.51|45291/48242→44614/48988|5964/4521→7235/4504|
|R 64|1.83→1.56|117/194→115/145|40+535→12+178|0.204/1.05→0.157/1.07|47219/49722→44505/47975|7045/4530→6190/4550|
|R 128|2.03→1.79|119/207→116/149|71+988→10+282|0.354/1.47→0.339/1.75|50007/52431→45093/50030|7613/4569→7462/4558|
|F 1|1.00→1.00|75/48→97/56|0+0→0+0|0.000/0.00→0.000/0.00|0/54467→0/54546|8963/4748→8935/4749|
|F 8|1.14→1.33|87/57→120/78|3+109→1+128|0.026/0.14→0.033/0.22|46481/55052→43902/53764|7618/4755→7685/4760|
|F 32|1.73→1.42|119/120→127/136|11+216→1+101|0.235/1.90→0.165/1.65|48967/52599→47804/51967|7792/4769→7779/4778|
|F 64|1.83→1.44|129/175→134/189|27+314→1+135|0.621/4.05→0.371/2.45|50731/53638→50249/53651|7931/4774→7566/4771|
|F 128|1.97→1.65|136/208→137/182|46+607→1+296|0.942/4.16→0.745/2.29|54580/57175→56698/59652|8206/4788→7189/4787|

The three locks cost little here. At R64, acquiring/holding took 0.04/0.05%
of CPU for history, 0.50/0.27% for wants and 0.03/0.02% for landing sums.
V-sparse alone spent 2.06% acquiring wants on one object, where sharding
by object cannot help. All three locks remain. Count live bets on funding
and retirement, follow only the first delivery's page dependencies and
remove at most one old head per admission. R64 history visits fell from
184,982 to 19,897. F64 file locality checks fell from 1,662,008 to 127 at open.

One landing rang once. Its single successor used to ring 0/7/31/63/127 peers
and now rings 0/1/1/1/1. Each take passes on a suffix. A shared bell calls
DataFusion once because a partition can stay unpolled after Pending. At F128
callbacks fell from 10,587 to 1,451, sleep returns from 30,938 to 24,588.
Broadcast still costs, and wakes can rise at eight.

A seat tries another read first after I/O. CPU and frontier seats defer
a switch while runnable work, output, flights and (for planning) wants
cover moving and landing a read. Empty takes help any queue. Dedicated
host readers still pull directly. Kept the preference for fewer role
changes. The shared FIFO still sends most pieces to another seat.

CPU varied between sessions. Use the paired runs for the decision.
Two alternating rounds vs f6924ada1 (wake and locality fixes only),
summing six cases then averaging rounds. Moves count changes between
frontier, CPU and read turns on one seat. The isolated preference trial
cut moves 24% and 16% at 32 and 64. Final code also changes admission
and uses worker pulls for local SQL reads.

|Workers|Replay moves|Replay CPU Δ|SQL CPU Δ|
|---:|---:|---:|---:|
|1|same rule|−3.5%|−4.9%|
|8|12,748→8,748|+1.7%|+1.2%|
|32|9,387→8,780|+0.8%|+1.7%|
|64|8,745→7,314|−5.9%|+0.6%|

At eight, replay produced 7% more pieces. At 32 it issued 7.7% more
reads. Replay bytes changed under 0.3% at 8/32/64. No general CPU win.

Logs, temporary probes and replay harness in `/mnt/nvme/sn/bench/scale`.
base/after are clean, instr/post counted, rpair/dfpair/last alternate.
Each SQL answer hashed identically across builds and worker counts.
Passed 418 library/integration, 51 forced cursor, four generators ×2,000,
25 core/list, 6,250 repository executions, 46 DataFusion, 383 serial DuckDB
and 38 Loom with log checks including both new wake races. Existing ignores
stayed in place. Five directory checks passed at 10,000 files. Total CPU
grew as files^0.90–1.06. Opening and final revision checks still visit files.
