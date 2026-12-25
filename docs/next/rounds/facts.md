# Facts and the cost of a surviving batch

Before the merge, `loc.py crates/scandal-next` fell from 7,154 at e150905a to
6,534 at cad8bc87, partly by moving 243 lattice test lines under region/tests.
None of 21 scans needed integer witnesses or cross-field correlations. Both went
with the duplicate expression tree. The permutation test requires all independent
interval proofs. Correlated predicates can still require exact work.

## Filter order

Row CPU scales with surviving rows. Unpaid transfer scales with nonempty batches.
The ledger learns the lowest positive decode and comparison cost per open row.
A map can pay by settling whole scopes or serving multiple users. The price
includes bytes that a joined read would still have to transfer.

Q6 went from DSQ in 48/49 groups to DQS in 49/49 on five traces. Discount (D) and quantity
(Q) run before ship date (S). All columns survive. Testing date last saves CPU despite more rows.
Median condition thread CPU in ms, five alternating rounds in one quiet.sh session on CPU 12
```
previous   chosen      DQS     DSQ     QDS     QSD     SDQ     SQD
  31.652   23.669   23.738  29.396  22.885  30.898  46.440  45.969
```
DQS and QDS tie within 5%. In a separate loaded session QDS beat DQS (40.32 vs 44.18).
The learner can miss the minimum under contention (previous 66.03, chosen 47.00).

Sweep admits hints up to a round trip of bytes, independent of selectivity.
At 3 GB/s and 100 µs this includes a 294,945-byte dictionary on li_point.
Four hits_counter.p pages hint the same 294,241-byte input.

Ohm, no LTO, 16 codegen units, one worker, inline I/O. All 33,395,905 rows matched by
count and hash. Read and byte pairs compare the report's B with one checked run. Adaptive
joining varies on paged hits. B omitted evaluation counts, so probes on e150905a and
cad8bc87 give the exact and dictionary rows. Q6 dictionary calls fell 9 to 8 with 147 exact
calls. All other call counts matched.
```
case             reads          bytes              exact rows       dict rows    merged reads     bytes
one              102  102   41410551   41410551   6001215   6001215   7566   7566       103      41410551
q6               206  205   48581835   48581835   8165361   8391021   7749   5226       208      48581835
q1               102  102   52756993   52756993   6001215   6001215   7566   7566       103      52756993
li_full          148  148   43981998   43981998         0         0      0      0       148      43981998
li_point           6    6    1409147    1409147     20480     20480      0      0         6       1409147
cb_range           6    6     685889     685889     70480     70480      0      0         6        685889
cb_user          290  290    7027564    7027564   1925120   1925120      0      0       290       7027564
cb_like           21   21   16895481   16895481  10000000  10000000      0      0        21      16895481
cb_full           30   30   22345331   22345331         0         0      0      0        30      22345331
hits_counter      21   21   19124315   19124315    536705    536705      0      0        20      19151846
hits_counter.p    37   36   22829571   22861316    776936    770940      0      0        39      22861316
hits_user          6    6    1859429    1859429    491520    491520      0      0         6       1859429
hits_user.p       32   30    6630849    6673285    512640    512640  24072  24072        29       6709317
hits_like         18   18   19976111   19976111   1000000   1000000      0      0        18      19976111
hits_like.p       71   72   91952135   91914093   4000000   4000000  14847  14847       100      91890309
hits_phrase       19   19    2407308    2407308   1000000   1000000      0      0        19       2407308
hits_phrase.p     86   83   30767470   30812980   3926272   3926272   5570   5570        85      30812980
hits_adv          19   19    1140558    1140558   1000000   1000000      0      0        19       1140558
hits_adv.p        69   69    2125722    2125722   2554048   2554048     10     10        77       2125722
hits_full         36   36   27634018   27634018         0         0      0      0        36      27634018
hits_full.p      100  100  122573517  122573517         0         0      0      0       100     122573517
Sum              1425 1419  584115792  584197441  47981992  48201656  67380  64857      1463     584237220
```
Thread CPU probes covered facts, judgment, dictionary and exact filtering with hashing off.
Other changed cases, five alternating pairs under load on CPU 12, median ms before/after
were hits_counter.p 5.06/4.89, hits_like.p 170.39/173.14 and hits_phrase.p 16.11/15.62.
hits_user.p varied at 5.06/5.65 under load and 3.645/3.641 in its own quiet.sh session.

## Merge with 3fbb2c7b

Dict entries and their mask enter each stretch through `Runs::values`. Exact
filtering reuses entry positions, including nulls. Bounds exclude null entries
when judging non-null values. Emit reads output only for decided survivors.

`loc.py` counts 6,996 lines. Scan, explore, resolve, reads, sync and handle
take 2,953. Region, condition, evidence and ledger take 2,255, including 320
test lines in region/implications.rs. Plan, fields, batch, query and aggregate
take 1,278. Audit, policy, counters and lib take 510.

DuckDB converts resident footer cells on demand, as DataFusion does.
All 21 counts and hashes matched. The last two columns total 44 more reads
and 39,779 more bytes than cad8bc87. Q6 ran DQS in all 49 groups. Without
hashing, two traces repeated DQS and one ran DQS 3 times and DSQ 46.
Both Ohm release oracles passed 5,000 seeds. No new timings.
