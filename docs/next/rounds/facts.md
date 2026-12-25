# Facts and the cost of a surviving batch

`loc.py crates/scandal-next` went from 7,154 at e150905a to 6,534. Of 620 lines removed,
243 were the lattice test, now under region/tests. Growth is +279 over f6234b59's trunk
tree (6,255) and +292 over 30a1a318 (6,242, same as merge base 5e10e05a). Against the
latter, conditions add 130, evidence with pricing 106, exploration 95 and the ledger loses 16.

No decision in the 21 TPC-H and ClickBench scans needed integer witnesses or correlations
between two fields. Both went, along with the duplicate expression tree. Correlated predicates
can require exact work. The permutation test checks decisions against assignments and requires
all independent interval proofs. Path comparisons, SQL masks and dictionary trials remain.
Refinements share the map trial. Using estimated savings before seeing actual finer leaves
cost hits_user.p one more exact call and took hits_like.p to 77 reads in that trial.

## Filter order

`Offer::total` multiplied the whole continuation by the fraction passing. Now only row CPU
scales that way. Unpaid transfer scales by the fraction of batches left nonempty. The ledger
learns the lowest positive decode and comparison time per open row, excluding mask merging.
Whole-array trials are gone. At equal 50% rejection the cheaper test wins 120 to 125.
If the other empties half the batches it wins 75 to 120. Map before lookup or refinement
wins 9 to 10 when one in five scopes settles and loses 11 to 10 for uniform 20% savings.
Both reverse with drift. A shared map loses 115 to 110 for one user and wins 105 to 110
for two. The bridged transfer of 90 stays in every total.

Q6 went from DSQ in 48/49 groups to DQS in 49/49 on five traces. Discount (D) and quantity
(Q) run before ship date (S). All columns survive. Testing date last saves CPU despite more rows.
Median condition thread CPU in ms, five alternating rounds in one quiet.sh session on CPU 12
```
previous   chosen      DQS     DSQ     QDS     QSD     SDQ     SQD
  31.652   23.669   23.738  29.396  22.885  30.898  46.440  45.969
```
DQS and QDS tie within 5%. In a separate loaded session QDS beat DQS (40.32 vs 44.18).
The learner can miss the minimum under contention (previous 66.03, chosen 47.00).

Sweep speculates after filtering when 0.5 × round-trip bytes covers 0.5 × hinted bytes.
At 3 GB/s and 100 µs it accepts hints up to 300,000 bytes. li_point admits a 294,945-byte
dictionary and bridges 47,444 bytes. Four hits_counter.p pages hint the same 294,241-byte
input. That separate rule in the old loop is unchanged. It never uses filter selectivity.

Ohm, no LTO, 16 codegen units, one worker, inline I/O. All 33,395,905 rows matched by
count and hash. Read and byte pairs compare the report's B with one checked run. Adaptive
joining varies on paged hits. B omitted evaluation counts, so probes on e150905a and this
tree give the exact and dictionary rows. Q6 dictionary calls fell 9 to 8 with 147 exact
calls. All other call counts matched.
```
case             reads          bytes              exact rows       dict rows
one              102  102   41410551   41410551   6001215   6001215   7566   7566
q6               206  205   48581835   48581835   8165361   8391021   7749   5226
q1               102  102   52756993   52756993   6001215   6001215   7566   7566
li_full          148  148   43981998   43981998         0         0      0      0
li_point           6    6    1409147    1409147     20480     20480      0      0
cb_range           6    6     685889     685889     70480     70480      0      0
cb_user          290  290    7027564    7027564   1925120   1925120      0      0
cb_like           21   21   16895481   16895481  10000000  10000000      0      0
cb_full           30   30   22345331   22345331         0         0      0      0
hits_counter      21   21   19124315   19124315    536705    536705      0      0
hits_counter.p    37   36   22829571   22861316    776936    770940      0      0
hits_user          6    6    1859429    1859429    491520    491520      0      0
hits_user.p       32   30    6630849    6673285    512640    512640  24072  24072
hits_like         18   18   19976111   19976111   1000000   1000000      0      0
hits_like.p       71   72   91952135   91914093   4000000   4000000  14847  14847
hits_phrase       19   19    2407308    2407308   1000000   1000000      0      0
hits_phrase.p     86   83   30767470   30812980   3926272   3926272   5570   5570
hits_adv          19   19    1140558    1140558   1000000   1000000      0      0
hits_adv.p        69   69    2125722    2125722   2554048   2554048     10     10
hits_full         36   36   27634018   27634018         0         0      0      0
hits_full.p      100  100  122573517  122573517         0         0      0      0
Sum              1425 1419  584115792  584197441  47981992  48201656  67380  64857
```
Thread CPU probes covered facts, judgment, dictionary and exact filtering with hashing off.
Other changed cases, five alternating pairs under load on CPU 12, median ms before/after
were hits_counter.p 5.06/4.89, hits_like.p 170.39/173.14 and hits_phrase.p 16.11/15.62.
hits_user.p varied at 5.06/5.65 under load and 3.645/3.641 in its own quiet.sh session.

All active `scandal-next*` tests and doctests passed with audit enabled. Ten tests stayed
ignored. Both oracles passed 5,000 seeds each. `generated_cases` passed 2,000 seeds and
6,250 executions. The separate DuckDB extension suites were not run.
