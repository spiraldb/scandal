# DuckDB on Parquet, SF10, eight workers
Q21 inventory has 1,084 groups. The resident catalog rules out 1,046.
Trunk publishes Describe and Visible gates even for rejects. Admitting a gate rings again.
Any worker can take that turn before the sleeper runs. Settlement also rings for a nonempty frontier.

| Trunk publication | Parks woken | Re-parked | First admitted a gate | Ran a turn |
|---|---:|---:|---:|---:|
| Expose frontier |1590|589|715|286|
| Gate becomes runnable |1060|441|280|338|
| Planning publishes work |457|238|131|88|
| Turn settles |296|123|90|83|
| Other including close |78|26|11|14|
| Total, also 27 Done and one read |3481|1417|1227|809|

Current Scandal drives local runs inline. Its 19 park wakes came from last discovery
(10), run publication (6) and subtree publication (3), with 17 Done and two re-parks.
Next judges resident zones together before admission. Only survivors need visits.
The partition counts visits, output retains source positions. A changed generation
gets a fresh proof. Prefixes and per-group key windows keep on-demand evaluation.
Q21 has 71–108 parks for 125–127 reads. CPU/wall vs current Scandal .876/.827.

Sales filters, millions of rows. S = current Scandal, N = Next. Tests count the
physical input to each predicate, including rows outside the remaining selection.
Best enumerates fixed orders on the touched groups with exact SQL intersections,
unit row cost and every filter applied. Codes count all U32 mask inputs in the query.

|Q|Tests S/N/best|Date join input S/N|Date rejected S/N|Codes S/N|
|---|---|---|---|---|
|33|40.118/36.728/36.675|36.244/36.244|35.761/35.761|1.307/37.692|
|54|45.410/37.421/36.826|36.613/36.253|35.050/34.967|.414/37.339|
|69|72.980/39.852/37.910|36.490/36.443|35.070/35.025|.470/39.425|
|98|31.257/29.065/29.065|28.801/28.801|28.537/28.537|.102/28.903|
|8|28.801/28.801/28.801|28.801/28.801|28.007/28.007|.591/29.392|

Each sales column sees one test per visited span at most. Date first minimizes tests
except Q33 catalog (address) and Q54 web/catalog (item). Q69 tests cd_demo_sk
twice on two edges, a required range and a join. No repeated test rejects zero in total.
Q54 web customer advice drops 5/25,193 in eight trials. The ledger supplies .000198
row cut and zero page rejection to finish. It loses the bid on the remaining 51 groups.
All S date calls see primitives. Its dictionary pushdown needs null strictness for
nullable codes. DuckDB's join returns a non-null boolean. N evaluates 0.418–0.524M
dictionary entries and gathers bits for every tested date code. Selection samples
omit S's flat expansion and host lookup. Pricing both representations would need
their separate measured decode and lookup costs. No filter or kernel change.

Eight ab.py pairs against trunk, CPU ratios in Q21/33/54/69/98/8 then T3/6/17 C6/21/23/41 order.
DuckDB .758 .991 .997 .994 1.004 1.003 | 1.007 .995 .993 .964 1.006 1.006 .990
DataFusion 1.012 1.002 1.023 1.001 1.017 1.008 | .997 1.002 1.010 .951 .994 .994 .974
Q21 DuckDB wall .774, A/A CPU 1.008. All answers match. bench/duckgap has detail21.2
(park, seat, waker, source, stock, outcome, bell, publisher), old-stacks, filters.csv and hindsight.
