| Large table and query | Result rows | Cuts at 8 / 32 (aligned + interior) | 8 CPU/wall Δ% | 32 CPU/wall Δ% |
|---|---:|---:|---:|---:|
| HP full | 99,997,497 | 0+0 / 0+0 | -13.9/+7.0 | -29.6/-21.7 |
| HP 1% | 1,005,457 | 0+0 / 0+0 | +27.1/+82.9 | +14.8/+64.3 |
| HP 50% | 49,964,611 | 0+0 / 0+0 | +35.3/+96.7 | +14.7/+60.4 |
| HP LIKE | 1,138,479 | 0+0 / 0+0 | +5.8/+33.5 | +15.8/+63.8 |
| HP count | 1 | 0+0 / 0+0 | -99.3/-98.5 | -98.7/-98.7 |
| HP sum | 6,506 | 0+0 / 0+0 | +6.7/+22.6 | -3.5/+32.1 |
| HP Top 100 | 100 | 0+0 / 0+0 | -24.3/+33.4 | -23.3/+5.2 |
| HV full | 99,997,497 | 0+7 / 0+38 | -35.3/+80.7 | -46.4/-22.5 |
| HV 1% | 1,005,457 | 16+0 / 17+0 | +13.9/+40.4 | +2.6/+32.7 |
| HV 50% | 49,964,611 | 14+0 / 14+0 | +14.4/+33.2 | +9.4/+15.2 |
| HV LIKE | 1,138,479 | 0+10 / 0+26 | +52.6/+302.4 | +18.9/+125.6 |
| HV count | 1 | 0+0 / 0+0 | -99.4/-98.5 | -98.9/-98.8 |
| HV sum | 6,506 | 48+1 / 13+4 | -22.2/+44.4 | -35.2/-3.9 |
| HV Top 100 | 100 | 26+0 / 186+0 | +44.9/+116.6 | +17.3/+78.6 |
| LP full | 179,998,372 | 0+0 / 0+0 | +8.7/+17.0 | +1.8/+45.3 |
| LP 1% | 1,800,090 | 0+0 / 0+0 | +15.7/+9.7 | -11.5/-5.2 |
| LP 50% | 89,987,369 | 0+0 / 0+0 | +37.3/+62.6 | +16.6/+85.1 |
| LP LIKE | 51,428,430 | 0+0 / 0+0 | +70.8/+146.1 | +62.0/+476.1 |
| LP count | 1 | 0+0 / 0+0 | -99.7/-99.4 | -99.3/-99.3 |
| LP sum | 3 | 0+0 / 0+0 | +45.8/+53.6 | +22.0/+73.1 |
| LP Top 100 | 100 | 0+0 / 0+0 | -88.6/-60.8 | -94.1/-77.9 |
| LV full | 59,986,052 | 2+5 / 8+23 | -11.4/+21.2 | -36.4/+14.8 |
| LV 1% | 600,570 | 1+1 / 1+1 | -4.4/+0.9 | +7.3/+45.8 |
| LV 50% | 29,999,793 | 26+3 / 41+15 | +45.7/+40.4 | -13.6/+31.1 |
| LV LIKE | 17,136,444 | 88+44 / 107+15 | +4.5/+81.9 | -7.7/+37.5 |
| LV count | 1 | 0+0 / 0+0 | -99.4/-98.8 | -98.9/-98.0 |
| LV sum | 3 | 114+61 / 112+7 | +15.7/+55.4 | +4.7/+30.5 |
| LV Top 100 | 100 | 0+0 / 37+0 | -79.8/+7.9 | -89.7/-53.2 |

[Large pairs](join2-paired.csv) and [small pairs](join2-small.csv) give rows, reads, bytes, codecs, recipes, batches and all three CPU/wall pairs in ns.
P means Parquet and V means Vortex. H covers all 100 hits files. L uses the largest local lineitem scales, SF30 for LP and SF10 for LV.
Small scans use hits_0 and SF1. The two lineitem thresholds scale with the table. Top 100 keeps the smallest WatchID or l_orderkey with a tightening inclusive bound.
All 56 large and 72 small comparisons agreed. Large full scans check row counts against the plan. Other checks compare ordered values, merged aggregates or heaps.
The host drops timed output except Top 100. Footers are resolved first. Both engines use the same files, two Tokio readers and 128 slots.
Ohm 1.100.0-18, defaults and LTO off, 16 codegen units. Counts first, then three alternating pairs per quiet.sh session on 16 threads.
Percent changes compare median process CPU and wall with present in each session. Small wall also compares with joinwall t6 in the same session.
Unchanged HP, HV and LP full paths used the build before the last adjacent-group change. No comparisons across sessions.

The small scans missed the target. CPU rose at most 10% over one worker on 6/24 at eight and 1/24 at 32. Wall stayed within +5% of t6 or improved on 13/24 and 18/24. Both held on 0/24 and 1/24.
At eight, small LV 1%, 50% and HV sum CPU changed −13%, +74%, +4% vs one worker. Wall rose 31%, 74%, 61% vs t6. Even scalar counts pay pool wakeup costs.
40/56 large pairs exceeded +5% on either metric. The large CSV names likely causes and owners per miss. [Instrumented replay](join2-profile.csv) gives separate medians, including total worker park time. Present has no plan timer.
sn-planstep owns planning. At eight LP LIKE spent 1,009 ms there, LP half 95 ms and HP 1%/50% 302/339 ms despite equal HP reads and codecs.
sn-owner owns read joining and wide regions. LP sum needs 6,209 vs 2,930 reads at eight. HV full needs 45,543 vs 29,671 and averages 2.5 vs 7.1 active cores.
sn-join and sn-planstep own excess candidates. HV Top 100 at 32 took 616 vs 277 batches. The first bound still lets too much through.
Parquet has no pressure cuts after placing the footer proof once and offering adjacent groups. LV LIKE and sum still overdivide. Their worker park time at eight exceeds present by 266 and 200 ms.
The tracer now clones layouts to preserve alias reaches. The 100-file LIKE run exposed a duplicate decode when a priced dictionary was bought after a cut. Both children now share its declaration.

The gate counts workers without a turn and withholds a quote when a wave is open. Cuts above count Ask::Divide only, excluding ordinary Ask::Cut.
A cut pays the handoff, fixed recipe cost and repeated crossing kernels. A grouped partial and a pressure cut use the same price.
Fastest small and large samples at least 2× apart separate setup from marginal thread CPU. Cold estimates cover unseen recipes.
Estimated gain is the smaller side’s CPU times idle workers, capped at remaining CPU. A crossing or extra table must cost under 10% of that work.
Winning proofs and the first Top-N bound precede speculative division. Common ends come first. Inherited dictionary tables share their original reach.
Owner e0780a1f then seam 71718a5b. Lattice rejects List explicitly. Four execution tests and two Parquet tests await it. Placement and validity run.
Owner overlap in core engine/{mod,schedule,drive,region}.rs covers turns, clocks, publication and private slots. Also seam/{mod,scope,step}.rs and Tokio device/{local,mod,tests}.rs.
Planstep overlap in lattice.rs, lattice/{division,aggregate,learn,ledger,region/mod,region/slots,tests/division}.rs, ledger.rs and counters.rs covers cuts, prices and listing placement.
Core, next, Tokio device, Loom, lattice_work, generated_cases (2,000) and five readers vs Serial passed. Judge passed 20,000 scans and 2,000 each at 2/8/32.
Both interpreter modes passed 20,000 cases each. After the final ordering change I reran lattice and seam tests, both interpreters, readers and lattice_work.
