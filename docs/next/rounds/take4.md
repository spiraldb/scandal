# Position lookups with one price

Take added 2,151 net lines under crates (c1beef3af..2bad4a98f). Over 4a7e88a39 the merge added 1,840, then cuts removed 44.
Excluding test files and examples, +1,557 → +1,301. DataFusion adds 568, DuckDB 537, scan and Gather 195, core 1.
Trunk already emits physical rows, binds versions, prices evidence and owns Gather, scatter, credit and reads.
SQL adds a named position on request. NextExec handles both projections. Literal restrictions use RowSet.
Keys stay on Scan with equality or IN. PositionJoin takes only a bare inner address equality, never a general index join.
PositionGather feeds Take from one child. DuckDB TakeState lines up projected payload and the previous input vector.
Take and TakeBatch expose Arrow, announcement and cancellation. Missing ordinals handle gaps, repeats and deletes.
Saved tokens add file order to pinned revisions. Resolve Iceberg once, recheck saved tokens, never stat per delivery.
Each client borrows for its own head. No bank handoff. Load charges supplied bytes directly.
Gather Work holds one reference even while parked. Its count shares the wait. The ready queue missed these blocks.
`finish.rs` judges advice, trials, proofs and refinement. Reading ahead keeps its rule.
Epochs reuse a scatter map across aligned resident columns, validity included. Partial blocks take the ordinary route.

Three rotating lookups2 runs, one driver, open plans. Medians in trunk / Take / take4 order. Single numbers agree.
Local rounds count completions, remote waits cost 30 ms at 100 MiB/s per read. Train shuffles 512 × 1,024 rows, eight batches ahead.

| Case | Local ms | Bytes | Rounds | Remote ms | Bytes | Rounds |
|---|---:|---:|---:|---:|---:|---:|
| parquet k1 | 3.8 | 33828 | 2 | 62.7 | 33828 | 2 |
| parquet k100 | 29.6/30.4/29.6 | 995328 | 58 | 72.5/72.6/71.9 | 995328 | 2 |
| parquet k10000 | 42.0/41.5/41.9 | 1096664 | 64 | 87.3/85.7/88.1 | 1096664 | 2 |
| vortex k1 | 2.8 | 120649 | 2 | 63.6 | 120649 | 2 |
| vortex k100 | 16.1/16.2/15.2 | 3529745 | 58 | 65.9/65.9/65.8 | 3529633 | 2 |
| vortex k10000 | 26.8/25.6/25.9 | 3895948 | 64 | 74.7/74.3/73.8 | 3895824 | 2 |
| parquet u1 | 10.7/10.4/10.3 | 564038 | 33 | 36.7/36.8/36.8 | 1064609 | 1 |
| parquet u100 | 36.0/36.6/35.6 | 1046606 | 61 | 77.0/75.0/75.8 | 1096664 | 2 |
| parquet u10000 | 54.2/53.8/53.1 | 1096664 | 64 | 96.0/96.8/95.4 | 1096664 | 2 |
| dict u1 | 13.7/13.6/13.6 | 2376336 | 33 | 41.3/40.9/41.2 | 3103088 | 1 |
| dict u100 | 44.7/43.9/43.9 | 3663512 | 60/61/61 | 92.4/92.0/92.3 | 3754356 | 2 |
| dict u10000 | 65.7/65.4/68.1 | 3799778 | 64 | 116.6/116.8/116.5 | 3799778 | 3 |
| vplain u1 | 9.0/8.7/8.8 | 3284977 | 34 | 79.3/79.5/79.4 | 4269281 | 2 |
| vplain u100 | 46.4/46.3/47.0 | 36397133/36462841/36397133 | 90/89/90 | 126.7/128.0/127.3 | 37251337 | 2 |
| vplain u10000 | 53.2/49.7/51.4 | 40010572/39944864/39944864 | 95/96/96 | 142.3/141.3/142.0 | 40930484 | 2 |
| vdict u1 | 10.7/10.2/10.4 | 4337905 | 34 | 78.3/78.6/78.3 | 4337905 | 2 |
| vdict u100 | 49.7/44.9/47.5 | 37450061 | 90 | 122.1/121.4/121.9 | 37450061 | 2 |
| vdict u10000 | 57.2/56.2/56.7 | 40997792 | 96 | 135.9/134.4/134.9 | 41195016 | 3 |
| vortex u1 | 9.4/9.1/9.3 | 2157345 | 34 | 37.1/36.9/36.7 | 3056049 | 1 |
| vortex u100 | 22.1/22.0/22.0 | 3726729 | 90 | 68.1/67.9/67.9 | 3836895 | 2 |
| vortex u10000 | 40.0/38.5/39.0 | 3895820 | 96 | 79.0/78.8/78.6 | 3895820 | 2 |
| parquet train | 287.8/211.2/219.4 | 1096664 | 64 | 309.8/250.6/241.1 | 1096664 | 2 |
| parquet full | 33.0/32.7/33.1 | 1096664 | 32 | 112.6/88.5/89.3 | 1096664 | 3/2/2 |
| vortex train | 276.0/258.7/208.2 | 3895820 | 96 | 283.9/234.0/224.8 | 3895820 | 1 |
| vortex full | 27.8/27.9/27.1 | 3896068 | 32 | 82.1/82.8/83.3 | 3895868 | 2 |
| lance train | 4321.3/3846.8/3552.2 | 11149856/11250816/11107224 | 1123/1213/1221 | 5114.4/6808.8/4256.2 | 12892512/12908900/13123264 | 11/22/10 |
| lance full | 53.5/51.8/54.1 | 10072800 | 32 | 123.8/123.7/124.9 | 10072760 | 3 |

Remote keys match bytes and rounds. Extra Lance 100 positions ×9 took 93/75/95 ms, 4.95/8.99/1.77 MB, 3/2/3 waits.
Arrow via object_store ×3, Take → take4 after open. Parquet 202→208 ms local, 235→238 remote. Vortex 191→196 and 232→246.
Trunk lacks Take. Both read 3.13 MB Parquet, 5.93 MB Vortex in one distant wait.

ab.py six pairs at eight workers, C6 C21 C23 C41 T6 T17. Ratios to trunk, control trunk/trunk in parentheses. Hashes matched.
- DataFusion CPU 1.002 0.997 0.999 1.008 0.941 1.038 (0.989 1.020 0.998 1.044 0.985 1.002)
- DataFusion wall 0.920 0.994 0.952 1.116 0.943 1.083 (0.941 1.046 0.909 1.088 0.950 1.014)
- DuckDB CPU 0.984 1.019 0.994 0.951 1.041 0.984 (1.053 0.999 1.006 1.014 0.995 0.977)
- DuckDB wall 0.847 1.017 0.972 0.975 1.056 0.999 (1.104 0.995 1.005 0.921 1.066 1.020)
- DF C41 and T17 wall both repeated at .899. DuckDB T6 repeated at 1.011 CPU, 1.067 wall within control .802–1.222.
- Passed scheduler and Gather 185 (cost ignored), Load and ledger 20, bank 3, Loom 20, DF 5 and DuckDB 18.
- Scan, workers and Gather 2,000 each. Parking 50,000 each ordinary and paused. Ohm, six jobs. No whole gate.
