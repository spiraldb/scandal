# Joined 11

Part 1 is **325ecfb03**. Merged joined10 at e4c96b3bd and async at
b2d6f99a9. Kept measured read prices in the exact test ordering and the
C23 rule that proofs compete before a cold key is requested.

Part 1 passed cursor suites, four generators ×2,000, core/list,
DataFusion and the DuckDB workspace. Run DuckDB serially. Its three
slow tests count process-wide reads and open files and interfered in
parallel. Eight workers, median decimal MB on Vortex C23 / C24 were
350 / 76 DataFusion and 330 / 76 DuckDB.

In joined10 the 193 and 910 ms results are from 5ab8a297f. Both did
128 reads of 50.8 MB. Worker time asleep for reads went from 1.26 to
6.83 s. That host slept on blocking readers whose pool grew by sampled
throughput. I saw it ramp from one to 64 sleepers in fresh runs, but
could not reproduce the slow mode. The merged replay delays async GETs.
