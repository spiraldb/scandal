# Eight-worker Vortex outliers

The proof's first-engine Q1 emits four rows on both hosts, one partial
per group. Parquet emits 196. Vortex uses 1.05 / 1.07 cores (process CPU
divided by elapsed time). The filter crossing rule in `Region::cut`
predates joined5 (e150905a). The first engine's exploration code and Vortex
lowering are unchanged from joined5 through the proof.
