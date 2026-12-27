# DataFusion over a distant object store

Joined26 (45d324bfe), eight partitions and eight Tokio workers. One cold
process per cell, including schema discovery and planning. SF1 and the
Top-N 10M hits file, SQL from benchmarks/arms/run.py. The same
ThrottledObjectStore wraps LocalFileSystem for all three providers.
Current Scandal uses try_from_object_store, the cursor uses open_in,
and DataFusion uses ListingTable (Vortex V1) or read_parquet.
Each HEAD and GET sleeps 30 ms. GETs share 100 MiB/s and a 3 MiB
token bucket. Trace and reproduction scripts in /mnt/nvme/sn/bench/faraway
(build, run, stats). No network traffic.
