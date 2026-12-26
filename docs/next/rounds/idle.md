# Where workers wait

## Prediction before tracing d8d7744d

On hits Parquet full I expect the 1 GiB bank to run out well before 128 slots.
Open and decoded values plus queued output should outweigh compressed bytes.
I expect the Vortex full scans to spend more worker time waiting for bytes,
with idle slots despite a suffix left to explore. A full device is unlikely
to explain either. On lineitem Parquet LIKE and hits Parquet 1% and 50%
I expect the two readers to be closer to saturation at 32 workers and gate
wait to rise. I expect the output drain estimate to stop fresh work even
when the bank has room. Count rows, reads, bytes and thread CPU first.
Compare alternating pairs within each quiet session only.
