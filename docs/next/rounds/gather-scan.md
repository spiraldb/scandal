# Gather through Scan

The shared [lookup study](../probes.md) suggested combining announced batches before the scan decides which rows to drop. The risk is delaying the oldest batch or holding too much while delivery stalls.
The harness in `/mnt/nvme/sn/bench/race` supplies both sides with the same pinned plan, host seats, credit, clock and local or delayed reads. It checks every value in request order.
The separate fixed-record change exposes single rows and prices gaps on the read pull. Both drivers can use `Link::scatter_gap`.
