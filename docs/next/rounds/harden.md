# Hardening abe31222f

| Finding | Verdict and evidence | Change |
|---|---|---|
| Link | True. 2,000 bytes in 1 µs and 1,000 in 2 µs together gave u64::MAX B/s. | Use measured busy throughput when the slope is zero. The test now gets 1.5 GB/s and 2,250 bytes per wait. |
