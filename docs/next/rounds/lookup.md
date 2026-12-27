# Index lookup and shuffled reads

[Decision and evidence](../probes.md). Disposable examples, fixtures, logs and counters in `/mnt/nvme/sn/bench/lookup`, using 7bb658f96. No engine changes.
Ohm 1.100.0-18 release, defaults and LTO off, 16 codegen units. One scan worker, at most eight cores under quiet.sh. Timings start after open. Inputs are ready, OS pages may be warm.

- The public [zone test](../../../crates/scandal-next/src/condition/truth.rs) folds every literal even in a prepared set. With a million keys it spent 1.41 CPU seconds on ten zones alone. Testing 10.49M plain integers took 28 ms with the prepared bitmap.
- For 32 contiguous hits on Parquet the set read 0.10 MB, SortedProbe 1.44 MB. For a million uniform keys, half missing, the set took 33.70 CPU seconds and SortedProbe 0.52. Neither wins across the range.
- The Parquet offset index for the 32 positions was inside the retained trailer. Knowing the page could save no request here.
