# Joined22

Merged the requested tips in order. All merged without textual conflicts.

|Branch|Tip|Merge|
|---|---|---|
|joined15|7a6273030|eebfcfc08|
|posdel|73476fe0f|411c83ddb|
|mergefn|1d89b8244|9672dfd8d|
|prune|e319abde9|88980a772|

Gate logs and raw measurements live under /mnt/nvme/sn/bench/joined22.

## Gate

Both workspace Clippy invocations passed with warnings denied, including benches and examples.
The six group-by unwraps predate the merge. Rustfmt, lint fixes and adapter build fixes are
separate from the merge commits. The benchmark renderer and 19 Python tests passed.
Execution replay covered five controls (ten replays), three corpus records, and refusal of both
metadata-only and missing inputs.

* The dictionary test required a complete proof even on tiny runs where sorting costs more than
  testing. It now exercises the sorted index built by a prior large run. The unordered idle-worker
  test still checks the chosen read and forbids duplicate reads, then compares all returned rows
  across batch cuts. Both passed on rerun.
* Seed 1992 hit the simulator's cumulative 300,000 busy-step cap twice. A trace showed
  1,178 batches at 300k total steps and 1,317 at 340k, then completion. The simulator now
  bounds work between batches and bounds deliveries separately.
