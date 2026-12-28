# Candidate 29

Measured ngates/sn-moves at f2ef05c54. Eight workers, Ohm release
without LTO. Scripts and raw results live in /mnt/nvme/sn/bench/moves.
From seam run `bash ../bench/moves/build`, source `../bench/moves/env`
and change to the directory in `$j`. The initial raw.jsonl contains
the 520 non-cursor records from joined26. Run `bash sweep`, then
`python3 -B inventory.py` and `python3 -B stats.py`.

Each cursor query starts a new process. Check its hash against the
stored answers from macro/out.jsonl. Compare with current Scandal and
the host reader separately. Reuse the joined26 binaries for those
arms throughout. Pair any CPU or wall ratio above 1.10 with three
alternating rounds of `ab.py -w 8`. Count a loss if either paired
median exceeds 1.10. The earlier run had 32 such losses in 520 comparisons.

Independently, screen cursor CPU against the corresponding joined26
sample. Above 1.05, pair directly with the cursor executable from the
69539eb09 results directory. The joined26 report identifies the actual
builds as 459dea175 for DataFusion and 45d324bfe for DuckDB.
