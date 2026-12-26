# Cuts after slice3

All three review regressions reproduced on bb7416d7 with the described Late and halves helpers.
1. Allow an unopened guard or grouping input to cross a physical end. Keep undecided output
segments intact. Grouped keys can also have a direct pack, but lack the projection open pass.
Both regressions now divide. All 40 division tests passed.
2. One open still waited for its peer. Reprice at the first fixed projection open and
keep sibling slots as decode dependencies. A staged landing now divides and starts decodes.
3. A measured rate already includes unpacking. Charge it per tested row. The 10/1024
regression now chooses the 3 µs filter first. Cold whole-page tests still pass.
4. A layout Dict shares an entries key. Embedded Dict slices also share the encoded array
(address checked), but each canonical gather can expand its Zstd table again. One/eight pieces
of field 4's 524288 values took 7.83/52.33 ms, against 1.33/1.37 with primitive values
(five alternating quiet runs). Only code ends are row ends. A table requiring frame work
now selects Whole. The default and inline tests verify one shared primitive result.
5. Keep opened frame indexes, exclude shared pages from private Concat runs on both paths,
and size a flight before discounting covered latency. A trained long link now asks once
for 1.6 MB instead of four 400 KB reads. The review's simulated Parquet CPU increases
were real costs in slice.md (RHP full 8, RP full and seven 32). Those cases were not retimed.

The full queue at dispatch could empty while one guard owned nearly the entire tail.
Leave the suffix at a shared physical end before committing the guard. The regression
starts with a full queue and cuts that suffix when a worker becomes idle.
