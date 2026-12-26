# Cuts after slice3

All three review regressions reproduced on bb7416d7 with the described Late and halves helpers.
1. Allow an unopened guard or grouping input to cross a physical end. Keep undecided output
segments intact. Grouped keys can also have a direct pack, but lack the projection open pass.
Both regressions now divide. All 40 division tests passed.
2. One open still waited for its peer. Reprice at the first fixed projection open and
keep sibling slots as decode dependencies. A staged landing now divides and starts decodes.
3. A measured rate already includes unpacking. Charge it per tested row. The 10/1024
regression now chooses the 3 µs filter first. Cold whole-page tests still pass.
