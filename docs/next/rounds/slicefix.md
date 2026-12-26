# Cuts after slice3

All three review regressions reproduced on bb7416d7 with the described Late and halves helpers.
1. Allow an unopened guard or grouping input to cross a physical end. Keep undecided output
segments intact. Grouped keys can also have a direct pack, but lack the projection open pass.
Both regressions now divide. All 40 division tests passed.
