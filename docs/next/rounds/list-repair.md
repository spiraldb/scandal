# List planner repair

The starting inventory is the 55 concepts in [lattice](lattice.md). The
review found that a visibility probe could end before the first selected row
while the ordinary probe covered the whole batch. The winner now visits its
own rows. A concat accounts for every selected position before returning any
result, including a single run. Only adjacent placed leaves form a run.

The unused element density choice is gone. The test that stores list
inputs by number owns that numbering.
