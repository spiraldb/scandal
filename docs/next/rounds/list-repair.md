# List planner repair

The starting inventory is the 55 concepts in [lattice](lattice.md). The
review found that a visibility probe could end before the first selected row
while the ordinary probe covered the whole batch. The winner now visits its
own rows. A concat accounts for every selected position before returning any
result, including a single run. Only adjacent placed leaves form a run.

The unused element density choice is gone. The test that stores list
inputs by number owns that numbering.

A delete node carries only the flag plan. Scan's Visit still asks for
a set. Its conversion is marked in ColumnPlan::delete_set and runs only
on that executor. The 128-page limit case now constructs zero pages
and visits one, previously 128 and one. The oracle reads the flags.

Joined is gone. Arrow and DuckDB supply only their existing separate
plans. Scan's leaf walk uses the whole-column cell for a nonstruct
wrapper. That cell also serves dictionary entries. A masked entry
now passes the SQL IN check with unknown and true.
