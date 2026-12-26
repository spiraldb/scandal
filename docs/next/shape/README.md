# Shadow checks for the shape design

Run from the worktree root. The files here are outside the crates. Apply one
instrumentation at a time, build the lattice example as in shape.md, copy the
binary into the corresponding results directory, then remove the instrumentation.

* For ordered work, use `python3 docs/next/shape/trace.py on` and undo with
  `python3 docs/next/shape/trace.py off`. Save stderr from `lattice FILE counts CASE`
  as `trace/CASE/errors`. Compare these files byte for byte between builds.
* For the costs of the two bets, use `python3 docs/next/shape/hook.py apply`
  and `python3 docs/next/shape/hook.py remove`. Run counts and the serial
  Callgrind command from `probe/CASE` with this binary. A mismatch fails
  the replay. The stock planner still issues every request.
* Run the same commands without instrumentation from `base/CASE` and
  `bound/CASE` for the two planner builds. Use fresh dump directories.
  From the parent of these directories run `python3 PATH/ir.py TAG trace`
  with TAG equal to base, bound or probe. The trace must have the same turn order.
  CASE takes the four values like, half, sum and one.

The program cache and scratch are local to the replay thread. The binder
operates on the declarations and frozen selections of the current occurrence.
The competition runs first so it pays for cold occurrence lookups. It only
reads the ledger. The subsequent reference call uses the same facts, rates,
trial identities and standings. The serial core has no concurrent updates.
