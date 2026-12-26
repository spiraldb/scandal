# The seam: the interface of core-shape.md as code

Branch `ngates/sn-seam`. The interface is `crates/scandal-next-core/src/seam/mod.rs`; the serial
reference core is `seam/serial.rs`. Neither uses any other module of the crate.

## What differs from core-shape.md section 1

1. One type parameter. `K: Kinds` names the three things the core carries and never looks into:
   `Selection`, `Error` and `Bytes`. `Bytes` is a `Buffer` (length, slice, concat), so a reader's
   buffers pass through without a copy.
2. `enter`, `layout` and `Again` are one ask, `Ask::Enter(Scope)`. A scope names its plan node, its
   rows and its slots. Its rows must lie inside the region that enters it. It stays with each half of
   a cut while its rows meet the half. The frontier chooses the scope's number `at`; inputs and asks
   name slots as `(at, slot)`.
3. Nothing is asked implicitly. The frontier lists each slot it asks, inputs before their users. An
   input that is not asked is a broken rule, not a hidden ask.

## The serial runner

`Serial { fetch, pick, clock }.run(&frontier)` runs any `Frontier` on one thread: one entry for each
`Key`, each byte of a source read once, reads landing when issued (`pick: None`) or one at a time in
the order `pick` gives once nothing else can run. It returns the closed regions in the order of their
rows and `Counts { reads, bytes, recipes, hits, regions, laid, asked }`.

A broken rule ends the run with `Broken { rule, rows }`. The rules it checks: a region not closed
with nothing in flight; a cut outside the region or while it waits; a close with rows outside the
region or with a slot not made; `Wait` with nothing unmade; a scope outside its region or under a
number still held; an input not laid out before its user; an ask for a scope not held, a slot not
there, a slot under a second selection, a key laid out in two scopes, or a slot whose input is not
asked.

Not in it, by intent: roles, the bank, a memory limit, freeing of scopes, watermarks and debt.

## Run

- `cargo +ohm test -p scandal-next-core --test seam`: 4 tests pass (a dictionary shared by five
  pages under four orders of landing; overlapping spans and `More`; a failed read; six broken rules).
- Not covered by a test: the rules on `Cut` and `Close`, `Short` reads, optional inputs.
