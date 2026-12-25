# D39 list kernel

`scandal-next-list` is synchronous and does no I/O. Give `Mapping::resolve` a parent
RowSet relative to a resident slice, combined validity and the exact child length.
Read `rows()` in order. `lists()` gives one compact range per survivor. `filter`
takes a mask over those distinct rows. UNNEST uses the original kind and an
explicit predicate result for synthetic nulls.

Contiguous offsets with no hidden values borrow the boundaries, including
zero-width nulls. Validation still visits selected boundaries. Sparse selections
need the enclosing metadata slice. Arbitrary views use temporary runs and
filtered views may sort endpoints. No allocation uses a decoded length.

## Checks

`cargo +ohm test -p scandal-next-list --all-targets` with four jobs passed six
tests and seven Divan smoke cases. Parent and element rates independently cover
0, 0.1, 50, 99.9 and 100%. Views [4..7, 1..3, 5..7] needed five distinct rows
for seven occurrences, then two for three after filtering. No timing or file
measurements. No engine suite or release benchmark run.

Three regressions failed first. All-empty boundaries [8,8,8] gave 8..8 instead
of 0..0, empty selection returned InvalidSpan(0), and a zero-width null lost
the borrowed slice. All pass now.

## Changes wanted outside this crate

- Expose RowSet ranks and run iteration in scandal's kernel to remove local view
  shifts, endpoint sorting and run copies. The old resolver depends on Plan and
  ExecutionCtx. This uses RowSet and try_intersect_by_rank directly.
- Add a D39 list shape and batch-local child work in scandal-next so surviving
  parent runs request only their boundaries, validity and selected child fields.
  Keep views scoped to a layout because later parents can revisit any page.
- Give UNNEST a continuation and count emitted rows for LIMIT so one large
  parent can cross batches. This kernel only classifies and counts.
