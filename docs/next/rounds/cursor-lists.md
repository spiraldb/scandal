# Cursor: fallible tests, lists, UNNEST, deletes under deletes

Nothing falls back to the owner any more: `cursor_gap`, `open_files` and both hosts' reports are gone.
Cursor, Stretch and Slot carry all of it. `scandal-next-core` is unchanged, so Loom was not run.

## Tests that can fail

The owner's promise, now a test for both engines (`cursor/fallible.rs`):
- A test that can fail runs only on rows that all tests written before it, the host's rows and the deletes
  kept. An error counts for those rows and no others.
- A later test may hide an error only by running first, which it does if it is known to be the better buy.
- AND, OR and CASE inside one test guard row by row. A limit met before the failing row hides the error.

`choose_test` offers only tests whose `must_follow` is done. A whole cached page is never tested by one
that can fail. Under a limit the rows up to the failure are kept with its cause, which counts if they
don't meet the limit.

## Lists

- Page counts and readiness are in rows. A take reads the offsets of the selected rows, resolves them with
  the owner's `Mapping`, asks for the elements they name, subscribes and runs again.
- Cells made by the first run are kept for the second. Bytes at the edge of a page go to its neighbours.
- Lengths and null tests read no element. Of struct elements only the fields that are used are read;
  constants stand in for the others, so types stay whole.

## UNNEST

- A page of the list holds the elements that the element filter keeps. Fields that only the output needs
  are read for those alone.
- One more test drops rows that put nothing out. It gives the row of each occurrence, so a limit counts
  elements, and the last row before the limit is cut. The output is made by the existing `unnest_decoded`.
- A filter that can fail, one that takes a null of an outer UNNEST, and one over several columns run in
  that test, behind all others if they can fail. The whole list is read for these.
- If a test also looks at the list, it gets a column of its own, and the list is decoded twice.

## Deletes under deletes

The flags of all nodes over a row are one column: the union of their sets, decoded for the outer node at
once. Zones of nested flags are not used.

## Not as good as the owner

- Zones of elements prove nothing, and a witness does not stop the reads of a long list.
- A limit reads the elements of the whole first page, not only those it needs.
- Offsets are decoded again when the elements arrive. The memory charge of a list page is 16 bytes a row
  before its elements are known.


Before the owner goes: the format crates' tests run without a device bank, which the cursor refuses, as before this work.
They pass on the default engine; only Parquet's list tests ask the cursor.
