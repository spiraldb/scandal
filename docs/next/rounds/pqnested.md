# Nested Parquet

D39 puts repeated fields in parent rows. The page levels are the only source of element counts.
The current core requires struct shape even for a whole struct projection. Paths stop at lists.

## Lowering and limits

- A pack is one non-struct field and its physical columns. It uses Arrow field levels and the old reader's sparse byte access, pooled page decoder and Arrow import. It never builds an old plan. The engine decides whether to read an offset index. A missing index on any selected column leaves the whole pack coarse. A malformed optional index fails refinement and permits coarse fallback.
- The refinement intersects the validated first parent rows of all projected columns. Each child declares exactly the pages bounded by two common cuts. Dictionary prefixes are shared cells. If two columns have no interior cut in common, the whole pack remains one window. Opening reconstructs the whole window once. Selection then uses the core's ordinary array leaf.
- A struct becomes a structure. The first projected descendant supplies its enclosing validity from the same decoded batch that supplies its values. A chain of structs can share one batch. The other children are separate. The shared descendant is coarse. Separate refinement decisions for validity and payload could read it twice.
- `open_projected` takes the physical leaf ordinals for the union of filter and output needs. Bind the query to the returned, narrower schema in file order. A map needs keys and values. The ordinary `open` supports struct paths, but a nullable parent can require its first child for validity even when only a sibling was requested. A list of structs through ordinary `open` produces all its fields.

## Core changes I would want

1. Let a path cross a list element and give the format the union of requested descendants before building the field. Then list projection and the choice of which demanded child supplies struct validity would work from a normal query. The current `fields::resolve` descends only through structs.
2. Let one refinable physical leaf provide a value and its ancestor validity columns together. That keeps one decision and one open per page for both consumers. Today `fields::Value` splits structures before seeing their physical plans and `resolve::leaf_bytes` counts no bytes behind a shared cell.
3. Revisit coarse projection after parent filtering when evidence did not expose the selection. The estimate during exploration can decline indexes before a sparse row mask exists.

## Verification

Before enabling the new lowering, `list_states` failed with “Parquet column items is nested, which is not supported”. The fixture distinguishes null, empty, a null element and mixed elements.

The existing rejection test failed at `unwrap_err` once it received three rows. It now checks output after a flat filter and keeps the flat-only scan. The first point fixture wrote two 40-page columns because a dotted string was a single Parquet path component. Passing the path as four components gave the intended distinct page boundaries.

The reader suite passed with `cargo +ohm -Zohm-defaults=no test -p scandal-next-parquet --tests`. The separate nested target includes a further physical check for struct validity. For `s.y` with only that child in the opening projection it saw zero reads of x, one of y and no overlapping bytes. The ordinary struct path also matched an independent mask of null parents.

- Seeds 0 through 499 matched arrow-rs. The reference reads a projected batch and filters parent rows with Arrow before conversion for comparison. Cases include null and empty lists, null items, lists of lists, nullable structs, lists of nullable structs and maps with nullable values. The generator varies null rates, lengths, sorted and scattered parent selections, physical projections, row groups, dictionary encoding, Snappy and uncompressed data, and Parquet writer versions.
- Small files often fit in the footer. For the 242 cases with refinable top-level nested fields, the test also resolves the alternative explicitly and compares the resulting scan again. The point test leaves this decision to the engine.
- All builds used four jobs, offline, with the worktree target and shared Ohm build directory. Ohm refused registry sharing for `custom-labels` even after unsetting both trust options. Disabling Ohm defaults with the options unset worked. No core changes, workspace-wide tests, old engine tests, independent review, formatting, Clippy, or timing claims.

## Physical work

The point query selects parent 23,417 of 40,000 by a sorted id with four pairs per list. The test walks the actual headers, including when no index exists, and counts overlaps with completed reads. It checks the returned list against arrow-rs. Each requested dictionary page was fetched once. Counts exclude the separately resolved footer, include the id column and have zero bridged bytes. A trailing unprojected column keeps data pages outside the footer tail.

| Offset indexes | Dictionary | Projection | x pages of 40 | y pages of 20 | Reads | Bytes |
| --- | --- | --- | ---: | ---: | ---: | ---: |
| Yes | No | x, y | 2 | 1 | 3 | 70,151 |
| Yes | No | y | 0 | 1 | 2 | 37,069 |
| No | No | x, y | 40 | 20 | 2 | 1,483,420 |
| No | No | y | 0 | 20 | 2 | 821,780 |
| Yes | Yes | x, y | 2 | 1 | 6 | 1,478,124 |
| Yes | Yes | y | 0 | 1 | 4 | 820,004 |

The dictionary case uses distinct integers. Reading few data pages saves little when dictionaries contain almost all the bytes. Prefix bytes are shared, but decoding a dictionary can repeat across windows. A mixed-encoding chunk currently declares its prefix even for a plain window. The unindexed comparison uses chunk statistics since the writer enables indexes for page statistics.
