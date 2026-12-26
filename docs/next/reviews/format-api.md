# Review of `format-api.md` (ngates/sn-formatapi) against owner.md

Read: owner.md, format-api.md, author.md, `sn/core` plan.rs, plan/*.rs, condition.rs, the Parquet chunk/pages/dictionary/file/stats code, the whole Vortex reader, DuckDB column.rs and overflow.rs, the lattice's use of shapes (ledger, division, release, parts), BOARD D83 to D89. Nothing was built or run. Every claim about the new engine is read from the design text, not from code.

**Verdict: build changed.** The table "one home per fact" is the right form and most rows are better than today. Four things in it still let an author write silent rereads or silent wrong rows, three pairs of names say one thing twice, and the riskiest merge (`via`) can be disproved in half a day before any deletion.

## A. Is it obvious?

### The author's log, fact by fact

| What the author hit | Where they look now | Is it there? |
|---|---|---|
| How to bind a query, supply reads, drive a scan | The host example at the top | Yes. `step(|| 0, 1)` and `complete(0, ..)` are still unexplained numbers. |
| Footer: `Cell::trailer` or `Span::footer` or `Cell::read`, guessed suffix, `More` | `File::bytes` and `parse` | Yes. Exact ranges only, the engine sizes the suffix. A Parquet footer is two nested `via` around two `parse`, which nobody would guess from the toy. |
| Forgot `holding_trailer`: five silent rereads | "Already present": automatic | Yes, if the engine keeps overread bytes for the root's scope. The doc doesn't say who holds them once the parse returns. |
| `group` or `structure`, `resident` or `lazy`, `array` or `Codec` | `Rows`/`Col`, `structure`, `leaf` | Mostly. `known(vec)`, `each` and `parse` all make a `Def<Vec<Col>>`: three spellings remain (B2). |
| `unopened`, `packed`, `with_refine`, `More`: "is packed refinable?" | `via` | One place, but the name says nothing and the meaning is in the list position (below). |
| One index cell for refinement and zones, "no guidance on which node" | `share`, `evidence(path, claim)` | The rule is prose: "smallest common ancestor", "lowest node covering the table". No type holds either. |
| Zone as columns or scalars | `Claim::Zones(Def<ZoneTable>)` | Yes, one form. |
| `deleting` or `deletes`, true means present? | `deletes`, `nullable` | Yes, but the two Bool columns have opposite polarity and nothing but a parameter name says so. Swapped, all rows are wrong and nothing fails. |
| "Unindexed stream: one read, one array, or walk headers? This feels like a read policy decision." | "Parse the unindexed stream's headers from its span" | A sentence in the blind check, not in the table. The chain spelling stays legal (DuckDB `follow` is one), so the decision is still the author's (C3). |
| 1/37 selection reads the whole stream, index never followed | "Compare routes for output on actual survivors too" | Engine work, not API. The replay is listed. Keep it as a gate. |
| Weights guessed | "charged buffers and metadata allocator" | Yes. parquet-rs and DuckDB decoders allocate outside it: those bytes become uncharged, not approximate. |
| `read_entries` or `deferred_array` or `array` for a dictionary | `leaf(Unknown, ..)` | Yes. |

### Names

- `via`: misleads. It holds "not known until read" (Unopened), "these bytes describe themselves" (Packed) and "an optional finer equal description" (with_refine), told apart by list length and position ("first route is complete"). An author with only an index route writes it first and makes it required. Rename to what it is, `Plan::any_of(count, dtype, routes)`, and drop the positional rule: a route is optional while another remains, the last failure is the error.
- `share`: the verb suggests it causes sharing. Cloning does that. It sets how long a result lives. Today's `holding` was closer. See finding 1: it should not be an obligation at all.
- `Def`: fine in general, but in a Parquet reader `Def` already means definition levels (`DefLevelSplitter`, `max_def_level`). `Later<T>` or keep `Cell`.
- `parse`: also used to decompress a page and to open a Vortex segment. An author looking for "open once, cut many" will not look under `parse`. Accept, but say so in the row "Values".
- `whole`, `Cut::Whole`, `select`: three collisions. `whole(f)` is a decoder adapter. `Cut::Whole` is a cost class. The doc says `whole` "implies Whole", while today's `Whole` codec answers `Cuts::Anywhere` (plan.rs:448) because slicing a decoded array is free, and `division.rs:190` relies on that to divide a group. `Cut` reads as "may I cut here" but D85 defines it as "what a cut costs". Rename the enum to the cost (`Seek::{Free, At, Opens}` or similar) and remove `whole` (B4). `select` collides with selection and with `Dictionary::select`.
- `case`: clear, used once in five readers, generic over any `T`. Over-built (B1).
- `each`: fine. It has two shapes (by index, by `Ends` piece). State both in the row.
- `Ends`: fine. `Claim`: collides with D86's "a claim takes the next k units". `known`: fine for values.
- `leaf`, `Rows`, `Col`: fine.

### What no type tells them, and what happens

| Mistake | Today | New design as written | Verdict |
|---|---|---|---|
| Forget `share` on a Def cloned into two users | "Declared too low, it may be read again" (plan.rs:45) | Results are keyed by occurrence and declaration, so two parses (a dictionary decompressed twice) and a reread if the first user is done. Not stated. | **Silent extra work.** The doc's own Parquet page does it: `b` feeds `parse(b,isCoded)` and `parse(b,openPage)` with no `share`. |
| Logical bounds on the codes side of a dictionary | Codes are "never a premise" (ledger.rs:259), mismatched types are skipped (evidence.rs:147) | "code bounds to codes" becomes legal. If values and codes are both u32, logical min/max typecheck as code bounds and prune in the code domain. | **Silent wrong rows.** |
| Bounds on the child inside `nullable` | Dropped without a word when the query column is nullable (ledger.rs:227) | "outside dict and validity" is prose | **Silent extra reads.** |
| Zone table whose last end is not the node's count | Skipped (`covers`, evidence.rs:147, learn.rs:211) | Not stated. "Optional failure retires that route" makes it silent by rule. | **Silent extra reads.** |
| Wrong `Exact(n)` on a leaf with `whole` | Error | Error ("full length before slicing") | Fine. |
| Wrong `Exact(n)` on a leaf with `select` | Error only because Parquet's `open` checks the header itself (chunk.rs:271) | Engine checks "selected cardinality on every run", which a selective decoder satisfies with the wrong page length | **Silent wrong rows** unless the reader remembers the check. |
| Wrong concat end | Error | Error | Fine. |
| Same byte range named twice | Audit error in tests only, `bytes_overlapping` in production | One read through the coverage index. Two `parse` over it run twice (Parquet: `entries(b)` in `base` and `dictionaryPrefix.map(entries)` in the index route). | Bytes fine. **Silent double decode.** |
| A fresh decoder handle for each page | Not fused ("same Arc") | Same | Silent CPU. `each(Ends, ..)` hides it for Lance, not for Parquet. |
| Forget `case`, return the arm from `parse` | n/a (`read_likely`) | Page first, dictionary after: two round trips | **Silent serial wait.** |
| Swap validity and delete polarity | Wrong rows | Wrong rows | Silent. Newtypes (`Present`, `Deleted`) cost nothing. |

Fixes, all small:
1. **Scope is derived.** Every Def is made inside `describe`, a `parse` or an `each` closure that the engine called for some node. That node is a sound scope for the Def and all its clones. Use it as the default. `share` then only narrows, or goes. If it stays an obligation, a Def reached from two occurrences with no declaring ancestor must be an error at placement, never a second key.
2. **Count comes from the parent edge.** `structure(n)` gives n to every field, `Ends` to every piece. A child states a count only at an independent root (file, entries, elements). The pseudocode restates `Exact(..)` in every `leaf` and `via`. Take the parameter away there and a wrong count cannot be written.
3. **A decoder states its length.** `Decoder` gets a required `len(&T) -> u64`, checked once at bind ("bind once before cuts").
4. **Evidence that cannot be used is an error, not a skip**: type mismatch at the path, ends that don't cover, a claim inside `nullable`. Code-domain claims get their own variant (`Claim::Codes`) or are dropped: none of the five readers needs them.
5. **Strict mode.** `Config::strict()` turns every retired optional route and every unused claim into an error. The reader differentials run with it. A trace is not a failing test.

## B. Overlap

1. **`via` against `case`.** Both say "this node is one of these plans". They differ in who picks: the engine among equals, the file among exclusives. `case` is also `parse` returning a plan, with the outcomes visible. Proposal: `case` goes. A route may carry a guard, `Route::when(tag: Def<bool>, plan)`. The mixed page becomes two guarded routes of known plans, the engine sees the dictionary edge on the coded arm, and "who picks" is one construct.
2. **`each` against `concat`, known children against parsed.** `Def<Vec<Plan>>` has three makers. Proposal: children come only from `each` (a `Vec` converts). `known` is for values. `concat` always takes `Ends`, so ends are stated once and "derived for known children" disappears as a second rule.
3. **Count and dtype stated at both ends of an edge.** See fix 2. The same holds for dtype except where the physical type differs (codes).
4. **`leaf` with `whole` against `parse` plus take.** `leaf(n, t, x, whole(f))` and `leaf(n, t, parse(x, f), take)` are one thing with two keys. Proposal: `Col::array(Def<ArrayRef>)` is the only spelling of "an array exists after this parse", checked for length and type at bind, free to cut afterwards. `leaf` keeps only selective decoders. `whole`, `Plan::resident`, `all_valid` and the "constant true leaf" all become `Col::array(known(..))`.
5. **`share` against cloning a Def.** Fix 1.
6. **A constant-true `nullable` only to change the type.** Let a non-null child stand where a nullable field is expected, checked at the field edge.
7. **`Claim::Bloom { layout, encoding: PhysicalType, hash }`** puts Parquet's types in the core and needs a core change for the next format. A pure `Fn(&Scalar) -> bool` (definite miss) in a `Def` is as declarative and takes no decision. The owner allows hooks.

After this the author-facing names are: `File::bytes`, `known`, `parse`, `each`, `Ends`, `structure`, `concat`, `any_of` (with `when`), `array`, `leaf` with a decoder, `dict`, `list`, `nullable`, `deletes`, `evidence` with `Claim`. Fifteen, against sixteen plus `share`, `case`, `whole`, `Count`.

## C. Declarative?

1. **Scope** (`share`): the engine can derive it.
2. **Order of routes** in `via`: carries "required" by position.
3. **Whole span or header chain** for inline-linked pieces: still the author's. Either state the rule in the table ("links inside one extent: one parse over the extent; links that leave it: a chain"), or accept it as the one remaining decision and say so.
4. **Which node carries evidence**: "choose the lowest node" is a rule with no effect on the result. Say "where the file stores it" and let the engine normalise.
5. **`case` or `parse`**: decides whether two reads go out together.
6. **`known(vec)` or `each`**: a plan-building cost choice.
7. Not decisions, correctly: run grouping (`Ends.pairs` replaces `RUN_BYTES`), suffix size, weights, cut before or after open (`Def<Cut>`), likely hints.

## D. Real readers

**Parquet chunk without an offset index.** Today `whole()` is `Packed` over the chunk, `split` walks headers and hands out shared slices. `base` is the same. Preserved: no dictionary decompression while walking headers (`entries(b)` only declares, which keeps `coarse_mixed_headers_do_not_need_a_decompressed_dictionary`), single-page fold (listed). At risk:
- `Packed` is not `Unopened` to the engine. `division.rs:80-92` binds every packed chunk and its dictionary in one wave before any selection is committed. With `via` the engine has to infer "this route's input is the payload" from `Col` + `Exact` + byte inputs. If it explores instead, that is a serial wait on wide scans. This is what F measures.
- Mixed chunk with a footer dictionary: `base` reads `c.bytes`, which contain the dictionary page, and `table = d` names that range again. Today `split` builds the dictionary from the inline slice, so no second read is possible by construction. New: correct only if the coverage index counts bytes kept alive by page slices. Step 2's "zero repeated covered bytes" must include this file.
- Dictionary found without a footer entry is declared once per route. A chunk cut into regions that take different routes decompresses it twice. Same as today, but the design claims one home.

**Mixed pages with an index.** `via(Exact(m), type, [case(parse(b,isCoded), ..)])`. Equal to today's `packed` + `read_likely`, if `case` is used and `b` is held between tag and arm. As written `b` is not shared: one read more for each mixed page, or the rule is looser than the table says.

**DuckDB overflow.** `follow` asks for all missing blocks of a run at once and recurses in immutable stages. Equal or better than today's one block per `unopened` step. The chain along one long string stays serial, which the file forces. Speculation on the remaining blocks works only because `share(all blocks)` makes them visible: here `share` carries information beyond scope (the set of candidate inputs). If scope is derived, keep a way to state candidates. Guarded routes do it. T12's 1.59 MB should hold.

**Vortex.** `flat` is cleaner than today: the open is a `parse`, the cut is a `Def<Cut>` over the opened value or over the layout's tree, one statement for both files as D85 asks. Three things to pin down:
- A `Def<Cut>` whose input is the leaf's own input must never be demanded for itself ("never buy a segment to learn cuts"). That is a demand rule for one Def kind. State it as the type's rule, not as a sentence in the Vortex paragraph.
- "Payload opens wait for a decision" needs the engine to tell an open from a metadata parse. Derivable (a Def consumed by a leaf), but `a` is consumed by the leaf and by the cut parse. Say which wins.
- `whole` implying `Cut::Whole` would stop division of decoded arrays (IPC, DuckDB dictionary keys, zone tables), which divide freely today.
- Zoned: `for m in z.maps` against today's `first()` is a gain. Evidence lands outside the dictionary because the layout tree puts it there. Fine.

**Lance.** `Ends.pairs` is the best row in the design: counts and ranges derived, grouping moved to the engine.

## E. Two concepts for one question

1. **Where is a region cut?** D83 says the planner chooses where and when. D86 says the owning worker gives away the part it hasn't started. The table has no row for it: `Cut`, `Ends` and division appear nowhere. This is the question the design changes most and nobody is named as holding it.
2. **Which bytes are already here?** P "Retained bytes" and E "Extent" (+ "Read"). Resident and in flight are two states of one coverage index. The automatic coverage that replaces three `holding_*` calls depends on it being one.
3. **What is to be computed?** P "Work" (operation on a declaration) and E "Recipe" (pure computation), with P "Ask" between. P Recipe already points to E18. Work should too.
4. **Which rows?** P "Piece" (rows and mask in leaf coordinates) and E "Selection" (subset in stated coordinates). Also P "Visibility" is a fact, so it belongs in "Facts".
5. **Which result is this?** P "Id" (dense handle of a slot) and E "Key". P "Slots" already goes to E. "Id" addresses what the planner no longer has.
6. **What does it cost?** P "Ledger" (paid before) and P "Standings" (costs now): one concept at two times.
7. **Who depends on whom?** E "Input" and E "Edge": one relation read in two directions.
8. **Who owns a region?** E "Region" and E "Lease". D86 gives a region its states. The lease is its owner field.
9. Names used twice with different meanings: "Directory" (E's map of keys, and the list of files the format API removes), "Split" (expressions, and regions), "Claim" (evidence, and D86's supply).

## F. Build order

Step 1 (retire Present) is the largest deletion and tests nothing of the API. Put two spikes before it. Neither deletes anything.

1. **Half a day, three lines.** In today's readers replace each `Plan::packed` with `Plan::unopened` (Parquet `whole()` and `page()`, DuckDB dictionary segments). Run the paired controls the design already names: hits 1% (1,800 opens for 1,800 chunks), Q6 CPU, hits_phrase, the mixed-pages differential, `a_chunk_that_describes_itself`, DuckDB long (1.59 MB), the author's 1/37 fixture. Equal: `Packed` is a name and `via` is safe. Not equal: the difference is exactly the fact `via` loses (the one-wave bind of division.rs:80, `coarse_bytes` pricing), and it has to be stated in the API before anything is built on it.
2. **Two days, one crate.** A shim that lowers the new names onto today's types: `Def` to `Cell`, `parse` to `Cell::read`, `known` to `Cell::ready`, `each` to `Children::Lazy`, `via` to `unopened`/`with_refine`, `leaf` to `Codec`, `share` to `holding`. Port the author's toy reader and the Parquet chunk onto it. Give it to a second outsider with only the table. What the shim cannot express (automatic coverage, `case`, `Def<Cut>`, `Ends` grouping, derived scope) is the true list of engine work, and the log shows whether "obvious" holds before the engine moves.

Then the order as written, with two changes: step 2 (share) becomes "derive scope", and strict mode lands with step 3 so that forced routes and poisoned dependencies fail instead of falling back.
