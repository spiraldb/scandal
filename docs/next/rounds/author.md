# Outsider log
Started around 09:36 UTC. Skipping DESIGN and BOARD per the blind task.
Question before opening a test: how do I bind a projection/filter, supply reads, drive a scan and collect rows?
The crate doc points to forbidden DESIGN, and Path::project only gets me Emit.
First pass through plan signatures:
- Dictionary OBVIOUS dict(codes, values), less sure about deferred_array vs read_entries vs array.
- Nulls OBVIOUS nullable, guessing true for present. Deletes deleting vs deletes depends on whether I can name RowSet.
- Statistics looked for Zone in condition, found both columns and scalars. InclusiveUpper suggests dropping cut maxima.
- Index less obvious. Want both with_refine and Evidence::zones from one Cell. No guidance yet on which node.
- Late structure: unopened sounds right for footer, packed explicitly says self-describing bytes. Also saw Step::More.
Looked through test names and imports, chose tests/aggregates.rs grouped_dictionary_and_expression_states_survive_batch_handoff.
It shows Query, Emit::grouped_aggregate, Scan::open, Config, worker.step, Progress and extracting StructArray scalars.
It delegates read completion and session construction. Going to guess those. Didn't open helper bodies.
My signature grep included a few lines inside public methods (read_entries, trailer, zones, read, array) and trait impls.

First projection passed 09:39:02 (~2½ minutes). One integer block.
- Cell::trailer over Span::footer/trailer + Cell::read for its suffix contract. Guessed tail first, missing prefix second,
  Ready weight usize, More absolute Span. Plan::unopened over Directory for one file, guessed u64::MAX.
- Plan<true> group vs structure (no validity at root), Children::resident vs lazy (all known),
  ColumnPlan = Plan<false>, array instead of Codec + leaf. That skipped Inputs, Opened, Run, masks, part and sliceable.
  Span inferred the callback buffer type. Needed Vortex DType/StructFields, IntoArray and row count for array,
  only schema before scan. Path::project, Query rows/filter/emit/ordered/wanted, session, step clock and budget,
  Reads/Output/Continue/Idle/Done, ExecutionCtx, StructArrayExt and execute_scalar.
- Guessed step(|| 0, 1) from example without knowing what 1 buys. Errors taught me Read::complete(0, Ok(bytes)),
  VortexSession::empty instead of default, FieldOrdinal wrapper instead of integer. Guessed tuple constructor.
- Direct scandal dependency for test types brought in custom-labels, rejected by Ohm. Disabled default features.

Second pass, compiled, no query yet:
- First tried packed for the stream, with_refine to a concat of array pages via the index. Is packed refinable?
  Guessed yes. For inline headers the callback slices the original bytes into closures with empty Vec<Span>.
  Guessed to charge bytes.len() for held slices, zero for index-derived plan. Unsure how to price plans/JSON allocations.
- Cell::read once for the index, clone into refinement and Cell::zones. holding on nullable column is my guess
  for common ancestor. Evidence::zones twice there, since bounds include nulls and describe values, never codes.
  Could also use Evidence::Zones at group via paths. ZoneTable::from_zones over try_new because scalar stats.
  InclusiveUpper doc OBVIOUS about cut maxima. Guessed empty execution context for conversion.
- Dictionary has known count so array, not read_entries (unknown count per docs). wrapped dict in nullable
  rather than nullable codes to use exactly the same bitmap path as plain. validity doc confirms true=present.
  fields::all_valid for absent bitmap even if nonnullable data, to agree with fixed nullable schema.
- Plan::concat groups over groups(provider) since footer already parsed. Plan::deletes and bool array at file level
  so no RowSet API needed. deleting sounds better for positions, but outside my reading area. Dense flags cost O(rows).
First full projection: writer forgot complement on codes. Compiled, got dictionary code outside 32 entries,
not silent wrong rows. Fixed. packed + with_refine accepted at construction and both files project correctly.

Later scan rules guessed: bind Expression against schema, CompareMode::TOTAL_ORDER as in test imports,
vortex_functions::expr::is_null after vortex_expr import failed, Wanted::First after Limit failed.
StructArraySlotsExt via error. Grouped emit needs bound keys and AggRequest::expr, IntegerSum.bind(SumWidth::Wide),
AggregateFnVTableExt, IntegerSum::wide_value and I summed partials by key on host. All three tests pass.

Silent extra reads! First integer filter with index read 0..5660 then five data spans inside it. I hadn't
called holding_trailer. Added that (guessed required includes length) and now only file + delete object.
Large plain label, 1/37 selected in its group: packed.with_refine reads all 1,184,254 stream bytes both ways,
no index read. Not sure if my shape hides the choice or engine policy. Trying leaf.with_refine as control.
Control got the same reads. Kept packed so there's one decoder per page. Shortened page minima in fixture,
still whole chunks. Filtering label < "043" did fetch a 491-byte page index on the second group but then read
the entire 1,056,291-byte data stream too. These counts precede adding dictionary entries to the index format.
I can't tell whether with_refine is ever followed here. Tested indexed leaves directly with trashed inline headers.
Added oversized footer to exercise More and an assertion against rereading after a whole-file response.
No silently wrong rows observed. No proof that every piece of evidence is used.

Decisions I'd give the engine:
- Keep/reuse a trailer automatically. holding_bytes also sounded plausible, but holding_trailer mentions exact suffix.
- Should I describe an unindexed stream as one packed read, one array, or walk headers with More?
  Chose whole stream to avoid a serial header chain. This feels like a read policy decision.
- I left scheduling, page order, optional index, and coalescing alone (no likely hints or Leaf::runs).
  Page/group sizes 11/37 are writer choices. One validity leaf, one dictionary leaf, one delete leaf each,
  even for big inputs. No sense of when I should subdivide or switch from array to Codec.
- I'd like byte accounting for held input buffers and decoded plans to come from the engine. Weights here approximate.
- Test harness uses ordered even for grouped output, guessed that was legal. Six toy tests only, no engine suite.

Coordinator's note: the queries above ran on `scandal_next::scan`, the older loop that is still public beside the planner (`lattice`). That an outsider lands there is itself a finding.
