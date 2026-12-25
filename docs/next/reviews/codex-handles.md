**I would hold the merge.** The typed callbacks are an improvement, but I found a silent wrong-row case in Arrow, a second one with a damaged Lance index, and a restart bug in the new input API. I would keep typed binding and simplify the public interface before making it the model for other readers.

I reviewed `3e29fcfd..bf01a4cb` on `ngates/sn-handles`, including the specified prior reviews and pinned dependency sources. Everything below is based on reading. The failing sequences are inferred, without execution. No edits, builds, tests or subagents.

Paths below are relative to `crates/`. I distinguish pre-existing reader problems from changes introduced here.

## Findings

### 1. High — Arrow silently bypasses registered field importers

`scandal-next-arrow/src/layout.rs:120,136–145`, `scandal-next-arrow/src/codec.rs:30–34`. Pinned Vortex `vortex-arrow/src/session.rs:734–755,905–944,977–999`.

Schema conversion receives the Arrow field, including extension metadata. Array conversion receives only its nullability. The latter constructs a field without the metadata that selects the importer.

**Sequence.** Register an importer equivalent to Vortex's own `AbsoluteValueImporter` (`vortex-datafusion/src/convert/exprs/tests.rs:1004–1042`). It maps an extension over `Int32` to ordinary `Int32`, taking the absolute value. Store `-1` and query `x = 1`. The declared type is correct, but the reader imports `-1` directly and discards the matching row. No type mismatch exposes it.

**Why missed.** The Arrow tests use an empty session and fields without extension metadata (`scandal-next-arrow/tests/read.rs:55–58,95–97`). The simulator has no Arrow importers.

**Smallest fix.** Retain the actual `Field` in `Column` and pass it to `from_arrow_array`. For expanded dictionaries, replace the field's datatype with its value datatype while preserving metadata. Reject extension layouts the reader cannot faithfully reconstruct.

### 2. High — A damaged Lance full-zip index can return another row's value

`scandal-next-lance/src/full_zip.rs:46–81,145–157`, `scandal-next-lance/src/page.rs:71–87`. Pre-existing, retained by the migration.

The reader checks the index width and the bounds of the resulting spans. It never verifies that a run contains the number of encoded rows it claims.

**Sequence.** Four variable-width records A–D occupy 10,000 bytes each, including framing. Replace their offsets with `[0,10000,14000,20000,40000]`. These are ascending and end at the right byte. The 16 KiB grouping rule makes the first run claim three rows over A and B, and the last run claim one row over C and D. Refine with only row 3 surviving. The last run decodes C, ignores D and returns the expected number of rows. The coarse path returns D.

**Why missed.** The differential suite uses writer-generated indexes (`scandal-next-lance/tests/differential.rs:74–94`). The simulator does not generate inconsistent full-zip indexes.

**Smallest fix.** Validate the variable-width framing against the indexed row boundaries when opening a refined run. At minimum require exactly the declared number of records to consume the entire run. The current decode loop permits trailing records.

### 3. High — Arrow eagerly expands dictionaries that cannot fit in the output encoding

`scandal-next-arrow/src/codec.rs:30–34,65–69`, `scandal-next/src/plan.rs:301–313`. Pinned `arrow-select-60.2.0/src/take.rs:859–886`.

**Sequence.** A valid `Utf8` dictionary has one 1 MiB string and a record batch has 2,048 keys referencing it. Another column filters the batch to one row. Opening the string leaf still expands every key. Arrow's `take` computes a 2 GiB result, which exceeds the signed 32-bit offset range, and returns `OffsetOverflowError`. Even one requested string cannot be returned.

Smaller examples allocate nearly 2 GiB before selection despite a roughly 1 MiB dictionary.

**Why missed.** The Arrow generator has at most 128 rows per batch and three very short dictionary entries (`tests/read.rs:110–111,133–139`). The toy dictionary codec performs selection separately.

**Smallest fix.** Preserve dictionary encoding through opening. Import the keys and shared values as a dictionary array and let selection operate on the codes. This also removes the reader's unconditional `take`.

### 4. High — A trailing `Option` can make a parser restart forever

`scandal-next/src/plan/inputs.rs:134–140,230–234`, `scandal-next/src/resolve.rs:300–320,719–748`. Introduced here.

`Option<R>` permits `More(R)` even when already populated. Binding always returns `inputs.first()`. Subsequent inputs disappear from the callback's view.

**Sequence.** Declare `Some(header)` as a trailing optional span. The parser sees that header and requests its continuation. The resolver appends the continuation. The parser sees the original header again and requests the same continuation indefinitely. With resident bytes, a single `step` can loop while accumulating dependencies. With remote bytes, the same span is fetched repeatedly.

This is stronger than the general problem of a malicious parser returning `More` forever. A parser attempting a legitimate second continuation cannot observe what it requested.

**Why missed.** Both optional restart tests return `Ready` immediately after the first `Some` (`src/tests/slots.rs:57–61,162–164`). The toy codec requests at most one missing dictionary (`tests/sim/toy.rs:940–947`).

**Smallest fix.** Reject `More` from an already populated trailing optional input before registering anything. Keep arbitrarily many continuations exclusively in the homogeneous collection interface.

### 5. High — Arrow dictionary deltas create an unbounded recursive dependency chain

`scandal-next-arrow/src/lib.rs:63–71`, `scandal-next-arrow/src/codec.rs:37–47`, `scandal-next/src/resolve.rs:443–445,555–558,650–660`.

**Sequence.** Write a base dictionary followed by many small deltas for the same ID. Each delta cell depends on the previous cumulative dictionary. A projected key column reaches the final cell. Cost estimation and resolution recurse through every delta on the worker's stack. Sufficiently many deltas can cause stack overflow. Each successful opening also concatenates the entire preceding dictionary with one delta, producing quadratic copying.

This is a linear dependency chain created by a production reader, distinct from the shared dependency graph in `codex-hunt.md`.

**Why missed.** The Arrow generator reuses an identical dictionary across one to four batches. The reader diary explicitly excludes delta testing (`docs/next/rounds/arrowfmt.md`, “Size and scope”).

**Smallest fix.** Collect the independent dictionary fragments for each ID. Have one final cell take the fragment cells as a vector and concatenate once in footer order. Remove the `previous` dependency from `Column::dictionary`.

### 6. Medium — Arrow view dictionaries charge the same backing buffers repeatedly

`scandal-next-arrow/src/codec.rs:39–46,66–68`, `scandal-next/src/plan.rs:301–304`.

Pinned dependencies confirm the alias. Arrow's `take_byte_view` clones the existing data buffers (`arrow-select/src/take.rs:990–998`). Vortex imports those buffers without copying (`vortex-arrow/src/convert.rs:400–425`), and `nbytes()` sums them (`vortex-array/src/array/erased.rs:504–515`).

**Sequence.** Hold a 32 MiB `Utf8View` dictionary at file scope. Open two batches that reference it. The dictionary charges its data buffers once. Each whole-array leaf charges those same buffers again, even if each batch selects just one short value. Approximately 96 MiB can be charged for 32 MiB of shared payload plus the small view arrays.

**Why missed.** The Arrow tests generate view columns and dictionary columns separately. Their dictionary values are `StringArray`, never `StringViewArray` (`tests/read.rs:110–125`). The allocation test measures API allocation counts, without shared backing buffers.

**Smallest fix.** Use a dictionary codec whose opened value retains the supplied dictionary `Arc` and charges only the new keys and validity. This fits the existing accounting contract and the fix for finding 3.

### 7. Medium — Readers request bytes already held in their footer buffers

`scandal-next-lance/src/file.rs:100–119,145–175`, `scandal-next-lance/src/page.rs:57–61`, `scandal-next-parquet/src/footer.rs:28–43`, `scandal-next-vortex/src/file.rs:34–43`. Pre-existing behavior preserved by the typed conversion.

**Sequence.** Open a Lance file smaller than 64 KiB. The footer read has fetched the entire file. Column metadata uses `Held::find`, but `Pages::buffer` always returns a fresh span. Project a stored column and its data is fetched again.

Parquet and Vortex have the narrower version. A page or segment crossing the start of the retained tail is requested in full, including the suffix already present.

**Why missed.** The differential suites check `bytes_overlapping`, which counts overlaps inside one physical read (`scandal-next/src/reads.rs:243–248`). These reads belong to different waves. The Parquet small-file assertion at `tests/differential.rs:117` does not cover a range crossing the tail boundary.

**Smallest fix.** Route Lance page buffer requests through the existing held-range lookup. For crossing ranges, request only the missing prefix and reconstruct the input with the retained suffix. Longer term, put this containment lookup in the engine and delete the readers' independent range caches.

### 8. Medium — `Leaf::array` silently accepts the wrong full length or dtype

`scandal-next/src/plan.rs:286–317,347`, `scandal-next/src/batch.rs:364–397,183–186`.

**Sequence.** Declare a two-row `i64` leaf whose callback accidentally produces three rows `[10,20,30]`. Whole-array decoding slices `0..2`. The subsequent length check sees exactly two rows and accepts the result. A callback returning `i32` instead also passes that check. Output struct construction derives its field types from the arrays it receives.

This is independent of the malformed concat-child issue in `codex-hunt.md`. Here every plan node has the correct declared type and extent.

**Why missed.** The new whole-array test directly opens a leaf with no enclosing plan (`src/tests/mod.rs:414–433`). The malformed-length test changes the child plan's declared rows (`src/tests/faults.rs:9–16`).

**Smallest fix.** Make the convenience constructor `Plan::array(rows, dtype, requests, read)`. Validate the complete returned array against those declarations before publishing it. Also check the returned dtype at the ordinary codec boundary.

## What I would keep and simplify

Keep `Cell::read`, typed codec inputs, typed opened values and engine-owned whole-array selection. Those remove real opportunities to associate the wrong input with a decoded value.

I would make three further simplifications.

- **One collection interface.** `Many<R>` and `Vec<R>` implement essentially the same binding (`plan/inputs.rs:143–150,177–197`). Inline storage is an engine implementation detail. Give authors one homogeneous collection with a batch continuation.
- **One ordinary array constructor.** The `Plan::array` change above removes a construction step and gives the engine the information needed for validation. An author writing a simple scalar format should never need to learn `Run`, `Piece`, `Opened`, or erasure.
- **Move scheduling choices back into Scandal.** Arrow's single mandatory header wave and eager construction of every field of every batch (`scandal-next-arrow/src/lib.rs:35–47,60–85`) are the biggest remaining examples. Dense addresses explain the record-header requirement. They do not require eagerly constructing every field plan or making dictionary headers prerequisites of a projection that uses no dictionary. Lance's fixed 16 KiB grouping (`scandal-next-lance/src/page.rs:19–20,71–82`) and DuckDB's predicted directory lookahead (`scandal-next-duckdb/src/directory.rs:48–50,63–68`) are also scheduling decisions.

## Checked and found sound

- **Typed binding.** Optional prefix bits are produced and consumed in matching order, including adjacent absent inputs. Sparse descriptors preserve holes without advancing the dense iterator (`plan/inputs.rs:152–175,199–228`).
- **Run identity.** The engine groups pieces by codec `Arc` identity before typed downcasting. I found no normal scan path mixing opened types (`batch.rs:379–390`, `plan.rs:248–270`).
- **Selection coordinates.** Whole-array decoding slices before applying each piece's mask and supports multiple pieces of one opening (`plan.rs:306–317`).
- **Parquet migration.** Whole chunks, conclusive dictionary requirements, speculative dictionary hints and late dictionary requests retain the previous distinctions (`scandal-next-parquet/src/chunk.rs:152–163,265–288`).
- **DuckDB migration.** The extra catalog cell retains the supplied outer `Arc`, and directory parts remain in dependency order (`scandal-next-duckdb/src/table.rs:44–66`).
- **Arrow null evidence.** Withholding exact null-count evidence when dictionary entries can introduce logical nulls is sound for ordinary nullable fields (`scandal-next-arrow/src/layout.rs:136–159`).
- **Wakes and withdrawal.** The typed conversion leaves the registration, subscription, publication and withdrawal protocols effectively unchanged. I found no additional lost wake or withdrawal race attributable to this diff beyond the excluded prior reviews.

The main API change I would insist on is making the engine validate what it can observe. The branch already knows which inputs a callback receives. It should also know whether another input can be requested and whether the array returned describes the leaf that was declared.