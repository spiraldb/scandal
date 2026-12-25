# Damaged files

`crates/scandal-next-parquet/tests/common/corrupt.rs` damages small valid files of each reader (bit flips, cuts,
repeated and swapped ranges, edited counts, offsets and lengths) and scans them with random filters and projections.
Each reader runs it with the ignored test `damaged_files_are_errors`:

```
CORRUPT_FIRST=0 CORRUPT_COUNT=20000 cargo +ohm test -p scandal-next-lance --test differential -- --ignored damaged_files_are_errors
```

DuckDB also needs `DUCKDB_BIN`. The case number is the seed. A case may take 1 s of CPU time and 4 MiB plus 64 times
the file's size of memory. The test fails if any case ends in something other than rows or an error, so it fails for
Parquet, Lance and Vortex until the libraries below are fixed. DuckDB passes.

## Outcomes

Cases 0 to 19,999, debug build. No case crashed or ran out of time.

| reader | | rows | error | read outside | panic in scan | panic in open | memory |
|---|---|---|---|---|---|---|---|
| Parquet | before | 7,213 | 12,783 | 0 | 4 | 0 | 0 |
| | after | 7,213 | 12,783 | 0 | 4 | 0 | 0 |
| Vortex | before | 5,911 | 14,072 | 0 | 17 | 0 | 0 |
| | after | 5,911 | 14,072 | 0 | 17 | 0 | 0 |
| DuckDB | before | 9,250 | 7,526 | 3,222 | 0 | 0 | 2 |
| | after | 9,223 | 10,777 | 0 | 0 | 0 | 0 |
| Lance | before | 5,432 | 14,530 | 11 | 16 | 11 | 0 |
| | after | 5,428 | 14,562 | 0 | 10 | 0 | 0 |

Cases 0 to 99,999 after all fixes. There is no such run of the code before them.

| reader | rows | error | panic in scan | anything else |
|---|---|---|---|---|
| Parquet | 36,318 | 63,658 | 24 | 0 |
| Vortex | 29,533 | 70,399 | 68 | 0 |
| DuckDB | 46,260 | 53,740 | 0 | 0 |
| Lance | 27,196 | 72,757 | 47 | 0 |

Every panic that is left is raised in parquet-rs, Vortex or Lance, not in a reader. In an earlier run on a busy
machine five cases took over a second. None did when run alone or in the final run.

"Rows" says nothing about whether they are right: the harness does not compare them.

## Fixed in the readers

- DuckDB: `open` takes the length of the file. Blocks beyond it are errors (`scandal-next-duckdb/src/table.rs`,
  `blocks.rs`).
- DuckDB: counts and lengths from the file no longer size an allocation (`scandal-duckdb-format/src/deser/reader.rs`,
  `catalog/storage.rs`, `catalog/entry.rs`), and a chain of metadata blocks is no longer than the file allows
  (`deser/mod.rs`).
- DuckDB: validity segments that do not cover the selected rows are an error (`codec/validity.rs`).
- Parquet: a page index or other range outside the file is an error (`scandal-next-parquet/src/footer.rs`).
- Lance: page buffers must end before the file's metadata (`scandal-next-lance/src/page.rs`).
- Lance: unknown logical types are found before Lance's schema code unwraps them (`scandal-lance-file/src/bridge.rs`).
- Lance: unsupported integer widths and too few definition levels are errors (`scandal-next-lance/src/values.rs`).

## Left in the libraries

The first three have ignored tests. The others are reproduced by the harness with the given case.

- Vortex, `a_code_without_a_value_is_an_error`: a dictionary code beyond the values panics for all three kinds of values
  tried (`vortex-buffer/src/bit/take.rs:71`, `take_avx2.rs:227`, `arrays/fixed_width/take/avx2/mod.rs:159` and `:167`,
  `arrays/varbin/compute/take.rs:203`). `DictArray` leaves the check to the lookup, so the takes should return an error.
  All but one of the Lance panics are this one too.
- Vortex, `an_array_without_its_children_is_an_error`: `SerializedArray::child` panics (`vortex-array/src/serde.rs:500`).
  `ArrayChildren::get` returns a `VortexResult` and should check the ordinal.
- parquet-rs, `damaged_pages_that_parquet_rs_decodes_are_no_panic`: `fixed_len_byte_array.rs:444`,
  `column/reader/decoder.rs:361`, `delta_byte_array.rs:32`, `byte_stream_split_decoder.rs:54`. The decoders should check
  lengths and bit widths. `bit_util.rs:1174` and `encodings/decoding.rs:746` are overflow checks of debug builds.
- Vortex: patches of a sparse Bool array beyond its length (`vortex-buffer/src/bit/buf_mut.rs:582`, case 65391), run ends
  that are not sorted (`arrays/runend/array/mod.rs:354`, 90885), an FSST symbol table of an odd size
  (`encodings/fsst/src/array/mod.rs:107`, 95245), a subtraction that overflows in debug builds
  (`array/erased.rs:395`, 92085), and FSST codes that decode to more bytes than recorded (`fsst-rs/src/lib.rs:508`,
  46026). The last is a panic in some runs and an error in others, probably as the room depends on how the buffer is
  aligned.
- Lance: `lance-encoding/src/encodings/physical/binary.rs:1106`, a debug assertion on a count from the file (79114).

## Checksums

- DuckDB: headers and blocks are verified.
- Parquet: page checksums are verified by our own page decoder. Pages that parquet-rs decodes do not seem to be, as its
  `crc` feature is off. This is from reading the code, not from a test.

## Core

No defect of `scandal-next` was found, and no change is wanted. A panic of a codec fails its scan, as intended.
The core cannot check that a range is in its object, as it does not know the length. Each reader does.
