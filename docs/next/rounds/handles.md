# Typed inputs and whole leaves

Keep the typed callback. Each declaration supplies the handles as callback
arguments. A span gives a borrowed buffer and a cell gives an Arc of its
actual type. There is no index to save and no second set of inputs to hand
to a handle. The six readers all got shorter, though Vortex barely did.

## Reader changes

Physical lines including imports and blanks, from 5227ad93 to this branch.
Each production row counts every Rust file under the crate's src directory.
Toy is scandal-next/tests/sim/toy.rs. The last four columns count removed
call sites. All four counts after conversion are zero.

| Reader | Before | After | erase | inputs.value | downcast_ref | literal input indexes |
|---|---:|---:|---:|---:|---:|---:|
| Arrow | 389 | 350 | 2 | 2 | 1 | 2 |
| Parquet | 1011 | 990 | 7 | 6 | 1 | 9 |
| Vortex | 423 | 420 | 1 | 1 | 1 | 3 |
| DuckDB | 729 | 721 | 10 | 12 | 1 | 7 |
| Lance | 946 | 928 | 4 | 4 | 4 | 13 |
| Toy | 1002 | 990 | 9 | 6 | 2 | 20 |

An index is a numeric argument to inputs.bytes, inputs.value, taken(inputs, i)
or bytes(inputs, i). Computed positions such as len minus one, i plus two,
and the next nonempty buffer are gone too. They are excluded from the
literal count. File coordinates, physical buffer numbers, and casts between
numeric types are unrelated. Host interpreters that manually drive erased
cells are outside the reader counts.

## What remains checked at runtime

- Arrow uses Leaf::array. A vector of optional spans keeps the IPC descriptors,
  including holes. The core iterates the dense payloads once and returns None
  at a hole. Footer, header and dictionary delta checks are file validation.
  The reader no longer assumes a singleton run or implements row selection.
- Parquet distinguishes bytes already in the footer from a direct read.
  The page header still decides whether a dictionary is needed. Its absence
  on a coded page is a file error. The same optional handle receives it up
  front or on the next call.
- Vortex checks whether a segment came with the footer. A missing remote
  buffer is an error. The dictionary and the bytes are independently optional.
- DuckDB checks block IDs and checksums. The order of a metadata chain is
  learned by parsing it. The header requests an entry and the entry leads
  to a series of directory parts. One extra cell per table open separates
  those two result types. Overflow blocks still arrive one at a time.
- Lance checks that a whole mini-block page received its index. Refined
  runs already hold that index. The footer can supply all or part of the
  column metadata, and the reader checks for the missing prefix.
- Toy checks that the bytes identify the expected file, group, field and
  page, and that the encoded dictionary flag agrees with the inputs.

## Boundaries and costs

A typed integer offset would still be valid against a different leaf with
the same signature. Binding inside the callback removes that operation.
Two same-type declarations can still be interchanged by the author, and
Rust cannot check the semantic meaning of bytes. A dishonest external
interpreter can still supply fabricated Input values through the erased
interface. The engine matches kinds and downcasts shared values and opened
pieces there. A mismatch is an internal invariant failure. The scan builds
each run by codec Arc identity. The typed view borrows each opened value
without allocating a second vector.

A required request has no legal More value. A final Option can request one
missing item, a Vec can request a wave, and Many collects requests into
inline leaf storage and grows one item at a time. Fixed prefixes nest as
pairs. Presence of up to 32 optional prefixes fits beside part, checked
at compile time. Arbitrary sparse lists keep their layout in the callback
of a cell or whole-array leaf. Shared codecs require an empty auxiliary
layout and carry no per-page closure.

Only Arrow switched to whole arrays. Using that constructor for the other
codecs would lose joint decoding, selected decompression or a shared
dictionary. The constructor charges array.nbytes(). Use a typed codec for
a different weight or to retain an input Arc alongside the array.

## Checks in progress

The isolated allocation test at 8cd3fb12 and the first typed prototype
both counted 10,000 build allocations and 10,000 open allocations over
10,000 pages. Leaf occupied 128 bytes in both. Each page has one span and
one shared dictionary cell. Construction includes the Arc of the plan and
opening includes the Arc retaining both inputs. The codec, cell and
supplied buffers are built before counting. This measures the API overhead,
excluding scheduling, I/O and format-specific decompression.
