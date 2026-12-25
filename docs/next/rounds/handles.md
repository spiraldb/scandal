# Typed inputs and whole leaves

Keep the typed callback. Each declaration supplies the handles as callback
arguments. A span gives a borrowed buffer and a cell gives an Arc of its
actual type. There is no index to save and no second set of inputs to hand
to a handle. The six readers all got shorter, though Vortex barely did.
They dropped from 4,500 lines to 4,399. The cost is 352 additional core
lines including API docs and compile checks. Binding lives in the private
plan/inputs.rs submodule so plan.rs still fits on its own. Outside plan,
resolve calls Leaf::open and batch and fields use the erased codec interface.

For example, the typed page request in the toy reader is
`(Span, Option<Cell<Vec<V>>>)`. Its open function receives
`(&ByteBuffer, Option<Arc<Vec<V>>>)`. When the dictionary is absent it
can return `Step::More(cell.clone())`. A span or a cell of a different
type fails to compile there. The same mechanism supplies a cell parser or
a whole-array callback.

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
Rust cannot check the semantic meaning of bytes. An external
interpreter can still supply incorrect Input values through the erased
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

I discarded the first Arrow version that flattened spans into a temporary
vector and made the reader advance a second iterator at every nonempty
descriptor. It still left those traversals to agree by convention. The
sparse version moves the original descriptor vector into the callback
and does both traversals in one implementation.

Only Arrow switched to whole arrays. Using that constructor for the other
codecs would lose joint decoding, selected decompression or a shared
dictionary. The constructor charges array.nbytes(). Use a typed codec for
a different weight or to retain an input Arc alongside the array.

## Checks

The isolated allocation test at 8cd3fb12 and the final typed version
both counted 10,000 build allocations and 10,000 open allocations over
10,000 pages. Leaf occupied 128 bytes in both. Each page has one span and
one shared dictionary cell. Construction includes the Arc of the plan and
opening includes the Arc retaining both inputs. The codec, cell and
supplied buffers are built before counting. This measures the API overhead,
excluding scheduling, I/O and format-specific decompression.

The core passed 90 unit tests, five directory tests, the allocation test,
eight simulator integration tests and four doctests. Three of the doctests
check compilation failure for a wrong result type, a wrong More request
and swapped byte and value requests. The whole-array regression covers
empty slots, an optional cell and two pieces of the same opening, including
a partial mask starting away from zero. D23 and the six measurement studies
remain ignored as on the base branch.

The simulator oracle passed seeds 0 through 4,999. It reported 497,857
reads, 709,564 steps and no disagreements in the waste counters. It also
reported repeated reads in 2,015 cases and reparsing in 458. These are
observations, with no before/after claim for physical work.

The extra naive reference interpreter passed all 5,000 cases in one
optimized run. Its first run hit the harness timeout on 533 and 4524.
Both passed independently with the same timeout and assertions and
`--config 'profile.ci.package.scandal-next.opt-level=2'`.

The reader suites passed. Arrow ran five tests including 500 generated
comparisons, Parquet eight, Vortex six, DuckDB seven and Lance four.
DuckDB used /tmp/duckdb-cli/duckdb. I repeated its seven tests after
making Table retain the supplied outer Arc of the catalog. I also
repeated the library, allocation and doc tests after splitting the
binding implementation out of plan.rs.

The threaded oracle passed all 5,000 seeds in a single run with
`--config 'profile.ci.package.scandal-next.opt-level=2'`. It issued
492,160 reads in 870,833 steps. No repeated bytes were reported and
659 cases reported reparsing.

The first threaded run passed 4,999 of 5,000 in the default CI profile.
Seed 4524 reached the outer test timeout both there and when rerun alone
with the core optimized. The case uses five workers, a dynamic filter,
deletes and a 4 KiB memory budget. A temporary diagnostic called
`run_case(4524, Host::Threads)` directly, retaining the oracle assertions
and internal wake checks but omitting the outer receive timeout. It passed
with 34,922 expected rows, 42,779 reads and 63,050 steps. I removed the
diagnostic and verified that oracle.rs matches the base. Seed 4524 then
passed the unmodified threaded harness with core optimization enabled,
including its original timeout. That run issued 42,767 reads in 81,912 steps.

## Reproduction

Ohm refused to share custom-labels. After starting a retry with the two
trust settings unset, I switched to the unshared invocation from arrowfmt
in the same worktree target. The suite emitted the pre-existing unused
Canonical import warning in scandal-vortex. No release build, performance
comparison, Loom, old-engine tests, formatting, clippy or workspace build.

```sh
(
  set -eu
  test -x "${RUSTUP_HOME:-$HOME/.rustup}/toolchains/ohm/bin/rustc"
  . /mnt/nvme/sn/ohm-env.sh
  unset CARGO_UNSTABLE_OHM_PROC_MACRO_TRUST
  unset CARGO_UNSTABLE_OHM_NATIVE_TOOL_TRUST
  unset CARGO_BUILD_BUILD_DIR
  export CARGO_BUILD_JOBS=4
  export CARGO_TARGET_DIR="$PWD/target"
  export DUCKDB_BIN=/tmp/duckdb-cli/duckdb
  packages=(-p scandal-next -p scandal-next-arrow -p scandal-next-parquet
            -p scandal-next-vortex -p scandal-next-duckdb -p scandal-next-lance)
  cargo +ohm -Zohm-defaults=no test --profile ci "${packages[@]}" --no-fail-fast -- --test-threads=2
  cargo +ohm -Zohm-defaults=no test --profile ci "${packages[@]}" --test alloc -- --nocapture
  export SIM_CASES=5000
  export RUST_TEST_THREADS=1
  cargo +ohm -Zohm-defaults=no test --profile ci "${packages[@]}" --test sim -- --exact oracle::oracle --nocapture
  cargo +ohm -Zohm-defaults=no --config 'profile.ci.package.scandal-next.opt-level=2' test --profile ci "${packages[@]}" --test sim -- --exact oracle::oracle_on_threads --nocapture
  cargo +ohm -Zohm-defaults=no --config 'profile.ci.package.scandal-next.opt-level=2' test --profile ci "${packages[@]}" --test sim -- --exact oracle::naive_reader_matches --nocapture
)
```
