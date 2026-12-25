# D39 list kernels

`scandal-next-list` uses the existing kernel RowSet as the frontier's concrete selection.
No core trait change. The shape in queues.md needs optional validity and an offset
layout (bounds or starts with sizes). Keep offsets at child 0 and elements at 1.
Give validity child 2 and independent view sizes child 3. Bounds have P+1 rows.
Validity, starts and sizes each have P. The child length must be exact.

- Ask validity alone for nulls. Combine ancestor validity first. For selected [a,b)
  ask `boundaries` for [a,b] or ask views at parent positions. `resolve_packed` accepts
  just those buffers. `Mapping::list` checks a single length or zero-based index.
- `rows()` gives distinct physical child demand. `coalesce` prices gaps in extra
  elements at a caller-supplied threshold. Only exact demand enters the mapping.
- `retain` takes physical survivors, `filter` a packed mask. `lists()` gives original
  parent IDs and ranges into the packed child. Gather in that order for `new_offsets`.
  `first` counts real occurrences. Stream `unnest` for LIMIT including synthetic nulls.
- `Facts::lift` takes disjoint runs of possible outcomes in the list's coordinates.
  Missing facts allow all three outcomes. Negate with !. Empty ANY is false, empty
  ALL true. Null parents give NULL. A lookup uses binary searches over evidence runs.
- `cut` keeps child addresses absolute. Intersect each side's rows with a page to
  get both slices of one opening. Views can revisit arbitrary pages, so keep openings
  in the list scope. No handles, scheduling or I/O here. Compose by passing rows()
  down a level, then gathering or reducing back up. Ranks use one pair per child run,
  which can cost one pair per survivor on alternating masks.

## Checks and CPU

Ohm 1.100.0-18, `cargo +ohm test --locked -p scandal-next-list --all-targets`.
12 tests, including all 2,801 patterns of possible outcomes through four elements,
parent and element rates 0/0.1/50/99.9/100%, overlapping views, a huge list among
empty lists, sparse trillion-row coordinates, nested cuts and both dictionary orders.
Stand-ins only. No engine, format, storage, concurrency or workspace suite.

`cargo +ohm bench --locked -p scandal-next-list --bench lists` ran 120 Divan cases.
With LIST_CPU=1 the same bodies alternate for five rounds. Median thread CPU from
schedstat, release settings with LTO off and 16 codegen units. Resident u64 offsets,
32,000 shuffled parents, lengths 0 to twice the mean, no nulls. Frame-of-reference
u16 to i64. Compare owned offsets and values for equality. Whole decodes all then
copies selected runs, skipping the copy at 100%. Counts below are for 50% of parents.

| Mean | Last clear win | First clear loss | Elements selected / whole | Selected / whole CPU at 50% |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 1% | 2.5% | 16,094 / 32,000 | 1.84× |
| 4 | 10% | 20% | 63,764 / 128,000 | 1.92× |
| 16 | 20% | 50% | 256,331 / 512,000 | 1.16× |
| 64 | 99.9% | 100% | 1,024,850 / 2,048,000 | 0.45× |

Sampled brackets with glibc trimming and mmap thresholds raised per D13. At mean
16 and 35% the difference was under 5%. Short lists save little decode per parent.
With default allocation the 50% ratios were 1.75, 1.85, 0.88 and 0.46 respectively.
Expected a smooth crossover. The whole path's large temporary can change allocation
behavior (mean 16 at 99.9% went from 0.26× to 1.65× with thresholds raised).
Price with the actual allocator and codec. These are local measurements, no policy.
