# Scopes

Lock-free hits were expected to scale. Workers freed the explorer’s 936-byte Runs. Deferring those
frees explains part of the increase. Running both hardware threads per core costs CPU even without shared Arc writes.

Ohm release, LTO off, 16 codegen units. Run example scopes and scopes layout with --features counts
first, then without counts under quiet.sh. Three rotations, median summed thread CPU per region.
Each comparison below is within one session on node 1. The dictionary has 40 siblings and one slot.
Counts are strong-counter writes on hit paths, excluding maker and final cleanup. Allocator traffic
counts explorer heap frees via /proc/self/maps, including reused chunks. Libc stores are unmeasured.

| Original fixture, session A | writes | explorer frees during run | µs at 1 / 32 workers |
|---|---:|---:|---:|
| Worker-built pages | 22 | 2.2 | 3.88 / 9.07 |
| Omit dictionary Decl clone | 18 | 2.2 | 4.04 / 8.93 |
| Recipes return private seed | 12 | 2.2 | 4.07 / 9.15 |
| Isolate epoch on 64-byte boundary | 22 | 2.2 | 3.68 / 9.16 |
| Rotate sibling queues | 22 | 2.2 | 3.87 / 8.92 |
| Defer explorer frees | 22 | 0 | 3.91 / 6.70 |
| Central pages, immediate / deferred | 22 | 25.2 / 0 | 3.64 / 31.25 and 3.59 / 6.89 |

Session B at 32 workers gave 8.76 µs, 8.67 without Decl and shared recipe clones (16 writes),
6.56 deferring just Run frees, 8.83 deferring 32-byte frees and 6.87 relocating Runs before timing.
Deferral excluded cleanup. In a paired run inlining Run took 32 workers from 9.53 to 6.58 µs.
The final token is 360 bytes here, up from 16. Edge and span vectors keep it smaller than 944 inline.
The hit holds a scope index. It borrows key, selection and answer. Notifications carry no value.
Of 22 writes, 4 Decl, 2 recipe, 2 block and 2 answer writes disappear. Two block/epoch drops
and ten writes from the recipes and output aliasing the dictionary remain. A maker still owns a spec.

Final session, 1 / 32 workers, µs. 12,800 regions except 2,560 for long work. With 0, 6 and 140 µs
of private arithmetic, regions cost 3.93 / 6.79, 9.88 / 12.17 and 144.87 / 147.22.
Short work alone cost 5.95 / 6.04 and direct recipes with it 8.57 / 8.41. Central pages cost
3.68 / 23.90 without extra work. Counts checked 1,600 outputs and 40 makers per case.

One description, one span and two edges per three slots. Changes accumulate through the flat builder.
Build and drop only. Input costs measured separately with local payloads.

| Change | writes 9 / 318 | allocations 9 / 318 | 9 ns at 1 / 32 | 318 ns at 1 / 32 |
|---|---:|---:|---:|---:|
| Shared Decl, Source, recipe | 66 / 2332 | 10 / 319 | 714 / 11483 | 33710 / 428280 |
| Copy Decl | 30 / 1060 | 10 / 319 | 448 / 8140 | 26017 / 321578 |
| Copy Source | 18 / 636 | 10 / 319 | 417 / 6383 | 22280 / 241434 |
| Leave recipe on description | 0 / 0 | 10 / 319 | 354 / 557 | 19990 / 32922 |
| Flat builder | 0 / 0 | 3 / 3 | 116 / 228 | 1575 / 3191 |
| Owned inputs | 0 / 0 | 9 / 318 | 370 / 751 | 13366 / 26195 |
| Borrowed inputs | 0 / 0 | 0 / 0 | 50 / 92 | 1680 / 2980 |

Both 5% bars missed. Restricting the same 32 workers to one thread per core (8–15) reduced the
short gap from 23% to 7% and flat 318 from 103% to 20%. 41 scope tests and two Loom models passed.
No integrated scan. Weights and duplicate keys across disjoint siblings remain unchecked.
