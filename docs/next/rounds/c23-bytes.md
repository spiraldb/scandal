# Cursor bytes on Vortex Top-N

DataFusion, Vortex, eight workers. The jump is merge 66c51e8a6 (parent 76ac2e854,
429 → 781 MB on C23 and 72 → 153 on C24 in a trace). On its evidence
branch (b7a39a90d) it is 388b90600. The last of two count runs at parent
93cefef02 and child gave these page counts / decimal MB before joining.

| Query | Column | Parent | Child |
|---|---|---:|---:|
| C23 | URL | 172 / 134 | 598 / 416 |
| | WatchID | 106 / 102 | 232 / 225 |
| | EventTime | 106 / 31 | 232 / 67 |
| C24 | SearchPhrase | 62 / 44 | 107 / 76 |
| | EventTime | 109 / 32 | 232 / 67 |

Physical totals 427 → 859 and 82 → 150 MB. The seven winning files cost
142 MB of requested inputs on both sides. EventTime maps fell from 21
to 10 on C23 and 22 to 12 on C24. Even a purchased map can be late.

388b90600 deferred maps until their exact test won. The cursor still
offered projected advice columns before that choice. In object 34 (zero
based, sorted names), rows 0..195078 at 705b388d8, it requested URL at
13580736 and 13971056 for LIKE, plus two pages each of WatchID and
EventTime for the live bound. LIKE kept six, the bound none. When priced,
both keys already cost zero unread bytes. The parent bought the 1836-byte
EventTime map at 114797432 first, avoiding key pages at 43710248 and
77935136. On C24, rows 0..131072, SearchPhrase at 6845768 and 11557792
served both the nonempty test and the tie break. EventTime at 77935136
was offered before either test. Nonempty kept 59411, the bound none.

Price proofs across all live tests before buying an exact input. A bound
can only reject, so credit the distinct pending inputs it can spare.
Keep its recipe even before publication. Share a chosen map and learn once
over its selected range. The first stretch alone can teach zero even when
the map excludes the rest. Try resident tests first and let mandatory tests
spare cold keys. Four small file tests in contracts/guards cover these
decisions. The original cursor spent 16 bytes on each of the first two
reproductions where 10 and at most 9 suffice.

The first engine already prices across tests and defers keys until needed.
Before the jump the cursor bought maps up front but still fetched keys
before LIKE. Separate C23 range traces after repair vs first showed 72 vs
65 WatchID pages, 73 vs 65 EventTime and 183 vs 130 URL. The first nine
objects account for the extra URL pages (0 and 1 alone took 53 vs 5).
The first engine works across files and tightens on resumption. It can also
test a chunk dictionary before codes (object 0, 1555096 without 1341472).
The cursor plans stretches in file order, takes both inputs of a dictionary
below a chunk boundary and cannot undo work taken before the bound.
The seven winning files took 469 vs 858 reads, crossing 12.4 MB of gaps
the first skipped. Changing exploration or joining belongs to the read job.

Five rotated runs under quiet.sh, Ohm release, DataFusion at eight, same
answer hashes. Medians in MB / ms. C23 ranged from 368 to 407 MB after
repair. CPU ms fell from 1378 to 773 (first 658), C24 from 922 to 517
(first 558). T6 took 1.9 ms longer at unchanged bytes and similar CPU.

| Query | 705b388d8 | 912e072db | First |
|---|---:|---:|---:|
| V-C23 | 867 / 261 | 392 / 207 | 348 / 149 |
| V-C24 | 150 / 148 | 77 / 103 | 86 / 107 |
| V-C20 | 1829 / 339 | 1829 / 340 | 1828 / 355 |
| V-C22 | 2280 / 474 | 2279 / 475 | 2294 / 487 |
| V-C27 | 1830 / 598 | 1830 / 578 | 1830 / 559 |
| P-C23 | 435 / 657 | 397 / 636 | 395 / 623 |
| P-C24 | 131 / 150 | 130 / 150 | 127 / 139 |
| V-T6 | 34.6 / 33.3 | 34.6 / 35.2 | 34.6 / 30.3 |

Passed with Ohm: 399 library and integration tests, 20 core/list, 189
formats and 45 DataFusion. Reran the 38 cursor tests and all four generators
at 2,000 cases each. The 18 existing ignores stayed in place.
