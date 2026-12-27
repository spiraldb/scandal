# Cursor bytes on Vortex Top-N

DataFusion, Vortex, eight workers. The jump is merge 66c51e8a6 (parent 76ac2e854,
429 → 781 MB on C23 and 72 → 153 on C24 in a trace). On its evidence
branch (b7a39a90d) it is 388b90600. The last of two count runs at parent 93cefef02
and child, requested page inputs before joining, pages / decimal MB:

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

388b90600 deferred maps until their exact test won. But the cursor still
offered projected advice columns before that choice. In object 34 (zero
based, sorted names), rows 0..195078 at 705b388d8, it requested URL at
13580736 and 13971056 for LIKE, plus two pages each of WatchID and
EventTime for the live bound. LIKE kept six, the bound none. When priced,
both keys already cost zero unread bytes. The parent bought the 1836-byte
EventTime map at 114797432 first, avoiding key pages at 43710248 and
77935136. On C24, rows 0..131072, SearchPhrase at 6845768 and 11557792
served both the nonempty test and the tie break. EventTime at 77935136
was offered before either test. Nonempty kept 59411, the bound none.

Rule: price proofs across all live tests before buying an exact input.
A projected key alone is no reason to read it. Keep a late bound's map
recipe, share a chosen map across stretches and measure its incremental
return once over the selected part of its range. Measuring just the first
stretch could teach zero even when the map excluded the entire tail.
Small file tests in contracts/guards went from 16 to 10 bytes and 16 to
at most 9. Two files whose first page survives cost 10 bytes together.

The first engine prices maps across conditions, then waits for mandatory
filters before fetching projected keys. Before the jump the cursor bought
maps up front but still fetched keys before LIKE. The first engine needed
65 pages of each key vs 106 and 130 URL pages vs 172 in these runs. The
extra URL pages were concentrated at the start, before a tight bound.
