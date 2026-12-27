# Cursor bytes on Vortex Top-N

DataFusion, eight workers. One count run on local copies of the joined9
binaries and a fresh Ohm build at 705b388d8. C23 read 431 / 874 / 868 MB
at 5ab8a297f / dd42786c2 / 705b388d8. C24 read 83 / 145 / 150 MB.
All four answers including the first engine matched on each query.

The evidence branch alone took C24 from 81 to 147 MB. Checking the
merge and individual changes against column and zone map ranges.

Parent 76ac2e854 → merge 66c51e8a6, last traced pair. C23 429 → 781 MB,
C24 72 → 153 MB. Unjoined page inputs in the narrow scan, pages / MB:

| Query | Column | Parent | Merge |
|---|---|---:|---:|
| C23 | URL | 172 / 134 | 421 / 332 |
| | WatchID | 106 / 102 | 230 / 224 |
| | EventTime | 106 / 31 | 230 / 67 |
| C24 | SearchPhrase | 52 / 38 | 109 / 77 |
| | EventTime | 96 / 28 | 240 / 69 |

The seven winning files cost 142 MB of requested inputs on both sides.
The EventTime map count fell from 29 to 7 and 21 to 3. In object 34,
rows 0..195078, the current cursor requested URL at 13580736 and 13971056
for LIKE, plus two pages each of WatchID and EventTime for the bound
before LIKE ran. When six rows passed, both key reads were already paid.
The bound rejected all six. The parent read the 1836-byte EventTime map
at 114797432 first and avoided the key pages at 43710248 and 77935136.
