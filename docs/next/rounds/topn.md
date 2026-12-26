# Top-N at one thread
Prediction — with a tightening primary key, whole groups leave before their reads.
False assumption — a zone recipe skipped while the bound is absent will still be available to recheck.
Consequence — price ranking by downstream work saved, keep declined offers and judge retained facts before each issue.

DuckDB dq10 Parquet, zero-based, July 2013. SetValue interleaved with pread64 mapped via parquet_metadata. Counts include bind.
Q24/26 Next reads 4 MiB tail, SearchPhrase (S) 0 in two parts, S1, EventTime (E) 0. First bound after 5 reads (4,676,565 B), 14th 20:07:14.
Then S1 remainder, S2, E1 and so on. After read 32 the bound is 3rd 02:52:08, after 71 it is 1st 20:05:57.
After 173 it is 1st 20:00:20 (22 distinct tightenings). All 82 groups, 174 reads, 60,909,842 B.
100 reads (29,230,881 B) lie wholly in chunks whose group minimum already exceeded the latest bound, 91 after read 71.
Shipped reads S30 in two parts and E30 (986,559 B). From 2nd 21:37:40 to 1st 20:05:57 before read 4.
Then E33 E34 S34 E78 E79 S78 S79 S80 E81 S81. Bound reaches 20:00:26, then S33 E80 and 20:00:20.
Eight tightenings, 15 reads, 6,755,677 B. S33 (1,210,962 B, min +52 s) follows a tighter bound at the filesystem.
Q23 first bound after 15 reads each. Shipped starts URL, WatchID, E for 30,80,79,34,78. Next starts at 0.
17 vs 26 distinct bounds, same last (2nd 20:53:36). Next reads 48 already excluded chunks (47,619,480 B).

On Q24 both receive E <= bound. Next polls 20:00:36 before read 6, shipped polls 1st 20:05:57 before read 4. Only shipped ranks groups.
Before reuse, Next judged zero E tables on Parquet and Vortex. Visit::admit skips unmade tables without a bound. Visit::look never offers them again.
DuckDB converted all 105 fields then kept only ColumnFacts. Now the pinned snapshot offers ready tables up to 256 zones per field, no fetch.
Parquet Q24/26 now touch 34 groups, 75/74 reads, 31,678,961 B. Zero already excluded reads. S12 and S31 already issued, E12 and E31 avoided.
Q23 223/274,721,303 B, narrow 195/188,665,165 vs 243/236,284,645 before. All 48 excluded reads gone. Wide fetch still adds 86,056,138 B.

Vortex Q24 alone changes the control. Shipped starts at zero, S map, dictionary, codes, E0, first bound 14th 20:07:14.
E1 then the 5,436 B E map (1,221 zones of up to 8,192 rows), 26 distinct bounds, 39/27,093,028.
After Q23 warms E, shipped starts S@438441168 E@560695400, 1st 20:05:57 after four reads, 13 bounds, 14/5,854,704. Q26 saves the S map too.
Next has one footer zone. Two footer reads then S map, dictionary, codes, E0, 28 bounds, never buys E map, still 134/50,907,476.
DuckDB files start at zero on both. Next judges fresh segment evidence (89 of 160 judgments reject rows), 151/40,382,464 vs 266/89,141,248.
DataFusion Q24, one partition, ten shards. Both read data in 0–4 and 9, finish at +20 s. Each new file gets a fresh visit.
Shipped Parquet snapshots after 12,52,84 reads including ten footers (14th +36 s, 2nd +28 s, 1st +268 s), 48 zones pruned.
Both scans skip shards 5–8 on Vortex too. Shipped observes three nontrivial snapshots on each format, Next also sees tie changes.
Next sees 22 composite updates, first after seven data requests. S also occurs in the bound, so S statistics get rechecked.
At generation 6 shard 1 loses 508,480 rows. By generation 18 new visits see E <= 1st +357 s and reject shards 5–8 entirely.

**Frontier::next fixture** — one group at a time, S then E in separate spans, every S leaves matches. Resident minima, stable ties.
```rust
// (id, min seconds since July 1 20:00, S bytes, E bytes), non-null, ascending E then S, LIMIT 10
let groups = [(0,1123202,119154,283115),(30,0,451587,534972),(33,52,1210962,546607),
              (34,7,326777,419580),(78,12,254996,497683),(79,1,914976,573568),
              (80,0,296413,518096),(81,13,79801,129659)];
let updates = [(30,357),(80,20)]; // scripted inclusive E bounds after output, no bound initially
let expected = [30,80,79,34,78,81]; // 12 reads, 4_998_108 bytes, no 0 or 33
```
Repeat with a deferred 5,436 B map, zero latency, ranking enabled. Defer at G0, start at 0, publish +1,123,236.
At G1 price a 50% chance to save S33 alone. Buy once and rank as above. Expect 15 reads, 5,405,813 B. If S33 is already in flight at +20 count waste, cancel unissued E33.
Ohm counts only. Q23/24/26 rows matched on three formats. next_topn failed at 8,798,949 B then passed below 2 MiB. Five local host tests and 2,000 generated seeds passed.
