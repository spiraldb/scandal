# Position lookups with one price

SQL exposes physical positions on request. Keys use equality or IN on Scan. Take uses Gather on the pinned files.
DataFusion hands inner address equality to PositionGather. DuckDB Take announces the next input before release.
A missing ordinal is a gap or delete. Each client can borrow for its own delivery head.
Each live Gather block shares the wait even when parked. Refinement goes through finish.rs.
Remote key bytes and waits matched in lookups2, including one wait for unsorted Parquet and Vortex.

## Review of cecf697e5

1. DuckDB returns the live count across the ABI. Input-only projections leave the payload untouched.
2. Open, deletes and splits give away their hits before routing. No retry can replay an exclusion or a child.
   Joined37 can replay all three. Generated cancellation inside a failing child ran it twice before the fix and once after.
3. Discard the failed speculative attempt's missing reads. The flags test saw offset 0 instead of 2,000,000.
4. Sort cached ranges by end for partition_point. A nested interval may still cause a safe miss.
5. Both hosts encode the path, table arguments and revision together. Empty Iceberg keeps the metadata pin.
   DuckDB keeps connection identity in cache keys only. Regenerate saved DuckDB tokens from earlier builds.
6. Leave the sign check on gain in price.rs and keep reading ahead unchanged.
7. Private translate, separate Take and revision states, direct registration and string return, no empty cache lock.

Take4 over joined37, implementation/tests/examples: next +242/+106/0,
core −20/+15/0, DataFusion +600/+349/+35, DuckDB adapter +541/−13/0,
DuckDB 0/+147/0. The joined gate passed, including 29 Loom models.
260 hashes matched. CPU 1.010, wall 1.012, reads 1.006 and bytes 0.9995. No loss beyond control.

## Shuffled positions

e68128e4d and b01f1023c kept sparse endpoints from decoding holes. That took
Lance from 1,184 outputs to 1,387. The large change was 0d3edb1a8. Exposing
each mini-block instead of 16 KiB runs let sparse lookups skip individual
chunks. Gather always split a ready layout, then retired chunks between users.
Before splitting, compare a whole leaf with the distinct units demanded now
plus rows spent on fine misses during continuous demand for that leaf.
The count lives in the same evictable cache as paid reads. A whole traversal
needs another user and room. Pending indexes union announced lanes once.

32 warm files, one driver, 512 × 1,024 shuffled positions. Medians of three, local and simulated 30 ms at 100 MiB/s.
Triples give lookups2 (kept), Take4 (f8106ca0f), new. Outputs count Gather decodes on either link.

|Format and lead|Outputs|Local k alloc|Remote k alloc|Local ms|Remote ms|
|---|---:|---:|---:|---:|---:|
|parquet 2|96/96/96|904/107/107|904/107/107|682/388/386|739/469/417|
|parquet 8|96/96/96|324/104/104|324/104/104|581/405/420|518/414/432|
|parquet 32|96/96/96|209/103/103|209/103/103|479/410/381|604/443/291|
|vortex 2|96/96/96|601/110/110|601/110/110|773/388/383|653/414/470|
|vortex 8|96/96/96|243/107/107|243/107/107|655/374/401|523/422/402|
|vortex 32|96/96/96|172/106/106|172/106/106|526/391/379|563/311/457|
|lance 2|103337/449191/2513|17626/39752/396|17627/39740/385|10526/18994/633|6859/19920/677|
|lance 8|1184/73395/927|1432/7308/240|1433/7293/239|1378/6250/576|1495/6768/697|
|lance 32|719/4389/120|781/1165/156|781/1153/156|928/1742/487|1045/4430/540|

Actual Lance inflations at 2/8/32 were 6,707/5,121/4,314 for 4,290 chunks.
Fine reads before the whole leaf cost bytes. At two, 11.2 → 16.6 MB local and 12.7 → 16.2 MB remote.
At eight, 11.3 → 12.8 MB local and 12.5 → 14.3 MB remote. Remote waits fell from 12 to 6.
Shared load varied. Paired Parquet and Vortex ratios to Take4 on one core across all twelve settings
were 0.974–0.985 CPU (four ab.py pairs each) and 0.949–1.018 wall (six alternating pairs each).
At fixed landing times 66 single requests matched reads, bytes and decoded
blocks. Lance saved 2/200/11,128 allocations at 1/100/10,000 positions.
Four higher allocation counts on other formats fell within self-control noise.
Gather and rolling epochs passed 2,000 seeds each, both parking modes 50,000 each and 21 Loom models passed.
