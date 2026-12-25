# SearchPhrase after Plan::Dict

Prediction — shrinking expression inputs from 1M to 20,406 saves a row pass.
Observation — Vortex already tested entries. The counter omitted the code pass.
Correction — price the mapping back to rows, including the shape of the answer.

On hits_0 all three versions read 2,407,308 bytes in 19 reads including the footer.
Nine SearchPhrase dictionaries built once each, 20,397 entries judged, one miss
per table (empty string). All decoded and filtered 1M codes once and returned
69,354 rows in nine batches. All 18 leaves opened once. UserID was plain.
Cross-batch reuse belongs to keyed scopes.

Vortex Dict::compare used take_bits to compare codes with the one miss.
Verdict::apply gathered a bit per code. The kernel now compares blocks of 64
for one hit or miss when the search costs at most one bitmap word per code.
The five-code regression failed with ten gathers. Extended to 131 codes with
nulls, signed outliers and sliced masks, it passes with zero.

perf stat and record denied (paranoid 4). Callgrind, whole process, 1 worker,
4 readers, CPU clocks disabled, count probes off. Millions of instructions
in order 2d6a4789 / 3fbb2c7b / fixed. Total 80.79 / 100.99 / 92.01.
take_bits → eval_indices 1.27 / 18.22 / 9.16. The generic comparison still
rejects invalid indices. Dictionary::checked adds 3.81 to enforce bounds
since the codes decoder lacks table length. Eager views save 0.88 in
PlainByteArrays::advance. Decompression 31.47 and RLE read_run 4.10 each.

Packed creates slots per page to decompress only needed pages. Q6 opened 196
chunks → 1,176 pages, hits_adv.p 244 leaves → 643, none reopened. One hits_adv.p
trace went 111 → 115 reads. Seven extra adjacent page cuts as batches split,
four fewer separate prefixes and one fewer gap bridged (7,416 → 3,297 gap
bytes). Identical useful bytes. Cuts vary with lookahead.

Ohm release 16 CGUs, LTO off. quiet.sh, 3 rotating rounds × 4 warm scans, medians. Hashes matched.

Case | CPU ms 1 worker | CPU ms 16 workers | reads / bytes at 1 worker
---|---|---|---
hits_phrase | 13.90 / 14.97 / 13.30 | 27.74 / 29.72 / 27.23 | 19 / 2,407,308
hits_like | 91.26 / 92.89 / 89.39 | 123.43 / 122.16 / 127.23 | 18 / 19,976,111
hits_adv.p | 30.67 / 31.21 / 26.88 | 59.43 / 59.42 / 55.92 | 111→113→113 / 1,970,091
q6 | 216.87 / 209.37 / 207.86 | 371.15 / 361.93 / 355.35 | 224 / 48,581,835
