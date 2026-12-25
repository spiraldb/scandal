# Sharing Parquet pages across batches

Four readers decompressed good/truncated pages 1/4 times with Snappy, 4/4 with larger Zstd.
The tests now get 1/1 and two dictionary builds instead of eight. OnceLock shares errors too.
Whole pages stay local without a copy or lock. Indexed pages still decompress at open.

Three traces per case on 97edf835 keyed by group, column and page start. Scheduling varies.
Extra decompressions repeat level splitting. MB counts redundant value bytes. Entries count
duplicate builds per dictionary form. Prefix counts URL rows before parts. k means thousands.

Case | extra calls 8/16 | extra MB 8/16 | extra entries k 8/16 | prefix k 8/16
---|---|---|---|---
hits_counter | 16.3/26.7 | 10.4/19.5 | 272/490 | 614/645
hits_like | 2/7 | 1.3/3.3 | 127/314 | 399/410
hits_full | 14/20.7 | 8.4/12.2 | 199/380 | 317/430
hits_counter.p | 0/6 | 0/5.2 | 142/226 | 4/69

With sharing, zero extra calls and builds at 1/8/16 workers on all four scans.
Unpaged URLs use dictionary codes throughout. A 30,720-row part can fall below
the dictionary size, switching from codes to expanded strings. On hits_counter
27,681 lookups at one worker become 389,383 at 16, even after sharing.
All unpaged level splits in a follow-up trace took the single-present-run shortcut.
At 16 workers hits_counter still bulk-validated 53–82 MB of UTF-8 versus 31 MB at one.
Validation can race after construction. Unpaged prefixes unpack codes and skip no string bytes.
Prefix work persisted as CPU fell. No evidence it dominates, so no saved positions. perf denied access.
Nine reader tests and 2,000 simulator cases passed. All seven hashes and counts matched at 16.

Two quiet.sh runs in bench/pqonce, each with two opposite orders. Same allocator,
release settings and readers as cuts.md. Medians excluding warmup from 3/6/6 scans
at 1/8/16 workers. CPU is median process CPU per scan including startup and warmup.
Triples give 57784af5 / 97edf835 (cuts binaries) / this change. Equal values collapse.

Case | Workers | Batches | Largest | CPU ms | Reads | Bytes | Quiet ms
---|---|---|---|---|---|---|---
q6 | 1 | 49 | 2437 | 241.5/232.1/233.2 | 222 | 48581835 | 207.7/204.7/204.5
q6 | 8 | 49/56.5/57.5 | 2437 | 279.8/298.1/291.6 | 213/217/212.5 | 48581835 | 35.5/37.5/36.8
q6 | 16 | 49/78/76.5 | 2437 | 389.1/409.8/393.7 | 254 | 48581835 | 29.0/29.7/28.4
q1 | 1 | 49 | 121315 | 367.2/370.6/352.4 | 107 | 52756993 | 334.8/336.7/322.6
q1 | 8 | 49/54.5/53.5 | 121315 | 444.2/453.0/460.0 | 104 | 52756993 | 56.3/54.9/55.0
q1 | 16 | 49/68/68 | 121315 | 610.1/622.2/620.5 | 118/117/118 | 52756993 | 42.6/41.6/40.4
li_full | 1 | 49 | 122880 | 215.6/210.8/209.9 | 148 | 43981998 | 185.2/183.3/183.9
li_full | 8 | 49/52/50.5 | 122880 | 271.5/260.0/263.6 | 148 | 43981998 | 32.7/31.0/30.7
li_full | 16 | 49/52.5/53 | 122880 | 350.8/361.8/359.6 | 148 | 43981998 | 24.8/25.3/25.3
hits_counter | 1 | 5 | 120690 | 93.2/90.0/90.7 | 21 | 19124315 | 69.1/67.6/72.8
hits_counter | 8 | 5/14/14 | 120690/30241/30241 | 104.9/150.3/128.5 | 20/22/22 | 19151846/19109849/19109849 | 25.4/25.5/24.7
hits_counter | 16 | 5/14/14 | 120690/30241/30241 | 118.2/191.9/147.0 | 20 | 19151846 | 28.1/26.9/26.2
hits_counter.p | 1 | 15 | 120690 | 130.5/129.6/128.2 | 74/73/74 | 22299994/22308141/22299994 | 111.7/112.2/108.4
hits_counter.p | 8 | 18/17.5/17 | 120690 | 163.6/165.0/163.7 | 85.5/83.5/83 | 22299994/22303218.5/22299994 | 24.6/26.8/26.0
hits_counter.p | 16 | 17/25/25 | 120690/60376/60376 | 192.6/215.2/204.0 | 83.5/86/83 | 22299994 | 27.9/22.0/21.8
hits_like | 1 | 8 | 54 | 106.3/103.6/102.3 | 17 | 19990577 | 87.5/84.6/84.4
hits_like | 8 | 8/16/16 | 54/42/42 | 127.9/179.2/162.4 | 18/17/18 | 19976111/19990577/19976111 | 26.2/27.0/27.2
hits_like | 16 | 8/13/13 | 54/46/46 | 137.1/201.7/175.2 | 18 | 19976111 | 27.9/26.2/27.0
hits_full | 1 | 9 | 122880 | 107.0/102.9/102.5 | 36 | 27634018 | 85.1/79.7/83.1
hits_full | 8 | 9/16/15.5 | 122880 | 124.9/162.7/144.8 | 36 | 27634018 | 23.0/25.2/23.7
hits_full | 16 | 9/15/15 | 122880 | 139.0/185.8/158.5 | 36 | 27634018 | 25.0/25.6/23.7

At 16 workers sharing saves 45 CPU ms on hits_counter, but cuts still cost 24%
over 57784af5, 28% on hits_like and 14% on hits_full for at most 1.9 ms saved.
hits_counter.p saves 6.1 ms, but at eight workers even that case slows down.
**Recommendation** — drop the extra cuts for all formats. Keep natural boundaries.
