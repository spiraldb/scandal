# DuckDB TPC-DS SF1 at eight workers

## Where Parquet spends CPU

One process per query. SIGPROF covers startup as well as execution.
Counts are flat samples. Rank includes the nullable selection loop and
all bit counts, an upper bound. Take is fixed-width expansion by u32 code.
Zstd includes Huffman decoding. The last three columns refer to Next.

Query | Reader | Current | Next | Rank | Take | Zstd
---|---:|---:|---:|---:|---:|---:
37 |191|254|311|1|14|13
82 |206|228|343|3|10|26
99 |192|213|414|112|43|6
62 |171|211|314|72|21|6
50 |410|561|728|196|67|58
93 |367|627|525|93|19|37
16 |181|208|311|5|12|22
15 |150|206|206|2|11|6
45 |190|197|196|2|4|7
Total |2058|2705|3348|486|201|181

Selection accounts for up to 14.5% (285 samples directly in the loop).
Ranking codes within 64-row words avoids counting a separate bit range
for each surviving row. Expansion takes 6.0%, including 98 samples in
join filters, 24 in other tests and 77 in compaction. Infallible unary
tests can evaluate the entries once and look up bits. Compaction keeps
the codes while there are at least as many survivors as entries.
Zstd takes 8.6%, 6.8% and 5.4% respectively. DuckDB's DictionaryDecoder
takes 99 reader samples. Current spends 206 in selected-row visits and
fixed dictionary output. Libc accounts for 617, 663 and 712 respectively.

## Work in separate instrumented runs

Next compact footer column chunks, column plans, inflated pages, decoded
data pages and dictionary pages. Bulk counts unpacked integer codes.
Used counts selected column positions including null and plain values.
Vectors count nonempty table scan chunks. Wakes count native I/O callbacks.

Query | Footer | Plans | Inflate | Data | Dict | Bulk M | Used M | Vectors | Wakes
---|---:|---:|---:|---:|---:|---:|---:|---:|---:
37 |842|307|331|168|163|19.30|15.68|143|151
82 |986|319|358|182|176|20.92|17.40|188|144
99 |487|68|87|47|40|4.81|4.39|186|145
62 |278|38|70|38|32|3.67|2.52|120|109
50 |669|147|272|144|128|14.38|14.25|1435|136
93 |615|134|260|134|126|14.18|14.71|1441|79
16 |534|116|76|45|31|4.03|3.46|74|206
15 |467|44|40|22|18|1.92|1.97|120|107
45 |285|36|64|36|28|1.28|1.08|68|131
Total |5163|1209|1558|816|742|84.49|75.46|3775|1208

Of 92.37M positions in decoded pages, 88.96M are on the codes path and
74.23M of those are selected. Bulk omits sparse lookups. The reader
inflates 936 pages, visits 55.48M dictionary positions in Read and Filter
and hands over 5,017 vectors. Current inflates 927 pages, unpacks 42.67M
codes, hands over 3,301 vectors and wakes 391 times. Footer, plan and page
breakdowns use internal hooks available only in Next.

Inventory remains expensive. Q37 and Q82 each decode 96 date-key pages
and five item-key pages. They inflate 331 and 358 pages against 64 and
87 for DuckDB (63 and 86 for Current). Scattering nullable codes alone
takes 24 and 19 Next samples against five and four for Current. The
reader spends 13 and 26 in ZSTD_decompressBlock_internal. On Q99 Next
spends 62 in append_nullable_dict_codes and 43 in take_avx2. Current
spends 12 in append_dict_fixed_nullable and 12 compressing u64s. The
reader's perfect hash probe selection takes five samples.

## Checks

DuckDB SF1 geometric means of 99 ratios, fresh processes, eight workers.
The control samples and answers come from the [original run](tpcds.md).
All 198 picker checks and 99 final Parquet checks agree. Single passes
include scheduling noise, especially for wall time.

Run | CPU / reader | CPU / Current | Wall / reader | Wall / Current
---|---:|---:|---:|---:
Parquet reference |1.274|1.234|1.036|1.028
Parquet with onebook |1.223|1.185|0.979|0.971
Parquet with both repairs |1.107|1.073|0.956|0.949
Vortex reference |0.983|1.027|0.948|1.022
Vortex with onebook |0.922|0.963|0.849|0.915

Incremental paired CPU ratios from `ab.py -w 8` on Parquet, each
against the preceding build. T4 and T12 are TPC-H.

Change | Q37 | Q99 | Q82 | T4 | T12
---|---:|---:|---:|---:|---:
Rank in words |0.989|0.758|0.967|0.992|1.005
Keep codes |0.983|0.774|1.026|0.999|1.000
