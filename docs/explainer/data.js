// Benchmark records and the illustrative Q6 model. The shell resolves data-num keys in canon.
(function () {
  "use strict";

  var MACHINE = "Apple M5 Max";
  var NVME = "local NVMe";
  var MEM = "in memory";

  // c("21,380", "GETs", {...}) -> entry. The string keeps the decimals the source printed.
  function c(raw, unit, o) {
    o = o || {};
    var e = { unit: unit || "", scale: o.scale || "", storage: o.storage || "", baseline: o.baseline || "",
      machine: o.machine === undefined ? MACHINE : o.machine, src: o.src || "", tag: o.tag || "M" };
    if (o.note) e.note = o.note;
    if (o.run) e.run = o.run;
    if (raw === null) { e.v = null; e.text = "n/a"; return e; }
    var s = String(raw);
    var parts = s.split(/–|\.\.|-(?=\d)/);
    var parse = function (p) { return Number(p.replace(/,/g, "")); };
    var n = parse(s);
    e.v = parts.length === 2 ? [parse(parts[0]), parse(parts[1])] : isNaN(n) ? s : n;
    var body = parts.length === 2 ? parts[0] + "–" + parts[1] : s;
    e.text = o.text || (unit === "x" ? body + "×" : unit === "%" ? body + "%" : body);
    return e;
  }

  var README = "README.md";
  var BENCH = "docs/BENCHMARKS.md";
  var CAP = "docs/CAPABILITIES.md";
  var NOTES = "docs/BLOG_NOTES.md";
  var MXN = "docs/BLOG_SCAN_ENGINE_MXN.md";
  var GEN = "crates/scandal-bench/src/tpch_gen.rs";
  var SF1 = "TPC-H SF=1, 22 queries, DataFusion 56, 16 partitions";
  var SF10 = "TPC-H SF=10 (86.6M rows), 22 queries, DataFusion 56, 16 partitions";
  var CB43 = "ClickBench, 43 queries, 100M rows in 100 partitioned files, DataFusion 56, 16 partitions";
  var CB1M = "ClickBench, 1M rows, 5 representative queries, DataFusion 56";
  var DDB5 = "6M-row lineitem, 5 queries, DuckDB v2.0.0, 16 threads";

  var canon = {
    // ---- TPC-H SF=1 on NVMe, all 22 queries ----
    "tpch.sf1.nvme.df_parquet.total_ms": c("382.80", "ms", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: **`382.80 ms`**", note: "The previous baseline run read 545.86 ms with an identical DataFusion config; the cause is undocumented, so do not compare ratios across runs." }),
    "tpch.sf1.nvme.df_parquet.geomean_ms": c("14.41", "ms", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: **`14.41 ms`**" }),
    "tpch.sf1.nvme.scandal_pq.total_ms": c("339.63", "ms", { scale: SF1, storage: NVME, src: BENCH + " :: **`339.63 ms`**" }),
    "tpch.sf1.nvme.scandal_pq.geomean_ms": c("11.17", "ms", { scale: SF1, storage: NVME, src: BENCH + " :: **`11.17 ms`**" }),
    "tpch.sf1.nvme.scandal_vx.total_ms": c("226.54", "ms", { scale: SF1, storage: NVME, src: BENCH + " :: **`226.54 ms`**" }),
    "tpch.sf1.nvme.scandal_vx.geomean_ms": c("7.29", "ms", { scale: SF1, storage: NVME, src: BENCH + " :: **`7.29 ms`**" }),
    "tpch.sf1.nvme.ratio.sum_pq_vs_df_parquet": c("1.13", "x", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**1.13×** sum / **1.29×** gm)" }),
    "tpch.sf1.nvme.ratio.geomean_pq_vs_df_parquet": c("1.29", "x", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**1.13×** sum / **1.29×** gm)" }),
    "tpch.sf1.nvme.ratio.sum_vx_vs_df_parquet": c("1.69", "x", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**1.69×** sum / **1.98×** gm, 21/22 wins)" }),
    "tpch.sf1.nvme.ratio.geomean_vx_vs_df_parquet": c("1.98", "x", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**1.69×** sum / **1.98×** gm, 21/22 wins)" }),
    "tpch.sf1.nvme.wins.vx": c("21", "", { scale: SF1, storage: NVME, baseline: "df-parquet", text: "21/22", src: BENCH + " :: 21/22 wins", note: "The one loss is Q1 at 0.98×." }),
    "tpch.sf1.nvme.wins.pq": c("14", "", { scale: SF1, storage: NVME, baseline: "df-parquet", text: "14/22", tag: "D", src: BENCH + " :: | **Q19** | `20.48 ms` | `25.85 ms` | `0.79×` |", note: "Counted from the Speedup (PQ) column: 8 queries are below 1.00x (Q1, Q2, Q9, Q11, Q17, Q18, Q19, Q21), so 22 - 8 = 14." }),
    "tpch.sf1.nvme.losses.pq": c("8", "queries", { scale: SF1, storage: NVME, baseline: "df-parquet", tag: "D", src: BENCH + " :: | **Q19** | `20.48 ms` | `25.85 ms` | `0.79×` |", note: "Q1, Q2, Q9, Q11, Q17, Q18, Q19, Q21." }),

    // ---- TPC-H SF=10 ----
    "tpch.sf10.nvme.df_parquet.total_ms": c("3,373.6", "ms", { scale: SF10, storage: NVME, baseline: "df-parquet", src: BENCH + " :: `3,373.6 ms`" }),
    "tpch.sf10.nvme.df_parquet.geomean_ms": c("107.2", "ms", { scale: SF10, storage: NVME, baseline: "df-parquet", src: BENCH + " :: *(gm `107.2 ms`)*" }),
    "tpch.sf10.nvme.scandal_pq.total_ms": c("2,713.1", "ms", { scale: SF10, storage: NVME, src: BENCH + " :: `2,713.1 ms`" }),
    "tpch.sf10.nvme.scandal_vx.total_ms": c("1,548.0", "ms", { scale: SF10, storage: NVME, src: BENCH + " :: `1,548.0 ms`" }),
    "tpch.sf10.nvme.ratio.sum_pq": c("1.24", "x", { scale: SF10, storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**1.24×** sum / **1.39×** gm)" }),
    "tpch.sf10.nvme.ratio.geomean_pq": c("1.39", "x", { scale: SF10, storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**1.24×** sum / **1.39×** gm)" }),
    "tpch.sf10.nvme.ratio.sum_vx": c("2.18", "x", { scale: SF10, storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**2.18×** sum / **2.89×** gm)" }),
    "tpch.sf10.nvme.ratio.geomean_vx": c("2.89", "x", { scale: SF10, storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**2.18×** sum / **2.89×** gm)" }),

    // ---- Q6, the worked example (BENCHMARKS.md NVMe row) ----
    // Column-chunk offsets of the two row groups Q6 keeps in the 1M-row-group Parquet file, read from its footer with DuckDB's
    // parquet_metadata (target/bench-data/tpch_sf1_rg1m/parquet/lineitem.parquet, written by the c245b63 sweep). The rule is
    // today's DataFusion object-storage preset: 256 KiB distance, 64 KiB unconditional gap, 2x amplification guard, 16 MiB cap.
    "q6.pq.useful_mib": c("9.05", "MiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Sum of the 8 wanted column chunks (4 columns x 2 row groups): 9,491,110 bytes. From the footer offsets of the 1,000,000-row-group lineitem.parquet." }),
    "q6.pq.rule_reads": c("2", "reads", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Today's coalescing rule run on the column-chunk offsets with all four columns announced: one read per row group. With nothing announced the same rule makes 8, one per column per round per row group." }),
    "q6.pq.rule_mib": c("9.39", "MiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Bytes read by those 2 reads, including the 166 and 183 KiB gaps inside each row group: 9,848,494 bytes." }),
    "q6.pq.rg_span_kib": c("4,798–4,819", "KiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Span of the four Q6 columns inside each kept row group (l_quantity through l_shipdate), from the footer offsets." }),
    "q6.pq.inner_gap_kib": c("166–183", "KiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "The one gap inside each kept row group, between l_discount and l_shipdate: the l_tax, l_returnflag and l_linestatus chunks. The other three columns are adjacent." }),
    "q6.pq.rg_gap_kib": c("6,694", "KiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Gap between the two kept row groups, from the end of the first one's l_shipdate to the start of the second one's l_quantity." }),
    // The same measurement on the generator's default file (122,880-row row groups, tpch_sf1_v3), where Q6 keeps 11 row groups.
    // Figure 6.1 offers this file because its small gaps show the amplification guard at work.
    "q6.pq122k.rg_span_kib": c("602", "KiB", { scale: SF1 + ", 122,880-row row groups", tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Span of the four Q6 columns inside one row group; 602 to 603 KiB in all 11 kept row groups. From the footer offsets of the 122,880-row-group lineitem.parquet." }),
    "q6.pq122k.rg_gap_kib": c("916", "KiB", { scale: SF1 + ", 122,880-row row groups", tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Median gap between consecutive kept row groups; the ten gaps range from 911 to 920 KiB." }),
    "q6.nvme.df_parquet.ms": c("7.39", "ms", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: | **Q6** | `7.39 ms` | `4.88 ms` |" }),
    "q6.nvme.scandal_pq.ms": c("4.88", "ms", { scale: SF1, storage: NVME, src: BENCH + " :: | **Q6** | `7.39 ms` | `4.88 ms` |" }),
    "q6.nvme.scandal_vx.ms": c("1.67", "ms", { scale: SF1, storage: NVME, src: BENCH + " :: `1.67 ms` | **4.43×**", note: "On NVMe the Vortex file is the fastest of the three." }),
    "q6.nvme.speedup_pq": c("1.51", "x", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: **1.51×**" }),
    "q6.nvme.speedup_vx": c("4.43", "x", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: `1.67 ms` | **4.43×**" }),
    "q6.nvme.vx_vs_pq_ratio": c("2.92", "x", { scale: SF1, storage: NVME, baseline: "scandal-df-pq", tag: "D", src: BENCH + " :: | **Q6** | `7.39 ms` | `4.88 ms` |", note: "4.88 / 1.67 = 2.92: the Vortex file is the faster one on NVMe." }),

    "q21.nvme.before_ms": c("50.6", "ms", { scale: SF1, storage: NVME, src: "docs/BLOG_SCAN_ENGINE_MXN.md :: `Q21` `50.6 -> 18.46 ms`", note: "Historical: before scan statistics reached DataFusion's JoinSelection. The wave log prints 50.6 -> 18.46 ms. Current NVMe Q21: DataFusion Parquet 25.83, ScanDAL Parquet 26.93, ScanDAL Vortex 16.61 ms (BENCHMARKS.md)." }),
    "q21.nvme.after_ms": c("18.46", "ms", { scale: SF1, storage: NVME, src: NOTES + " :: `50.6 -> 18.46 ms`", note: "Historical wave-log value." }),
    "q7.nvme.before_ms": c("29.4", "ms", { scale: SF1, storage: NVME, src: NOTES + " :: `Q7` `29.4 -> 10.90 ms`", note: "Historical statistics-fix run." }),
    "q7.nvme.after_ms": c("10.90", "ms", { scale: SF1, storage: NVME, src: NOTES + " :: `29.4 -> 10.90 ms`", note: "Historical statistics-fix run. BENCHMARKS.md now has Q7 NVMe at 11.09 ms (Vortex)." }),
    "q8.nvme.before_ms": c("23.6", "ms", { scale: SF1, storage: NVME, src: NOTES + " :: `Q8` `23.6 -> 11.43 ms`", note: "Historical statistics-fix run." }),
    "q8.nvme.after_ms": c("11.43", "ms", { scale: SF1, storage: NVME, src: NOTES + " :: `23.6 -> 11.43 ms`", note: "Historical statistics-fix run." }),
    "q9.nvme.before_ms": c("30.5", "ms", { scale: SF1, storage: NVME, src: NOTES + " :: `Q9` `30.5 -> 17.74 ms`", note: "Historical statistics-fix run." }),
    "q9.nvme.after_ms": c("17.74", "ms", { scale: SF1, storage: NVME, src: NOTES + " :: `30.5 -> 17.74 ms`", note: "Historical statistics-fix run." }),
    "stats_fix.nvme.deficit_ms": c("54.8", "ms", { scale: SF1, storage: NVME, src: NOTES + " :: `+54.8 ms` deficit", note: "Historical statistics-fix run." }),
    "stats_fix.nvme.lead_ms": c("8.92", "ms", { scale: SF1, storage: NVME, src: NOTES + " :: `-8.92 ms` lead", note: "Historical statistics-fix run." }),
    "stats_fix.q21.collect_left_mb": c("491.9", "MB", { scale: SF1, storage: NVME, src: NOTES + " :: (`491.9 MB` on `Q21`)" }),

    // ---- ClickBench ----
    "cb43.nvme.df_parquet.total_ms": c("16,673.5", "ms", { scale: CB43, storage: NVME, baseline: "df-parquet", src: BENCH + " :: `16,673.5 ms` (`16.67 s`)" }),
    "cb43.nvme.df_parquet.geomean_ms": c("152.66", "ms", { scale: CB43, storage: NVME, baseline: "df-parquet", src: BENCH + " :: `152.66 ms`" }),
    "cb43.nvme.scandal_pq.total_ms": c("16,842.3", "ms", { scale: CB43, storage: NVME, src: BENCH + " :: `16,842.3 ms` (`16.84 s`)" }),
    "cb43.nvme.scandal_pq.geomean_ms": c("142.95", "ms", { scale: CB43, storage: NVME, src: BENCH + " :: `142.95 ms`" }),
    "cb43.nvme.scandal_vx.total_ms": c("14,040.7", "ms", { scale: CB43, storage: NVME, src: BENCH + " :: **`14,040.7 ms`** (`14.04 s`)" }),
    "cb43.nvme.scandal_vx.geomean_ms": c("103.96", "ms", { scale: CB43, storage: NVME, src: BENCH + " :: **`103.96 ms`**" }),
    "cb43.nvme.ratio.sum_vx": c("1.19", "x", { scale: CB43, storage: NVME, baseline: "df-parquet", src: BENCH + " :: **1.19×** sum / **1.47×** gm" }),
    "cb43.nvme.ratio.geomean_vx": c("1.47", "x", { scale: CB43, storage: NVME, baseline: "df-parquet", src: BENCH + " :: **1.19×** sum / **1.47×** gm" }),
    "cb43.nvme.ratio.sum_pq": c("0.99", "x", { scale: CB43, storage: NVME, baseline: "df-parquet", src: BENCH + " :: `0.99×` sum / **1.07×** gm", note: "The Parquet file is 1% slower in total." }),
    "cb43.nvme.ratio.geomean_pq": c("1.07", "x", { scale: CB43, storage: NVME, baseline: "df-parquet", src: BENCH + " :: `0.99×` sum / **1.07×** gm" }),
    "cb43.nvme.wins.vx": c("30", "", { scale: CB43, storage: NVME, baseline: "df-parquet", text: "30/43", src: BENCH + " :: **30 / 43** wins" }),
    "cb43.nvme.wins.pq": c("26", "", { scale: CB43, storage: NVME, baseline: "df-parquet", text: "26/43", src: BENCH + " :: **26 / 43** wins" }),
    "cb43.nvme.q0.speedup_vx": c("30.3", "x", { scale: CB43, storage: NVME, baseline: "df-parquet", src: BENCH + " :: up to `30.3×` on Q0" }),
    "cb1m.nvme.df_parquet.total_ms": c("13.21", "ms", { scale: CB1M, storage: NVME, baseline: "df-parquet", src: BENCH + " :: **`13.21 ms`**" }),
    "cb1m.nvme.scandal_pq.total_ms": c("11.39", "ms", { scale: CB1M, storage: NVME, src: BENCH + " :: **`11.39 ms`**" }),
    "cb1m.nvme.scandal_vx.total_ms": c("7.45", "ms", { scale: CB1M, storage: NVME, src: BENCH + " :: **`7.45 ms`**" }),
    "cb1m.nvme.ratio.sum_vx": c("1.77", "x", { scale: CB1M, storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**1.77×** sum / **2.02×** gm)" }),
    "cb1m.nvme.q0.speedup": c("3.60", "x", { scale: CB1M, storage: NVME, baseline: "df-parquet", src: BENCH + " :: `0.05 ms` (**3.60×**) | `0.05 ms` (**3.60×**)", note: "Both ScanDAL files answer COUNT(*) from exact statistics." }),
    "cb1m.nvme.q1.speedup_vx": c("1.47", "x", { scale: CB1M, storage: NVME, baseline: "df-parquet", src: BENCH + " :: `0.45 ms` (**1.47×**)", note: "The Parquet file is slower than the baseline on Q1 (0.71x)." }),

    // ---- DuckDB v2.0 (BENCHMARKS.md section 3). scandal-duckdb on the 5-way suites; the full SQL suites use vortex-duckdb at V3Opt ----
    "duckdb.nvme.total.duckdb_db_ms": c("9.23", "ms", { scale: DDB5, storage: NVME, baseline: "duckdb-db", src: BENCH + " :: **`9.23 ms`**", note: "Native .duckdb keeps the 79 MiB table in DuckDB's BufferManager with SIMD C++ codecs; it is fastest on NVMe." }),
    "duckdb.nvme.total.read_parquet_ms": c("27.01", "ms", { scale: DDB5, storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: `27.01 ms`" }),
    "duckdb.nvme.total.scandal_db_ms": c("20.66", "ms", { scale: DDB5, storage: NVME, src: BENCH + " :: `20.66 ms`** (**1.31×** vs PQ)" }),
    "duckdb.nvme.total.scandal_pq_ms": c("22.32", "ms", { scale: DDB5, storage: NVME, src: BENCH + " :: `22.32 ms`** (**1.21×** vs PQ, 5/5)" }),
    "duckdb.nvme.total.scandal_vx_ms": c("15.00", "ms", { scale: DDB5, storage: NVME, src: BENCH + " :: `15.00 ms`** (**1.80×** vs PQ, 5/5)" }),
    "duckdb.nvme.ratio.scandal_db": c("1.31", "x", { scale: DDB5, storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: (**1.31×** vs PQ)" }),
    "duckdb.nvme.ratio.scandal_pq": c("1.21", "x", { scale: DDB5, storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: (**1.21×** vs PQ, 5/5)" }),
    "duckdb.nvme.ratio.scandal_vx": c("1.80", "x", { scale: DDB5, storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: (**1.80×** vs PQ, 5/5)" }),
    "duckdb.nvme.q1.read_parquet_ms": c("15.04", "ms", { scale: "TPC-H Q1, 7 columns, 6M-row lineitem, DuckDB v2.0.0", storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: `15.04 ms`" }),
    "duckdb.nvme.q1.scandal_pq_ms": c("12.56", "ms", { scale: "TPC-H Q1, 7 columns, 6M-row lineitem, DuckDB v2.0.0", storage: NVME, src: BENCH + " :: `12.56 ms`" }),
    "duckdb.nvme.q1.scandal_vx_ms": c("8.61", "ms", { scale: "TPC-H Q1, 7 columns, 6M-row lineitem, DuckDB v2.0.0", storage: NVME, src: BENCH + " :: **`8.61 ms`**" }),
    "duckdb.nvme.proj.read_parquet_ms": c("1.61", "ms", { scale: "wide table, 2-column projection, DuckDB v2.0.0", storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: `1.61 ms`" }),
    "duckdb.nvme.proj.scandal_pq_ms": c("0.72", "ms", { scale: "wide table, 2-column projection, DuckDB v2.0.0", storage: NVME, src: BENCH + " :: `0.72 ms`" }),
    "duckdb.nvme.proj.scandal_vx_ms": c("0.55", "ms", { scale: "wide table, 2-column projection, DuckDB v2.0.0", storage: NVME, src: BENCH + " :: **`0.55 ms`**" }),
    "duckdb.suite.tpch.duckdb_db_ms": c("193.3", "ms", { scale: "TPC-H SF=1, 22 queries, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-db", src: BENCH + " :: **`193.3 ms`** (`7.25 ms` gm)" }),
    "duckdb.suite.tpch.read_parquet_ms": c("432.3", "ms", { scale: "TPC-H SF=1, 22 queries, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: `432.3 ms` (`17.62 ms` gm)" }),
    "duckdb.suite.tpch.scandal_vx_ms": c("233.7", "ms", { scale: "TPC-H SF=1, 22 queries, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, src: BENCH + " :: **`233.7 ms`** (`9.49 ms` gm", note: "The full SQL suites run vortex-duckdb read_vortex with the V3Opt scan mode, not scandal-duckdb." }),
    "duckdb.suite.tpch.ratio_sum": c("1.85", "x", { scale: "TPC-H SF=1, 22 queries, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: **1.85×** sum / **1.86×** gm vs `read_parquet`" }),
    "duckdb.suite.tpch.ratio_geomean": c("1.86", "x", { scale: "TPC-H SF=1, 22 queries, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: **1.85×** sum / **1.86×** gm vs `read_parquet`" }),
    "duckdb.suite.tpch.vs_duckdb_db": c("0.83", "x", { scale: "TPC-H SF=1, 22 queries, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-db", src: BENCH + " :: `0.83×` of native `.duckdb`", note: "ScanDAL on Vortex reaches 0.83 of native .duckdb speed and beats it on Q10, Q13, Q19 and Q22." }),
    "duckdb.suite.tpch.wins": c("22", "", { scale: "TPC-H SF=1, 22 queries, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-read-parquet", text: "22/22", src: BENCH + " :: **22/22** wins vs PQ" }),
    "duckdb.suite.cb43.duckdb_db_s": c("18.74", "s", { scale: "ClickBench, 43 queries, 100M rows, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-db", src: BENCH + " :: `18.74 s` (`85.1 ms` gm)" }),
    "duckdb.suite.cb43.read_parquet_s": c("23.57", "s", { scale: "ClickBench, 43 queries, 100M rows, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: `23.57 s` (`174.2 ms` gm)" }),
    "duckdb.suite.cb43.scandal_vx_s": c("16.17", "s", { scale: "ClickBench, 43 queries, 100M rows, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, src: BENCH + " :: **`16.17 s`** (`97.3 ms` gm" }),
    "duckdb.suite.cb43.ratio_sum": c("1.46", "x", { scale: "ClickBench, 43 queries, 100M rows, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: **1.46×** sum / **1.79×** gm vs `read_parquet`" }),
    "duckdb.suite.cb43.ratio_geomean": c("1.79", "x", { scale: "ClickBench, 43 queries, 100M rows, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-read-parquet", src: BENCH + " :: **1.46×** sum / **1.79×** gm vs `read_parquet`" }),
    "duckdb.suite.cb43.vs_duckdb_db": c("1.16", "x", { scale: "ClickBench, 43 queries, 100M rows, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-db", src: BENCH + " :: **1.16×** faster total sum than native `.duckdb`" }),
    "duckdb.suite.cb43.wins": c("40", "", { scale: "ClickBench, 43 queries, 100M rows, DuckDB v2.0.0 via vortex-duckdb at V3Opt", storage: NVME, baseline: "duckdb-read-parquet", text: "40/43", src: BENCH + " :: **40/43** wins vs PQ" }),

    // ---- Opt-in optimizer rules (BENCHMARKS.md section 2). Only the rule benches, the 7-query runtime and the duckdb TPC-H example install them ----
    "rules.nested.pq_nvme": c("6.54", "x", { scale: "SELECT user['address']['zip'], 200K nested rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **6.54×** NVMe" }),
    "rules.nested.vx_nvme": c("2.76", "x", { scale: "SELECT user['address']['zip'], 200K nested rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **2.76×** NVMe" }),
    "rules.topk.vx_nvme": c("12.62", "x", { scale: "ORDER BY l_orderkey DESC LIMIT 20, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **12.62×** NVMe" }),
    "topk.zones_pruned_pct": c("95", "%", { scale: "TopKZoneOrderRule, 6M rows", text: "95%+", src: BENCH + " :: `95%+` zones pruned before I/O", note: "Printed as 95%+; the bench row does not record a counter." }),
    "rules.agg.pq_nvme": c("4.50", "x", { scale: "COUNT/MIN/MAX/SUM, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **4.50×** NVMe" }),
    "rules.agg.vx_nvme": c("3.30", "x", { scale: "COUNT/MIN/MAX/SUM, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **3.30×** NVMe" }),
    "rules.semi.pq_nvme": c("9.87", "x", { scale: "sorted semi-join, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **9.87×** NVMe (`1.19 ms`)" }),
    "rules.semi.vx_nvme": c("8.34", "x", { scale: "sorted semi-join, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **8.34×** NVMe (`0.88 ms`)" }),
    "rules.anti.pq_nvme": c("1.41", "x", { scale: "sorted anti-join, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **1.41×** NVMe (`8.25 ms`)" }),
    "rules.anti.vx_nvme": c("2.40", "x", { scale: "sorted anti-join, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **2.40×** NVMe (`1.59 ms`)" }),

    // ---- ScanRuntime + S3-FIFO, seven concurrent queries (BENCHMARKS.md section 5, runtime_bench) ----
    "runtime.7q.rss_native_mib": c("384.6", "MiB", { scale: "7 concurrent TPC-H SF=1 queries", storage: NVME, baseline: "df-parquet", src: BENCH + " :: `384.6 MiB`", note: "NVMe RSS delta." }),
    "runtime.7q.rss_pq_mib": c("127.8", "MiB", { scale: "7 concurrent TPC-H SF=1 queries", storage: NVME, src: BENCH + " :: **`127.8 MiB`**", note: "NVMe RSS delta." }),
    "runtime.7q.rss_ratio": c("3.0", "x", { scale: "7 concurrent TPC-H SF=1 queries", storage: NVME, baseline: "df-parquet", src: BENCH + " :: (**3.0×** lower)", note: "NVMe RSS delta." }),
    "runtime.cache_mib": c("72", "MiB", { scale: "7-query runtime S3-FIFO cache (64 MiB data + 8 MiB pinned)", machine: "", src: BENCH + " :: `72 MiB` (`64 MiB` data + `8 MiB` pinned)" }),
    "memory.sf10.q6_rows_per_s": c("1.10", "B rows/s", { scale: "TPC-H SF=10 Q6 filter, Parquet file", storage: NVME, text: "1.10B", src: BENCH + " :: **`1.10B rows/s`**" }),
    "memory.sf10.q6_gib_s": c("15.0", "GiB/s", { scale: "TPC-H SF=10 Q6 filter, Parquet file", storage: NVME, src: BENCH + " :: (`15.0 GiB/s` logical)" }),
    "memory.sf10.rss_mib": c("135", "MiB", { scale: "TPC-H SF=10 Q6 filter, Parquet file", storage: NVME, src: BENCH + " :: at `135 MiB` total process RSS" }),
    "memory.sf10.budget_mib": c("64", "MiB", { scale: "TPC-H SF=10", storage: NVME, src: BENCH + " :: `64 MiB` `SegmentBudget`" }),
    "memory.sf10.q1_ms": c("189.15", "ms", { scale: "TPC-H SF=10 Q1, DataFusion, 64 MiB budget", storage: NVME, src: BENCH + " :: `189.15 ms`" }),
    "memory.sf10.q1_rss_delta_mib": c("0.1", "MiB", { scale: "TPC-H SF=10 Q1, DataFusion", storage: NVME, text: "+0.1", src: BENCH + " :: **`+0.1 MiB` RSS delta**" }),

    // ---- Readers without an engine (BENCHMARKS.md section 4) ----
    "vortex.standalone.rows_per_s": c("5.49", "B rows/s", { scale: "TPC-H SF=1 lineitem, 6M rows, 16 threads", storage: NVME, text: "5.49B", src: BENCH + " :: **`5.49B rows/s`**" }),
    "vortex.standalone.ms": c("1.09", "ms", { scale: "TPC-H SF=1 lineitem, 6M rows, 16 threads", storage: NVME, src: BENCH + " :: (`1.09 ms`)" }),
    "parquet.standalone.nvme_range": c("12.1–42.4", "x", { scale: "standalone reader cases", storage: NVME, baseline: "parquet-rs", src: BENCH + " :: **42.4×**; " + BENCH + " :: **12.1×**" }),
    "lazy.files": c("1,000", "files", { scale: "lazy small-file table", machine: "", src: BENCH + " :: **1,000-file lazy table open**" }),
    "lazy.eager_gets": c("0", "GETs", { scale: "lazy small-file table", machine: "", src: BENCH + " :: **0 eager metadata GETs**" }),
    "vortex.initial_read_mib": c("1", "MiB", { scale: "constant", storage: "object storage, file size unknown", machine: "", src: "crates/scandal-vortex/src/lib.rs :: pub const OBJECT_STORE_INITIAL_READ_SIZE: u32 = 1 << 20;", note: "Used when the file size is unknown and the registered coalescing distance is at least 512 KiB (crates/scandal-vortex/src/builder.rs)." }),
    "vortex.morsel_rows": c("16,384", "rows", { scale: "constant", machine: "", src: "crates/scandal-vortex/src/lib.rs :: DEFAULT_CHUNK_ROWS as DEFAULT_VORTEX_MORSEL_ROWS; crates/scandal/src/kernel/morsel/mod.rs :: pub const DEFAULT_CHUNK_ROWS: u64 = 16_384;" }),

    // ---- Interface and hosts ----
    "host.sync_pull_pct": c("0.4", "%", { scale: "raw Scan vs adapter", storage: NVME, text: "+0.4%", src: MXN + " :: `SyncPullScanner` **`+0.4%`", note: "Wave-log figure; CAPABILITIES.md prints the stream overhead only." }),
    "host.stream_pct": c("0.7–4.6", "%", { scale: "raw Scan vs adapter", storage: NVME, text: "+0.7–4.6%", src: CAP + " :: `+0.7%–+4.6%` stream overhead" }),

    // ---- Planning ----
    "dynfilter.nvme.speedup": c("16.5", "x", { scale: "6M-row Vortex lineitem, 0.1% join, 8 threads", storage: NVME, baseline: "unpruned scan", src: BENCH + " :: **16.5×** faster" }),
    "dynfilter.nvme.bytes_ratio": c("70", "x", { scale: "6M-row Vortex lineitem, 0.1% join, 8 threads", storage: NVME, baseline: "unpruned scan", src: BENCH + " :: **70×** fewer bytes" }),
    "dynfilter.zones_pruned": c("725", "zones", { scale: "6M-row Vortex lineitem, 0.1% join", storage: NVME, text: "725 of 733", src: BENCH + " :: `725 / 733` zones pruned mid-flight" }),
    "limit100.nvme.speedup": c("35.6", "x", { scale: "6M-row Vortex lineitem, LIMIT 100", storage: NVME, baseline: "full scan", src: BENCH + " :: **35.6×** faster" }),
    "limit100.nvme.bytes_ratio": c("222", "x", { scale: "6M-row Vortex lineitem, LIMIT 100", storage: NVME, baseline: "full scan", src: BENCH + " :: **222×** fewer bytes" }),
    "s3.ttfb_ms": c("30", "ms", { scale: "simulated S3 profile", storage: "in-process throttled object store", machine: "", src: BENCH + " :: `30 ms` time-to-first-byte (TTFB)" }),
    "q6.rg_rows": c("1,000,000", "rows", { scale: "Q6 model", machine: "", tag: "I", src: "docs/explainer/data.js :: zoneRows: 8192, rgRows: 1000000" }),
    "q6.zone_rows": c("8,192", "rows", { scale: "Q6 model", machine: "", tag: "I", src: "docs/explainer/data.js :: zoneRows: 8192, rgRows: 1000000" }),
    "probe.cache.data_mib": c("32", "MiB", { scale: "default probe S3-FIFO data tier", machine: "", tag: "M", src: "crates/scandal/src/probe/cache.rs :: Self::for_block_size(scheduler, 32 << 20, 8 << 20, 256 << 10)" }),
    "probe.cache.pinned_mib": c("8", "MiB", { scale: "default probe S3-FIFO pinned tier", machine: "", tag: "M", src: "crates/scandal/src/probe/cache.rs :: Self::for_block_size(scheduler, 32 << 20, 8 << 20, 256 << 10)" }),
    "probe.s3.wave_ids": c("1,000", "row ids", { scale: "point-lookup bench", machine: "", tag: "M", src: "crates/scandal-bench/benches/probe_bench.rs :: const WAVE_LEN: usize = 1_000;" }),
    "method.datafusion": c("56", "", { scale: "DataFusion version", machine: "", tag: "M", src: "Cargo.toml :: datafusion = { version = \"56.0.0\"" }),
    "method.duckdb": c("2.0.0", "", { scale: "DuckDB version used for host results", machine: "", tag: "M", src: BENCH + " :: DuckDB `v2.0.0` `read_parquet`", note: "The previous results used 1.5.2." }),
    "method.vortex_rev": c("f76cabae", "", { scale: "Vortex revision the workspace builds against", machine: "", tag: "M", src: "Cargo.toml :: rev = \"f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f\"" }),
    "method.ttfb_ms": c("30", "ms", { scale: "simulated S3", machine: "", tag: "M", src: BENCH + " :: `30 ms` time-to-first-byte (TTFB)" }),
    "method.bandwidth_mib_s": c("100", "MiB/s", { scale: "simulated S3", machine: "", tag: "M", src: BENCH + " :: `100 MiB/s` throughput" }),
    "method.bdp_mib": c("3", "MiB", { scale: "DataFusion simulated S3 burst credit", machine: "", tag: "M", src: BENCH + " :: `3 MiB` token bucket", note: "The initial credit equals 30 ms of transfer at 100 MiB/s." }),
    "method.scandal_df_gap_kib": c("256", "KiB", { scale: "ScanDAL DataFusion adapter coalescing gap, object storage", machine: "", tag: "M", src: "crates/scandal-datafusion-adapter/src/provider/config.rs :: CoalesceConfig::new(256 * 1024, 16 * 1024 * 1024)", note: "16 MiB maximum read and a 64 KiB unconditional gap; beyond 64 KiB a merge must keep the span within twice its useful bytes." }),
    "parquet.page_rows": c("8,192", "rows", { scale: "benchmark Parquet data page row limit", machine: "", tag: "M", src: "crates/scandal-bench/src/tpch_gen.rs :: set_data_page_row_count_limit(8_192)" }),
    "method.coalesce_mib": c("1", "MiB", { scale: "object_store default coalescing gap", machine: "", tag: "M", src: BENCH + " :: vs `object_store` `1 MiB` gap", note: "Applies to baseline engines through get_ranges (no size cap). ScanDAL's driver issues one get_opts per scheduler read and does not use this merge." }),
    "method.rg_rows": c("1,000,000", "rows", { scale: "bench Parquet row group, TPC-H SF=1 S3 example", machine: "", tag: "M", src: BENCH + " :: --parquet-rg-rows 1000000 --df-pushdown-filters false" }),
    "method.rg_rows_default": c("122,880", "rows", { scale: "bench Parquet row group, generator and harness default", machine: "", tag: "M", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: let mut parquet_rg_rows = 122_880usize;", note: "The NVMe, SF=10 and ClickBench runs predate the --parquet-rg-rows flag and used this size." }),
    "method.df_pushdown_filters": c("false", "", { scale: "DataFusion pushdown_filters in the simulation example (its default)", machine: "", tag: "M", src: BENCH + " :: --df-pushdown-filters false", note: "The harness flag --df-pushdown-filters defaults to false (datafusion_tpch_clickbench.rs). Earlier sweeps, including the NVMe, SF=10 and ClickBench tables, hard-coded true." }),

    // ---- Execution ----
    "session.before_ms": c("15.48", "ms", { scale: "clickbench_like scan", storage: NVME, src: NOTES + " :: (`15.48 ms -> 1.37 ms` = `11.3×` win)", note: "Historical wave-log figure." }),
    "session.after_ms": c("1.37", "ms", { scale: "clickbench_like scan", storage: NVME, src: NOTES + " :: `15.48 ms -> 1.37 ms`", note: "Historical wave-log figure." }),
    "session.cpu_pct": c("74", "%", { scale: "clickbench_like scan", storage: NVME, src: NOTES + " :: (`74%` of scan CPU)" }),

    // ---- I/O ----
    "micro.coalesce_ns": c("251", "ns", { scale: "Read coalescing, 5,000 candidates", storage: MEM, src: NOTES + " :: | Read coalescing (5,000 candidates) | — | `251 ns`" }),
    "micro.scheduler_before_us": c("6.89", "µs", { scale: "IoScheduler hot path", storage: MEM, src: NOTES + " :: | `IoScheduler` hot path | `6.89 µs` | `526 ns`" }),
    "micro.scheduler_after_ns": c("526", "ns", { scale: "IoScheduler hot path", storage: MEM, src: NOTES + " :: `526 ns`" }),
    "micro.readbatch_allocs_before": c("1,677", "allocations", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: **`1,677 → 9` allocations" }),
    "micro.readbatch_allocs_after": c("9", "allocations", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: `1,677 → 9` allocations" }),
    "micro.readbatch_before_ms": c("2.21", "ms", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: **`2.21 ms → 302 µs`" }),
    "micro.readbatch_after_us": c("302", "µs", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: `2.21 ms → 302 µs`" }),
    "fault.requests": c("580", "HTTP requests", { scale: "loopback fault test", machine: "", tag: "M", src: BENCH + " :: across 580 requests" }),
    "fault.retries_ratio": c("10.7–16", "x", { scale: "4 reader queries, TCP resets every 7th request", storage: "loopback HTTP with reset injection", baseline: "parquet-rs", src: BENCH + " :: **10.7×–16×** fewer total retries" }),
    "fault.resets": c("82", "resets", { scale: "580 HTTP requests", storage: "loopback HTTP with reset injection", src: BENCH + " :: **82 / 82** resets recovered cleanly" }),
    "fault.recovered": c("82", "resets", { scale: "580 HTTP requests", storage: "loopback HTTP with reset injection", text: "82 of 82", src: BENCH + " :: **82 / 82** resets recovered cleanly with `0` hangs" }),

    // ---- Access patterns ----
    "sorted_probe.e2e.zones_skipped_pct": c("81.3", "%", { scale: "0.1% keys, Int64, 16 zones (crates/scandal-vortex/src/tests/sorted_probe_e2e.rs)", src: NOTES + " :: **`81.3%` zones skipped (13/16)**", note: "Small e2e case. Do not pair with the 19.0× SF1 figure." }),
    "sorted_probe.sf1.zones_skipped": c("727", "zones", { scale: "0.01% keys, 6M-row Vortex lineitem", text: "727 of 733", src: BENCH + " :: (`727/733` zones skipped)" }),
    "sorted_probe.sf1.speedup": c("19.0", "x", { scale: "0.01% keys, 6M-row Vortex lineitem, 8 threads", storage: NVME, baseline: "full scan", src: BENCH + " :: **19.0×** faster NVMe (`0.63 ms`)" }),
    "sorted_probe.exclude.skipped_pct": c("99.2", "%", { scale: "anti-join, 0.01% keys, 6M rows", src: BENCH + " :: Skips **`99.2%`** of key blocks" }),
    "merge.passthrough": c("6", "zones", { scale: "crates/scandal-vortex/src/tests/merge_e2e.rs", text: "6 of 10", src: MXN + " :: `6/10` 0-decode `PassthroughZone`s" }),
    "merge.gets": c("12", "GETs", { scale: "crates/scandal-vortex/src/tests/merge_e2e.rs, LastWriteWins", baseline: "naive merge", src: MXN + " :: **`2.75×` fewer GETs (`12` vs `33`)**" }),
    "merge.gets_baseline": c("33", "GETs", { scale: "crates/scandal-vortex/src/tests/merge_e2e.rs", baseline: "naive merge", src: MXN + " :: (`12` vs `33`)" }),
    "merge.compaction_passthrough_pct": c("68", "%", { scale: "8-way sorted merge, 1.05M rows", src: BENCH + " :: (`68%` `PassthroughZone`s)" }),
    "merge.writer.keepall": c("3.21", "x", { scale: "4-way Vortex LSM compaction, 524K rows", storage: NVME, src: BENCH + " :: **3.21×** (`KeepAll`) / **4.08×** (`LastWriteWins`, **`746.3 MiB/s`**) faster than decode+re-encode compaction" }),
    "merge.writer.lww": c("4.08", "x", { scale: "4-way Vortex LSM compaction, 524K rows", storage: NVME, src: BENCH + " :: (`LastWriteWins`, **`746.3 MiB/s`**)" }),
    "merge.dfpq.lww80.df_ms": c("28.00", "ms", { scale: "4-way LSM compaction, LastWriteWins, single-key i64, 524K rows, 80% disjoint", storage: NVME, baseline: "DataFusion 56 + Parquet", src: BENCH + " :: `80%` disjoint: DF+PQ `28.00 ms` vs ScanDAL **`15.66 ms`**" }),
    "merge.dfpq.lww80.scandal_ms": c("15.66", "ms", { scale: "4-way LSM compaction, LastWriteWins, single-key i64, 524K rows, 80% disjoint", storage: NVME, src: BENCH + " :: `80%` disjoint: DF+PQ `28.00 ms` vs ScanDAL **`15.66 ms`**", note: "52 zones passed through without decoding." }),
    "merge.dfpq.lww80.ratio": c("1.79", "x", { scale: "4-way LSM compaction, LastWriteWins, single-key i64, 524K rows, 80% disjoint", storage: NVME, baseline: "DataFusion 56 + Parquet", tag: "D", src: BENCH + " :: `80%` disjoint: DF+PQ `28.00 ms` vs ScanDAL **`15.66 ms`**", note: "28.00 / 15.66 = 1.79. BENCHMARKS.md prints 1.79×–2.39× and does not say where the upper bound comes from, so only the ratio of the two printed times is used." }),
    "merge.writer.lww_mib_s": c("746.3", "MiB/s", { scale: "4-way Vortex LSM compaction, 524K rows", storage: NVME, src: BENCH + " :: **`746.3 MiB/s`**" }),
    "merge.sorted8.ms": c("3.26", "ms", { scale: "8-way sorted merge, last write wins, 1.05M rows", storage: NVME, src: BENCH + " :: `3.26 ms` vs `17.36 ms` 20-thread naive merge" }),
    "merge.sorted8.naive_ms": c("17.36", "ms", { scale: "8-way sorted merge, last write wins, 1.05M rows", storage: NVME, baseline: "20-thread naive merge", src: BENCH + " :: `3.26 ms` vs `17.36 ms` 20-thread naive merge" }),
    "deletes.50.before_ms": c("9.66", "ms", { scale: "6M rows, 50% deleted", storage: NVME, baseline: "bit-by-bit iteration", src: NOTES + " :: **`9.66 ms -> 0.98 ms`", note: "Wave-log before/after." }),
    "deletes.50.after_ms": c("0.98", "ms", { scale: "6M rows, 50% deleted", storage: NVME, src: BENCH + " :: `0.98 ms` at 50% deletes" }),
    "deletes.0.ms": c("1.18", "ms", { scale: "6M rows, 0% deleted", storage: NVME, src: NOTES + " :: `0%` undeleted scan at `1.18 ms`" }),
    "deletes.99.before_ms": c("6.25", "ms", { scale: "6M rows, 99% deleted", storage: NVME, src: NOTES + " :: **`6.25 ms -> 0.37 ms`", note: "Wave-log before/after." }),
    "deletes.99.after_ms": c("0.37", "ms", { scale: "6M rows, 99% deleted", storage: NVME, src: BENCH + " :: `0.37 ms` at 99% deletes" }),
    "deletes.1.overhead_ms": c("0.03", "ms", { scale: "6M rows, 1% deleted", storage: NVME, text: "+0.03", src: BENCH + " :: `+0.03 ms` (`1.02×`) overhead at 1% deletes" }),
    "split.skew": c("5.8", "x", { scale: "crates/scandal-bench/tests/splitter_e2e.rs", src: MXN + " :: balances `5.8×` skewed mixed Vortex + Parquet files" }),
    "split.rows": c("2,000", "rows", { scale: "crates/scandal-bench/tests/splitter_e2e.rs", src: MXN + " :: into exact `2,000`-row splits" }),
    "split.child_expansions": c("0", "child expansions", { scale: "crates/scandal-bench/tests/splitter_e2e.rs", src: MXN + " :: `0` child shard expansions" })
  };

  // ---- Q6 derived values (thread.q6). Computed with Fig.q6Zones' formula; the smoke test re-checks. ----
  var dq = { scale: "Illustrative Q6 date layout", machine: "", tag: "D" };
  function d(raw, unit, note, extra) { var o = Object.assign({}, dq, extra || {}); o.note = note; o.src = "docs/explainer/data.js :: rows: 6000008, orderGroups: 214286, linesPerGroup: 28; docs/explainer/fig.js :: Fig.q6Zones = function (opts)"; return c(raw, unit, o); }
  Object.assign(canon, {
    "q6.rows": d("6,000,008", "rows", "214,286 order groups × 28 line items"),
    "q6.columns_touched": d("4", "columns", "l_shipdate, l_discount, l_quantity, l_extendedprice of 15 (the generator omits l_comment)"),
    "q6.zones.total": d("733", "zones", "ceil(6,000,008 / 8,192)"),
    "q6.zones.kept": d("140", "zones", "zones whose l_shipdate range meets [8766, 9131)"),
    "q6.zones.skipped": d("593", "zones", "733 - 140"),
    "q6.zones.contained": d("82", "zones", "zones entirely inside [8766, 9131) in the date model"),
    "q6.zones.fringe": d("58", "zones", "kept zones that straddle a date bound"),
    "q6.zones.kept_pct": d("19.1", "%", "140 / 733"),
    "q6.rows_kept": d("1,146,880", "rows", "140 zones × 8,192"),
    "q6.rg.total": d("7", "row groups", "ceil(6,000,008 / 1,000,000): six of 1,000,000 rows and a last one of 8 rows. The last group is partial"),
    "q6.rg.kept": d("2", "row groups", "row groups whose l_shipdate range meets [8766, 9131): the second (8436 to 8930) and the third (8837 to 9330). Neither lies wholly inside the year, so neither can be proved in. Both straddle a date boundary"),
    "q6.rows_date": d("911,000", "rows", "about 910,983: rows with 8766 <= l_shipdate < 9131 (15.2%)", { text: "911,000" }),
    "q6.date_pct": d("15.2", "%", "365 / 2,404 days, smoothed by the 1..90 ship offset"),
    "q6.disc_values": d("3", "of 11", "DISC_RATES 0.05, 0.06, 0.07 of 0.00..0.10", { text: "3 of 11" }),
    "q6.disc_pct": d("27.3", "%", "3 / 11"),
    "q6.qty_pct": d("46", "%", "23 of 50 uniform quantities; ignores heavy Q18 orders (approximate)"),
    "q6.rows_out": d("114,000", "rows", "911,000 × 3/11 × 23/50 ≈ 114,000 (approximate)"),
    "q6.rows_out_pct": d("1.9", "%", "114,000 / 6,000,008 (approximate)")
  });

  var data = {
    meta: {
      machine: MACHINE,
      vortexRev: "f76cabae",
      datafusion: "56",
      duckdb: "2.0.0",
      s3Profile: "The DataFusion benchmark simulates 30 ms to first byte and 100 MiB/s shared bandwidth with 3 MiB of burst credit.",
      getCounting: "A GET is one successful get_opts on the simulated store. Baseline engines reach it through object_store's get_ranges, which merges ranges whose gap is at most 1 MiB (no size cap) before each get_opts, so one baseline GET is one merged span inside one get_ranges call and merging never crosses calls. ScanDAL's driver issues one get_opts per scheduler read, so one ScanDAL GET is one coalesced physical read. Gap bytes inside a merged span are counted as bytes. An untimed warmup caches footers for every engine and counters reset before timed iterations, so counts are steady-state data GETs. Counts from before the simulator change (405, 4,103, 21,380) counted every range as a GET and must not be compared with current counts.",
      updated: "2026-12-08"
    },

    canon: canon,

    // Benchmark labels. `series` is the fixed chart-series slot (Fig.seriesClass(id) -> "is-series-N").
    // Ids are stable; only the display text carries the product name (ScanDAL, on Vortex as its substrate).
    labels: {
      "scandal-df-vx": { long: "ScanDAL (Vortex files) on DataFusion", short: "ScanDAL · Vortex", series: 1 },
      "scandal-df-pq": { long: "ScanDAL (Parquet files) on DataFusion", short: "ScanDAL · Parquet", series: 2 },
      "vortex-datafusion": { long: "vortex-datafusion (the upstream Vortex reader for DataFusion, baseline)", short: "vortex-datafusion", series: 3 },
      "df-parquet": { long: "DataFusion's built-in Parquet scan", short: "DataFusion Parquet", series: 4 },
      "parquet-rs": { long: "parquet-rs Arrow reader", short: "parquet-rs", series: 5 },
      "duckdb-read-parquet": { long: "DuckDB read_parquet", short: "DuckDB read_parquet", series: 6 },
      "duckdb-db": { long: "DuckDB native .duckdb storage", short: "DuckDB .duckdb", series: 4 },
      "scandal-vortex": { long: "ScanDAL (Vortex files), no engine", short: "ScanDAL · Vortex", series: 1 },
      "scandal-pq-vs-parquet-rs": { long: "ScanDAL (Parquet files) vs parquet-rs", short: "ScanDAL · Parquet", series: 2 },
      "scandal-duckdb": { long: "ScanDAL on DuckDB vs DuckDB read_parquet", short: "ScanDAL · DuckDB", series: 1 },
      "scandal-duckdb-vx": { long: "ScanDAL (Vortex files) on DuckDB", short: "ScanDAL · Vortex", series: 1 },
      "scandal-duckdb-pq": { long: "ScanDAL (Parquet files) on DuckDB", short: "ScanDAL · Parquet", series: 2 },
      "scandal-duckdb-db": { long: "ScanDAL (.duckdb files, pure Rust) on DuckDB", short: "ScanDAL · .duckdb", series: 3 },
      "vortex-v1": { long: "Vortex file reader v1", short: "Vortex v1", series: 3 },
      "vortex-v2": { long: "Vortex file reader v2 (scan_file)", short: "Vortex v2", series: 4 }
    },

    // Prefixes for code-reference checks.
    crateMap: [
      { label: "vortex-scan", paths: ["crates/scandal/src/plan/", "crates/scandal/src/compile/", "crates/scandal/src/scan/", "crates/scandal/src/probe/", "crates/scandal/src/merge/", "crates/scandal/src/split/", "crates/scandal/src/sync/", "crates/scandal/src/kernel/", "crates/scandal/src/morsel/", "crates/scandal/src/lib.rs"] },
      { label: "vortex-io", paths: ["crates/scandal/src/io/", "crates/scandal/src/budget/"] },
      { label: "vortex-scan (host)", paths: ["crates/scandal/src/host/"] },
      { label: "vortex-layout", paths: ["crates/scandal-vortex/"] },
      { label: "vortex-parquet (proposed)", paths: ["crates/scandal-parquet/"] },
      { label: "experimental", paths: ["crates/scandal-iceberg/", "crates/scandal-duckdb-format/"] },
      { label: "vortex-datafusion", paths: ["crates/scandal-datafusion/"] },
      { label: "vortex-duckdb", paths: ["crates/scandal-duckdb/"] },
      { label: "scandal-ffi", paths: ["crates/scandal-ffi/"] },
      { label: "upstream gap", paths: ["docs/UPSTREAM_VORTEX.md"] }
    ],

    // Nodes in the illustrative integration graph in Figure 1.3.
    formats: [
      { id: "vortex", name: "Vortex" },
      { id: "parquet", name: "Parquet" },
      { id: "iceberg", name: "Iceberg" },
      { id: "duckdb", name: ".duckdb" }
    ],
    hosts: [
      { id: "datafusion", name: "DataFusion" },
      { id: "duckdb", name: "DuckDB" },
      { id: "clickhouse", name: "ClickHouse" },
      { id: "spark-trino", name: "Spark / Trino" },
      { id: "velox", name: "Velox" },
      { id: "gpu", name: "GPU engines" }
    ],

    // Q6 model inputs. The measured comparison is separate.
    thread: {
      q6: {
        sql: "SELECT SUM(l_extendedprice * l_discount) AS revenue\nFROM lineitem\nWHERE l_shipdate >= 8766 AND l_shipdate < 9131\n  AND l_discount >= 0.05 AND l_discount <= 0.07\n  AND l_quantity < 24.0",
        setup: "Illustrative Q6 layout for the interactive figures. Measured NVMe times come from a separate run.",
        endpointNote: "On NVMe the Vortex file through ScanDAL takes 1.67 ms, compared with 4.88 ms on Parquet and 7.39 ms with DataFusion’s built-in Parquet scan.",
        // Illustrative inputs for Fig.q6Zones and Fig.zoneStrip.
        rows: 6000008, orderGroups: 214286, linesPerGroup: 28, ordersPerGroup: 7,
        zoneRows: 8192, rgRows: 1000000, morselRows: 16384,
        dayMin: 8035, daySpan: 2404, jitter: 5, shipLo: 8766, shipHi: 9131, shipOffMin: 1, shipOffMax: 90,
        discRates: [0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10], discLo: 0.05, discHi: 0.07,
        qtyMax: 50, qtyLt: 24,
        stages: [
          { n: 0, title: "Request", chapters: ["why", "interface"],
            what: "What the engine asks the scan for: the columns it needs, the filters it can push down, and what stays with the engine.",
            numbers: [{ tag: "D", key: "q6.columns_touched", text: "4 of 15 columns touched" }] },
          { n: 1, title: "File and plan", chapters: ["vortex", "interface"],
            what: "How the format describes the file as a plan.",
            numbers: [{ tag: "D", key: "q6.rows", text: "6,000,008 rows" }, { tag: "D", key: "q6.rg.total", text: "Parquet: 7 row groups of up to 1,000,000" }, { tag: "D", key: "q6.zones.total", text: "Vortex: 733 zones of 8,192 rows" }] },
          { n: 2, title: "Pruning", chapters: ["plan"],
            what: "Which parts of the file the filters rule out from statistics before any column data is read.",
            numbers: [{ tag: "D", key: "q6.rg.kept", text: "Parquet row groups: 2 of 7 kept" }, { tag: "D", key: "q6.zones.kept", text: "Vortex zones: 140 of 733 kept" }] },
          { n: 3, title: "Decode", chapters: ["execution"],
            what: "In what order the surviving columns are decoded and how each filter narrows the rows that reach the next column.",
            numbers: [{ tag: "D", key: "q6.date_pct", text: "15.2% pass the date filter" }, { tag: "D", key: "q6.disc_pct", text: "27.3% pass discount" }, { tag: "D", key: "q6.qty_pct", text: "about 46% pass quantity" }, { tag: "D", key: "q6.rows_out_pct", text: "about 1.9% of rows out" }] },
          { n: 4, title: "I/O schedule", chapters: ["io"],
            what: "Which byte ranges are announced and fetched, how the scheduler merges them, and how many requests reach storage.",
            numbers: [{ tag: "D", key: "q6.pq.rule_reads", text: "2 modeled reads with all four columns announced" }] },
          { n: 5, title: "Result", chapters: ["index", "evidence"],
            what: "What the host receives and how the end-to-end time compares with the baseline and with the other file format.",
            numbers: [{ tag: "M", key: "q6.nvme.scandal_vx.ms", text: "1.67 ms on Vortex (NVMe)" }, { tag: "M", key: "q6.nvme.scandal_pq.ms", text: "4.88 ms on Parquet (NVMe)" }] }
        ]
      }
    },

    // NVMe per-query records from BENCHMARKS.md, SF=1, 122,880-row groups and pushdown_filters = true.
    tpch: {
      queries: 22,
      perQuery: [
      { q: 1,
        nvme: { vx_ms: 20.5, pq_ms: 22.37, df_parquet_ms: 20, vortex_df_ms: null, speedup_pq: 0.89, speedup_vx: 0.98 } },
      { q: 2,
        nvme: { vx_ms: 8.8, pq_ms: 11.82, df_parquet_ms: 11.59, vortex_df_ms: null, speedup_pq: 0.98, speedup_vx: 1.32 } },
      { q: 3,
        nvme: { vx_ms: 4.8, pq_ms: 6.84, df_parquet_ms: 10.05, vortex_df_ms: null, speedup_pq: 1.47, speedup_vx: 2.09 } },
      { q: 4,
        nvme: { vx_ms: 2.58, pq_ms: 2.65, df_parquet_ms: 4.76, vortex_df_ms: null, speedup_pq: 1.8, speedup_vx: 1.84 } },
      { q: 5,
        nvme: { vx_ms: 5.44, pq_ms: 6.58, df_parquet_ms: 11.37, vortex_df_ms: null, speedup_pq: 1.73, speedup_vx: 2.09 } },
      { q: 6,
        nvme: { vx_ms: 1.67, pq_ms: 4.88, df_parquet_ms: 7.39, vortex_df_ms: null, speedup_pq: 1.51, speedup_vx: 4.43 } },
      { q: 7,
        nvme: { vx_ms: 11.09, pq_ms: 17.24, df_parquet_ms: 19.19, vortex_df_ms: null, speedup_pq: 1.11, speedup_vx: 1.73 } },
      { q: 8,
        nvme: { vx_ms: 10.32, pq_ms: 14.87, df_parquet_ms: 21.73, vortex_df_ms: null, speedup_pq: 1.46, speedup_vx: 2.11 } },
      { q: 9,
        nvme: { vx_ms: 19.4, pq_ms: 36.07, df_parquet_ms: 34.79, vortex_df_ms: null, speedup_pq: 0.96, speedup_vx: 1.79 } },
      { q: 10,
        nvme: { vx_ms: 10.62, pq_ms: 10.09, df_parquet_ms: 23.48, vortex_df_ms: null, speedup_pq: 2.33, speedup_vx: 2.21 } },
      { q: 11,
        nvme: { vx_ms: 5.4, pq_ms: 8.36, df_parquet_ms: 7.76, vortex_df_ms: null, speedup_pq: 0.93, speedup_vx: 1.44 } },
      { q: 12,
        nvme: { vx_ms: 4.82, pq_ms: 8.57, df_parquet_ms: 10.46, vortex_df_ms: null, speedup_pq: 1.22, speedup_vx: 2.17 } },
      { q: 13,
        nvme: { vx_ms: 6.83, pq_ms: 8.48, df_parquet_ms: 10.61, vortex_df_ms: null, speedup_pq: 1.25, speedup_vx: 1.55 } },
      { q: 14,
        nvme: { vx_ms: 2.27, pq_ms: 3.57, df_parquet_ms: 10.16, vortex_df_ms: null, speedup_pq: 2.85, speedup_vx: 4.48 } },
      { q: 15,
        nvme: { vx_ms: 4.69, pq_ms: 7.38, df_parquet_ms: 14.29, vortex_df_ms: null, speedup_pq: 1.94, speedup_vx: 3.05 } },
      { q: 16,
        nvme: { vx_ms: 5.9, pq_ms: 6.64, df_parquet_ms: 9.31, vortex_df_ms: null, speedup_pq: 1.4, speedup_vx: 1.58 } },
      { q: 17,
        nvme: { vx_ms: 10.62, pq_ms: 26.98, df_parquet_ms: 24.26, vortex_df_ms: null, speedup_pq: 0.9, speedup_vx: 2.28 } },
      { q: 18,
        nvme: { vx_ms: 56.83, pq_ms: 67.57, df_parquet_ms: 64.15, vortex_df_ms: null, speedup_pq: 0.95, speedup_vx: 1.13 } },
      { q: 19,
        nvme: { vx_ms: 6.87, pq_ms: 25.85, df_parquet_ms: 20.48, vortex_df_ms: null, speedup_pq: 0.79, speedup_vx: 2.98 } },
      { q: 20,
        nvme: { vx_ms: 6.32, pq_ms: 10.1, df_parquet_ms: 13.79, vortex_df_ms: null, speedup_pq: 1.37, speedup_vx: 2.18 } },
      { q: 21,
        nvme: { vx_ms: 16.61, pq_ms: 26.93, df_parquet_ms: 25.83, vortex_df_ms: null, speedup_pq: 0.96, speedup_vx: 1.56 } },
      { q: 22,
        nvme: { vx_ms: 4.16, pq_ms: 5.79, df_parquet_ms: 7.35, vortex_df_ms: null, speedup_pq: 1.27, speedup_vx: 1.77 } }
      ]
    },

    // Reader and driver suites carried over from the pre-rewrite registry. Only parquet_vs_parquet_rs is reprinted
    // in BENCHMARKS.md section 4; the other suites are not in the current docs and are kept for the evidence figures.
    // Raw engine ids go through `labels`. Times are local NVMe wall times.
    suites: {
      parquet_vs_parquet_rs: { engine: "scandal-pq-vs-parquet-rs", baseline: "parquet-rs", cases: [
        { id: "sf1_flt", label: "TPC-H SF=1 selective filter, 6M rows", nvme_ms: 0.49, nvme_base_ms: 20.78 },
        { id: "statpopgen", label: "Nested List<i32>, 5,000 × 4,000", nvme_ms: 0.81, nvme_base_ms: 30.58 },
        { id: "cb_like", label: "ClickBench URL LIKE, 10M rows", nvme_ms: 16.65, nvme_base_ms: 247.95 },
        { id: "cb_proj", label: "ClickBench 10M projection", nvme_ms: 10.50, nvme_base_ms: 127.44 },
        { id: "variant", label: "Shredded variant, 200K rows, 38 leaves", nvme_ms: 6.19, nvme_base_ms: 13.76 }
      ] },
      vortex_standalone: { engine: "scandal-vortex", baseline: "vortex-v1", cases: [
        { id: "sf1_proj", label: "TPC-H SF=1 lineitem scan, 6M rows, 16 threads", nvme_ms: 1.09, nvme_base_ms: 2.79 },
        { id: "sf1_agg", label: "TPC-H SF=1 aggregate from statistics, 6M rows", nvme_ms: 0.10, nvme_base_ms: 3.24, base_note: "vs vortex-v2" },
        { id: "statpopgen", label: "Nested List<i32>, 5,000 × 4,000, 8 threads", nvme_ms: 0.70, nvme_base_ms: 2.53 },
        { id: "wide_1k", label: "1,000-column table, 5 projected", nvme_ms: 0.55, nvme_base_ms: 1.60, base_note: "NVMe vs vortex-v2" }
      ] },
      clickbench_10m: { engine: "scandal-df-vx", cases: [
        { id: "cb_q1", label: "ClickBench Q1, selective filter, 10M rows", nvme_ms: 0.95, vortex_df_nvme_ms: 1.69 },
        { id: "cb_q29", label: "ClickBench Q29, GROUP BY user_id, 10M rows", nvme_ms: 16.92, vortex_df_nvme_ms: 17.94 },
        { id: "cb_q23", label: "ClickBench Q23, URL LIKE + GROUP BY, 10M rows (Parquet file)", nvme_ms: 25.56, df_parquet_nvme_ms: 26.43 },
        { id: "cb_q20", label: "ClickBench Q20, substring scan, 10M rows", nvme_ms: 15.14, df_parquet_nvme_ms: 19.82 }
      ] },
      drivers: { cases: [
        { id: "semijoin_vx", label: "Sorted semi-join, 0.01% keys, 6M-row Vortex file, 8 threads", nvme_ms: 0.63, nvme_base_ms: 11.97, base: "full scan" },
        { id: "semijoin_pq", label: "Sorted semi-join, 0.01% keys, 6M-row Parquet file, 8 threads", nvme_ms: 2.76, nvme_base_ms: 22.42, base: "full scan" },
        { id: "merge_lww", label: "8-way sorted merge, last write wins, 1.05M rows", nvme_ms: 3.26, nvme_base_ms: 17.36, base: "20-thread naive merge" },
        { id: "probe_vx", label: "Point lookups, 1,000 row ids, Vortex file, warm p50 (earlier run)", nvme_ms: 0.43, nvme_base_ms: 0.42, base: "uncached probe" },
        { id: "probe_pq", label: "Point lookups, 1,000 row ids, Parquet file, warm p50", nvme_ms: 1.87, nvme_base_ms: 2.48, base: "uncached probe" },
        { id: "dynfilter", label: "Mid-scan runtime filter, 0.1% join, 6M-row Vortex file, 8 threads", nvme_ms: 0.93, nvme_base_ms: 15.38, base: "unpruned scan" },
        { id: "limit100", label: "SELECT * LIMIT 100, 6M-row Vortex file", nvme_ms: 0.29, nvme_base_ms: 10.32, base: "full scan" }
      ] }
    }
  };

  window.SCANDAL_EXPLAINER_DATA = data;
})();
