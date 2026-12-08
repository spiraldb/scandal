// The ScanDAL explainer: every number shown on any page.
// Classic script (works from file://). Global: window.SCANDAL_EXPLAINER_DATA.
//
// Rules
// - Prose reads numbers only through `canon` keys: <span class="num" data-num="KEY">fallback</span>.
// - Figures read `canon`, `thread.q6`, `tpch.perQuery` and `suites` via ctx.data in Fig.mount.
// - Each canon entry: { v, text, unit, scale, storage, baseline, machine, src, tag?, note? }.
//   `v` is the number (or [lo, hi] for a range, a string for a version, or null when no source records it).
//   `text` is the exact display string data-num renders. `src` is "<repo file> :: <exact substring>" (or
//   "<file>:<line> :: <snippet>" for code); several sources are joined with "; ". tools/smoke.js and the
//   registry audit check that every substring exists in the current file.
//   `tag` is "M" (measured, from repo docs), "D" (derived; arithmetic in `note`) or "I" (illustrative).
// - Key names: <workload>.<scale>.<storage>.<engine>.<metric>, e.g. tpch.sf1.s3.df_parquet.total_s.
//   Engines: df_parquet (DataFusion's built-in Parquet scan), scandal_pq / scandal_vx (ScanDAL on a Parquet /
//   Vortex file), vortex_df (vortex-datafusion), read_parquet / duckdb_db (DuckDB native), scandal_db (.duckdb).
// - GET counts: since the simulator change (74cd17a) a baseline GET is one 1 MiB-gap-merged span inside one
//   object_store get_ranges call, and a ScanDAL GET is one scheduler read. Never compare them with the old
//   per-range counts (405, 4,103, 21,380).
// - Raw benchmark ids (scandal-df-vx, df-parquet, ...) appear only as keys; render them through
//   `labels` (Fig.label(id) / <span data-label="id">).
// - No colours here. Series colours come from labels[id].series -> .is-series-N in styles.css.
(function () {
  "use strict";

  var MACHINE = "Apple M5 Max";
  var S3 = "simulated S3 (50 ms first byte, 100 MiB/s)";
  var S3H = "simulated S3 over an HTTP range server (50 ms first byte, 100 MiB/s)";
  var NVME = "local NVMe";
  var MEM = "in memory";
  var CODE = "code at develop b73d573";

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
  var CB10M = "ClickBench, 10M rows, DataFusion 56";
  var DDB5 = "6M-row lineitem, 5 queries, DuckDB v2.0.0, 16 threads";
  var BASEGET = "A baseline GET is one 1 MiB-gap-merged span inside one object_store get_ranges call; a ScanDAL GET is one scheduler read.";

  var canon = {
    // ---- TPC-H SF=1 on simulated S3, all 22 queries (BENCHMARKS.md section 1) ----
    "tpch.sf1.s3.df_parquet.total_s": c("37.27", "s", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `37.27 s`", note: "DataFusion's built-in Parquet scan, sum of 22 medians." }),
    "tpch.sf1.s3.df_parquet.gets": c("2,005", "GETs", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `2,005` GETs", note: BASEGET + " The earlier per-range count was 21,380; the two are not comparable." }),
    "tpch.sf1.s3.df_parquet.mib": c("2,174", "MiB", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `2,174 MiB`", note: "Gap bytes inside merged spans are counted." }),
    "tpch.sf1.s3.scandal_pq.total_s": c("11.15", "s", { scale: SF1, storage: S3, src: BENCH + " :: `11.15 s` (**3.34×**)", note: "ScanDAL reading the same Parquet files." }),
    "tpch.sf1.s3.scandal_pq.gets": c("234", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `234` GETs (**8.6×** fewer)", note: "The wave log prints 234–241 across runs." }),
    "tpch.sf1.s3.scandal_pq.mib": c("1,115", "MiB", { scale: SF1, storage: S3, src: NOTES + " :: `1,115 MiB`" }),
    "tpch.sf1.s3.scandal_vx.total_s": c("6.73", "s", { scale: SF1, storage: S3, src: BENCH + " :: `6.73 s` (**5.54×**, 22/22 wins)", note: "ScanDAL reading Vortex files." }),
    "tpch.sf1.s3.scandal_vx.gets": c("211", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `211` GETs (**9.5×** fewer)" }),
    "tpch.sf1.s3.scandal_vx.mib": c("445", "MiB", { scale: SF1, storage: S3, src: BENCH + " :: `445 MiB` (**4.9×** less)", note: "The wave log prints 444.7 MiB." }),
    "tpch.sf1.s3.vortex_df.total_s": c("23.96", "s", { scale: SF1, storage: S3, baseline: "vortex-datafusion", src: NOTES + " :: `23.96 s`", note: "vortex-datafusion on Vortex files, the vendored upstream crate at Vortex f76cabae. Only the wave log records it; BENCHMARKS.md has no vortex-datafusion column." }),
    "tpch.sf1.s3.vortex_df.gets": c("511", "GETs", { scale: SF1, storage: S3, baseline: "vortex-datafusion", src: NOTES + " :: `511` GETs" }),
    "tpch.sf1.s3.vortex_df.mib": c("2,260", "MiB", { scale: SF1, storage: S3, baseline: "vortex-datafusion", src: NOTES + " :: `2,260 MiB`" }),
    "tpch.sf1.s3.ratio.total_vx_vs_df_parquet": c("5.54", "x", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: **5.54×**, 22/22 wins" }),
    "tpch.sf1.s3.ratio.total_pq_vs_df_parquet": c("3.34", "x", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `11.15 s` (**3.34×**)" }),
    "tpch.sf1.s3.ratio.total_vx_vs_vortex_df": c("3.56", "x", { scale: SF1, storage: S3, baseline: "vortex-datafusion", src: NOTES + " :: `3.56×` vs `vortex-datafusion`" }),
    "tpch.sf1.s3.ratio.gets_vx_vs_df_parquet": c("9.5", "x", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `211` GETs (**9.5×** fewer)", note: "2,005 / 211 = 9.50. Coalesced counts on both sides." }),
    "tpch.sf1.s3.ratio.gets_pq_vs_df_parquet": c("8.6", "x", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `234` GETs (**8.6×** fewer)", note: "2,005 / 234 = 8.57." }),
    "tpch.sf1.s3.ratio.mib_vx_vs_df_parquet": c("4.9", "x", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `445 MiB` (**4.9×** less)" }),
    "tpch.sf1.s3.ratio.mib_vx_vs_vortex_df": c("5.08", "x", { scale: SF1, storage: S3, baseline: "vortex-datafusion", src: NOTES + " :: **`5.08×` fewer MiB**" }),
    "tpch.sf1.s3.wins.vx": c("22", "", { scale: SF1, storage: S3, baseline: "df-parquet", text: "22/22", src: BENCH + " :: **22/22 wins**", note: "ScanDAL on the Vortex file beats DataFusion Parquet on every query. The Parquet file is also faster on all 22 (every PQ time in the S3 table is below its baseline)." }),
    "tpch.sf1.s3.dyn_pruned.vx_zones": c("4,194", "zones", { scale: SF1, storage: S3, src: BENCH + " :: **4,194** Vortex zones", note: "Dynamic join-filter pruning, summed over the sweep." }),
    "tpch.sf1.s3.dyn_pruned.pq_rgs": c("664", "row groups", { scale: SF1, storage: S3, src: BENCH + " :: **664** Parquet row groups" }),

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
    "tpch.sf10.s3.df_parquet.total_s": c("125.97", "s", { scale: SF10, storage: S3, baseline: "df-parquet", src: BENCH + " :: `125.97 s`" }),
    "tpch.sf10.s3.df_parquet.gets": c("18,231", "GETs", { scale: SF10, storage: S3, baseline: "df-parquet", src: BENCH + " :: `18,231` GETs", note: BASEGET }),
    "tpch.sf10.s3.scandal_pq.total_s": c("59.95", "s", { scale: SF10, storage: S3, src: BENCH + " :: `59.95 s` (**2.10×** sum / **3.15×** gm, 20/22 wins)" }),
    "tpch.sf10.s3.scandal_pq.gets": c("5,416", "GETs", { scale: SF10, storage: S3, src: BENCH + " :: `5,416` GETs (**3.4×** fewer)" }),
    "tpch.sf10.s3.scandal_vx.total_s": c("36.52", "s", { scale: SF10, storage: S3, src: BENCH + " :: `36.52 s` (**3.45×** sum / **4.64×** gm, 22/22 wins)" }),
    "tpch.sf10.s3.scandal_vx.gets": c("1,665", "GETs", { scale: SF10, storage: S3, src: BENCH + " :: `1,665` GETs (**11.0×** fewer)" }),
    "tpch.sf10.s3.ratio.sum_pq": c("2.10", "x", { scale: SF10, storage: S3, baseline: "df-parquet", src: BENCH + " :: (**2.10×** sum / **3.15×** gm, 20/22 wins)" }),
    "tpch.sf10.s3.ratio.geomean_pq": c("3.15", "x", { scale: SF10, storage: S3, baseline: "df-parquet", src: BENCH + " :: (**2.10×** sum / **3.15×** gm, 20/22 wins)" }),
    "tpch.sf10.s3.ratio.sum_vx": c("3.45", "x", { scale: SF10, storage: S3, baseline: "df-parquet", src: BENCH + " :: (**3.45×** sum / **4.64×** gm, 22/22 wins)" }),
    "tpch.sf10.s3.ratio.geomean_vx": c("4.64", "x", { scale: SF10, storage: S3, baseline: "df-parquet", src: BENCH + " :: (**3.45×** sum / **4.64×** gm, 22/22 wins)" }),
    "tpch.sf10.s3.ratio.gets_pq": c("3.4", "x", { scale: SF10, storage: S3, baseline: "df-parquet", src: BENCH + " :: (**3.4×** fewer)" }),
    "tpch.sf10.s3.ratio.gets_vx": c("11.0", "x", { scale: SF10, storage: S3, baseline: "df-parquet", src: BENCH + " :: (**11.0×** fewer)" }),
    "tpch.sf10.s3.wins.pq": c("20", "", { scale: SF10, storage: S3, baseline: "df-parquet", text: "20/22", src: BENCH + " :: 20/22 wins" }),
    "tpch.sf10.s3.wins.vx": c("22", "", { scale: SF10, storage: S3, baseline: "df-parquet", text: "22/22", src: BENCH + " :: 22/22 wins) · `1,665` GETs" }),

    // ---- Q6, the worked example (BENCHMARKS.md S3 row and NVMe row) ----
    "q6.s3.df_parquet.ms": c("1,322.5", "ms", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `1,322.5 ms` (`45` GETs)", note: "Measured. The previous registry derived 1,314 ms from 111.68 x 11.77." }),
    "q6.s3.df_parquet.gets": c("45", "GETs", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `1,322.5 ms` (`45` GETs)", note: BASEGET + " Under the old per-range count the same query read 405; the two are different units." }),
    "q6.s3.scandal_pq.ms": c("110.2", "ms", { scale: SF1, storage: S3, src: BENCH + " :: `110.2 ms` (`1` GET)", note: "The Parquet file through ScanDAL. This is the thread's endpoint." }),
    "q6.s3.scandal_pq.gets": c("1", "GET", { scale: SF1, storage: S3, src: BENCH + " :: `110.2 ms` (`1` GET)", note: "As measured. Today's coalescing rule run on the file's offsets predicts 11 reads, not 1; the benchmark table records no build id, so chapter 6 treats the single GET as open (io.html#q6)." }),
    "q6.s3.scandal_vx.ms": c("281.3", "ms", { scale: SF1, storage: S3, src: BENCH + " :: `281.3 ms` (`6` GETs)", note: "The Vortex file through ScanDAL is the slower of the two on S3: 2.55x the Parquet file's time and 6 GETs against 1. The DuckDB S3 table gives a cause for its own Vortex Q6 (sequential late-materialization round trips across gaps over 1 MiB); for DataFusion that is a candidate, not a verified cause." }),
    "q6.s3.scandal_vx.gets": c("6", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `281.3 ms` (`6` GETs)" }),
    "q6.s3.speedup_pq": c("12.00", "x", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: **12.00×**", note: "The table's best-speedup column; it is the Parquet file (1,322.5 / 110.2 = 12.00)." }),
    "q6.s3.speedup_vx": c("4.70", "x", { scale: SF1, storage: S3, baseline: "df-parquet", tag: "D", src: BENCH + " :: `281.3 ms` (`6` GETs)", note: "1,322.5 / 281.3 = 4.70." }),
    "q6.pq.useful_mib": c("6.25", "MiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Sum of the 44 wanted column-chunk lengths: 6.25 MiB. Measured from the footer offsets of the 11 row groups Q6 keeps in the SF=1 lineitem.parquet the generator writes (4 columns x 11 row groups = 44 chunks)." }),
    "q6.pq.rule_reads": c("11", "reads", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Today's coalescing rule (256 KiB distance, 64 KiB unconditional, 2x amplification guard) run on the offsets: one read per row group. Measured from the footer offsets of the 11 row groups Q6 keeps in the SF=1 lineitem.parquet the generator writes (4 columns x 11 row groups = 44 chunks)." }),
    "q6.pq.rule_mib": c("6.47", "MiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Bytes read by those 11 reads, including the small gaps inside each row group. Measured from the footer offsets of the 11 row groups Q6 keeps in the SF=1 lineitem.parquet the generator writes (4 columns x 11 row groups = 44 chunks)." }),
    "q6.pq.unguarded_mib": c("15.42", "MiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Span from the first wanted byte to the last: what a plain 1 MiB-distance merge with no guard reads as one request. Measured from the footer offsets of the 11 row groups Q6 keeps in the SF=1 lineitem.parquet the generator writes (4 columns x 11 row groups = 44 chunks)." }),
    "q6.pq.rg_span_kib": c("602", "KiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Span of the four Q6 columns inside one row group; 602 to 603 KiB in all 11. Measured from the footer offsets of the 11 row groups Q6 keeps in the SF=1 lineitem.parquet the generator writes (4 columns x 11 row groups = 44 chunks)." }),
    "q6.pq.rg_gap_kib": c("916", "KiB", { scale: SF1, tag: "D", src: GEN + " :: .set_max_row_group_row_count(Some(rg_rows))", note: "Median gap between consecutive kept row groups; the ten gaps range from 911 to 920 KiB. Measured from the footer offsets of the 11 row groups Q6 keeps in the SF=1 lineitem.parquet the generator writes (4 columns x 11 row groups = 44 chunks)." }),
    "duckdb.s3.q6.scandal_pq_gets": c("11", "GETs", { scale: "TPC-H Q6 (1.9% selective filter), 6M-row lineitem, DuckDB v2.0.0", storage: S3H, src: BENCH + " :: **`75.4 ms`** (`11` GETs)" }),
    "duckdb.s3.q6.scandal_vx_gets": c("6", "GETs", { scale: "TPC-H Q6 (1.9% selective filter), 6M-row lineitem, DuckDB v2.0.0", storage: S3H, src: BENCH + " :: `244.6 ms` (**`6` GETs**)" }),
    "q6.s3.pq_vs_vx_ratio": c("2.55", "x", { scale: SF1, storage: S3, baseline: "scandal-df-vx", tag: "D", src: BENCH + " :: `110.2 ms` (`1` GET)", note: "281.3 / 110.2 = 2.55: on S3 the Parquet file reads Q6 about 2.5 times faster than the Vortex file." }),
    "q6.s3.gets_ratio_pq": c("45", "x", { scale: SF1, storage: S3, baseline: "df-parquet", tag: "D", src: BENCH + " :: `110.2 ms` (`1` GET)", note: "45 GETs / 1 GET." }),
    "q6.nvme.df_parquet.ms": c("7.39", "ms", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: | **Q6** | `7.39 ms` | `4.88 ms` |" }),
    "q6.nvme.scandal_pq.ms": c("4.88", "ms", { scale: SF1, storage: NVME, src: BENCH + " :: | **Q6** | `7.39 ms` | `4.88 ms` |" }),
    "q6.nvme.scandal_vx.ms": c("1.67", "ms", { scale: SF1, storage: NVME, src: BENCH + " :: `1.67 ms` | **4.43×**", note: "On NVMe the Vortex file is the fastest of the three." }),
    "q6.nvme.speedup_pq": c("1.51", "x", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: **1.51×**" }),
    "q6.nvme.speedup_vx": c("4.43", "x", { scale: SF1, storage: NVME, baseline: "df-parquet", src: BENCH + " :: `1.67 ms` | **4.43×**" }),
    "q6.nvme.vx_vs_pq_ratio": c("2.92", "x", { scale: SF1, storage: NVME, baseline: "scandal-df-pq", tag: "D", src: BENCH + " :: | **Q6** | `7.39 ms` | `4.88 ms` |", note: "4.88 / 1.67 = 2.92: the order flips against S3." }),

    // ---- Other queries (BENCHMARKS.md S3 table; Best Speedup is the faster ScanDAL file against DataFusion Parquet) ----
    "q4.s3.df_parquet.gets": c("10", "GETs", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `1,076.6 ms` (`10` GETs)", note: "Q4 reverses the request gap: DataFusion issues 10 GETs, ScanDAL on the Parquet file 50, on the Vortex file 5." }),
    "q4.s3.scandal_pq.gets": c("50", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `296.8 ms` (`50` GETs)" }),
    "q4.s3.scandal_vx.gets": c("5", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `223.2 ms` (`5` GETs)" }),
    "q5.s3.vx_zones": c("620", "zones", { scale: SF1, storage: S3, src: BENCH + " :: Q5 dynamically pruned 620 Vortex zones and 86 Parquet row groups", note: "The benchmark labels these zones and row groups, but the counter mixes units: Vortex counts surviving-row reductions in 8,192-row zones, Parquet counts page-pruned rows per 65,536 plus whole files as one (scandal-datafusion exec/stream.rs:366, :243; exec/mod.rs:925). Compare within an engine, not across." }),
    "q5.s3.pq_rgs": c("86", "row groups", { scale: SF1, storage: S3, src: BENCH + " :: 620 Vortex zones and 86 Parquet row groups", note: "The benchmark labels these zones and row groups, but the counter mixes units: Vortex counts surviving-row reductions in 8,192-row zones, Parquet counts page-pruned rows per 65,536 plus whole files as one (scandal-datafusion exec/stream.rs:366, :243; exec/mod.rs:925). Compare within an engine, not across." }),
    "q5.s3.speedup_best": c("6.16", "x", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: **6.16×**" }),
    "q7.s3.df_parquet.gets": c("116", "GETs", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `1,864.0 ms` (`116` GETs)" }),
    "q7.s3.scandal_pq.gets": c("8", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `351.0 ms` (`8` GETs)" }),
    "q7.s3.scandal_vx.gets": c("14", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `223.9 ms` (`14` GETs)" }),
    "q9.s3.df_parquet.gets": c("234", "GETs", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `2,434.1 ms` (`234` GETs)" }),
    "q9.s3.scandal_pq.gets": c("13", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `798.2 ms` (`13` GETs)" }),
    "q9.s3.scandal_vx.gets": c("12", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `518.9 ms` (`12` GETs)" }),
    "q9.s3.speedup_best": c("4.69", "x", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: **4.69×**" }),
    "q9.s3.gets_ratio_vx": c("19.5", "x", { scale: SF1, storage: S3, baseline: "df-parquet", tag: "D", src: BENCH + " :: `2,434.1 ms` (`234` GETs)", note: "234 / 12 = 19.5 (Vortex file). The earlier 342x compared per-range counts." }),
    "q14.s3.df_parquet.gets": c("16", "GETs", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `1,451.4 ms` (`16` GETs)" }),
    "q14.s3.scandal_pq.gets": c("2", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `124.7 ms` (`2` GETs)" }),
    "q14.s3.scandal_vx.gets": c("6", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `177.1 ms` (`6` GETs)" }),
    "q19.s3.df_parquet.gets": c("259", "GETs", { scale: SF1, storage: S3, baseline: "df-parquet", src: BENCH + " :: `2,437.9 ms` (`259` GETs)" }),
    "q19.s3.scandal_pq.gets": c("6", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `677.9 ms` (`6` GETs)" }),
    "q19.s3.scandal_vx.gets": c("10", "GETs", { scale: SF1, storage: S3, src: BENCH + " :: `317.7 ms` (`10` GETs)" }),
    "q21.nvme.before_ms": c("50.6", "ms", { scale: SF1, storage: NVME, src: CAP + " :: from `50.6 ms` to `18.5 ms`", note: "Historical: before scan statistics reached DataFusion's JoinSelection. The wave log prints 50.6 -> 18.46 ms. Current NVMe Q21: DataFusion Parquet 25.83, ScanDAL Parquet 26.93, ScanDAL Vortex 16.61 ms (BENCHMARKS.md)." }),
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
    "cb10m.s3.q0.scandal_ms": c("0.56", "ms", { scale: CB10M, storage: S3, src: BENCH + " :: `0.56 ms` (`0` data GETs via exact statistics)" }),
    "cb10m.s3.q0.gets": c("0", "GETs", { scale: CB10M, storage: S3, src: BENCH + " :: `0.56 ms` (`0` data GETs via exact statistics)" }),
    "cb10m.s3.q0.df_parquet_ms": c("1,558.0", "ms", { scale: CB10M, storage: S3, baseline: "df-parquet", src: BENCH + " :: `1,558.0 ms` on native DataFusion Parquet" }),
    "cb10m.s3.q23.scandal_pq.gets": c("17", "GETs", { scale: CB10M, storage: S3, src: BENCH + " :: `1,549.7 ms` (**17 GETs**)", note: "Parquet file. Caveat: these CB-Q23 numbers equal the earlier per-range run (1,549.72 / 2,374.08 ms), so the 1,501 baseline GETs are probably not under the coalescing simulator. Do not set them beside the coalesced TPC-H counts." }),
    "cb10m.s3.q23.df_parquet.gets": c("1,501", "GETs", { scale: CB10M, storage: S3, baseline: "df-parquet", src: BENCH + " :: `2,374.1 ms` (**1,501 GETs**)", note: "See cb10m.s3.q23.scandal_pq.gets: likely a per-range count." }),
    "cb10m.s3.q23.gets_ratio": c("88", "x", { scale: CB10M, storage: S3, baseline: "df-parquet", src: BENCH + " :: (**88×** fewer HTTP GETs, **1.53×** faster)", note: "See cb10m.s3.q23.scandal_pq.gets." }),
    "cb10m.s3.q23.speedup": c("1.53", "x", { scale: CB10M, storage: S3, baseline: "df-parquet", src: BENCH + " :: **1.53×** faster" }),
    "cb10m.s3.q20.scandal_vx.gets": c("48", "GETs", { scale: CB10M, storage: S3, src: BENCH + " :: `1,461.9 ms` (`48` GETs)" }),
    "cb10m.s3.q20.df_parquet.gets": c("101", "GETs", { scale: CB10M, storage: S3, baseline: "df-parquet", src: BENCH + " :: `2,217.2 ms` (`101` GETs)" }),
    "cb10m.s3.q20.speedup": c("1.52", "x", { scale: CB10M, storage: S3, baseline: "df-parquet", src: BENCH + " :: (**1.52×** faster)" }),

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
    "duckdb.s3.total.duckdb_db_ms": c("753.1", "ms", { scale: DDB5, storage: S3H, baseline: "duckdb-db", src: BENCH + " :: `753.1 ms` (`180` GETs)", note: "DuckDB tables use their own HTTP range server, which counts every ranged GET; DuckDB's httpfs merges on its own." }),
    "duckdb.s3.total.duckdb_db_gets": c("180", "GETs", { scale: DDB5, storage: S3H, baseline: "duckdb-db", src: BENCH + " :: `753.1 ms` (`180` GETs)" }),
    "duckdb.s3.total.read_parquet_ms": c("664.5", "ms", { scale: DDB5, storage: S3H, baseline: "duckdb-read-parquet", src: BENCH + " :: `664.5 ms` (`141` GETs)" }),
    "duckdb.s3.total.read_parquet_gets": c("141", "GETs", { scale: DDB5, storage: S3H, baseline: "duckdb-read-parquet", src: BENCH + " :: `664.5 ms` (`141` GETs)" }),
    "duckdb.s3.total.scandal_db_ms": c("1,429.7", "ms", { scale: DDB5, storage: S3H, src: BENCH + " :: `1,429.7 ms` (`43` GETs)" }),
    "duckdb.s3.total.scandal_db_gets": c("43", "GETs", { scale: DDB5, storage: S3H, src: BENCH + " :: `1,429.7 ms` (`43` GETs)" }),
    "duckdb.s3.total.scandal_pq_ms": c("666.5", "ms", { scale: DDB5, storage: S3H, src: BENCH + " :: **`666.5 ms`** (**`69` GETs**)", note: "Matches native read_parquet (664.5 ms) at half the GETs. BENCHMARKS.md credits the dedicated-thread I/O pump and surviving-zone read announcement; no benchmark isolates either." }),
    "duckdb.s3.total.scandal_pq_gets": c("69", "GETs", { scale: DDB5, storage: S3H, src: BENCH + " :: **`666.5 ms`** (**`69` GETs**)" }),
    "duckdb.s3.total.scandal_vx_ms": c("834.5", "ms", { scale: DDB5, storage: S3H, src: BENCH + " :: `834.5 ms` (**`17` GETs**)" }),
    "duckdb.s3.total.scandal_vx_gets": c("17", "GETs", { scale: DDB5, storage: S3H, src: BENCH + " :: `834.5 ms` (**`17` GETs**)" }),
    "duckdb.s3.ratio.gets_pq_vs_read_parquet": c("2.0", "x", { scale: DDB5, storage: S3H, baseline: "duckdb-read-parquet", src: BENCH + " :: at **2.0× fewer GETs** (`69` vs `141`)" }),
    "duckdb.s3.ratio.gets_vx_vs_duckdb_db": c("10.6", "x", { scale: DDB5, storage: S3H, baseline: "duckdb-db", src: BENCH + " :: cuts total HTTP GETs by **10.6×**" }),
    "duckdb.s3.ratio.gets_vx_vs_read_parquet": c("8.3", "x", { scale: DDB5, storage: S3H, baseline: "duckdb-read-parquet", src: BENCH + " :: **8.3×** vs `read_parquet`" }),
    "duckdb.s3.q6.read_parquet_ms": c("121.8", "ms", { scale: "TPC-H Q6 (1.9% selective filter), 6M-row lineitem, DuckDB v2.0.0", storage: S3H, baseline: "duckdb-read-parquet", src: BENCH + " :: `121.8 ms` (`33` GETs)" }),
    "duckdb.s3.q6.scandal_pq_ms": c("75.4", "ms", { scale: "TPC-H Q6 (1.9% selective filter), 6M-row lineitem, DuckDB v2.0.0", storage: S3H, src: BENCH + " :: **`75.4 ms`** (`11` GETs)" }),
    "duckdb.s3.q6.scandal_vx_ms": c("244.6", "ms", { scale: "TPC-H Q6 (1.9% selective filter), 6M-row lineitem, DuckDB v2.0.0", storage: S3H, src: BENCH + " :: `244.6 ms` (**`6` GETs**)", note: "Same pattern as DataFusion Q6: the Vortex file is slower than the Parquet file on S3. The cause has not been traced; see io.html#q6." }),
    "duckdb.s3.q1.scandal_vx_ms": c("233.8", "ms", { scale: "TPC-H Q1, 7 columns, 6M-row lineitem, DuckDB v2.0.0", storage: S3H, src: BENCH + " :: **`233.8 ms`** (**`5` GETs**)" }),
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
    "duckdbfmt.s3.open_ms": c("53.3", "ms", { scale: "6M-row tpch_sf1.duckdb, pure-Rust reader", storage: S3H, src: BENCH + " :: `53.3 ms` (`2` GETs, `262 KiB`)" }),
    "duckdbfmt.s3.open_gets": c("2", "GETs", { scale: "6M-row tpch_sf1.duckdb, pure-Rust reader", storage: S3H, src: BENCH + " :: `53.3 ms` (`2` GETs, `262 KiB`)" }),
    "duckdbfmt.s3.range_rgs_pruned": c("48", "row groups", { scale: "l_orderkey 100K..120K, 49 row groups", storage: S3H, text: "48 of 49", src: BENCH + " :: `48 / 49` row groups pruned" }),
    "duckdbfmt.s3.q6_rgs_pruned": c("38", "row groups", { scale: "TPC-H Q6, 49 row groups", storage: S3H, text: "38 of 49", src: BENCH + " :: `38 / 49` row groups pruned" }),
    "duckdbfmt.s3.q1_goodput_mib_s": c("87.1", "MiB/s", { scale: "Q1 7-column scan on a 100 MiB/s link", storage: S3H, src: BENCH + " :: `87.1 MiB/s` goodput" }),

    // ---- Opt-in optimizer rules (BENCHMARKS.md section 2). Only the rule benches, the 7-query runtime and the duckdb TPC-H example install them ----
    "rules.nested.pq_nvme": c("6.54", "x", { scale: "SELECT user['address']['zip'], 200K nested rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **6.54×** NVMe" }),
    "rules.nested.vx_nvme": c("2.76", "x", { scale: "SELECT user['address']['zip'], 200K nested rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **2.76×** NVMe" }),
    "rules.nested.s3_mib_ratio": c("27.8", "x", { scale: "SELECT user['address']['zip'], 200K nested rows", storage: S3, baseline: "default scan", src: BENCH + " :: **27.8×** less S3 MiB" }),
    "rules.topk.pq_s3": c("6.32", "x", { scale: "ORDER BY l_orderkey DESC LIMIT 20, 6M rows", storage: S3, baseline: "default scan", src: BENCH + " :: **6.32×** S3" }),
    "rules.topk.vx_nvme": c("12.62", "x", { scale: "ORDER BY l_orderkey DESC LIMIT 20, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **12.62×** NVMe" }),
    "topk.zones_pruned_pct": c("95", "%", { scale: "TopKZoneOrderRule, 6M rows", text: "95%+", src: BENCH + " :: `95%+` zones pruned before I/O", note: "Printed as 95%+; the bench row does not record a counter." }),
    "rules.agg.pq_nvme": c("4.50", "x", { scale: "COUNT/MIN/MAX/SUM, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **4.50×** NVMe" }),
    "rules.agg.vx_nvme": c("3.30", "x", { scale: "COUNT/MIN/MAX/SUM, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **3.30×** NVMe" }),
    "rules.agg.s3_mib_ratio": c("66", "x", { scale: "COUNT/MIN/MAX/SUM, 6M rows", storage: S3, baseline: "default scan", src: BENCH + " :: **66×** less S3 MiB" }),
    "rules.semi.pq_nvme": c("9.87", "x", { scale: "sorted semi-join, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **9.87×** NVMe (`1.19 ms`)" }),
    "rules.semi.vx_nvme": c("8.34", "x", { scale: "sorted semi-join, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **8.34×** NVMe (`0.88 ms`)" }),
    "rules.anti.pq_nvme": c("1.41", "x", { scale: "sorted anti-join, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **1.41×** NVMe (`8.25 ms`)" }),
    "rules.anti.vx_nvme": c("2.40", "x", { scale: "sorted anti-join, 6M rows", storage: NVME, baseline: "default scan", src: BENCH + " :: **2.40×** NVMe (`1.59 ms`)" }),

    // ---- ScanRuntime + S3-FIFO, seven concurrent queries (BENCHMARKS.md section 5, runtime_bench) ----
    "runtime.7q.native_ms": c("8,097.5", "ms", { scale: "7 concurrent TPC-H SF=1 queries (Q1, Q3, Q5, Q6, Q12, Q14, Q18), DataFusion 56", storage: S3, baseline: "df-parquet", src: BENCH + " :: `8,097.5 ms`" }),
    "runtime.7q.pq_cold_ms": c("1,440.4", "ms", { scale: "7 concurrent TPC-H SF=1 queries, shared ScanRuntime", storage: S3, src: BENCH + " :: `1,440.4 ms`" }),
    "runtime.7q.pq_cold_speedup": c("5.6", "x", { scale: "7 concurrent TPC-H SF=1 queries, shared ScanRuntime", storage: S3, baseline: "df-parquet", src: BENCH + " :: **5.6×**" }),
    "runtime.7q.pq_warm_ms": c("383.7", "ms", { scale: "7 concurrent TPC-H SF=1 queries, warm S3FifoCache", storage: S3, src: BENCH + " :: **`383.7 ms`**" }),
    "runtime.7q.pq_warm_speedup": c("21.1", "x", { scale: "7 concurrent TPC-H SF=1 queries, warm S3FifoCache", storage: S3, baseline: "df-parquet", src: BENCH + " :: **21.1×**" }),
    "runtime.7q.pq_warm_gets": c("31", "GETs", { scale: "7 concurrent TPC-H SF=1 queries, warm S3FifoCache", storage: S3, src: BENCH + " :: `31` GETs (`84.8%` hit)" }),
    "runtime.7q.pq_warm_hit_pct": c("84.8", "%", { scale: "7 concurrent TPC-H SF=1 queries, warm S3FifoCache", storage: S3, src: BENCH + " :: `31` GETs (`84.8%` hit)" }),
    "runtime.7q.vx_cold_ms": c("787.4", "ms", { scale: "7 concurrent TPC-H SF=1 queries, shared ScanRuntime", storage: S3, src: BENCH + " :: `787.4 ms`" }),
    "runtime.7q.vx_cold_speedup": c("10.3", "x", { scale: "7 concurrent TPC-H SF=1 queries, shared ScanRuntime", storage: S3, baseline: "df-parquet", src: BENCH + " :: **10.3×**" }),
    "runtime.7q.vx_warm_ms": c("88.4", "ms", { scale: "7 concurrent TPC-H SF=1 queries, warm S3FifoCache", storage: S3, src: BENCH + " :: **`88.4 ms`**" }),
    "runtime.7q.vx_warm_speedup": c("91.6", "x", { scale: "7 concurrent TPC-H SF=1 queries, warm S3FifoCache", storage: S3, baseline: "df-parquet", src: BENCH + " :: **91.6×**" }),
    "runtime.7q.vx_warm_gets": c("0", "GETs", { scale: "7 concurrent TPC-H SF=1 queries, warm S3FifoCache", storage: S3, src: BENCH + " :: **`0` GETs (`100%` hit)**" }),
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
    "parquet.standalone.wins": c("14", "", { scale: "standalone reader cases", storage: "NVMe and simulated S3", baseline: "parquet-rs", text: "14/14", src: BENCH + " :: (14/14 wins across the full matrix)" }),
    "parquet.standalone.nvme_range": c("12.1–42.4", "x", { scale: "standalone reader cases", storage: NVME, baseline: "parquet-rs", src: BENCH + " :: **42.4×**; " + BENCH + " :: **12.1×**" }),
    "parquet.standalone.gets_ratio": c("35.3", "x", { scale: "ClickBench URL LIKE, 1M rows", storage: S3, baseline: "parquet-rs", src: BENCH + " :: `106 → 3` (**35.3×**)", note: "As printed in BENCHMARKS.md. parquet-rs reaches the store through get_ranges, which the simulator now coalesces; whether this row was re-run after that change is not recorded." }),
    "wide_1k.s3.ms": c("54.35", "ms", { scale: "1,000-column table, 5 projected", storage: S3, src: BENCH + " :: `54.35 ms` in **1 HTTP GET**" }),
    "wide_1k.s3.gets": c("1", "GET", { scale: "1,000-column table, 5 projected", storage: S3, src: BENCH + " :: `54.35 ms` in **1 HTTP GET** (`734 KiB`)" }),
    "lazy.files": c("1,000", "files", { scale: "lazy small-file table", machine: "", src: BENCH + " :: **1,000-file lazy table open**" }),
    "lazy.eager_gets": c("0", "GETs", { scale: "lazy small-file table", machine: "", src: BENCH + " :: **0 eager metadata GETs**" }),
    "vortex.initial_read_mib": c("1", "MiB", { scale: "constant", storage: "object storage, file size unknown", machine: "", src: "crates/scandal-vortex/src/lib.rs:151 :: pub const OBJECT_STORE_INITIAL_READ_SIZE: u32 = 1 << 20;", note: "Used when the file size is unknown and the registered coalescing distance is at least 512 KiB (crates/scandal-vortex/src/builder.rs:439-452)." }),
    "df.metadata_size_hint_kib": c("512", "KiB", { scale: "constant", machine: "", baseline: "df-parquet", src: "~/git/datafusion-56/datafusion/common/src/config.rs:1353 :: metadata_size_hint: Option<usize>, default = Some(512 * 1024)", note: "DataFusion 56 reads the Parquet footer in one suffix read by default. External checkout, not part of this repo." }),
    "vortex.footer_tail_kib": c("64", "KiB", { scale: "constant", machine: "", tag: "D", src: "crates/scandal-vortex/src/builder.rs:439 :: usize::from(MAX_POSTSCRIPT_SIZE) + EOF_SIZE", note: "About 64 KiB (the code falls back to 65,536): the tail read when the file size is known." }),
    "vortex.morsel_rows": c("16,384", "rows", { scale: "constant", machine: "", src: "crates/scandal-vortex/src/lib.rs:138 :: pub const DEFAULT_VORTEX_MORSEL_ROWS: u64 = 16_384;" }),

    // ---- Interface and hosts ----
    "host.sync_pull_pct": c("0.4", "%", { scale: "raw Scan vs adapter", storage: NVME, text: "+0.4%", src: MXN + " :: `SyncPullScanner` **`+0.4%`", note: "Wave-log figure; CAPABILITIES.md prints the stream overhead only." }),
    "host.stream_pct": c("0.7–4.6", "%", { scale: "raw Scan vs adapter", storage: NVME, text: "+0.7–4.6%", src: CAP + " :: `+0.7%–+4.6%` stream overhead" }),

    // ---- Planning ----
    "dynfilter.nvme.speedup": c("16.5", "x", { scale: "6M-row Vortex lineitem, 0.1% join, 8 threads", storage: NVME, baseline: "unpruned scan", src: BENCH + " :: **16.5×** faster" }),
    "dynfilter.nvme.bytes_ratio": c("70", "x", { scale: "6M-row Vortex lineitem, 0.1% join, 8 threads", storage: NVME, baseline: "unpruned scan", src: BENCH + " :: **70×** fewer bytes" }),
    "dynfilter.zones_pruned": c("725", "zones", { scale: "6M-row Vortex lineitem, 0.1% join", storage: NVME, text: "725 of 733", src: BENCH + " :: `725 / 733` zones pruned mid-flight" }),
    "limit100.nvme.speedup": c("35.6", "x", { scale: "6M-row Vortex lineitem, LIMIT 100", storage: NVME, baseline: "full scan", src: BENCH + " :: **35.6×** faster" }),
    "limit100.nvme.bytes_ratio": c("222", "x", { scale: "6M-row Vortex lineitem, LIMIT 100", storage: NVME, baseline: "full scan", src: BENCH + " :: **222×** fewer bytes" }),
    "s3.ttfb_ms": c("50", "ms", { scale: "simulated S3 profile", storage: "in-process throttled object store", machine: "", src: BENCH + " :: `50 ms` time-to-first-byte (TTFB)" }),
    "q6.rg_rows": c("122,880", "rows", { scale: "bench Parquet lineitem", machine: "", tag: "D", src: GEN + ":300-304 :: 122_880" }),
    "q6.zone_rows": c("8,192", "rows", { scale: "bench Vortex lineitem", machine: "", tag: "D", src: GEN + ":410 :: .with_row_block_size(8_192)" }),
    "lineitem.columns": c("15", "columns", { scale: "bench lineitem schema", machine: "", tag: "D", src: GEN + ":884-898 :: Field::new(\"l_orderkey\", DataType::Int64, false)", note: "Fifteen fields; the generator has no l_comment." }),
    "q6.disc_distinct": c("11", "values", { scale: "l_discount", machine: "", tag: "D", src: GEN + ":90 :: const DISC_RATES: [f64; 11]" }),
    "q6.qty_distinct": c("50", "values", { scale: "l_quantity", machine: "", tag: "D", src: GEN + ":938 :: 1 + i32::try_from((seed >> 20) % 50)", note: "Uniform 1..=50 except heavy Q18 orders (45..=50)." }),
    "probe.cache.data_mib": c("32", "MiB", { scale: "default probe S3-FIFO data tier", machine: "", tag: "M", src: "crates/scandal/src/probe/random/driver/mod.rs:51 :: const DEFAULT_DATA_CACHE_BYTES: usize = 32 * 1024 * 1024;" }),
    "probe.cache.pinned_mib": c("8", "MiB", { scale: "default probe S3-FIFO pinned tier", machine: "", tag: "M", src: "crates/scandal/src/probe/random/driver/mod.rs:52 :: const DEFAULT_PINNED_CACHE_BYTES: usize = 8 * 1024 * 1024;" }),
    "probe.s3.wave_ids": c("1,000", "row ids", { scale: "point-lookup bench", machine: "", tag: "M", src: "crates/scandal-bench/benches/probe_bench.rs:369 :: const WAVE_LEN: usize = 1_000;" }),
    "router.hot_key_pct": c("18", "%", { scale: "ProbeRouter bench, 16 nodes", machine: "", tag: "M", src: BENCH + " :: 18% hot-key skew across 16 nodes" }),
    "method.datafusion": c("56", "", { scale: "DataFusion version", machine: "", tag: "M", src: "Cargo.toml :: datafusion = { version = \"56.0.0\"" }),
    "method.duckdb": c("2.0.0", "", { scale: "DuckDB version used for host results", machine: "", tag: "M", src: BENCH + " :: DuckDB `v2.0.0` `read_parquet`", note: "The previous results used 1.5.2." }),
    "method.vortex_rev": c("f76cabae", "", { scale: "Vortex revision the workspace builds against", machine: "", tag: "M", src: "Cargo.toml :: rev = \"f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f\"" }),
    "method.ttfb_ms": c("50", "ms", { scale: "simulated S3", machine: "", tag: "M", src: BENCH + " :: `50 ms` time-to-first-byte (TTFB)" }),
    "method.bandwidth_mib_s": c("100", "MiB/s", { scale: "simulated S3", machine: "", tag: "M", src: BENCH + " :: `100 MiB/s` throughput" }),
    "method.bdp_mib": c("5", "MiB", { scale: "bandwidth-delay product (bucket level after the pre-iteration drain)", machine: "", tag: "M", src: BENCH + " :: `5 MiB` token bucket", note: "A fresh bucket starts full at 100 MiB. Before each timed iteration the harness drains all but 5 MiB with concurrent GETs, whose 50 ms first-byte waits let it refill, so a timed run starts with roughly 5 to 10 MiB (datafusion_tpch_clickbench.rs reset_steady_state)." }),
    "method.scandal_df_gap_kib": c("256", "KiB", { scale: "ScanDAL DataFusion adapter coalescing gap, object storage", machine: "", tag: "M", src: "crates/scandal-datafusion/src/provider/mod.rs:450 :: CoalesceConfig::new(256 * 1024, 16 * 1024 * 1024).with_unconditional_gap(64 * 1024)", note: "16 MiB maximum read and a 64 KiB unconditional gap; beyond 64 KiB a merge must keep the span within twice its useful bytes." }),
    "parquet.page_rows": c("8,192", "rows", { scale: "benchmark Parquet data page row limit", machine: "", tag: "M", src: "crates/scandal-bench/src/tpch_gen.rs:364 :: set_data_page_row_count_limit(8_192)" }),
    "method.coalesce_mib": c("1", "MiB", { scale: "object_store default coalescing gap", machine: "", tag: "M", src: BENCH + " :: `1 MiB` range coalescing", note: "Applies to baseline engines through get_ranges (no size cap). ScanDAL's driver issues one get_opts per scheduler read and does not use this merge." }),
    "method.rg_rows": c("122,880", "rows", { scale: "bench Parquet row group", machine: "", tag: "D", src: GEN + ":300-304 :: 122_880" }),
    "vortex.zone_rows": c("8,192", "rows", { scale: "bench Vortex zone", machine: "", tag: "D", src: GEN + ":410 :: .with_row_block_size(8_192)" }),

    // ---- Execution ----
    "session.before_ms": c("15.48", "ms", { scale: "clickbench_like scan", storage: NVME, src: NOTES + " :: (`15.48 ms -> 1.37 ms` = `11.3×` win)", note: "Historical wave-log figure." }),
    "session.after_ms": c("1.37", "ms", { scale: "clickbench_like scan", storage: NVME, src: NOTES + " :: `15.48 ms -> 1.37 ms`", note: "Historical wave-log figure." }),
    "session.cpu_pct": c("74", "%", { scale: "clickbench_like scan", storage: NVME, src: NOTES + " :: (`74%` of scan CPU)" }),

    // ---- I/O ----
    "coalesce.sim_64cols.gets_before": c("64", "GETs", { scale: "sim_s3_coalesced_64cols", storage: S3, src: NOTES + " :: **64 GETs → 1 GET (55.8× faster)**", note: "A scan-engine microbench: 64 column reads without and with coalescing." }),
    "coalesce.sim_64cols.gets_after": c("1", "GET", { scale: "sim_s3_coalesced_64cols", storage: S3, src: NOTES + " :: 64 GETs → 1 GET" }),
    "coalesce.sim_64cols.speedup": c("55.8", "x", { scale: "sim_s3_coalesced_64cols", storage: S3, src: NOTES + " :: (55.8× faster)" }),
    "micro.coalesce_ns": c("251", "ns", { scale: "Coalescer, 5,000 candidates", storage: MEM, src: NOTES + " :: | `Coalescer` (5,000 candidates) | — | `251 ns`" }),
    "micro.scheduler_before_us": c("6.89", "µs", { scale: "IoScheduler hot path", storage: MEM, src: NOTES + " :: | `IoScheduler` hot path | `6.89 µs` | `526 ns`" }),
    "micro.scheduler_after_ns": c("526", "ns", { scale: "IoScheduler hot path", storage: MEM, src: NOTES + " :: `526 ns`" }),
    "micro.readbatch_allocs_before": c("1,677", "allocations", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: **`1,677 → 9` allocations" }),
    "micro.readbatch_allocs_after": c("9", "allocations", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: `1,677 → 9` allocations" }),
    "micro.readbatch_before_ms": c("2.21", "ms", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: **`2.21 ms → 302 µs`" }),
    "micro.readbatch_after_us": c("302", "µs", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: `2.21 ms → 302 µs`" }),
    "pump.dedicated_ratio": c("1.08–1.23", "x", { scale: "DataFusion, CPU-saturated queries", storage: NVME, baseline: "shared runtime", src: NOTES + " :: beats `SharedRuntime` by **`1.08×–1.23×`**", note: "Wave-log run." }),
    "pump.oversub_ratio": c("1.34–3.20", "x", { scale: "DataFusion, external CPU oversubscription", storage: NVME, baseline: "shared runtime", src: CAP + " :: (`1.34×–3.20×` faster under CPU saturation)" }),
    "fault.requests": c("580", "HTTP requests", { scale: "loopback fault test", machine: "", tag: "M", src: BENCH + " :: across 580 requests" }),
    "fault.retries_ratio": c("10.7–16", "x", { scale: "4 reader queries, TCP resets every 7th request", storage: "loopback HTTP with reset injection", baseline: "parquet-rs", src: BENCH + " :: **10.7×–16×** fewer total retries" }),
    "fault.resets": c("82", "resets", { scale: "580 HTTP requests", storage: "loopback HTTP with reset injection", src: BENCH + " :: **82 / 82** resets recovered cleanly" }),
    "fault.recovered": c("82", "resets", { scale: "580 HTTP requests", storage: "loopback HTTP with reset injection", text: "82 of 82", src: BENCH + " :: **82 / 82** resets recovered cleanly with `0` hangs" }),

    // ---- Evidence: bytes over the link (derived) ----
    "evidence.transfer.df_parquet_s": c("21.7", "s", { scale: "2,174 MiB at 100 MiB/s", machine: "", tag: "D", baseline: "df-parquet", src: BENCH + " :: `2,174 MiB`", note: "2,174 / 100 = 21.7 s of pure transfer, against 37.27 s measured." }),
    "evidence.transfer.vortex_df_s": c("22.6", "s", { scale: "2,260 MiB at 100 MiB/s", machine: "", tag: "D", baseline: "vortex-datafusion", src: NOTES + " :: `2,260 MiB`", note: "2,260 / 100." }),
    "evidence.transfer.scandal_pq_s": c("11.2", "s", { scale: "1,115 MiB at 100 MiB/s", machine: "", tag: "D", src: NOTES + " :: `1,115 MiB`", note: "1,115 / 100 = 11.15 s, against 11.15 s measured." }),
    "evidence.transfer.scandal_vx_s": c("4.4", "s", { scale: "444.7 MiB at 100 MiB/s", machine: "", tag: "D", src: NOTES + " :: `444.7 MiB`", note: "444.7 / 100 = 4.45 s of transfer, against 6.73 s measured." }),
    "evidence.gets_scatter.plotted": c("22", "queries", { scale: "TPC-H SF=1 S3, every query has GET counts for both engines", machine: "", tag: "D", src: BENCH + " :: ### TPC-H SF=1 Per-Query Breakdown — Simulated Cloud S3", note: "The per-query table now records GETs for every query." }),
    "evidence.gets_scatter.rho": c("0.11", "", { scale: "Spearman rank correlation over 22 queries: (DataFusion GETs / ScanDAL Parquet GETs) against (DataFusion ms / ScanDAL Parquet ms)", machine: "", tag: "D", src: BENCH + " :: ### TPC-H SF=1 Per-Query Breakdown — Simulated Cloud S3", note: "Computed from the BENCHMARKS.md S3 table (rho = 0.1056). A weak rank correlation: fewer GETs do not predict a faster query." }),

    // ---- Access patterns ----
    "probe.s3.p50_ms": c("0.50", "ms", { scale: "1,000 row ids per wave, 6M-row Vortex file", storage: S3, src: BENCH + " :: **`0.50 ms` p50**" }),
    "probe.s3.speedup": c("107.1", "x", { scale: "1,000 row ids per wave, 6M-row Vortex file", storage: S3, baseline: "uncached probe", src: BENCH + " :: (**107.1×** faster than uncached)" }),
    "probe.s3.hit_pct": c("99.7", "%", { scale: "Vortex file, scan-pollution bursts", storage: S3, src: BENCH + " :: **`99.7%`** hit rate" }),
    "probe.pq.p50_ms": c("2.83", "ms", { scale: "1,000 row ids per wave, 6M-row Parquet file", storage: S3, src: BENCH + " :: **`2.83 ms` p50**" }),
    "probe.pq.hit_pct": c("98.6", "%", { scale: "Parquet file, scan-pollution bursts", storage: S3, src: BENCH + " :: **`98.6%`** hit rate" }),
    "probe.pq.speedup": c("19.6", "x", { scale: "Parquet file", storage: S3, baseline: "uncached probe", src: BENCH + " :: (**19.6×** faster than uncached)" }),
    "router.nodes": c("16", "nodes", { scale: "ProbeRouter", src: BENCH + " :: **16-Node `ProbeRouter`**" }),
    "router.max_load": c("1.25", "x", { scale: "16 nodes, 18% hot-key skew", src: BENCH + " :: Caps max load at **`1.25×`**" }),
    "router.jump_max_load": c("3.64", "x", { scale: "16 nodes, 18% hot-key skew", baseline: "strict jump hash", src: BENCH + " :: (vs `3.64×` strict JumpHash)" }),
    "router.warm_hit_pct": c("92.7", "%", { scale: "16 nodes", src: BENCH + " :: **`92.7%`** hit rate" }),
    "router.gets_ratio": c("3.75", "x", { scale: "16 nodes", storage: S3, baseline: "round-robin", src: BENCH + " :: **3.75×** fewer S3 GETs vs round-robin" }),
    "sorted_probe.e2e.zones_skipped_pct": c("81.3", "%", { scale: "0.1% keys, Int64, 16 zones (tests/semi_join_e2e.rs)", src: NOTES + " :: **`81.3%` zones skipped (13/16)**", note: "Small e2e case. Do not pair with the 19.0× SF1 figure." }),
    "sorted_probe.sf1.zones_skipped": c("727", "zones", { scale: "0.01% keys, 6M-row Vortex lineitem", text: "727 of 733", src: BENCH + " :: (`727/733` zones skipped)" }),
    "sorted_probe.sf1.speedup": c("19.0", "x", { scale: "0.01% keys, 6M-row Vortex lineitem, 8 threads", storage: NVME, baseline: "full scan", src: BENCH + " :: **19.0×** faster NVMe (`0.63 ms`)" }),
    "sorted_probe.sf1.s3_bytes_ratio": c("65.0", "x", { scale: "0.01% keys, 6M-row Vortex lineitem", storage: S3, baseline: "full scan", src: BENCH + " :: **65.0×** fewer S3 bytes" }),
    "sorted_probe.exclude.skipped_pct": c("99.2", "%", { scale: "anti-join, 0.01% keys, 6M rows", src: BENCH + " :: Skips **`99.2%`** of key blocks" }),
    "merge.passthrough": c("6", "zones", { scale: "tests/merge_e2e.rs", text: "6 of 10", src: MXN + " :: `6/10` 0-decode `PassthroughZone`s" }),
    "merge.gets": c("12", "GETs", { scale: "tests/merge_e2e.rs, LastWriteWins", baseline: "naive merge", src: MXN + " :: **`2.75×` fewer GETs (`12` vs `33`)**" }),
    "merge.gets_baseline": c("33", "GETs", { scale: "tests/merge_e2e.rs", baseline: "naive merge", src: MXN + " :: (`12` vs `33`)" }),
    "merge.compaction_passthrough_pct": c("68", "%", { scale: "8-way sorted merge, 1.05M rows", src: BENCH + " :: (`68%` `PassthroughZone`s)" }),
    "merge.writer.keepall": c("3.21", "x", { scale: "4-way Vortex LSM compaction, 524K rows", storage: NVME, src: BENCH + " :: **3.21×** faster than decode+re-encode compaction" }),
    "merge.writer.lww": c("4.08", "x", { scale: "4-way Vortex LSM compaction, 524K rows", storage: NVME, src: BENCH + " :: **4.08×** faster (**`746.3 MiB/s`**)" }),
    "merge.writer.lww_mib_s": c("746.3", "MiB/s", { scale: "4-way Vortex LSM compaction, 524K rows", storage: NVME, src: BENCH + " :: **`746.3 MiB/s`**" }),
    "merge.sorted8.ms": c("3.26", "ms", { scale: "8-way sorted merge, last write wins, 1.05M rows", storage: NVME, src: BENCH + " :: `3.26 ms` vs `17.36 ms` 20-thread naive merge" }),
    "merge.sorted8.naive_ms": c("17.36", "ms", { scale: "8-way sorted merge, last write wins, 1.05M rows", storage: NVME, baseline: "20-thread naive merge", src: BENCH + " :: `3.26 ms` vs `17.36 ms` 20-thread naive merge" }),
    "deletes.50.before_ms": c("9.66", "ms", { scale: "6M rows, 50% deleted", storage: NVME, baseline: "bit-by-bit iteration", src: NOTES + " :: **`9.66 ms -> 0.98 ms`", note: "Wave-log before/after." }),
    "deletes.50.after_ms": c("0.98", "ms", { scale: "6M rows, 50% deleted", storage: NVME, src: BENCH + " :: `0.98 ms` at 50% deletes" }),
    "deletes.0.ms": c("1.18", "ms", { scale: "6M rows, 0% deleted", storage: NVME, src: NOTES + " :: `0%` undeleted scan at `1.18 ms`" }),
    "deletes.99.before_ms": c("6.25", "ms", { scale: "6M rows, 99% deleted", storage: NVME, src: NOTES + " :: **`6.25 ms -> 0.37 ms`", note: "Wave-log before/after." }),
    "deletes.99.after_ms": c("0.37", "ms", { scale: "6M rows, 99% deleted", storage: NVME, src: BENCH + " :: `0.37 ms` at 99% deletes" }),
    "deletes.1.overhead_ms": c("0.03", "ms", { scale: "6M rows, 1% deleted", storage: NVME, text: "+0.03", src: BENCH + " :: `+0.03 ms` (`1.02×`) overhead at 1% deletes" }),
    "deletes.pruned_gets": c("0", "GETs", { scale: "pruned S3 files", storage: S3, src: BENCH + " :: **`0` delete GETs** on pruned S3 files" }),
    "split.skew": c("5.8", "x", { scale: "tests/splitter_e2e.rs", src: MXN + " :: balances `5.8×` skewed mixed Vortex + Parquet files" }),
    "split.rows": c("2,000", "rows", { scale: "tests/splitter_e2e.rs", src: MXN + " :: into exact `2,000`-row splits" }),
    "split.footer_gets": c("0", "GETs", { scale: "tests/splitter_e2e.rs", src: MXN + " :: **`0` remote metadata/footer GETs**" })
  };

  // ---- Q6 derived values (thread.q6). Computed with Fig.q6Zones' formula; the smoke test re-checks. ----
  var dq = { scale: "TPC-H SF=1 lineitem as generated by crates/scandal-bench/src/tpch_gen.rs", machine: "", tag: "D" };
  function d(raw, unit, note, extra) { var o = Object.assign({}, dq, extra || {}); o.note = note; o.src = GEN + " :: order_date_days"; return c(raw, unit, o); }
  Object.assign(canon, {
    "q6.rows": d("6,000,008", "rows", "214,286 order groups × 28 line items"),
    "q6.columns_touched": d("4", "columns", "l_shipdate, l_discount, l_quantity, l_extendedprice of 15 (the generator omits l_comment)"),
    "q6.zones.total": d("733", "zones", "ceil(6,000,008 / 8,192)"),
    "q6.zones.kept": d("140", "zones", "zones whose l_shipdate range meets [8766, 9131)"),
    "q6.zones.skipped": d("593", "zones", "733 - 140"),
    "q6.zones.contained": d("82", "zones", "zones whose whole l_shipdate range lies inside [8766, 9131), from the generator's date layout. CAPABILITIES.md says the worker proves these 82 in; the per-zone outcome on Q6 was not measured, so do not present the 82 / 58 split as a counted result"),
    "q6.zones.fringe": d("58", "zones", "kept zones that straddle a date bound"),
    "q6.zones.kept_pct": d("19.1", "%", "140 / 733"),
    "q6.rows_kept": d("1,146,880", "rows", "140 zones × 8,192"),
    "q6.rg.total": d("49", "row groups", "ceil(6,000,008 / 122,880)"),
    "q6.rg.kept": d("11", "row groups", "row groups whose l_shipdate range meets [8766, 9131)"),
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
      rev: "b73d573",
      vortexRev: "f76cabae",
      datafusion: "56",
      duckdb: "2.0.0",
      s3Profile: "In-process throttled object store: 50 ms time to first byte, 100 MiB/s, a token bucket that starts each iteration at 5 MiB, connection-reset injection. DuckDB tables use a separate HTTP range server with the same 50 ms and 100 MiB/s.",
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

    // Where each piece of code lives today and where it is going (addendum C). `label` is the
    // only legal text for .crate in an in-code header; `paths` are prefixes for the cite check.
    crateMap: [
      { label: "vortex-scan", today: "crates/scandal/src/{plan,compile,scan,probe,merge,split,sync,kernel}/", upstream: "vortex-scan", status: "being upstreamed",
        paths: ["crates/scandal/src/plan/", "crates/scandal/src/compile/", "crates/scandal/src/scan/", "crates/scandal/src/probe/", "crates/scandal/src/merge/", "crates/scandal/src/split/", "crates/scandal/src/sync/", "crates/scandal/src/kernel/", "crates/scandal/src/morsel/", "crates/scandal/src/lib.rs"] },
      { label: "vortex-io", today: "crates/scandal/src/io/, crates/scandal/src/budget/", upstream: "vortex-io (the I/O scheduler is Vortex PR #12594, unmerged)", status: "being upstreamed",
        paths: ["crates/scandal/src/io/", "crates/scandal/src/budget/"] },
      { label: "vortex-scan (host)", today: "crates/scandal/src/host/", upstream: "vortex-scan host module behind the arrow feature", status: "being upstreamed",
        paths: ["crates/scandal/src/host/"] },
      { label: "vortex-layout", today: "crates/scandal-vortex", upstream: "vortex-layout / vortex-file", status: "being upstreamed",
        paths: ["crates/scandal-vortex/"] },
      { label: "vortex-parquet (proposed)", today: "crates/scandal-parquet", upstream: "a Parquet lowering crate, proposed vortex-parquet", status: "proposed",
        paths: ["crates/scandal-parquet/"] },
      { label: "experimental", today: "crates/scandal-iceberg, crates/scandal-orc, crates/scandal-duckdb-format", upstream: "experimental lowerings outside the core", status: "experimental",
        paths: ["crates/scandal-iceberg/", "crates/scandal-orc/", "crates/scandal-duckdb-format/"] },
      { label: "vortex-datafusion", today: "crates/scandal-datafusion (plus the vendored crates/vortex-datafusion)", upstream: "vortex-datafusion", status: "being upstreamed",
        paths: ["crates/scandal-datafusion/", "crates/vortex-datafusion/"] },
      { label: "vortex-duckdb", today: "crates/scandal-duckdb (plus the vendored crates/vortex-duckdb)", upstream: "vortex-duckdb", status: "being upstreamed",
        paths: ["crates/scandal-duckdb/", "crates/vortex-duckdb/"] },
      { label: "upstream gap", today: "docs/UPSTREAM_VORTEX.md (function properties, float pruning without nan_count, buffer detach, wide-footer O(N))", upstream: "vortex-expr / vortex-buffer / vortex-file", status: "proposed upstream",
        paths: ["docs/UPSTREAM_VORTEX.md"] }
    ],


    // M formats x N engines (F1.3). status: live | model | synthetic | not-built. series = chart slot.
    formats: [
      { id: "vortex", name: "Vortex", status: "live", series: 1, crate: "scandal-vortex", note: "One lowerer per layout (struct, dict, zoned, chunked, list, list view, flat). Zone statistics and satisfy proofs through the upstream expression vocabulary." },
      { id: "parquet", name: "Parquet", status: "live", series: 2, crate: "scandal-parquet", note: "Footer, row-group statistics, page index and Bloom filters (SBBF); Dremel levels and shredded Variant leaves." },
      { id: "iceberg", name: "Iceberg", status: "model", series: 3, crate: "scandal-iceberg", note: "A table layer over caller-built data-file entries: no metadata.json or manifest parsing. Positional deletes and Puffin deletion vectors; equality deletes are rejected. Data files lower through the Vortex and Parquet builders." },
      { id: "duckdb", name: ".duckdb", status: "live", series: 4, crate: "scandal-duckdb-format", note: "A pure-Rust reader of DuckDB's storage format (no unsafe code): scan, probes, merge, delete vectors and a one-round-trip open on object storage. Flat scalar types only." },
      { id: "orc", name: "ORC", status: "synthetic", series: 5, crate: "scandal-orc", note: "The runnable path in scandal-datafusion reads a synthetic SCORC001 container, not Apache ORC files. The scandal-orc lowerer itself has no stream decoder." }
    ],
    hosts: [
      { id: "datafusion", name: "DataFusion", status: "live", series: 1, crate: "scandal-datafusion",
        note: "Live. ScandalTableProvider and ScandalExec read every format and produced every headline DataFusion number. Optimizer rules (ungrouped aggregate pushdown, nested field projection, top-K zone order, and sorted-probe join with the probe feature) are opt-in through register_scandal_rules; no headline sweep installs them, the rule benchmarks and the 7-query runtime do. A second path rewrites upstream vortex-datafusion scans into ScanDAL scans and is installed only by tests.",
        adapters: [
          { id: "scandal-datafusion", crate: "scandal-datafusion", status: "live", note: "ScandalTableProvider / ScandalExec, multi-format; rules opt-in." },
          { id: "vortex-datafusion-v3", crate: "scandal-datafusion (vortex_opt)", status: "test-only", note: "scandal-datafusion's vortex_opt module rewrites the vendored vortex-datafusion VortexSource into a ScanDAL source; only tests install it." }
        ] },
      { id: "duckdb", name: "DuckDB", status: "live", series: 2, crate: "scandal-duckdb, vortex-duckdb",
        note: "Two adapters. scandal-duckdb is a library that registers table functions scandal_parquet, scandal_vortex and scandal_duckdb on a connection, with projection pushdown and a string filter parameter, its own HTTP range driver, and encoding-preserving export. It has no dynamic filters, aggregates or unnest. vortex-duckdb is the vendored upstream extension with the ScanDAL V3 path, which is opt-in (default scan mode is V1); V3 adds filter, dynamic-filter and ungrouped aggregate pushdown, and unnest needs V3Opt. The 5-way suites use scandal-duckdb; the full SQL suites use vortex-duckdb at V3Opt.",
        adapters: [
          { id: "scandal-duckdb", crate: "scandal-duckdb", status: "live", note: "String filters, own HTTP driver, fixed 256 MiB budget." },
          { id: "vortex-duckdb", crate: "vortex-duckdb", status: "opt-in", note: "V3 path through VORTEX_SCAN=v3 or set_scan_mode; V1 is the default." }
        ] },
      { id: "clickhouse", name: "ClickHouse", status: "not-built", series: 3 },
      { id: "spark-trino", name: "Spark / Trino", status: "not-built", series: 4 },
      { id: "velox", name: "Velox", status: "not-built", series: 5 },
      { id: "gpu", name: "GPU engines", status: "not-built", series: 6, note: "MemoryPlacement::Device is plumbed in the I/O and budget layers only; no device driver exists and no GPU engine is integrated." }
    ],

    // The worked example: TPC-H Q6 against lineitem on simulated S3. The thread teaches Q6 on the Parquet file
    // (the 1-GET result) and contrasts it with the Vortex file.
    thread: {
      q6: {
        sql: "SELECT SUM(l_extendedprice * l_discount) AS revenue\nFROM lineitem\nWHERE l_shipdate >= 8766 AND l_shipdate < 9131\n  AND l_discount >= 0.05 AND l_discount <= 0.07\n  AND l_quantity < 24.0",
        sqlSrc: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs:353",
        setup: "TPC-H SF=1 lineitem as written by scandal-bench: one Parquet file (49 row groups of 122,880 rows) read through ScanDAL on DataFusion 56, 16 partitions, Apple M5 Max, simulated S3 (50 ms first byte, 100 MiB/s). The same table is also written as a Vortex file (733 zones of 8,192 rows) for contrast.",
        endpointNote: "The thread teaches Q6 on the Parquet file: 110.2 ms and 1 GET, against 1,322.5 ms and 45 GETs for DataFusion's built-in Parquet scan (12.00×). The Vortex file through the same core takes 281.3 ms and 6 GETs on S3 (4.70× over the baseline), and is the fastest on NVMe (1.67 ms against 4.88 ms for the Parquet file).",
        // Generator constants for Fig.q6Zones / Fig.zoneStrip (tpch_gen.rs).
        rows: 6000008, orderGroups: 214286, linesPerGroup: 28, ordersPerGroup: 7,
        zoneRows: 8192, rgRows: 122880, morselRows: 16384,
        dayMin: 8035, daySpan: 2404, jitter: 5, shipLo: 8766, shipHi: 9131, shipOffMin: 1, shipOffMax: 90,
        discRates: [0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10], discLo: 0.05, discHi: 0.07,
        qtyMax: 50, qtyLt: 24,
        // Stage `what` texts are neutral placeholders; chapter writers refine them. Stages follow chapter order.
        stages: [
          { n: 0, title: "Request", chapters: ["why", "interface"],
            what: "What the host asks the scan for: the columns it needs, the filters it can push down, and what stays with the host.",
            numbers: [{ tag: "D", key: "q6.columns_touched", text: "4 of 15 columns touched" }] },
          { n: 1, title: "File and plan", chapters: ["vortex", "interface"],
            what: "How the file is opened and described to the engine, and what the format's lowerer produces for it.",
            numbers: [{ tag: "D", key: "q6.rows", text: "6,000,008 rows" }, { tag: "D", key: "q6.rg.total", text: "Parquet: 49 row groups of 122,880" }, { tag: "D", key: "q6.zones.total", text: "Vortex: 733 zones of 8,192 rows" }] },
          { n: 2, title: "Pruning", chapters: ["plan"],
            what: "Which parts of the file the filters rule out from statistics before any column data is read.",
            numbers: [{ tag: "D", key: "q6.rg.kept", text: "Parquet row groups: 11 of 49 kept" }, { tag: "D", key: "q6.zones.kept", text: "Vortex zones: 140 of 733 kept" }] },
          { n: 3, title: "Decode", chapters: ["execution"],
            what: "In what order the surviving columns are decoded and how each filter narrows the rows that reach the next column.",
            numbers: [{ tag: "D", key: "q6.date_pct", text: "15.2% pass the date filter" }, { tag: "D", key: "q6.disc_pct", text: "27.3% pass discount" }, { tag: "D", key: "q6.qty_pct", text: "about 46% pass quantity" }, { tag: "D", key: "q6.rows_out_pct", text: "about 1.9% of rows out" }] },
          { n: 4, title: "I/O schedule", chapters: ["io"],
            what: "Which byte ranges are announced and demanded, how the scheduler merges them, and how many requests reach storage.",
            numbers: [{ tag: "M", key: "q6.s3.scandal_pq.gets", text: "1 GET on the Parquet file" }, { tag: "M", key: "q6.s3.scandal_vx.gets", text: "6 GETs on the Vortex file" }, { tag: "M", key: "q6.s3.df_parquet.gets", text: "45 GETs for DataFusion Parquet" }] },
          { n: 5, title: "Result", chapters: ["index", "evidence"],
            what: "What the host receives and how the end-to-end time compares with the baseline and with the other file format.",
            numbers: [{ tag: "M", key: "q6.s3.scandal_pq.ms", text: "110.2 ms on the Parquet file" }, { tag: "M", key: "q6.s3.speedup_pq", text: "12.00× vs DataFusion Parquet" }, { tag: "M", key: "q6.s3.scandal_vx.ms", text: "281.3 ms on the Vortex file" }] }
        ]
      }
    },

    // Per-query TPC-H SF=1 values, rebuilt from BENCHMARKS.md (NVMe and S3 per-query tables). Every query now has
    // DataFusion Parquet (df_parquet), ScanDAL Parquet (pq) and ScanDAL Vortex (vx) times, and GETs on S3.
    // speedup_vs_df_parquet is the table's best-speedup column; speedup_pq and speedup_vx are df_parquet_ms / ms.
    // vortex-datafusion and `unattributed` values are no longer recorded per query (null).
    tpch: {
      queries: 22,
      perQuery: [
      { q: 1, run: "BENCHMARKS.md sweep", src: BENCH + " :: `958.6 ms` (`52` GETs)",
        s3: { vx_ms: 240, vx_gets: 6, pq_ms: 607.3, pq_gets: 8, unattributed: null, df_parquet_ms: 958.6, df_parquet_gets: 52, vortex_df_ms: null, speedup_vs_df_parquet: 3.99, speedup_pq: 1.58, speedup_vx: 3.99, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 20.5, pq_ms: 22.37, df_parquet_ms: 20, vortex_df_ms: null, speedup_pq: 0.89, speedup_vx: 0.98 } },
      { q: 2, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,660.7 ms` (`73` GETs)",
        s3: { vx_ms: 227.8, vx_gets: 11, pq_ms: 178.3, pq_gets: 9, unattributed: null, df_parquet_ms: 1660.7, df_parquet_gets: 73, vortex_df_ms: null, speedup_vs_df_parquet: 9.31, speedup_pq: 9.31, speedup_vx: 7.29, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 8.8, pq_ms: 11.82, df_parquet_ms: 11.59, vortex_df_ms: null, speedup_pq: 0.98, speedup_vx: 1.32 } },
      { q: 3, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,367.1 ms` (`36` GETs)",
        s3: { vx_ms: 393.6, vx_gets: 9, pq_ms: 407.5, pq_gets: 7, unattributed: null, df_parquet_ms: 1367.1, df_parquet_gets: 36, vortex_df_ms: null, speedup_vs_df_parquet: 3.47, speedup_pq: 3.35, speedup_vx: 3.47, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 4.8, pq_ms: 6.84, df_parquet_ms: 10.05, vortex_df_ms: null, speedup_pq: 1.47, speedup_vx: 2.09 } },
      { q: 4, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,076.6 ms` (`10` GETs)",
        s3: { vx_ms: 223.2, vx_gets: 5, pq_ms: 296.8, pq_gets: 50, unattributed: null, df_parquet_ms: 1076.6, df_parquet_gets: 10, vortex_df_ms: null, speedup_vs_df_parquet: 4.82, speedup_pq: 3.63, speedup_vx: 4.82, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 2.58, pq_ms: 2.65, df_parquet_ms: 4.76, vortex_df_ms: null, speedup_pq: 1.8, speedup_vx: 1.84 } },
      { q: 5, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,419.6 ms` (`45` GETs)",
        s3: { vx_ms: 230.6, vx_gets: 11, pq_ms: 684, pq_gets: 12, unattributed: null, df_parquet_ms: 1419.6, df_parquet_gets: 45, vortex_df_ms: null, speedup_vs_df_parquet: 6.16, speedup_pq: 2.08, speedup_vx: 6.16, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 5.44, pq_ms: 6.58, df_parquet_ms: 11.37, vortex_df_ms: null, speedup_pq: 1.73, speedup_vx: 2.09 } },
      { q: 6, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,322.5 ms` (`45` GETs)",
        s3: { vx_ms: 281.3, vx_gets: 6, pq_ms: 110.2, pq_gets: 1, unattributed: null, df_parquet_ms: 1322.5, df_parquet_gets: 45, vortex_df_ms: null, speedup_vs_df_parquet: 12, speedup_pq: 12, speedup_vx: 4.7, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 1.67, pq_ms: 4.88, df_parquet_ms: 7.39, vortex_df_ms: null, speedup_pq: 1.51, speedup_vx: 4.43 } },
      { q: 7, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,864.0 ms` (`116` GETs)",
        s3: { vx_ms: 223.9, vx_gets: 14, pq_ms: 351, pq_gets: 8, unattributed: null, df_parquet_ms: 1864, df_parquet_gets: 116, vortex_df_ms: null, speedup_vs_df_parquet: 8.32, speedup_pq: 5.31, speedup_vx: 8.33, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 11.09, pq_ms: 17.24, df_parquet_ms: 19.19, vortex_df_ms: null, speedup_pq: 1.11, speedup_vx: 1.73 } },
      { q: 8, run: "BENCHMARKS.md sweep", src: BENCH + " :: `2,406.1 ms` (`108` GETs)",
        s3: { vx_ms: 421.4, vx_gets: 14, pq_ms: 699.9, pq_gets: 14, unattributed: null, df_parquet_ms: 2406.1, df_parquet_gets: 108, vortex_df_ms: null, speedup_vs_df_parquet: 5.71, speedup_pq: 3.44, speedup_vx: 5.71, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 10.32, pq_ms: 14.87, df_parquet_ms: 21.73, vortex_df_ms: null, speedup_pq: 1.46, speedup_vx: 2.11 } },
      { q: 9, run: "BENCHMARKS.md sweep", src: BENCH + " :: `2,434.1 ms` (`234` GETs)",
        s3: { vx_ms: 518.9, vx_gets: 12, pq_ms: 798.2, pq_gets: 13, unattributed: null, df_parquet_ms: 2434.1, df_parquet_gets: 234, vortex_df_ms: null, speedup_vs_df_parquet: 4.69, speedup_pq: 3.05, speedup_vx: 4.69, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 19.4, pq_ms: 36.07, df_parquet_ms: 34.79, vortex_df_ms: null, speedup_pq: 0.96, speedup_vx: 1.79 } },
      { q: 10, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,390.3 ms` (`25` GETs)",
        s3: { vx_ms: 333.7, vx_gets: 8, pq_ms: 358.7, pq_gets: 7, unattributed: null, df_parquet_ms: 1390.3, df_parquet_gets: 25, vortex_df_ms: null, speedup_vs_df_parquet: 4.17, speedup_pq: 3.88, speedup_vx: 4.17, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 10.62, pq_ms: 10.09, df_parquet_ms: 23.48, vortex_df_ms: null, speedup_pq: 2.33, speedup_vx: 2.21 } },
      { q: 11, run: "BENCHMARKS.md sweep", src: BENCH + " :: `765.6 ms` (`46` GETs)",
        s3: { vx_ms: 222, vx_gets: 6, pq_ms: 236.5, pq_gets: 6, unattributed: null, df_parquet_ms: 765.6, df_parquet_gets: 46, vortex_df_ms: null, speedup_vs_df_parquet: 3.45, speedup_pq: 3.24, speedup_vx: 3.45, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 5.4, pq_ms: 8.36, df_parquet_ms: 7.76, vortex_df_ms: null, speedup_pq: 0.93, speedup_vx: 1.44 } },
      { q: 12, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,520.0 ms` (`51` GETs)",
        s3: { vx_ms: 478, vx_gets: 11, pq_ms: 181.6, pq_gets: 13, unattributed: null, df_parquet_ms: 1520, df_parquet_gets: 51, vortex_df_ms: null, speedup_vs_df_parquet: 8.37, speedup_pq: 8.37, speedup_vx: 3.18, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 4.82, pq_ms: 8.57, df_parquet_ms: 10.46, vortex_df_ms: null, speedup_pq: 1.22, speedup_vx: 2.17 } },
      { q: 13, run: "BENCHMARKS.md sweep", src: BENCH + " :: `291.8 ms` (`44` GETs)",
        s3: { vx_ms: 179.4, vx_gets: 3, pq_ms: 130, pq_gets: 2, unattributed: null, df_parquet_ms: 291.8, df_parquet_gets: 44, vortex_df_ms: null, speedup_vs_df_parquet: 2.24, speedup_pq: 2.24, speedup_vx: 1.63, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 6.83, pq_ms: 8.48, df_parquet_ms: 10.61, vortex_df_ms: null, speedup_pq: 1.25, speedup_vx: 1.55 } },
      { q: 14, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,451.4 ms` (`16` GETs)",
        s3: { vx_ms: 177.1, vx_gets: 6, pq_ms: 124.7, pq_gets: 2, unattributed: null, df_parquet_ms: 1451.4, df_parquet_gets: 16, vortex_df_ms: null, speedup_vs_df_parquet: 11.64, speedup_pq: 11.64, speedup_vx: 8.2, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 2.27, pq_ms: 3.57, df_parquet_ms: 10.16, vortex_df_ms: null, speedup_pq: 2.85, speedup_vx: 4.48 } },
      { q: 15, run: "BENCHMARKS.md sweep", src: BENCH + " :: `2,293.7 ms` (`29` GETs)",
        s3: { vx_ms: 291.2, vx_gets: 11, pq_ms: 185.2, pq_gets: 3, unattributed: null, df_parquet_ms: 2293.7, df_parquet_gets: 29, vortex_df_ms: null, speedup_vs_df_parquet: 12.38, speedup_pq: 12.38, speedup_vx: 7.88, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 4.69, pq_ms: 7.38, df_parquet_ms: 14.29, vortex_df_ms: null, speedup_pq: 1.94, speedup_vx: 3.05 } },
      { q: 16, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,135.4 ms` (`37` GETs)",
        s3: { vx_ms: 122.5, vx_gets: 3, pq_ms: 114.6, pq_gets: 3, unattributed: null, df_parquet_ms: 1135.4, df_parquet_gets: 37, vortex_df_ms: null, speedup_vs_df_parquet: 9.9, speedup_pq: 9.91, speedup_vx: 9.27, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 5.9, pq_ms: 6.64, df_parquet_ms: 9.31, vortex_df_ms: null, speedup_pq: 1.4, speedup_vx: 1.58 } },
      { q: 17, run: "BENCHMARKS.md sweep", src: BENCH + " :: `2,967.0 ms` (`211` GETs)",
        s3: { vx_ms: 425.8, vx_gets: 16, pq_ms: 1305.9, pq_gets: 16, unattributed: null, df_parquet_ms: 2967, df_parquet_gets: 211, vortex_df_ms: null, speedup_vs_df_parquet: 6.97, speedup_pq: 2.27, speedup_vx: 6.97, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 10.62, pq_ms: 26.98, df_parquet_ms: 24.26, vortex_df_ms: null, speedup_pq: 0.9, speedup_vx: 2.28 } },
      { q: 18, run: "BENCHMARKS.md sweep", src: BENCH + " :: `2,612.9 ms` (`229` GETs)",
        s3: { vx_ms: 326, vx_gets: 14, pq_ms: 1369.3, pq_gets: 18, unattributed: null, df_parquet_ms: 2612.9, df_parquet_gets: 229, vortex_df_ms: null, speedup_vs_df_parquet: 8.01, speedup_pq: 1.91, speedup_vx: 8.02, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 56.83, pq_ms: 67.57, df_parquet_ms: 64.15, vortex_df_ms: null, speedup_pq: 0.95, speedup_vx: 1.13 } },
      { q: 19, run: "BENCHMARKS.md sweep", src: BENCH + " :: `2,437.9 ms` (`259` GETs)",
        s3: { vx_ms: 317.7, vx_gets: 10, pq_ms: 677.9, pq_gets: 6, unattributed: null, df_parquet_ms: 2437.9, df_parquet_gets: 259, vortex_df_ms: null, speedup_vs_df_parquet: 7.67, speedup_pq: 3.6, speedup_vx: 7.67, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 6.87, pq_ms: 25.85, df_parquet_ms: 20.48, vortex_df_ms: null, speedup_pq: 0.79, speedup_vx: 2.98 } },
      { q: 20, run: "BENCHMARKS.md sweep", src: BENCH + " :: `1,829.7 ms` (`73` GETs)",
        s3: { vx_ms: 327.4, vx_gets: 11, pq_ms: 187.2, pq_gets: 5, unattributed: null, df_parquet_ms: 1829.7, df_parquet_gets: 73, vortex_df_ms: null, speedup_vs_df_parquet: 9.77, speedup_pq: 9.77, speedup_vx: 5.59, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 6.32, pq_ms: 10.1, df_parquet_ms: 13.79, vortex_df_ms: null, speedup_pq: 1.37, speedup_vx: 2.18 } },
      { q: 21, run: "BENCHMARKS.md sweep", src: BENCH + " :: `3,618.3 ms` (`235` GETs)",
        s3: { vx_ms: 587.9, vx_gets: 20, pq_ms: 2022.2, pq_gets: 28, unattributed: null, df_parquet_ms: 3618.3, df_parquet_gets: 235, vortex_df_ms: null, speedup_vs_df_parquet: 6.15, speedup_pq: 1.79, speedup_vx: 6.15, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 16.61, pq_ms: 26.93, df_parquet_ms: 25.83, vortex_df_ms: null, speedup_pq: 0.96, speedup_vx: 1.56 } },
      { q: 22, run: "BENCHMARKS.md sweep", src: BENCH + " :: `442.6 ms` (`31` GETs)",
        s3: { vx_ms: 176.8, vx_gets: 4, pq_ms: 169.9, pq_gets: 3, unattributed: null, df_parquet_ms: 442.6, df_parquet_gets: 31, vortex_df_ms: null, speedup_vs_df_parquet: 2.61, speedup_pq: 2.61, speedup_vx: 2.5, speedup_vs_vortex_df: null },
        nvme: { vx_ms: 4.16, pq_ms: 5.79, df_parquet_ms: 7.35, vortex_df_ms: null, speedup_pq: 1.27, speedup_vx: 1.77 } }
      ]
    },

    // Reader and driver suites carried over from the pre-rewrite registry. Only parquet_vs_parquet_rs is reprinted
    // in BENCHMARKS.md section 4; the other suites are not in the current docs and are kept for the evidence figures.
    // Raw engine ids go through `labels`. ms values are wall times; gets are steady-state GETs.
    suites: {
      parquet_vs_parquet_rs: { engine: "scandal-pq-vs-parquet-rs", baseline: "parquet-rs", cases: [
        { id: "sf1_flt", label: "TPC-H SF=1 selective filter, 6M rows", nvme_ms: 0.49, nvme_base_ms: 20.78, s3_ms: 107.99, s3_base_ms: 845.43, s3_gets: 2, s3_base_gets: 43 },
        { id: "statpopgen", label: "Nested List<i32>, 5,000 × 4,000", nvme_ms: 0.81, nvme_base_ms: 30.58, s3_ms: 118.34, s3_base_ms: 246.23, s3_gets: 2, s3_base_gets: 4 },
        { id: "cb_like", label: "ClickBench URL LIKE, 10M rows NVMe / 1M S3", nvme_ms: 16.65, nvme_base_ms: 247.95, s3_ms: 169.73, s3_base_ms: 360.26, s3_gets: 3, s3_base_gets: 106 },
        { id: "cb_proj", label: "ClickBench 10M projection (NVMe) / SF=1 projection (S3)", nvme_ms: 10.50, nvme_base_ms: 127.44, s3_ms: 112.28, s3_base_ms: 715.91, s3_gets: 2, s3_base_gets: 33 },
        { id: "variant", label: "Shredded variant, 200K rows, 38 leaves", nvme_ms: 6.19, nvme_base_ms: 13.76, s3_ms: 122.85, s3_base_ms: 720.58, s3_gets: 2, s3_base_gets: 393 }
      ] },
      vortex_standalone: { engine: "scandal-vortex", baseline: "vortex-v1", cases: [
        { id: "sf1_proj", label: "TPC-H SF=1 lineitem scan, 6M rows, 16 threads", nvme_ms: 1.09, nvme_base_ms: 2.79, s3_ms: 113.70, s3_base_ms: 110.81, s3_gets: 3, s3_base_gets: 2 },
        { id: "sf1_agg", label: "TPC-H SF=1 aggregate from statistics, 6M rows", nvme_ms: 0.10, nvme_base_ms: 3.24, base_note: "vs vortex-v2", s3_ms: 53.19, s3_base_ms: 109.94, s3_gets: 1, s3_base_gets: 2 },
        { id: "statpopgen", label: "Nested List<i32>, 5,000 × 4,000, 8 threads", nvme_ms: 0.70, nvme_base_ms: 2.53, s3_ms: 108.64, s3_base_ms: 112.74, s3_gets: 2, s3_base_gets: 2 },
        { id: "wide_1k", label: "1,000-column table, 5 projected", nvme_ms: 0.55, nvme_base_ms: 1.60, base_note: "NVMe vs vortex-v2; S3 vs parquet-rs", s3_ms: 54.35, s3_base_ms: 157.94, s3_gets: 1, s3_base_gets: 7 }
      ] },
      clickbench_10m: { engine: "scandal-df-vx", cases: [
        { id: "cb_q0", label: "ClickBench Q0, COUNT(*), 10M rows", s3_ms: 0.56, s3_gets: 0, vortex_df_s3_ms: 3095.63, df_parquet_s3_ms: 1558.0 },
        { id: "cb_q1", label: "ClickBench Q1, selective filter, 10M rows", s3_ms: 53.56, s3_gets: 1, vortex_df_s3_ms: 3151.41, vortex_df_s3_gets: 2, nvme_ms: 0.95, vortex_df_nvme_ms: 1.69 },
        { id: "cb_q29", label: "ClickBench Q29, GROUP BY user_id, 10M rows", s3_ms: 208.60, s3_gets: 10, vortex_df_s3_ms: 3351.68, vortex_df_s3_gets: 12, nvme_ms: 16.92, vortex_df_nvme_ms: 17.94 },
        { id: "cb_q23", label: "ClickBench Q23, URL LIKE + GROUP BY, 10M rows (Parquet file)", s3_ms: 1549.72, s3_gets: 17, df_parquet_s3_ms: 2374.08, df_parquet_s3_gets: 1501, nvme_ms: 25.56, df_parquet_nvme_ms: 26.43 },
        { id: "cb_q20", label: "ClickBench Q20, substring scan, 10M rows", s3_ms: 1461.87, s3_gets: 48, df_parquet_s3_ms: 2217.18, df_parquet_s3_gets: 101, vortex_df_s3_ms: 4672.2, vortex_df_s3_gets: 96, nvme_ms: 15.14, df_parquet_nvme_ms: 19.82 }
      ] },
      drivers: { cases: [
        { id: "semijoin_vx", label: "Sorted semi-join, 0.01% keys, 6M-row Vortex file, 8 threads", nvme_ms: 0.63, nvme_base_ms: 11.97, base: "full scan", s3_ms: 211.82, s3_base_ms: 409.46, s3_gets: 17, s3_base_gets: 5 },
        { id: "semijoin_pq", label: "Sorted semi-join, 0.01% keys, 6M-row Parquet file, 8 threads", nvme_ms: 2.76, nvme_base_ms: 22.42, base: "full scan", s3_ms: 166.43, s3_base_ms: 458.31, s3_gets: 13, s3_base_gets: 5 },
        { id: "merge_lww", label: "8-way sorted merge, last write wins, 1.05M rows", nvme_ms: 3.26, nvme_base_ms: 17.36, base: "20-thread naive merge", s3_ms: 221.45, s3_base_ms: 492.45, s3_gets: 27, s3_base_gets: 16 },
        { id: "probe_vx", label: "Point lookups, 1,000 row ids, Vortex file, warm p50 (earlier run)", nvme_ms: 0.43, nvme_base_ms: 0.42, base: "uncached probe", s3_ms: 0.78, s3_base_ms: 53.81, s3_gets: 149, s3_base_gets: 450 },
        { id: "probe_pq", label: "Point lookups, 1,000 row ids, Parquet file, warm p50", nvme_ms: 1.87, nvme_base_ms: 2.48, base: "uncached probe", s3_ms: 2.83, s3_base_ms: 55.52, s3_gets: 361, s3_base_gets: 829 },
        { id: "dynfilter", label: "Mid-scan runtime filter, 0.1% join, 6M-row Vortex file, 8 threads", nvme_ms: 0.93, nvme_base_ms: 15.38, base: "unpruned scan", s3_ms: 320.87, s3_base_ms: 447.13, s3_gets: 49, s3_base_gets: 6 },
        { id: "limit100", label: "SELECT * LIMIT 100, 6M-row Vortex file", nvme_ms: 0.29, nvme_base_ms: 10.32, base: "full scan", s3_ms: 118.39, s3_base_ms: 442.57, s3_gets: 4, s3_base_gets: 5 }
      ] }
    }
  };

  window.SCANDAL_EXPLAINER_DATA = data;
})();
