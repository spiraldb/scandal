// The Vortex Scan Engine explainer: every number shown on any page.
// Classic script (works from file://). Global: window.SCANDAL_EXPLAINER_DATA.
//
// Rules
// - Prose reads numbers only through `canon` keys: <span class="num" data-num="KEY">fallback</span>.
// - Figures read `canon`, `thread.q6`, `tpch.perQuery` and `suites` via ctx.data in Fig.mount.
// - Each canon entry: { v, text, unit, scale, storage, baseline, machine, src, tag?, note? }.
//   `v` is the number (or [lo, hi] for a range, or null when no source records it).
//   `text` is the exact display string data-num renders. `src` is "<repo file> :: <search string>".
//   `tag` is "M" (measured, from repo docs), "D" (derived; arithmetic in `note`) or "I" (illustrative).
// - Raw benchmark ids (scandal-df-vx, df-parquet, ...) appear only as keys; render them through
//   `labels` (Fig.label(id) / <span data-label="id">).
// - No colours here. Series colours come from labels[id].series -> .is-series-N in styles.css.
(function () {
  "use strict";

  var MACHINE = "Apple M5 Max";
  var S3 = "simulated S3 (50 ms first byte, 100 MiB/s)";
  var NVME = "local NVMe";
  var MEM = "in memory";
  var CODE = "code at a814d0b";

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
    e.v = parts.length === 2 ? [parse(parts[0]), parse(parts[1])] : parse(s);
    var body = parts.length === 2 ? parts[0] + "–" + parts[1] : s;
    e.text = o.text || (unit === "x" ? body + "×" : unit === "%" ? body + "%" : body);
    return e;
  }

  var README = "README.md";
  var NOTES = "docs/BLOG_NOTES.md";
  var MXN = "docs/BLOG_SCAN_ENGINE_MXN.md";
  var OLD = "docs/explainer/data.js (pre-rewrite, git a814d0b)";
  var TPCH = "TPC-H SF=1, 22 queries, DataFusion 56, 16 partitions";
  var TPCH12 = "TPC-H SF=1, 12-query run (8 TPC-H + 4 ClickBench 1M), DataFusion 56";
  var TPCH17 = "TPC-H SF=1, 17-query run, DataFusion 56";

  var canon = {
    // ---- TPC-H SF=1 on simulated S3, all 22 queries (README "Headline Results") ----
    "tpch.s3.scandal_vx.total_s": c("7.45", "s", { scale: TPCH, storage: S3, src: README + " :: `7.45 s`" }),
    "tpch.s3.scandal_vx.gets": c("214", "GETs", { scale: TPCH, storage: S3, src: README + " :: `214` GETs", note: "Steady-state data GETs; footers warm for every engine." }),
    "tpch.s3.scandal_vx.mib": c("455.6", "MiB", { scale: TPCH, storage: S3, src: README + " :: `455.6 MiB`" }),
    "tpch.s3.scandal_pq.total_s": c("11.49", "s", { scale: TPCH, storage: S3, src: README + " :: `11.49 s`" }),
    "tpch.s3.scandal_pq.gets": c("237", "GETs", { scale: TPCH, storage: S3, src: README + " :: `237` GETs" }),
    "tpch.s3.scandal_pq.mib": c("1,121.6", "MiB", { scale: TPCH, storage: S3, src: README + " :: `1,121.6 MiB`" }),
    "tpch.s3.df_parquet.total_s": c("36.81", "s", { scale: TPCH, storage: S3, src: README + " :: `36.81 s`" }),
    "tpch.s3.df_parquet.gets": c("21,380", "range requests", { scale: TPCH, storage: S3, src: README + " :: `21,380` GETs" }),
    "tpch.s3.df_parquet.mib": c(null, "MiB", { scale: TPCH, storage: S3, src: "not recorded in README or docs" }),
    "tpch.s3.vortex_df.total_s": c("24.03", "s", { scale: TPCH, storage: S3, src: README + " :: `24.03 s`" }),
    "tpch.s3.vortex_df.gets": c(null, "GETs", { scale: TPCH, storage: S3, src: "not recorded. The old explainer's 494 GETs has no source in README or docs; omitted." }),
    "tpch.s3.vortex_df.mib": c("2,276", "MiB", { scale: TPCH, storage: S3, src: README + " :: `2,276 MiB`" }),
    "tpch.s3.gets_ratio_vs_df_parquet": c("100", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", src: README + " :: `100×` fewer GETs", note: "21,380 / 214 = 99.9" }),
    "tpch.s3.total_ratio.vx_vs_df_parquet": c("4.94", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", src: README + " :: `4.94×` total" }),
    "tpch.s3.total_ratio.vx_vs_vortex_df": c("3.22", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", src: README + " :: `3.22×` total" }),
    "tpch.s3.geomean.vx_vs_vortex_df": c("2.99", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", src: README + " :: `2.99×` geomean" }),
    "tpch.s3.geomean.best_vs_df_parquet": c("5.65", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", src: README + " :: best-format `scandal` geomeans **`5.65×`**", note: "README calls these best-format geomeans: per query, the faster of the two scan-engine formats. Read as 5.65× vs df-parquet and 3.46× vs vortex-datafusion; README does not name the pairing explicitly." }),
    "tpch.s3.geomean.best_vs_vortex_df": c("3.46", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", src: README + " :: **`3.46×`**", note: "See tpch.s3.geomean.best_vs_df_parquet." }),
    "tpch.s3.mib_ratio.vx_vs_vortex_df": c("5.0", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", src: README + " :: `5.0×` fewer MiB" }),
    "tpch.s3.wins": c("22", "", { scale: TPCH, storage: S3, text: "22/22", src: README + " :: also beats both baselines on all 22/22 queries", note: "Both scan-engine formats beat both baselines on every query." }),
    "tpch.s3.dyn_pruned.vx_zones": c("3,278", "zones", { scale: TPCH, storage: S3, src: NOTES + " :: `3,278` Vortex zones" }),
    "tpch.s3.dyn_pruned.pq_rgs": c("510", "row groups", { scale: TPCH, storage: S3, src: NOTES + " :: `510` Parquet RGs" }),

    // ---- TPC-H SF=1 on NVMe, 22 queries, dedicated I/O thread ----
    "tpch.nvme.scandal_vx.total_ms": c("323.63", "ms", { scale: TPCH, storage: NVME, src: README + " :: `323.63 ms` total" }),
    "tpch.nvme.scandal_vx.geomean_ms": c("11.72", "ms", { scale: TPCH, storage: NVME, src: README + " :: `11.72 ms` geomean" }),
    "tpch.nvme.vortex_df.total_ms": c("331.87", "ms", { scale: TPCH, storage: NVME, src: README + " :: `331.87 ms`" }),
    "tpch.nvme.vortex_df.geomean_ms": c("12.05", "ms", { scale: TPCH, storage: NVME, src: README + " :: `12.05 ms`" }),
    "tpch.nvme.scandal_pq.total_ms": c("482.36", "ms", { scale: TPCH, storage: NVME, src: README + " :: `482.36 ms` total", note: "Supersedes the old explainer's 675.3 vs 684.9 ms (earlier run)." }),
    "tpch.nvme.scandal_pq.geomean_ms": c("17.96", "ms", { scale: TPCH, storage: NVME, src: README + " :: `17.96 ms` geomean" }),
    "tpch.nvme.df_parquet.total_ms": c("545.86", "ms", { scale: TPCH, storage: NVME, src: README + " :: `545.86 ms`" }),
    "tpch.nvme.df_parquet.geomean_ms": c("21.20", "ms", { scale: TPCH, storage: NVME, src: README + " :: `21.20 ms`" }),
    "tpch.nvme.pq_vs_df_parquet.geomean_ratio": c("1.18", "x", { scale: TPCH, storage: NVME, baseline: "df-parquet", src: README + " :: **`1.18×` geomean**" }),
    "tpch.nvme.pq_vs_df_parquet.total_ratio": c("1.13", "x", { scale: TPCH, storage: NVME, baseline: "df-parquet", src: NOTES + " :: **`1.13×` sum" }),
    "tpch.nvme.pq_vs_df_parquet.wins": c("17", "", { scale: TPCH, storage: NVME, baseline: "df-parquet", text: "17/22", src: README + " :: `17/22` wins" }),
    "tpch.nvme.pq_vs_df_parquet.losses": c("5", "queries", { scale: TPCH, storage: NVME, baseline: "df-parquet", tag: "D", note: "22 - 17", src: README + " :: `17/22` wins" }),
    "tpch.nvme.vx_vs_vortex_df.wins": c("12", "", { scale: TPCH, storage: NVME, baseline: "vortex-datafusion", text: "12/22", src: NOTES + " :: `12/22` wins" }),

    // ---- Q6, the worked example ----
    "q6.s3.gets_baseline": c("405", "range requests", { scale: TPCH12, storage: S3, baseline: "df-parquet", src: NOTES + " :: (**`405 -> 1` GET**)", note: "Steady-state data ranges, footers warm. The S3 simulator (crates/scandal-bench/src/throttled_store.rs:186) counts every range passed to get_ranges as one GET and charges one first-byte wait per call; a real object_store S3 client merges ranges within 1 MiB first, so it would send fewer HTTP requests. Not decomposed anywhere in the repo." }),
    "q6.s3.gets_scandal": c("1", "GET", { scale: TPCH12, storage: S3, src: NOTES + " :: `405 -> 1` GET; " + OLD + " :: Q6 PQ S3: 111.68 ms (1 vs 405 GETs", note: "The only format-labelled record is the Parquet file (old data.js \"Q6 PQ\")." }),
    "q6.s3.pq_ms": c("111.68", "ms", { scale: TPCH, storage: S3, src: OLD + " :: Q6 PQ S3: 111.68 ms", note: "Parquet file through the scan engine. No Vortex-file Q6 wall time is recorded." }),
    "q6.s3.speedup": c("11.7", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", text: "11.7×", src: NOTES + " :: **`11.71×`** vs `df-parquet`; " + OLD + " :: = 11.77×", note: "12-query run: 11.71× (format not named). Final run, Parquet file: 11.77×. Print \"about 11.7×\"." }),
    "q6.s3.speedup_pq": c("11.77", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", src: OLD + " :: (1 vs 405 GETs = 11.77×)", note: "Parquet file." }),
    "q6.s3.speedup_vs_vortex_df": c("6.94", "x", { scale: TPCH12, storage: S3, baseline: "vortex-datafusion", run: "12-query run", src: NOTES + " :: **`6.94×`** vs `vortex-datafusion`", note: "Format not named." }),
    "q6.s3.baseline_ms": c("1,314", "ms", { scale: TPCH, storage: S3, baseline: "df-parquet", tag: "D", note: "111.68 ms × 11.77 = 1,314 ms (same record).", src: OLD + " :: Q6 PQ S3: 111.68 ms (1 vs 405 GETs = 11.77×)" }),

    // ---- Q9, Q5, Q7, Q14, Q19, Q21 and the statistics war story ----
    "q9.s3.gets_baseline": c("4,103", "range requests", { scale: TPCH12, storage: S3, baseline: "df-parquet", run: "12-query run", src: NOTES + " :: **`4,103 -> 12` GETs**" }),
    "q9.s3.gets_scandal": c("12", "GETs", { scale: TPCH12, storage: S3, run: "12-query run", src: NOTES + " :: **`4,103 -> 12` GETs**", note: "The 17-query run recorded 13 (q9.s3.gets_scandal_17)." }),
    "q9.s3.gets_scandal_17": c("13", "GETs", { scale: TPCH17, storage: S3, run: "17-query run", src: NOTES + " :: S3 **`4,103 -> 13` GETs**" }),
    "q9.s3.speedup": c("3.32", "x", { scale: TPCH12, storage: S3, baseline: "df-parquet", run: "12-query run", src: NOTES + " :: **`3.32×`** vs `df-parquet`" }),
    "q9.s3.speedup_vs_vortex_df": c("2.11", "x", { scale: TPCH12, storage: S3, baseline: "vortex-datafusion", run: "12-query run", src: NOTES + " :: **`2.11×`** vs `vortex-datafusion`" }),
    "q5.s3.vx_zones": c("620", "zones", { scale: TPCH12, storage: S3, run: "12-query run", src: NOTES + " :: (`620` VX / `86` PQ zones dynamically pruned)" }),
    "q5.s3.pq_rgs": c("86", "row groups", { scale: TPCH12, storage: S3, run: "12-query run", src: NOTES + " :: `86` PQ zones dynamically pruned", note: "Parquet prunes at row-group granularity; the source says \"zones\"." }),
    "q5.s3.speedup": c("5.59", "x", { scale: TPCH12, storage: S3, baseline: "df-parquet", run: "12-query run", src: NOTES + " :: **`5.59×`** vs `df-parquet`" }),
    "q5.s3.speedup_vs_vortex_df": c("4.30", "x", { scale: TPCH12, storage: S3, baseline: "vortex-datafusion", run: "12-query run", src: NOTES + " :: **`4.30×`** vs `vortex-datafusion`" }),
    "q7.s3.gets_baseline": c("991", "GETs", { scale: TPCH17, storage: S3, baseline: "df-parquet", run: "17-query run", src: NOTES + " :: **`991 -> 8` GETs**" }),
    "q7.s3.gets_scandal": c("8", "GETs", { scale: TPCH17, storage: S3, run: "17-query run", src: NOTES + " :: **`991 -> 8` GETs**" }),
    "q14.s3.gets_baseline": c("187", "GETs", { scale: TPCH17, storage: S3, baseline: "df-parquet", src: NOTES + " :: (**`187 -> 2` GETs**)" }),
    "q14.s3.gets_scandal": c("2", "GETs", { scale: TPCH17, storage: S3, src: NOTES + " :: (**`187 -> 2` GETs**)" }),
    "q19.s3.gets_baseline": c("3,861", "GETs", { scale: TPCH17, storage: S3, baseline: "df-parquet", run: "17-query run", src: NOTES + " :: **`3,861 -> 10` GETs**", note: "Old explainer data.js says 3,875 for a later run; repo docs win." }),
    "q19.s3.gets_scandal": c("10", "GETs", { scale: TPCH17, storage: S3, run: "17-query run", src: NOTES + " :: **`3,861 -> 10` GETs**" }),
    "q21.nvme.before_ms": c("50.6", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: (`Q21` `50.6 -> 18.46 ms`", note: "Before scan statistics reached DataFusion's JoinSelection. The old explainer's 50.61 vs 43.23 ms Q21 loss is this pre-fix number." }),
    "q21.nvme.after_ms": c("18.46", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: `50.6 -> 18.46 ms`" }),
    "q7.nvme.before_ms": c("29.4", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: `Q7` `29.4 -> 10.90 ms`" }),
    "q7.nvme.after_ms": c("10.90", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: `29.4 -> 10.90 ms`" }),
    "q8.nvme.before_ms": c("23.6", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: `Q8` `23.6 -> 11.43 ms`" }),
    "q8.nvme.after_ms": c("11.43", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: `23.6 -> 11.43 ms`" }),
    "q9.nvme.before_ms": c("30.5", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: `Q9` `30.5 -> 17.74 ms`" }),
    "q9.nvme.after_ms": c("17.74", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: `30.5 -> 17.74 ms`" }),
    "stats_fix.nvme.deficit_ms": c("54.8", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: `+54.8 ms` deficit" }),
    "stats_fix.nvme.lead_ms": c("8.92", "ms", { scale: TPCH, storage: NVME, src: NOTES + " :: `-8.92 ms` lead" }),
    "stats_fix.q21.collect_left_mb": c("491.9", "MB", { scale: TPCH, storage: NVME, src: NOTES + " :: (`491.9 MB` on `Q21`)" }),

    // ---- ClickBench (row count always printed) ----
    "cb.q0.1m.speedup_vs_vortex_df": c("509", "x", { scale: "ClickBench, 1M rows", storage: S3, baseline: "vortex-datafusion", src: NOTES + " :: **`509×`** vs `vortex-datafusion`" }),
    "cb.q0.1m.speedup_vs_df_parquet": c("217", "x", { scale: "ClickBench, 1M rows", storage: S3, baseline: "df-parquet", src: NOTES + " :: **`217×`** vs `df-parquet`" }),
    "cb.q0.1m.gets": c("0", "GETs", { scale: "ClickBench, 1M rows", storage: S3, src: NOTES + " :: (`0` I/O exact stats)" }),
    "cb.q0.10m.speedup_vs_vortex_df": c("5,528", "x", { scale: "ClickBench, 10M rows", storage: S3, baseline: "vortex-datafusion", src: OLD + " :: 5,528× vs VX-DF" }),
    "cb.q1.1m.speedup": c("5.87", "x", { scale: "ClickBench, 1M rows", storage: S3, baseline: "not named in source", run: "12-query run", src: NOTES + " :: `CB-Q1` (`5.87×`)", note: "The source line does not name the baseline." }),
    "cb.q1.10m.speedup_vs_vortex_df": c("58.8", "x", { scale: "ClickBench, 10M rows", storage: S3, baseline: "vortex-datafusion", src: README + " :: `CB-Q1` **`58.8×`**; " + OLD + " :: 58.8× S3 & 1.78× NVMe vs VX-DF" }),
    "cb.q1.10m.nvme_speedup_vs_vortex_df": c("1.78", "x", { scale: "ClickBench, 10M rows", storage: NVME, baseline: "vortex-datafusion", src: NOTES + " :: **`1.78×`** NVMe" }),
    "cb.q23.1m.gets_baseline": c("151", "GETs", { scale: "ClickBench, 1M rows", storage: S3, src: NOTES + " :: `CB-Q23` (**`151 -> 1` GET**)" }),
    "cb.q23.1m.gets": c("1", "GET", { scale: "ClickBench, 1M rows", storage: S3, src: NOTES + " :: (**`151 -> 1` GET**)" }),
    "cb.q23.10m.gets_baseline": c("1,501", "GETs", { scale: "ClickBench, 10M rows", storage: S3, baseline: "df-parquet", src: README + " :: `CB-Q23` `1,501 -> 17` GETs" }),
    "cb.q23.10m.gets": c("17", "GETs", { scale: "ClickBench, 10M rows", storage: S3, src: README + " :: `1,501 -> 17` GETs", note: "Parquet file." }),
    "cb.q29.1m.speedup": c("5.55", "x", { scale: "ClickBench, 1M rows", storage: S3, baseline: "not named in source", run: "12-query run", src: NOTES + " :: `CB-Q29` (`5.55×`)" }),
    "cb.q29.10m.speedup_vs_vortex_df": c("16.07", "x", { scale: "ClickBench, 10M rows", storage: S3, baseline: "vortex-datafusion", src: README + " :: `CB-Q29` **`16.07×`**; " + OLD + " :: 16.07× S3 vs VX-DF" }),

    // ---- Readers without an engine ----
    "vortex.standalone.rows_per_s": c("5.49", "B rows/s", { scale: "TPC-H SF=1 lineitem, 6M rows, 16 threads", storage: NVME, text: "5.49B", src: README + " :: **`5.49B rows/s`**" }),
    "vortex.standalone.ms": c("1.09", "ms", { scale: "TPC-H SF=1 lineitem, 6M rows, 16 threads", storage: NVME, src: README + " :: (`1.09 ms` on 6M `lineitem`)" }),
    "parquet.standalone.wins": c("14", "", { scale: "standalone reader cases", storage: "NVMe and simulated S3", baseline: "parquet-rs", text: "14/14", src: README + " :: **14/14 undefeated**" }),
    "parquet.standalone.nvme_range": c("12.14–42.4", "x", { scale: "standalone reader cases", storage: NVME, baseline: "parquet-rs", src: README + " :: (`12.14×–42.4×` faster on NVMe" }),
    "parquet.standalone.gets_ratio": c("35.3", "x", { scale: "clickbench_like, 1M rows", storage: S3, baseline: "parquet-rs", src: NOTES + " :: `35.3×` fewer GETs (`106 -> 3`" }),
    "wide_1k.s3.ms": c("54.35", "ms", { scale: "1,000-column table, 5 projected", storage: S3, src: NOTES + " :: **54.35 ms (1 GET, 734 KB)**" }),
    "wide_1k.s3.gets": c("1", "GET", { scale: "1,000-column table, 5 projected", storage: S3, src: NOTES + " :: (1 GET, 734 KB)" }),
    "vortex.initial_read_mib": c("1", "MiB", { scale: "constant", storage: "object storage, file size unknown", machine: "", src: "crates/scandal-vortex/src/lib.rs:77 :: OBJECT_STORE_INITIAL_READ_SIZE = 1 << 20", note: "Used only when the file size is unknown on object storage (lib.rs:653-675)." }),
    "df.metadata_size_hint_kib": c("512", "KiB", { scale: "constant", machine: "", baseline: "df-parquet", src: "~/git/datafusion-56 datafusion/common/src/config.rs:1353 :: metadata_size_hint default = Some(512 * 1024)", note: "DataFusion 56 reads the Parquet footer in one suffix read by default." }),
    "vortex.footer_tail_kib": c("64", "KiB", { scale: "constant", machine: "", tag: "D", src: "crates/scandal-vortex/src/lib.rs:653-675 :: MAX_POSTSCRIPT_SIZE + EOF_SIZE positional read when the file size is known", note: "About 64 KiB; the DataFusion provider always knows the size and caches the footer at registration (provider.rs:904)." }),
    "vortex.morsel_rows": c("16,384", "rows", { scale: "constant", machine: "", src: "crates/scandal-vortex/src/lib.rs:72 :: DEFAULT_VORTEX_MORSEL_ROWS = 16_384" }),

    // ---- Interface and hosts ----
    "lazy.files": c("1,000", "files", { scale: "lazy small-file table", machine: "", src: README + " :: `0`-GET 1,000-file lazy footer open" }),
    "lazy.eager_gets": c("0", "GETs", { scale: "lazy small-file table", machine: "", src: README + " :: `0`-GET 1,000-file lazy footer open" }),
    "host.sync_pull_pct": c("0.4", "%", { scale: "raw Scan vs adapter", storage: NVME, text: "+0.4%", src: MXN + " :: `SyncPullScanner` **`+0.4%`", note: "The old explainer's +5.0% was a different 6M-row Parquet run; MXN essay is the later, attributed figure." }),
    "host.stream_pct": c("0.7–4.6", "%", { scale: "raw Scan vs adapter", storage: NVME, text: "+0.7–4.6%", src: MXN + " :: `RecordBatchStream` **`+0.7%–+4.6%`**" }),
    "duckdb.q1.scandal_ms": c("19.34", "ms", { scale: "TPC-H Q1, 7 columns, DuckDB 1.5.2", storage: NVME, baseline: "duckdb-read-parquet", src: README + " :: (**`19.34 vs 20.69 ms`**)" }),
    "duckdb.q1.native_ms": c("20.69", "ms", { scale: "TPC-H Q1, 7 columns, DuckDB 1.5.2", storage: NVME, baseline: "duckdb-read-parquet", src: README + " :: `19.34 vs 20.69 ms`" }),
    "duckdb.proj.scandal_ms": c("2.88", "ms", { scale: "wide table, 2-column projection, DuckDB 1.5.2", storage: NVME, baseline: "duckdb-read-parquet", src: README + " :: (**`2.88 vs 3.14 ms`**)" }),
    "duckdb.proj.native_ms": c("3.14", "ms", { scale: "wide table, 2-column projection, DuckDB 1.5.2", storage: NVME, baseline: "duckdb-read-parquet", src: README + " :: `2.88 vs 3.14 ms`" }),

    // ---- Planning ----
    "dynfilter.nvme.speedup": c("16.5", "x", { scale: "6M-row Vortex lineitem, 0.1% join, 8 threads", storage: NVME, baseline: "unpruned scan", src: MXN + " :: **`16.5×` NVMe / `70×` fewer bytes**" }),
    "dynfilter.nvme.bytes_ratio": c("70", "x", { scale: "6M-row Vortex lineitem, 0.1% join, 8 threads", storage: NVME, baseline: "unpruned scan", src: MXN + " :: `70×` fewer bytes" }),
    "dynfilter.zones_pruned": c("725", "zones", { scale: "6M-row Vortex lineitem, 0.1% join", storage: NVME, text: "725 of 733", src: OLD + " :: pruning 725/733 (98.9%) zones mid-flight" }),
    "limit100.nvme.speedup": c("35.6", "x", { scale: "6M-row Vortex lineitem, LIMIT 100", storage: NVME, baseline: "full scan", src: MXN + " :: **`35.6×` NVMe / `222×` fewer bytes**" }),
    "limit100.nvme.bytes_ratio": c("222", "x", { scale: "6M-row Vortex lineitem, LIMIT 100", storage: NVME, baseline: "full scan", src: MXN + " :: `222×` fewer bytes" }),
    "topk.zones_pruned_pct": c("95", "%", { scale: "TopKZoneOrderRule", machine: MACHINE, src: README + " :: `TopKZoneOrderRule` (`95%` zone pruning", note: "README states 95%; NOTES says 95%+." }),
    "s3.ttfb_ms": c("50", "ms", { scale: "simulated S3 profile", storage: "in-process throttled object store", machine: "", src: "crates/scandal-bench :: ThrottledObjectStore 50 ms TTFB (meta.s3Profile)" }),
    "q6.rg_rows": c("122,880", "rows", { scale: "bench Parquet lineitem", machine: "", tag: "D", src: "crates/scandal-bench/src/tpch_gen.rs:246 :: Parquet row group size" }),
    "q6.zone_rows": c("8,192", "rows", { scale: "bench Vortex lineitem", machine: "", tag: "D", src: "crates/scandal-bench/src/tpch_gen.rs:369 :: with_row_block_size(8_192)" }),
    "lineitem.columns": c("15", "columns", { scale: "bench lineitem schema", machine: "", tag: "D", src: "crates/scandal-bench/src/tpch_gen.rs:843-857 :: generator omits l_comment" }),
    "q6.disc_distinct": c("11", "values", { scale: "l_discount", machine: "", tag: "D", src: "crates/scandal-bench/src/tpch_gen.rs:90 :: DISC_RATES" }),
    "q6.qty_distinct": c("50", "values", { scale: "l_quantity", machine: "", tag: "D", src: "crates/scandal-bench/src/tpch_gen.rs:897 :: quantity 1..=50" }),
    "probe.cache.data_mib": c("32", "MiB", { scale: "default S3-FIFO data tier", machine: "", tag: "M", baseline: "", src: "crates/scandal/src/budget/s3_fifo.rs :: default probe cache data budget" }),
    "probe.cache.pinned_mib": c("8", "MiB", { scale: "default S3-FIFO pinned tier", machine: "", tag: "M", baseline: "", src: "crates/scandal/src/budget/s3_fifo.rs :: default pinned budget" }),
    "probe.s3.wave_ids": c("1,000", "row ids", { scale: "point-lookup bench", machine: "", tag: "M", baseline: "", src: "crates/scandal-bench probe_bench :: 1,000 row ids per wave" }),
    "router.hot_key_pct": c("18", "%", { scale: "ProbeRouter bench, 16 nodes", machine: "", tag: "M", baseline: "", src: "crates/scandal-bench probe_bench :: hot-key share" }),
    "sorted_probe.bench.keys": c("678", "keys", { scale: "sorted probe bench, SF=1 lineitem", machine: "", tag: "D", baseline: "", src: "crates/scandal-bench probe_bench arithmetic" }),
    "sorted_probe.bench.hits": c("600", "keys", { scale: "sorted probe bench", machine: "", tag: "D", baseline: "", src: "crates/scandal-bench probe_bench arithmetic" }),
    "sorted_probe.bench.bursts": c("6", "bursts", { scale: "sorted probe bench", machine: "", tag: "D", baseline: "", src: "crates/scandal-bench probe_bench arithmetic" }),
    "sorted_probe.sf1.s3_speedup": c("1.93", "×", { scale: "semi-join 0.01% keys, SF=1 Vortex, 8 threads", machine: "", tag: "M", baseline: "full scan", src: "data.js benchmarks semijoin_vx: 409.46 / 211.82 ms" }),
    "sorted_probe.sf1.s3_gets": c("17", "GETs", { scale: "semi-join, SF=1 Vortex, S3", machine: "", tag: "M", baseline: "", src: "data.js benchmarks semijoin_vx s3_gets" }),
    "sorted_probe.sf1.s3_gets_baseline": c("5", "GETs", { scale: "full scan baseline, S3", machine: "", tag: "M", baseline: "full scan", src: "data.js benchmarks semijoin_vx s3_base_gets" }),
    "method.datafusion": c("56", "", { scale: "DataFusion version", machine: "", tag: "M", baseline: "", src: "Cargo.toml :: datafusion = 56" }),
    "method.duckdb": c("1.5.2", "", { scale: "DuckDB version used for host results", machine: "", tag: "M", baseline: "", src: "README.md :: DuckDB v1.5.2" }),
    "method.ttfb_ms": c("50", "ms", { scale: "simulated S3", machine: "", tag: "M", baseline: "", src: "crates/scandal-bench/src/throttled_store.rs" }),
    "method.bandwidth_mib_s": c("100", "MiB/s", { scale: "simulated S3", machine: "", tag: "M", baseline: "", src: "crates/scandal-bench/src/throttled_store.rs" }),
    "method.bdp_mib": c("5", "MiB", { scale: "token bucket drains to 5 MiB", machine: "", tag: "M", baseline: "", src: "crates/scandal-bench/src/throttled_store.rs:140-186" }),
    "method.rg_rows": c("122,880", "rows", { scale: "bench Parquet row group", machine: "", tag: "D", baseline: "", src: "crates/scandal-bench/src/tpch_gen.rs:246" }),
    "vortex.zone_rows": c("8,192", "rows", { scale: "bench Vortex zone", machine: "", tag: "D", baseline: "", src: "crates/scandal-bench/src/tpch_gen.rs:369" }),
    "fault.requests": c("580", "HTTP requests", { scale: "loopback fault test", machine: "", tag: "M", baseline: "", src: "docs/BLOG_NOTES.md :: 580 HTTP requests" }),
    "tpch.s3.total_ratio.pq_vs_df_parquet": c("3.20", "×", { scale: "TPC-H SF=1, 22 queries, simulated S3", machine: "", tag: "D", baseline: "df-parquet", src: "36.81 s / 11.49 s (README totals)" }),
    "q9.s3.gets_reduction": c("342", "×", { scale: "TPC-H Q9, SF=1, simulated S3", machine: "", tag: "D", baseline: "df-parquet", src: "4,103 / 12 GETs (12-query run)" }),
    "cb.q23.10m.speedup": c("1.53", "×", { scale: "ClickBench Q23, 10M rows, S3", machine: "", tag: "D", baseline: "", src: "data.js per-query arrays" }),
    "cb.q20.10m.speedup": c("1.52", "×", { scale: "ClickBench Q20, 10M rows, S3", machine: "", tag: "D", baseline: "df-parquet", src: "data.js per-query arrays: 2217.18 / 1461.87 ms" }),
    "evidence.gets_scatter.plotted": c("13", "queries", { scale: "queries with GET counts for both engines", machine: "", tag: "D", baseline: "", src: "data.js per-query arrays" }),
    "evidence.gets_scatter.rho": c("0.10", "", { scale: "Spearman rank correlation, GET ratio vs time ratio", machine: "", tag: "D", baseline: "", src: "computed in figs/evidence.js over plotted queries" }),
    "evidence.transfer.vortex_df_s": c("22.8", "s", { scale: "2,276 MiB at 100 MiB/s", machine: "", tag: "D", baseline: "", src: "bytes / bandwidth" }),
    "evidence.transfer.scandal_pq_s": c("11.2", "s", { scale: "1,121.6 MiB at 100 MiB/s", machine: "", tag: "D", baseline: "", src: "bytes / bandwidth" }),
    "evidence.transfer.scandal_vx_s": c("4.6", "s", { scale: "455.6 MiB at 100 MiB/s", machine: "", tag: "D", baseline: "", src: "bytes / bandwidth" }),
    "q6.windows": c("70", "windows", { scale: "Q6 surviving zones, local storage", storage: NVME, machine: "", tag: "D", src: "q6.rows_kept 1,146,880 / vortex.morsel_rows 16,384 (sub-split at crates/scandal-vortex/src/lib.rs:783-800, only when a morsel target is set)" }),
    "q6.windows_s3": c("1", "window", { scale: "Q6 surviving zones, object storage", storage: S3, machine: "", tag: "D", src: "crates/scandal-datafusion/src/exec.rs:~617-628 :: no morsel target on object storage, so the contiguous surviving range is one struct window" }),
    "satisfy.max_conjuncts": c("64", "conjuncts", { scale: "constant (u64 mask)", machine: "", src: "crates/scandal/src/scan/worker.rs :: satisfy mask is a u64" }),

    // ---- Execution ----
    "session.before_ms": c("15.48", "ms", { scale: "clickbench_like scan", storage: NVME, src: NOTES + " :: (`15.48 ms -> 1.37 ms` = `11.3×` win)" }),
    "session.after_ms": c("1.37", "ms", { scale: "clickbench_like scan", storage: NVME, src: NOTES + " :: `15.48 ms -> 1.37 ms`" }),
    "session.cpu_pct": c("74", "%", { scale: "clickbench_like scan", storage: NVME, src: NOTES + " :: (`74%` of scan CPU)" }),
    "memory.sf10.q6_rows_per_s": c("1.10", "B rows/s", { scale: "TPC-H SF=10 Q6 filter, Parquet file", storage: NVME, text: "1.10B", src: README + " :: **`1.10B rows/s`**" }),
    "memory.sf10.q6_gib_s": c("15.0", "GiB/s", { scale: "TPC-H SF=10 Q6 filter, Parquet file", storage: NVME, src: README + " :: (`15.0 GiB/s`" }),
    "memory.sf10.rss_mib": c("135", "MiB", { scale: "TPC-H SF=10 Q6 filter, Parquet file", storage: NVME, src: README + " :: `135 MiB` RSS", note: "In-flight bytes set to half the stated budget (tech brief honesty note)." }),
    "memory.sf10.budget_mib": c("64", "MiB", { scale: "TPC-H SF=10", storage: NVME, src: README + " :: exact `64 MiB` `SegmentBudget`" }),
    "memory.sf10.q1_ms": c("189.15", "ms", { scale: "TPC-H SF=10 Q1, DataFusion, 64 MiB budget", storage: NVME, src: README + " :: `189.15 ms`" }),
    "memory.sf10.q1_rss_delta_mib": c("0.1", "MiB", { scale: "TPC-H SF=10 Q1, DataFusion", storage: NVME, text: "+0.1", src: README + " :: **`+0.1 MiB` RSS delta**" }),
    "memory.sf10.q1_rss_delta_vortex_df_mib": c("485.7", "MiB", { scale: "TPC-H SF=10 Q1, DataFusion", storage: NVME, baseline: "vortex-datafusion", text: "+485.7", src: README + " :: vs `+485.7 MiB` on `vortex-datafusion`" }),

    // ---- I/O ----
    "coalesce.sim_64cols.gets_before": c("64", "GETs", { scale: "sim_s3_coalesced_64cols", storage: S3, src: NOTES + " :: **64 GETs → 1 GET (55.8× faster)**" }),
    "coalesce.sim_64cols.gets_after": c("1", "GET", { scale: "sim_s3_coalesced_64cols", storage: S3, src: NOTES + " :: 64 GETs → 1 GET" }),
    "coalesce.sim_64cols.speedup": c("55.8", "x", { scale: "sim_s3_coalesced_64cols", storage: S3, src: NOTES + " :: (55.8× faster)" }),
    "micro.coalesce_ns": c("251", "ns", { scale: "Coalescer, 5,000 candidates", storage: MEM, src: NOTES + " :: | `Coalescer` (5,000 candidates) | — | `251 ns`" }),
    "micro.scheduler_before_us": c("6.89", "µs", { scale: "IoScheduler hot path", storage: MEM, src: NOTES + " :: | `IoScheduler` hot path | `6.89 µs` | `526 ns`" }),
    "micro.scheduler_after_ns": c("526", "ns", { scale: "IoScheduler hot path", storage: MEM, src: NOTES + " :: `526 ns`" }),
    "micro.readbatch_allocs_before": c("1,677", "allocations", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: **`1,677 → 9` allocations" }),
    "micro.readbatch_allocs_after": c("9", "allocations", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: `1,677 → 9` allocations" }),
    "micro.readbatch_before_ms": c("2.21", "ms", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: **`2.21 ms → 302 µs`" }),
    "micro.readbatch_after_us": c("302", "µs", { scale: "ReadBatch", storage: MEM, src: NOTES + " :: `2.21 ms → 302 µs`" }),
    "pump.dedicated_ratio": c("1.08–1.23", "x", { scale: "DataFusion, CPU-saturated queries", storage: NVME, baseline: "shared runtime", src: NOTES + " :: beats `SharedRuntime` by **`1.08×–1.23×`**" }),
    "pump.oversub_ratio": c("1.34–3.20", "x", { scale: "DataFusion, external CPU oversubscription", storage: NVME, baseline: "shared runtime", src: NOTES + " :: `1.34×–3.20×` under external CPU oversubscription" }),
    "pump.s3_waves": c("1–18", "waves", { scale: "DataFusion queries", storage: S3, src: NOTES + " :: collapses `258–4,103` GETs into `1–18` waves" }),
    "fault.retries_ratio": c("10.7–16", "x", { scale: "4 reader queries, TCP resets every 7th request", storage: "loopback HTTP with reset injection", baseline: "parquet-rs", src: MXN + " :: **`10.7×–16×` fewer total retries**" }),
    "fault.resets": c("82", "resets", { scale: "580 HTTP requests", storage: "loopback HTTP with reset injection", src: NOTES + " :: 82 mid-stream TCP resets injected (100% recovered, 0 hangs)" }),
    "fault.recovered": c("82", "resets", { scale: "580 HTTP requests", storage: "loopback HTTP with reset injection", text: "82 of 82", src: NOTES + " :: (100% recovered, 0 hangs)" }),

    // ---- Access patterns ----
    "probe.s3.p50_ms": c("0.50", "ms", { scale: "1,000 row ids per wave, 6M-row Vortex file", storage: S3, src: README + " :: (`0.50 ms` p50 on `s3_50ms`", note: "Later run than the old explainer's 0.78 ms / 69.0×." }),
    "probe.s3.speedup": c("107.1", "x", { scale: "1,000 row ids per wave, 6M-row Vortex file", storage: S3, baseline: "uncached probe", src: README + " :: **`107.1×`** faster than uncached" }),
    "probe.s3.hit_pct": c("99.7", "%", { scale: "Vortex file, scan-pollution bursts", storage: S3, src: README + " :: **`99.7%`** warm hit rate" }),
    "probe.pq.hit_pct": c("98.6", "%", { scale: "Parquet file, scan-pollution bursts", storage: S3, src: README + " :: **`98.6%`** on Parquet" }),
    "probe.pq.speedup": c("19.6", "x", { scale: "Parquet file", storage: S3, baseline: "uncached probe", src: README + " :: (`19.6×` faster)" }),
    "router.nodes": c("16", "nodes", { scale: "ProbeRouter", src: README + " :: 16-node `ProbeRouter`" }),
    "router.max_load": c("1.25", "x", { scale: "16 nodes, 18% hot-key skew", src: NOTES + " :: capping `18%` hot-key skew strictly at `1.25×`" }),
    "router.jump_max_load": c("3.64", "x", { scale: "16 nodes, 18% hot-key skew", baseline: "strict jump hash", src: NOTES + " :: (vs `3.64×` strict JumpHash)" }),
    "router.warm_hit_pct": c("92.7", "%", { scale: "16 nodes", src: README + " :: **`92.7%`** warm hit rate" }),
    "router.gets_ratio": c("3.75", "x", { scale: "16 nodes", storage: S3, baseline: "round-robin", src: README + " :: **`3.75×`** fewer S3 GETs vs Round-Robin" }),
    "sorted_probe.e2e.zones_skipped_pct": c("81.3", "%", { scale: "0.1% keys, Int64, 16 zones (tests/semi_join_e2e.rs)", src: NOTES + " :: **`81.3%` zones skipped (13/16)**", note: "Small e2e case. Do not pair with the 19.0× SF1 figure." }),
    "sorted_probe.sf1.zones_skipped": c("727", "zones", { scale: "0.01% keys, 6M-row Vortex lineitem", text: "727 of 733", src: OLD + " :: (727/733 = 99.2% zones skipped" }),
    "sorted_probe.sf1.speedup": c("19.0", "x", { scale: "0.01% keys, 6M-row Vortex lineitem, 8 threads", storage: NVME, baseline: "full scan", src: OLD + " :: 19.0× 8T NVMe" }),
    "sorted_probe.sf1.s3_bytes_ratio": c("65.0", "x", { scale: "0.01% keys, 6M-row Vortex lineitem", storage: S3, baseline: "full scan", src: OLD + " :: 1.93× S3 (65.0× fewer B)" }),
    "sorted_probe.exclude.skipped_pct": c("99.2", "%", { scale: "anti-join, 0.01% keys, 6M rows", src: README + " / " + NOTES + " :: `Probe::Sorted Exclude` skipping `99.2%` of key blocks" }),
    "merge.passthrough": c("6", "zones", { scale: "tests/merge_e2e.rs", text: "6 of 10", src: MXN + " :: `6/10` 0-decode `PassthroughZone`s" }),
    "merge.gets": c("12", "GETs", { scale: "tests/merge_e2e.rs, LastWriteWins", baseline: "naive merge", src: MXN + " :: **`2.75×` fewer GETs (`12` vs `33`)**" }),
    "merge.gets_baseline": c("33", "GETs", { scale: "tests/merge_e2e.rs", baseline: "naive merge", src: MXN + " :: (`12` vs `33`)" }),
    "merge.compaction_passthrough_pct": c("68", "%", { scale: "8-run compaction, 1.05M rows", src: OLD + " :: 87/128 (68%) 0-decode PassthroughZones" }),
    "merge.writer.keepall": c("3.21", "x", { scale: "4-way Vortex LSM compaction, 524K rows", src: README + " :: **`3.21×`** (`KeepAll`)" }),
    "merge.writer.lww": c("4.08", "x", { scale: "4-way Vortex LSM compaction, 524K rows", src: README + " :: **`4.08×`** (`LastWriteWins`" }),
    "deletes.50.before_ms": c("9.66", "ms", { scale: "6M rows, 50% deleted", storage: NVME, baseline: "bit-by-bit iteration", src: NOTES + " :: **`9.66 ms -> 0.98 ms`" }),
    "deletes.50.after_ms": c("0.98", "ms", { scale: "6M rows, 50% deleted", storage: NVME, src: NOTES + " :: `9.66 ms -> 0.98 ms`" }),
    "deletes.0.ms": c("1.18", "ms", { scale: "6M rows, 0% deleted", storage: NVME, src: NOTES + " :: `0%` undeleted scan at `1.18 ms`" }),
    "deletes.99.before_ms": c("6.25", "ms", { scale: "6M rows, 99% deleted", storage: NVME, src: NOTES + " :: **`6.25 ms -> 0.37 ms`" }),
    "deletes.99.after_ms": c("0.37", "ms", { scale: "6M rows, 99% deleted", storage: NVME, src: NOTES + " :: `6.25 ms -> 0.37 ms`" }),
    "deletes.1.overhead_ms": c("0.03", "ms", { scale: "6M rows, 1% deleted", storage: NVME, text: "+0.03", src: NOTES + " :: `+0.03 ms` (`1.02×`) overhead at `1%` deletes" }),
    "deletes.pruned_gets": c("0", "GETs", { scale: "10-file table, 9 files pruned", storage: S3, src: NOTES + " :: **`0` delete GETs on all `9` pruned S3 files" }),
    "split.skew": c("5.8", "x", { scale: "tests/splitter_e2e.rs", src: MXN + " :: balances `5.8×` skewed mixed Vortex + Parquet files" }),
    "split.rows": c("2,000", "rows", { scale: "tests/splitter_e2e.rs", src: MXN + " :: into exact `2,000`-row splits" }),
    "split.footer_gets": c("0", "GETs", { scale: "tests/splitter_e2e.rs", src: MXN + " :: **`0` remote metadata/footer GETs**" })
  };

  // ---- Q6 derived values (thread.q6). Computed with Fig.q6Zones' formula; the smoke test re-checks. ----
  var dq = { scale: "TPC-H SF=1 lineitem as generated by crates/scandal-bench/src/tpch_gen.rs", machine: "", tag: "D" };
  function d(raw, unit, note, extra) { var o = Object.assign({}, dq, extra || {}); o.note = note; o.src = "crates/scandal-bench/src/tpch_gen.rs :: order_date_days"; return c(raw, unit, o); }
  Object.assign(canon, {
    "q6.rows": d("6,000,008", "rows", "214,286 order groups × 28 line items"),
    "q6.columns_touched": d("4", "columns", "l_shipdate, l_discount, l_quantity, l_extendedprice of 15 (the generator omits l_comment)"),
    "q6.zones.total": d("733", "zones", "ceil(6,000,008 / 8,192)"),
    "q6.zones.kept": d("140", "zones", "zones whose l_shipdate range meets [8766, 9131)"),
    "q6.zones.skipped": d("593", "zones", "733 - 140"),
    "q6.zones.contained": d("82", "zones", "zones whose whole l_shipdate range lies inside [8766, 9131). At HEAD none is proved in: core satisfy needs an exact-constant zone, so the date conjuncts are still evaluated row by row (bounds-containment satisfy is future work)"),
    "q6.zones.fringe": d("58", "zones", "kept zones that straddle a date bound"),
    "q6.zones.kept_pct": d("19.1", "%", "140 / 733"),
    "q6.rows_kept": d("1,146,880", "rows", "140 zones × 8,192"),
    "q6.morsels": d("367", "morsels", "ceil(6,000,008 / 16,384)"),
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
      rev: "a814d0b",
      vortexRev: "abf3b3aa",
      datafusion: "56",
      s3Profile: "In-process throttled object store: 50 ms time to first byte, 100 MiB/s, connection-reset injection.",
      getCounting: "GET counts are steady-state data GETs. An untimed warmup run caches footers for every engine and metrics are reset before timed iterations, so footer reads are excluded for all engines.",
      updated: "2026-12-04"
    },

    canon: canon,

    // Benchmark labels. `series` is the fixed chart-series slot (Fig.seriesClass(id) -> "is-series-N").
    labels: {
      "scandal-df-vx": { long: "vortex-scan (Vortex files) on DataFusion", short: "vortex-scan · Vortex", series: 1 },
      "scandal-df-pq": { long: "vortex-scan (Parquet files) on DataFusion", short: "vortex-scan · Parquet", series: 2 },
      "vortex-datafusion": { long: "vortex-datafusion today (pre-scan-engine)", short: "vortex-datafusion today", series: 3 },
      "df-parquet": { long: "DataFusion's built-in Parquet scan", short: "DataFusion Parquet", series: 4 },
      "parquet-rs": { long: "parquet-rs Arrow reader", short: "parquet-rs", series: 5 },
      "duckdb-read-parquet": { long: "DuckDB read_parquet", short: "DuckDB read_parquet", series: 6 },
      "scandal-vortex": { long: "vortex-scan (Vortex files), no engine", short: "vortex-scan · Vortex", series: 1 },
      "scandal-pq-vs-parquet-rs": { long: "vortex-scan (Parquet files) vs parquet-rs", short: "vortex-scan · Parquet", series: 2 },
      "scandal-duckdb": { long: "vortex-scan on DuckDB vs DuckDB read_parquet", short: "vortex-scan · DuckDB", series: 1 },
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
      { label: "experimental", today: "crates/scandal-iceberg, crates/scandal-orc, crates/scandal-postgres", upstream: "experimental lowerings outside the core", status: "experimental",
        paths: ["crates/scandal-iceberg/", "crates/scandal-orc/", "crates/scandal-postgres/"] },
      { label: "vortex-datafusion", today: "crates/scandal-datafusion", upstream: "vortex-datafusion", status: "being upstreamed",
        paths: ["crates/scandal-datafusion/"] },
      { label: "vortex-duckdb", today: "crates/scandal-duckdb", upstream: "vortex-duckdb", status: "being upstreamed",
        paths: ["crates/scandal-duckdb/"] },
      { label: "upstream gap", today: "docs/UPSTREAM_VORTEX.md (function properties, float pruning without nan_count, buffer detach, wide-footer O(N))", upstream: "vortex-expr / vortex-buffer / vortex-file", status: "proposed upstream",
        paths: ["docs/UPSTREAM_VORTEX.md"] }
    ],

    // M formats x N engines (F1.3). status: live | model | synthetic | not-built. series = chart slot.
    formats: [
      { id: "vortex", name: "Vortex", status: "live", series: 1, note: "Layout lowerers in crates/scandal-vortex." },
      { id: "parquet", name: "Parquet", status: "live", series: 2, note: "Footer, page index and Bloom filters lowered in crates/scandal-parquet." },
      { id: "iceberg", name: "Iceberg", status: "model", series: 3, note: "In-memory model of snapshots, positional deletes and deletion vectors. Equality deletes are rejected." },
      { id: "orc", name: "ORC", status: "synthetic", series: 4, note: "The DataFusion ORC path reads a synthetic container, not ORC files." },
      { id: "postgres", name: "Postgres heap", status: "model", series: 5, note: "Exercises the sparse row-space path; no Postgres integration." }
    ],
    hosts: [
      { id: "datafusion", name: "DataFusion", status: "live", series: 1, note: "TableProvider and ExecutionPlan in crates/scandal-datafusion; three optimizer rules ship opt-in (register_scandal_rules) and only the end-to-end test installs them." },
      { id: "duckdb", name: "DuckDB", status: "live", series: 2, note: "Table functions in crates/scandal-duckdb: projection pushdown only, copies into flat vectors. A parity check, not a deep integration." },
      { id: "clickhouse", name: "ClickHouse", status: "not-built", series: 3 },
      { id: "spark-trino", name: "Spark / Trino", status: "not-built", series: 4 },
      { id: "velox", name: "Velox", status: "not-built", series: 5 },
      { id: "gpu", name: "GPU engines", status: "not-built", series: 6, note: "Device memory placement is plumbed in the I/O layer; no GPU engine is integrated." }
    ],

    // The worked example: TPC-H Q6 against lineitem on simulated S3 (spec section 5).
    thread: {
      q6: {
        sql: "SELECT SUM(l_extendedprice * l_discount) AS revenue\nFROM lineitem\nWHERE l_shipdate >= 8766 AND l_shipdate < 9131\n  AND l_discount >= 0.05 AND l_discount <= 0.07\n  AND l_quantity < 24.0",
        sqlSrc: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs:353",
        setup: "One file per format, SF=1, DataFusion 56, 16 partitions, Apple M5 Max, simulated S3 (50 ms first byte, 100 MiB/s).",
        endpointNote: "The 1 GET and 111.68 ms endpoint is recorded for the Parquet file through the same core. The thread teaches the mechanism on the Vortex file, which prunes at 8,192-row zones.",
        // Generator constants for Fig.q6Zones / Fig.zoneStrip (tpch_gen.rs).
        rows: 6000008, orderGroups: 214286, linesPerGroup: 28, ordersPerGroup: 7,
        zoneRows: 8192, rgRows: 122880, morselRows: 16384,
        dayMin: 8035, daySpan: 2404, jitter: 5, shipLo: 8766, shipHi: 9131, shipOffMin: 1, shipOffMax: 90,
        discRates: [0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10], discLo: 0.05, discHi: 0.07,
        qtyMax: 50, qtyLt: 24,
        stages: [
          { n: 0, title: "Request", chapters: ["why", "interface"],
            what: "The engine keeps SUM(a × b) and pushes down a projection of two columns, five comparisons on three columns, no limit, unordered.",
            numbers: [{ tag: "D", key: "q6.columns_touched", text: "4 of 15 columns touched" }] },
          { n: 1, title: "File and plan", chapters: ["vortex", "interface"],
            what: "The footer and zone statistics were read once at table registration and are cached, so the scan issues no metadata read. The adapter prunes at open and lowers the 140 surviving zones, which are contiguous, to one struct window (on local storage it would cut them into 70).",
            numbers: [{ tag: "D", key: "q6.rows", text: "6,000,008 rows" }, { tag: "D", key: "q6.zones.total", text: "733 zones of 8,192 rows" }, { tag: "D", key: "q6.rg.total", text: "Parquet: 49 row groups of 122,880" }, { tag: "M", text: "footer round trip excluded from GET counts (warm for every engine)" }] },
          { n: 2, title: "Pruning", chapters: ["plan"],
            what: "Statistics on l_shipdate rule zones out (falsify); no zone is proved in, so surviving zones evaluate the date conjuncts row by row. Discount and quantity statistics cannot prune.",
            numbers: [{ tag: "D", key: "q6.zones.kept", text: "140 of 733 zones kept" }, { tag: "D", key: "q6.zones.contained", text: "82 lie wholly inside 1994 but are not proved in" }, { tag: "D", key: "q6.zones.fringe", text: "58 straddle a date bound" }, { tag: "D", key: "q6.rg.kept", text: "Parquet row groups: 11 of 49" }] },
          { n: 3, title: "I/O schedule", chapters: ["io"],
            what: "The host announces the wanted ranges up front; workers then demand filter columns, and projection columns only for survivors. Date clustering makes kept zones contiguous, so the object-store preset (1 MiB gap, 16 MiB max) absorbs nearby announced ranges into the first demand reads.",
            numbers: [{ tag: "M", key: "q6.s3.gets_scandal", text: "1 GET" }, { tag: "M", key: "q6.s3.gets_baseline", text: "vs 405 range requests, each counted as a GET by the simulator (DataFusion Parquet)" }] },
          { n: 4, title: "Decode", chapters: ["execution"],
            what: "Filter columns first, most selective conjunct first; l_extendedprice is decoded only for survivors; a filter column that is also projected is reused from the column cache when its conjunct ran last.",
            numbers: [{ tag: "D", key: "q6.date_pct", text: "15.2% pass the date filter" }, { tag: "D", key: "q6.disc_pct", text: "27.3% pass discount" }, { tag: "D", key: "q6.qty_pct", text: "about 46% pass quantity" }, { tag: "D", key: "q6.rows_out_pct", text: "about 1.9% of rows out" }] },
          { n: 5, title: "Handoff", chapters: ["vortex", "interface"],
            what: "Batches leave as Vortex arrays and are exported to Arrow record batches; DataFusion computes the sum.",
            numbers: [{ tag: "M", key: "host.stream_pct", text: "stream overhead +0.7–4.6% (general, not Q6)" }] },
          { n: 6, title: "Result", chapters: ["index", "evidence"],
            what: "One request instead of 405 range requests, about 11.7 times faster than DataFusion's built-in Parquet scan on synthetic, date-clustered data and a simulated S3 link.",
            numbers: [{ tag: "M", key: "q6.s3.speedup", text: "about 11.7× vs DataFusion Parquet" }, { tag: "M", key: "q6.s3.speedup_vs_vortex_df", text: "6.94× vs vortex-datafusion today (12-query run)" }] }
        ]
      }
    },

    // Per-query TPC-H SF=1 values. Only what repo docs or the pre-rewrite data.js record; null otherwise.
    // Formats: vx = Vortex file through vortex-scan, pq = Parquet file through vortex-scan.
    // `unattributed` holds a scan-engine value whose format the source does not name.
    tpch: {
      queries: 22,
      perQuery: (function () {
        var rows = [];
        for (var q = 1; q <= 22; q++) {
          rows.push({ q: q,
            s3: { vx_ms: null, vx_gets: null, pq_ms: null, pq_gets: null, unattributed: null, df_parquet_ms: null, df_parquet_gets: null, vortex_df_ms: null, speedup_vs_df_parquet: null, speedup_vs_vortex_df: null },
            nvme: { vx_ms: null, pq_ms: null, df_parquet_ms: null, vortex_df_ms: null },
            run: null, src: null });
        }
        function set(q, medium, obj) { Object.assign(rows[q - 1][medium], obj); }
        function meta(q, run, src) { rows[q - 1].run = run; rows[q - 1].src = src; }
        set(1, "s3", { speedup_vs_df_parquet: 3.99, speedup_vs_vortex_df: 3.39 }); meta(1, "12-query run", NOTES + " :: `Q1` (6M scan+agg)");
        set(2, "s3", { pq_ms: 170.16, pq_gets: 9, df_parquet_ms: 1609.73, df_parquet_gets: 632, vortex_df_ms: 544.84, speedup_vs_df_parquet: 9.46 }); set(2, "nvme", { df_parquet_ms: 23.17 }); meta(2, "final sweep", OLD + " :: Q2 PQ: 170.16 ms S3 (9 vs 632 GETs");
        set(3, "s3", { speedup_vs_df_parquet: 3.89, speedup_vs_vortex_df: 2.46 }); meta(3, "12-query run", NOTES + " :: `Q3` (3-way join+topK)");
        set(4, "s3", { vx_ms: 214.56, unattributed: { gets: 5 }, df_parquet_gets: 68, speedup_vs_df_parquet: 4.97 }); set(4, "nvme", { vx_ms: 6.62, vortex_df_ms: 7.78 }); meta(4, "final sweep", OLD + " :: Q4 #1 NVMe at 6.62 ms VX (vs 7.78 ms VX-DF) & 214.56 ms S3 (4.97×, 5 vs 68 GETs)");
        set(5, "s3", { speedup_vs_df_parquet: 5.59, speedup_vs_vortex_df: 4.30 }); meta(5, "12-query run", NOTES + " :: `Q5` (6-way join)");
        set(6, "s3", { pq_ms: 111.68, pq_gets: 1, df_parquet_gets: 405, speedup_vs_df_parquet: 11.77, speedup_vs_vortex_df: 6.94 }); meta(6, "final sweep (6.94× from the 12-query run)", OLD + " :: Q6 PQ S3: 111.68 ms (1 vs 405 GETs = 11.77×)");
        set(7, "s3", { unattributed: { gets: 8 }, df_parquet_gets: 991, speedup_vs_df_parquet: 4.01 }); set(7, "nvme", { unattributed_after_ms: 10.90 }); meta(7, "17-query run", NOTES + " :: `Q7` (6-table nation-pair `OR`)");
        set(8, "nvme", { unattributed_after_ms: 11.43 }); meta(8, "statistics fix", NOTES + " :: `Q8` `23.6 -> 11.43 ms`");
        set(9, "s3", { vx_ms: 724.0, unattributed: { gets: 12 }, df_parquet_ms: 2383.91, df_parquet_gets: 4103, vortex_df_ms: 1655.20, speedup_vs_df_parquet: 3.32, speedup_vs_vortex_df: 2.11 }); set(9, "nvme", { pq_ms: 64.89, df_parquet_ms: 67.59 }); meta(9, "12-query run for GETs and speedups; final sweep for wall times", NOTES + " :: **`4,103 -> 12` GETs**; " + OLD + " :: 724.0 ms VX");
        set(10, "s3", { vx_ms: 338.61, unattributed: { gets: 8 }, df_parquet_ms: 1388.16, df_parquet_gets: 295, vortex_df_ms: 1033.11, speedup_vs_df_parquet: 4.10 }); set(10, "nvme", { vx_ms: 16.59, vortex_df_ms: 29.75, df_parquet_ms: 46.32 }); meta(10, "final sweep", OLD + " :: Q10 #1 NVMe at 16.59 ms VX");
        set(11, "nvme", { vx_ms: 5.91 }); meta(11, "final sweep", OLD + " :: Q11 VX: #1 NVMe (5.91 vs 8.87 ms = 1.50×)");
        set(12, "s3", { speedup_vs_df_parquet: 8.30, speedup_vs_vortex_df: 5.09 }); meta(12, "12-query run", NOTES + " :: `Q12` (2-way + `IN`/`CASE`)");
        set(14, "s3", { pq_ms: 121.48, pq_gets: 2, df_parquet_ms: 1440.32, df_parquet_gets: 187, vortex_df_ms: 842.39, speedup_vs_df_parquet: 11.86 }); set(14, "nvme", { pq_ms: 7.15, df_parquet_ms: 19.15 }); meta(14, "final sweep", OLD + " :: Q14 PQ: 121.48 ms S3 (2 vs 187 GETs = 11.86×)");
        set(15, "s3", { pq_ms: 172.58, pq_gets: 3, df_parquet_ms: 2272.73, df_parquet_gets: 422, vortex_df_ms: 1667.6, speedup_vs_df_parquet: 13.17, speedup_vs_vortex_df: 9.66 }); set(15, "nvme", { vx_ms: 6.52, pq_ms: 12.06, vortex_df_ms: 9.71, df_parquet_ms: 26.52 }); meta(15, "final sweep", OLD + " :: PQ S3 172.58 ms (3 GETs, 13.5 MiB)");
        set(16, "s3", { unattributed: { ms: 116.3, gets: 3 }, df_parquet_gets: 218, speedup_vs_df_parquet: 9.57 }); meta(16, "final sweep", OLD + " :: Q16 S3: 116.3 ms (9.57×, 3 vs 218 GETs)");
        set(17, "s3", { unattributed: { ms: 425.50, gets: 16 }, df_parquet_ms: 2930.04, df_parquet_gets: 2557, vortex_df_ms: 2060.97, speedup_vs_df_parquet: 6.89, speedup_vs_vortex_df: 4.85 }); set(17, "nvme", { df_parquet_ms: 36.64 }); meta(17, "final sweep", OLD + " :: collapses 2,557 DF-PQ S3 GETs → 16 GETs");
        set(18, "s3", { vx_ms: 324.97, vx_gets: 14, df_parquet_ms: 2607.55, df_parquet_gets: 258, vortex_df_ms: 2077.73, speedup_vs_df_parquet: 8.02, speedup_vs_vortex_df: 6.39 }); set(18, "nvme", { vx_ms: 69.83, pq_ms: 71.16, df_parquet_ms: 101.89 }); meta(18, "final sweep", OLD + " :: vortex-scan on Vortex files reads 36.8 MiB in 14 S3 GETs (324.97 ms)");
        set(19, "s3", { vx_ms: 313.3, unattributed: { gets: 10 }, df_parquet_gets: 3861, speedup_vs_df_parquet: 7.70, speedup_vs_vortex_df: 2.71 }); meta(19, "17-query run for GETs; final sweep for wall time", NOTES + " :: **`3,861 -> 10` GETs**; " + OLD + " :: 313.3 ms VX = 7.70× vs DF-PQ");
        set(20, "s3", { pq_ms: 239.7, speedup_vs_df_parquet: 7.59 }); set(20, "nvme", { vx_ms: 12.19 }); meta(20, "final sweep", OLD + " :: Q20: #1 NVMe (12.19 ms VX = 1.37× vs VX-DF) & 7.59× S3 (239.7 ms PQ)");
        set(21, "s3", { vx_ms: 654.75, vx_gets: 22, df_parquet_ms: 3522.20, df_parquet_gets: 2957, vortex_df_ms: 2916.87, speedup_vs_df_parquet: 5.38, speedup_vs_vortex_df: 4.45 }); set(21, "nvme", { df_parquet_ms: 43.23, unattributed_after_ms: 18.46 }); meta(21, "final sweep; NVMe after the statistics fix", OLD + " :: S3 654.75 ms VX (22 GETs, 69.3 MiB); " + NOTES + " :: `Q21` `50.6 -> 18.46 ms`");
        return rows;
      })()
    },

    // Cleaned reader and driver suites from the pre-rewrite data.js (numbers unchanged, labels plain).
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
