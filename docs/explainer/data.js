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
  var CODE = "code at a98c05b";

  // c("2,005", "GETs", {...}) -> entry. The string keeps the decimals the source printed.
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
  var OLD = "docs/explainer/data.js (earlier sweep)";
  var TPCH = "TPC-H SF=1, 22 queries, DataFusion 56, 16 partitions";
  var TPCH10 = "TPC-H SF=10 (86.6M rows), 22 queries, DataFusion 56, 16 partitions";
  var TPCH12 = "TPC-H SF=1, 12-query run (8 TPC-H + 4 ClickBench 1M), DataFusion 56";
  var TPCH17 = "TPC-H SF=1, 17-query run, DataFusion 56";

  var canon = {
    // ---- TPC-H SF=1 on simulated S3, all 22 queries (object_store::coalesce_ranges 1 MiB) ----
    "tpch.s3.scandal_vx.total_s": c("6.73", "s", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep (shared 6.73 s, dedic 6.78 s)" }),
    "tpch.s3.scandal_vx.gets": c("211", "GETs", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep", note: "Steady-state data GETs; footers warm for every engine." }),
    "tpch.s3.scandal_vx.mib": c("444.7", "MiB", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep" }),
    "tpch.s3.scandal_pq.total_s": c("11.15", "s", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep (dedic 11.15 s, shared 11.20 s)" }),
    "tpch.s3.scandal_pq.gets": c("234", "GETs", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep (shared 234, dedic 241)" }),
    "tpch.s3.scandal_pq.mib": c("1,114.7", "MiB", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep" }),
    "tpch.s3.df_parquet.total_s": c("37.27", "s", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep" }),
    "tpch.s3.df_parquet.gets": c("2,005", "GETs", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep (object_store 1 MiB coalescing)" }),
    "tpch.s3.df_parquet.mib": c("2,173.6", "MiB", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep" }),
    "tpch.s3.vortex_df.total_s": c("23.96", "s", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep" }),
    "tpch.s3.vortex_df.gets": c("511", "GETs", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep" }),
    "tpch.s3.vortex_df.mib": c("2,260.1", "MiB", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep" }),
    "tpch.s3.gets_ratio_vs_df_parquet": c("9.50", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", tag: "D", src: "2,005 / 211 coalesced GETs", note: "2,005 / 211 = 9.50" }),
    "tpch.s3.pq_gets_ratio_vs_df_parquet": c("8.57", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", tag: "D", src: "2,005 / 234 coalesced GETs", note: "2,005 / 234 = 8.57" }),
    "tpch.s3.total_ratio.vx_vs_df_parquet": c("5.54", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", tag: "D", src: "37.27 s / 6.73 s" }),
    "tpch.s3.total_ratio.vx_vs_vortex_df": c("3.56", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", tag: "D", src: "23.96 s / 6.73 s" }),
    "tpch.s3.geomean.vx_vs_vortex_df": c("3.13", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", tag: "D", src: "889.12 ms / 283.71 ms" }),
    "tpch.s3.geomean.best_vs_df_parquet": c("6.19", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", tag: "D", src: "1,469.27 ms / best-format geomean" }),
    "tpch.s3.geomean.best_vs_vortex_df": c("3.75", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", tag: "D", src: "889.12 ms / best-format geomean" }),
    "tpch.s3.mib_ratio.vx_vs_vortex_df": c("5.08", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", tag: "D", src: "2,260.1 MiB / 444.7 MiB" }),
    "tpch.s3.wins": c("22", "", { scale: TPCH, storage: S3, text: "22/22", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22/22 wins on both formats vs both baselines", note: "Both scan-engine formats beat both baselines on every query." }),
    "tpch.s3.dyn_pruned.vx_zones": c("4,194", "zones", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep" }),
    "tpch.s3.dyn_pruned.pq_rgs": c("664", "row groups", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22q S3 coalesced sweep" }),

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

    // ---- TPC-H SF=10 on NVMe (60M lineitem, 86.6M total rows), 22 queries, dedicated I/O thread ----
    "tpch.sf10.nvme.rows_m": c("86.6", "M rows", { scale: TPCH10, storage: NVME, text: "86.6M", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep" }),
    "tpch.sf10.nvme.parity": c("22", "", { scale: TPCH10, storage: NVME, text: "22/22", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep (22/22 SQL parity)" }),
    "tpch.sf10.nvme.scandal_vx.total_ms": c("1,547.97", "ms", { scale: TPCH10, storage: NVME, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep" }),
    "tpch.sf10.nvme.scandal_vx.geomean_ms": c("37.15", "ms", { scale: TPCH10, storage: NVME, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep" }),
    "tpch.sf10.nvme.vortex_df.total_ms": c("1,924.66", "ms", { scale: TPCH10, storage: NVME, baseline: "vortex-datafusion", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep" }),
    "tpch.sf10.nvme.vortex_df.geomean_ms": c("46.17", "ms", { scale: TPCH10, storage: NVME, baseline: "vortex-datafusion", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep" }),
    "tpch.sf10.nvme.scandal_pq.total_ms": c("2,713.11", "ms", { scale: TPCH10, storage: NVME, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep" }),
    "tpch.sf10.nvme.scandal_pq.geomean_ms": c("76.92", "ms", { scale: TPCH10, storage: NVME, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep" }),
    "tpch.sf10.nvme.df_parquet.total_ms": c("3,373.64", "ms", { scale: TPCH10, storage: NVME, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep" }),
    "tpch.sf10.nvme.df_parquet.geomean_ms": c("107.24", "ms", { scale: TPCH10, storage: NVME, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q NVMe sweep" }),
    "tpch.sf10.nvme.vx_vs_vortex_df.ratio": c("1.24", "x", { scale: TPCH10, storage: NVME, baseline: "vortex-datafusion", tag: "D", note: "1,924.66 / 1,547.97 = 1.243 and 46.17 / 37.15 = 1.243", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 1,924.66 ms / 1,547.97 ms" }),
    "tpch.sf10.nvme.pq_vs_df_parquet.total_ratio": c("1.24", "x", { scale: TPCH10, storage: NVME, baseline: "df-parquet", tag: "D", note: "3,373.64 / 2,713.11 = 1.243", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 3,373.64 ms / 2,713.11 ms" }),
    "tpch.sf10.nvme.pq_vs_df_parquet.geomean_ratio": c("1.39", "x", { scale: TPCH10, storage: NVME, baseline: "df-parquet", tag: "D", note: "107.24 / 76.92 = 1.394", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 107.24 ms / 76.92 ms" }),
    "tpch.sf10.nvme.vx_vs_df_parquet.total_ratio": c("2.18", "x", { scale: TPCH10, storage: NVME, baseline: "df-parquet", tag: "D", note: "3,373.64 / 1,547.97 = 2.179", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 3,373.64 ms / 1,547.97 ms" }),
    "tpch.sf10.nvme.vx_vs_df_parquet.geomean_ratio": c("2.89", "x", { scale: TPCH10, storage: NVME, baseline: "df-parquet", tag: "D", note: "107.24 / 37.15 = 2.887", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 107.24 ms / 37.15 ms" }),
    "tpch.sf10.nvme.vx_vs_vortex_df.lead_ms": c("377", "ms", { scale: TPCH10, storage: NVME, baseline: "vortex-datafusion", tag: "D", note: "1,924.66 - 1,547.97 = 376.69 ms", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 1,924.66 ms - 1,547.97 ms" }),

    // ---- TPC-H SF=10 on simulated S3 (22/22 queries, 86.6M rows) + narrow-projection waste guard ----
    "tpch.sf10.s3.scandal_vx.total_s": c("36.52", "s", { scale: TPCH10, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q S3 sweep (dedic 36.52 s, shared 36.66 s)" }),
    "tpch.sf10.s3.scandal_vx.geomean_ms": c("984.99", "ms", { scale: TPCH10, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: scandal-df-vx(dedic) 984.99 ms geomean" }),
    "tpch.sf10.s3.vortex_df.total_s": c("38.97", "s", { scale: TPCH10, storage: S3, baseline: "vortex-datafusion", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: vortex-datafusion 38.97 s sum" }),
    "tpch.sf10.s3.vortex_df.geomean_ms": c("1,111.21", "ms", { scale: TPCH10, storage: S3, baseline: "vortex-datafusion", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: vortex-datafusion 1,111.21 ms geomean" }),
    "tpch.sf10.s3.vx_vs_vortex_df.geomean_ratio": c("1.13", "x", { scale: TPCH10, storage: S3, baseline: "vortex-datafusion", tag: "D", note: "1,111.21 / 984.99 = 1.128", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 1,111.21 ms / 984.99 ms" }),
    "tpch.sf10.s3.vx_wins_vs_vortex_df": c("19", "", { scale: TPCH10, storage: S3, baseline: "vortex-datafusion", text: "19/22", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 19/22 wins vs vortex-datafusion on SF=10 S3" }),
    "tpch.sf10.s3.scandal_vx.gets": c("1,665", "GETs", { scale: TPCH10, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q S3 sweep (shared 1,665 GETs, dedic 1,670)" }),
    "tpch.sf10.s3.vortex_df.gets": c("2,562", "GETs", { scale: TPCH10, storage: S3, baseline: "vortex-datafusion", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q S3 sweep" }),
    "tpch.sf10.s3.vx_gets_vs_vortex_df": c("1.54", "x", { scale: TPCH10, storage: S3, baseline: "vortex-datafusion", tag: "D", note: "2,562 / 1,665 = 1.539", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 2,562 / 1,665 GETs" }),
    "tpch.sf10.s3.scandal_vx.mib": c("3,651.4", "MiB", { scale: TPCH10, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q S3 sweep (3,651.44 MiB)" }),
    "tpch.sf10.s3.vortex_df.mib": c("3,936.4", "MiB", { scale: TPCH10, storage: S3, baseline: "vortex-datafusion", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q S3 sweep (3,936.39 MiB)" }),
    "tpch.sf10.s3.vx_mib_saved": c("285", "MiB", { scale: TPCH10, storage: S3, baseline: "vortex-datafusion", text: "-285", tag: "D", note: "3,936.39 - 3,651.44 = 284.95 MiB", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 3,651.44 vs 3,936.39 MiB" }),
    "tpch.sf10.s3.scandal_pq.total_s": c("59.95", "s", { scale: TPCH10, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q S3 sweep" }),
    "tpch.sf10.s3.scandal_pq.geomean_ms": c("1,451.8", "ms", { scale: TPCH10, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q S3 sweep (1,451.82 ms)" }),
    "tpch.sf10.s3.scandal_pq.gets": c("5,416", "GETs", { scale: TPCH10, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q S3 sweep" }),
    "tpch.sf10.s3.pq_vs_df_parquet.geomean_ratio": c("3.15", "x", { scale: TPCH10, storage: S3, baseline: "df-parquet", tag: "D", note: "4,572.54 / 1,451.82 = 3.150", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 4,572.54 ms / 1,451.82 ms" }),
    "tpch.sf10.s3.pq_vs_df_parquet.gets_ratio": c("3.37", "x", { scale: TPCH10, storage: S3, baseline: "df-parquet", tag: "D", note: "18,231 / 5,416 = 3.366", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 18,231 / 5,416 GETs" }),
    "tpch.sf10.s3.pq_wins_vs_df_parquet": c("20", "", { scale: TPCH10, storage: S3, baseline: "df-parquet", text: "20/22", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 20/22 wins vs df-parquet on SF=10 S3" }),
    "tpch.sf10.s3.df_parquet.total_s": c("125.97", "s", { scale: TPCH10, storage: S3, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: SF=10 22q S3 sweep" }),
    "tpch.sf10.s3.df_parquet.geomean_ms": c("4,572.5", "ms", { scale: TPCH10, storage: S3, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: df-parquet 4,572.54 ms geomean" }),
    "tpch.sf10.s3.vx_vs_df_parquet.wall_ratio": c("3.45", "x", { scale: TPCH10, storage: S3, baseline: "df-parquet", tag: "D", note: "125.97 / 36.52 = 3.449", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 125.97 s / 36.52 s" }),
    "tpch.sf10.s3.vx_vs_df_parquet.geomean_ratio": c("4.64", "x", { scale: TPCH10, storage: S3, baseline: "df-parquet", tag: "D", note: "4,572.54 / 984.99 = 4.642", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 4,572.54 ms / 984.99 ms" }),
    "tpch.sf10.s3.vx_vs_df_parquet.gets_ratio": c("10.95", "x", { scale: TPCH10, storage: S3, baseline: "df-parquet", tag: "D", note: "18,231 / 1,665 = 10.949", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 18,231 / 1,665 GETs" }),
    "tpch.sf10.s3.wins": c("22", "", { scale: TPCH10, storage: S3, baseline: "df-parquet", text: "22/22", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 22/22 sweep over df-parquet on SF=10 S3" }),
    "coalesce.unconditional_kib": c("128", "KiB", { scale: "CoalesceConfig::object_store() unconditional_gap", machine: "", src: "crates/scandal/src/kernel/coalesce.rs :: CoalesceConfig::object_store()" }),
    "coalesce.q18.sf10_mib_before": c("1,641", "MiB", { scale: "TPC-H SF=10 Q18 Parquet before waste guard", storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q18 1,640.8 MiB pre-guard" }),
    "coalesce.q18.sf10_mib_after": c("276.5", "MiB", { scale: "TPC-H SF=10 Q18 Parquet with waste guard", storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q18 276.51 MiB" }),
    "coalesce.q18.sf10_mib_ratio": c("5.93", "x", { scale: "TPC-H SF=10 Q18 Parquet byte reduction", storage: S3, tag: "D", note: "1,640.78 / 276.51 = 5.934", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: 1,640.78 / 276.51 MiB" }),

    // ---- 7-Query Simultaneous ScandalRuntime & Native S3FifoCache (runtime_bench.rs) ----
    "runtime.queries": c("7", "queries", { scale: "Q1, Q3, Q5, Q6, Q12, Q14, Q18 concurrent on SF=1", machine: MACHINE, src: "crates/scandal-bench/benches/runtime_bench.rs :: 7 simultaneous TPC-H queries" }),
    "runtime.s3.pq_cold_ms": c("1,440.40", "ms", { scale: "7 simultaneous TPC-H SF=1 queries", storage: S3, src: "crates/scandal-bench/benches/runtime_bench.rs :: scandal-pq(rt-shared)" }),
    "runtime.s3.pq_vs_isolated": c("1.63", "x", { scale: "7 simultaneous TPC-H SF=1 queries", storage: S3, baseline: "isolated ScandalExec", tag: "D", note: "3,558.87 / 2,176.96 = 1.635 (Wave 15 sweep)", src: "crates/scandal-bench/benches/runtime_bench.rs :: cold rt-shared vs isolated" }),
    "runtime.s3.pq_mib_drop_pct": c("38.1", "%", { scale: "7 simultaneous TPC-H SF=1 queries", storage: S3, baseline: "isolated ScandalExec", text: "-38.1%", tag: "D", note: "(358.0 - 221.5) / 358.0", src: "crates/scandal-bench/benches/runtime_bench.rs :: 358.0 -> 221.5 MiB" }),
    "runtime.s3.vx_cold_ms": c("787.42", "ms", { scale: "7 simultaneous TPC-H SF=1 queries", storage: S3, src: "crates/scandal-bench/benches/runtime_bench.rs :: scandal-vx(rt-shared)" }),
    "runtime.s3.vx_vs_isolated": c("1.16", "x", { scale: "7 simultaneous TPC-H SF=1 queries", storage: S3, baseline: "isolated ScandalExec", tag: "D", note: "916.26 / 787.42 = 1.164", src: "crates/scandal-bench/benches/runtime_bench.rs :: 916.26 ms / 787.42 ms" }),
    "runtime.s3.vx_gets_drop_pct": c("36.5", "%", { scale: "7 simultaneous TPC-H SF=1 queries", storage: S3, baseline: "isolated ScandalExec", text: "-36.5%", tag: "D", note: "(63 - 40) / 63", src: "crates/scandal-bench/benches/runtime_bench.rs :: 63 -> 40 GETs" }),
    "runtime.s3.cache_budget_mib": c("72", "MiB", { scale: "64 MiB data + 8 MiB pinned native S3FifoCache in FairSpillPool", storage: S3, tag: "D", note: "64 + 8 = 72 MiB", src: "crates/scandal-bench/benches/runtime_bench.rs :: with_block_cache(64 MiB, 256 KiB) + 8 MiB pinned" }),
    "runtime.s3.cache_pq_ms": c("383.66", "ms", { scale: "7 simultaneous TPC-H SF=1 queries, native ScandalRuntime S3FifoCache", storage: S3, src: "crates/scandal-bench/benches/runtime_bench.rs :: scandal-pq(rt+s3fifo) 383.66 ms" }),
    "runtime.s3.cache_pq_vs_df_pq": c("21.1", "x", { scale: "7 simultaneous TPC-H SF=1 queries, native ScandalRuntime S3FifoCache", storage: S3, baseline: "df-parquet", tag: "D", note: "8,097.48 / 383.66 = 21.11", src: "crates/scandal-bench/benches/runtime_bench.rs :: 8,097.48 ms / 383.66 ms" }),
    "runtime.s3.cache_pq_hit_pct": c("84.8", "%", { scale: "7 simultaneous TPC-H SF=1 queries, native ScandalRuntime S3FifoCache", storage: S3, src: "crates/scandal-bench/benches/runtime_bench.rs :: scandal-pq(rt+s3fifo)" }),
    "runtime.s3.cache_pq_gets": c("31", "GETs", { scale: "7 simultaneous TPC-H SF=1 queries, native ScandalRuntime S3FifoCache", storage: S3, src: "crates/scandal-bench/benches/runtime_bench.rs :: scandal-pq(rt+s3fifo)" }),
    "runtime.s3.cache_vx_hit_pct": c("100", "%", { scale: "7 simultaneous TPC-H SF=1 queries, native ScandalRuntime S3FifoCache", storage: S3, src: "crates/scandal-bench/benches/runtime_bench.rs :: scandal-vx(rt+s3fifo) 100% hit rate" }),
    "runtime.s3.cache_vx_gets": c("0", "GETs", { scale: "7 simultaneous TPC-H SF=1 queries, native ScandalRuntime S3FifoCache", storage: S3, src: "crates/scandal-bench/benches/runtime_bench.rs :: scandal-vx(rt+s3fifo) 0 S3 GETs" }),
    "runtime.s3.cache_vx_ms": c("88.39", "ms", { scale: "7 simultaneous TPC-H SF=1 queries, native ScandalRuntime S3FifoCache", storage: S3, src: "crates/scandal-bench/benches/runtime_bench.rs :: scandal-vx(rt+s3fifo) 88.39 ms" }),
    "runtime.s3.cache_vx_vs_vortex_df": c("84.4", "x", { scale: "7 simultaneous TPC-H SF=1 queries, native ScandalRuntime S3FifoCache", storage: S3, baseline: "vortex-datafusion", tag: "D", note: "7,456.98 / 88.39 = 84.36", src: "crates/scandal-bench/benches/runtime_bench.rs :: 7,456.98 ms / 88.39 ms" }),
    "runtime.s3.cache_vx_vs_df_pq": c("91.6", "x", { scale: "7 simultaneous TPC-H SF=1 queries, native ScandalRuntime S3FifoCache", storage: S3, baseline: "df-parquet", tag: "D", note: "8,097.48 / 88.39 = 91.61", src: "crates/scandal-bench/benches/runtime_bench.rs :: 8,097.48 ms / 88.39 ms" }),
    "runtime.nvme.rss_ratio": c("3.0", "x", { scale: "7 simultaneous TPC-H SF=1 queries", storage: NVME, baseline: "df-parquet", tag: "D", note: "384.6 / 127.8 = 3.01", src: "crates/scandal-bench/benches/runtime_bench.rs :: 384.6 MiB / 127.8 MiB RSS delta" }),
    "runtime.nvme.rss_scandal_mib": c("127.8", "MiB", { scale: "7 simultaneous TPC-H SF=1 queries", storage: NVME, src: "crates/scandal-bench/benches/runtime_bench.rs :: scandal-pq(rt-shared) RSS delta" }),
    "runtime.nvme.rss_df_mib": c("384.6", "MiB", { scale: "7 simultaneous TPC-H SF=1 queries", storage: NVME, baseline: "df-parquet", src: "crates/scandal-bench/benches/runtime_bench.rs :: df-parquet RSS delta" }),
    "runtime.pool_leak_bytes": c("0", "B", { scale: "FairSpillPool post-wave reservation", machine: "", src: "crates/scandal-bench/benches/runtime_bench.rs :: pool.reserved() == 0" }),
    "workspace.crates_count": c("8", "crates", { scale: "root Cargo.toml workspace members", machine: "", src: "Cargo.toml :: 8 workspace crates incl. pure-Rust scandal-duckdb-format" }),
    "mixed.formats_count": c("5", "formats", { scale: "Vortex + Parquet + Iceberg + ORC + DuckDB in 1 ScandalExec", machine: "", src: "crates/scandal-datafusion/tests/df_e2e.rs :: heterogeneous_five_format_table_sql_single_scandal_exec" }),

    // ---- Q6, the worked example (object_store::coalesce_ranges 1 MiB) ----
    "q6.s3.gets_baseline": c("45", "GETs", { scale: TPCH, storage: S3, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q6 S3 coalesced sweep (45 -> 1 GET)", note: "Steady-state coalesced HTTP GETs (object_store 1 MiB gap coalescing), footers warm." }),
    "q6.s3.gets_scandal": c("1", "GET", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q6 PQ S3: 110.24 ms (1 vs 45 GETs)" }),
    "q6.s3.pq_ms": c("110.24", "ms", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q6 PQ S3: 110.24 ms" }),
    "q6.s3.vx_ms": c("274.24", "ms", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q6 VX S3: 274.24 ms (6 GETs, 5.0 MiB)" }),
    "q6.s3.speedup": c("12.0", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", text: "12.0×", tag: "D", src: "1,322.49 ms / 110.24 ms = 12.00×" }),
    "q6.s3.speedup_pq": c("12.00", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", tag: "D", src: "1,322.49 ms / 110.24 ms = 12.00×" }),
    "q6.s3.speedup_vs_vortex_df": c("7.10", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", tag: "D", src: "782.60 ms / 110.24 ms = 7.10×" }),
    "q6.s3.baseline_ms": c("1,322.49", "ms", { scale: TPCH, storage: S3, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q6 df-parquet S3: 1,322.49 ms" }),

    // ---- Q9, Q5, Q7, Q14, Q19, Q21 and the statistics war story ----
    "q9.s3.gets_baseline": c("234", "GETs", { scale: TPCH, storage: S3, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q9 S3 coalesced sweep (234 -> 12 GETs)" }),
    "q9.s3.gets_scandal": c("12", "GETs", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q9 VX S3 (12 GETs)" }),
    "q9.s3.gets_scandal_17": c("13", "GETs", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q9 PQ S3 (13 GETs)" }),
    "q9.s3.speedup": c("4.69", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", tag: "D", src: "2,434.06 ms / 518.92 ms" }),
    "q9.s3.speedup_vs_vortex_df": c("2.94", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", tag: "D", src: "1,524.24 ms / 518.92 ms" }),
    "q5.s3.vx_zones": c("620", "zones", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q5 S3 (620 VX zones dynamically pruned)" }),
    "q5.s3.pq_rgs": c("86", "row groups", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q5 S3 (86 PQ RGs dynamically pruned)" }),
    "q5.s3.speedup": c("6.16", "x", { scale: TPCH, storage: S3, baseline: "df-parquet", tag: "D", src: "1,419.57 ms / 230.59 ms" }),
    "q5.s3.speedup_vs_vortex_df": c("5.50", "x", { scale: TPCH, storage: S3, baseline: "vortex-datafusion", tag: "D", src: "1,269.40 ms / 230.59 ms" }),
    "q7.s3.gets_baseline": c("116", "GETs", { scale: TPCH, storage: S3, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q7 S3 coalesced sweep (116 -> 8 GETs)" }),
    "q7.s3.gets_scandal": c("8", "GETs", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q7 PQ S3 (8 GETs)" }),
    "q14.s3.gets_baseline": c("16", "GETs", { scale: TPCH, storage: S3, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q14 S3 coalesced sweep (16 -> 2 GETs)" }),
    "q14.s3.gets_scandal": c("2", "GETs", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q14 PQ S3 (2 GETs)" }),
    "q19.s3.gets_baseline": c("259", "GETs", { scale: TPCH, storage: S3, baseline: "df-parquet", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q19 S3 coalesced sweep (259 -> 10 GETs)" }),
    "q19.s3.gets_scandal": c("10", "GETs", { scale: TPCH, storage: S3, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: Q19 VX S3 (10 GETs)" }),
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
    "duckdb.5q.scandal_vx_ms": c("18.04", "ms", { scale: "5-query 6M-row tpch_sf1 suite, DuckDB 1.5.2, 16 threads", storage: NVME, baseline: "duckdb-read-parquet", src: "crates/scandal-duckdb/examples/duckdb_scandal_bench.rs :: scandal-vx 18.04 ms total" }),
    "duckdb.5q.scandal_db_ms": c("21.97", "ms", { scale: "5-query 6M-row tpch_sf1 suite, DuckDB 1.5.2, 16 threads", storage: NVME, baseline: "duckdb-read-parquet", src: "crates/scandal-duckdb/examples/duckdb_scandal_bench.rs :: scandal-db (.duckdb) 21.97 ms total" }),
    "duckdb.5q.scandal_pq_ms": c("26.03", "ms", { scale: "5-query 6M-row tpch_sf1 suite, DuckDB 1.5.2, 16 threads", storage: NVME, baseline: "duckdb-read-parquet", src: "crates/scandal-duckdb/examples/duckdb_scandal_bench.rs :: scandal-pq 26.03 ms total" }),
    "duckdb.5q.native_pq_ms": c("34.09", "ms", { scale: "5-query 6M-row tpch_sf1 suite, DuckDB 1.5.2, 16 threads", storage: NVME, baseline: "duckdb-read-parquet", src: "crates/scandal-duckdb/examples/duckdb_scandal_bench.rs :: duckdb-pq 34.09 ms total" }),
    "duckdb.5q.db_vs_native_pq": c("1.55", "x", { scale: "5-query 6M-row tpch_sf1 suite, DuckDB 1.5.2", storage: NVME, baseline: "duckdb-read-parquet", tag: "D", note: "34.09 / 21.97 = 1.552", src: "crates/scandal-duckdb/examples/duckdb_scandal_bench.rs :: 34.09 ms / 21.97 ms" }),
    "duckdb.5q.pq_vs_native_pq": c("1.31", "x", { scale: "5-query 6M-row tpch_sf1 suite, DuckDB 1.5.2", storage: NVME, baseline: "duckdb-read-parquet", tag: "D", note: "34.09 / 26.03 = 1.310", src: "crates/scandal-duckdb/examples/duckdb_scandal_bench.rs :: 34.09 ms / 26.03 ms" }),
    "duckdb.5q.wins": c("5", "", { scale: "5-query 6M-row tpch_sf1 suite, DuckDB 1.5.2", storage: NVME, baseline: "duckdb-read-parquet", text: "5/5", src: "crates/scandal-duckdb/examples/duckdb_scandal_bench.rs :: 5/5 sweep vs read_parquet" }),
    "duckdb.s3.open_ms": c("53.3", "ms", { scale: "6M-row tpch_sf1.duckdb 1-RTT pipelined open", storage: S3, src: "crates/scandal-duckdb-format/examples/duckdb_s3_bench.rs :: s3() 53.30 ms" }),
    "duckdb.s3.open_gets": c("2", "GETs", { scale: "6M-row tpch_sf1.duckdb 1-RTT pipelined open", storage: S3, src: "crates/scandal-duckdb-format/examples/duckdb_s3_bench.rs :: 2 GETs (0.262 MiB)" }),
    "duckdb.s3.agg_data_gets": c("0", "GETs", { scale: "6M-row tpch_sf1.duckdb COUNT(*)/MIN/MAX", storage: S3, src: "crates/scandal-duckdb-format/examples/duckdb_s3_bench.rs :: 0 data GETs" }),
    "duckdb.s3.range_pruned": c("48", "row groups", { scale: "6M-row tpch_sf1.duckdb l_orderkey 100K..120K", storage: S3, text: "48/49", src: "crates/scandal-duckdb-format/examples/duckdb_s3_bench.rs :: 48/49 RGs pruned" }),
    "duckdb.s3.range_io_drop_pct": c("99.4", "%", { scale: "6M-row tpch_sf1.duckdb l_orderkey 100K..120K", storage: S3, text: "-99.4%", src: "crates/scandal-duckdb-format/examples/duckdb_s3_bench.rs :: -99.4% data I/O" }),
    "duckdb.s3.q6_pruned": c("38", "row groups", { scale: "6M-row tpch_sf1.duckdb Q6", storage: S3, text: "38/49", src: "crates/scandal-duckdb-format/examples/duckdb_s3_bench.rs :: 38/49 RGs pruned" }),
    "duckdb.s3.q6_io_drop_pct": c("90.2", "%", { scale: "6M-row tpch_sf1.duckdb Q6", storage: S3, text: "-90.2%", src: "crates/scandal-duckdb-format/examples/duckdb_s3_bench.rs :: -90.2% I/O" }),
    "duckdb.s3.q1_goodput_mib_s": c("87.1", "MiB/s", { scale: "6M-row tpch_sf1.duckdb Q1 7-col scan", storage: S3, src: "crates/scandal-duckdb-format/examples/duckdb_s3_bench.rs :: 87.1 MiB/s goodput" }),
    "duckdb.probe.sorted_pruned": c("12", "row groups", { scale: "1.5M-row .duckdb Probe::Sorted Include/Exclude", storage: S3, text: "12/13", src: "crates/scandal-duckdb-format/tests/duckdb_format_e2e.rs :: 12/13 RGs skipped" }),
    "duckdb.probe.sorted_pruned_pct": c("92.3", "%", { scale: "1.5M-row .duckdb Probe::Sorted Include/Exclude", storage: S3, src: "crates/scandal-duckdb-format/tests/duckdb_format_e2e.rs :: 92.3% RG skip" }),
    "duckdb.probe.cache_gets": c("0", "GETs", { scale: "400K-row .duckdb Probe::Random S3FifoCache Pinned/hot hit", storage: S3, src: "crates/scandal-duckdb-format/tests/duckdb_format_e2e.rs :: 0 GETs on S3FifoCache hit" }),
    "duckdb.merge.runs": c("3", "runs", { scale: "3-way .duckdb compaction, 375,640 rows", src: "crates/scandal-duckdb-format/tests/duckdb_format_e2e.rs :: 3-way .duckdb Merge" }),
    "duckdb.merge.passthrough_rgs": c("3", "row groups", { scale: "3-way .duckdb compaction, 6 total row groups", text: "3/6", src: "crates/scandal-duckdb-format/tests/duckdb_format_e2e.rs :: 3/6 disjoint RowGroups (248,760 rows) via PassthroughZone" }),
    "duckdb.merge.mixed_runs": c("4", "runs", { scale: "4-way heterogeneous .duckdb + .vortex compaction", src: "crates/scandal-bench/tests/duckdb_vortex_mixed_merge_e2e.rs :: 4-way .duckdb + .vortex Merge<i64>" }),

    // ---- Opt-in DataFusion physical optimizer rules (optimizer_rules_bench.rs) ----
    "opt.nvme_wins": c("5", "", { scale: "5 opt-in DataFusion optimizer rule queries on NVMe", storage: NVME, baseline: "default scan", text: "5/5", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: 5/5 NVMe sweep" }),
    "opt.nested.pq_nvme_x": c("6.54", "x", { scale: "200K nested_events, SELECT user['address']['zip']", storage: NVME, baseline: "unpruned struct scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q5_NestedProj PQ NVMe 6.54x" }),
    "opt.nested.vx_nvme_x": c("2.76", "x", { scale: "200K nested_events, SELECT user['address']['zip']", storage: NVME, baseline: "unpruned struct scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q5_NestedProj VX NVMe 2.76x" }),
    "opt.nested.s3_mib_ratio": c("27.8", "x", { scale: "200K nested_events, SELECT user['address']['zip']", storage: S3, baseline: "unpruned struct scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q5_NestedProj 27.8x less S3 MiB" }),
    "opt.nested.sibling_bytes": c("0", "B", { scale: "unreferenced struct sibling I/O", machine: "", src: "crates/scandal-datafusion/tests/df_e2e.rs :: 0-byte sibling column overlap" }),
    "opt.topk.vx_nvme_x": c("12.62", "x", { scale: "6M lineitem ORDER BY l_orderkey DESC LIMIT 20", storage: NVME, baseline: "default scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q2_TopKZone VX NVMe 12.62x" }),
    "opt.topk.pq_s3_x": c("6.32", "x", { scale: "6M lineitem ORDER BY l_orderkey DESC LIMIT 20", storage: S3, baseline: "default scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q2_TopKZone PQ S3 6.32x" }),
    "opt.agg.pq_nvme_x": c("4.50", "x", { scale: "6M lineitem COUNT/MIN/MAX/SUM", storage: NVME, baseline: "default scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q1_AggPush PQ NVMe 4.50x" }),
    "opt.agg.vx_nvme_x": c("3.30", "x", { scale: "6M lineitem COUNT/MIN/MAX/SUM", storage: NVME, baseline: "default scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q1_AggPush VX NVMe 3.30x" }),
    "opt.agg.s3_mib_ratio": c("66", "x", { scale: "6M lineitem COUNT/MIN/MAX/SUM", storage: S3, baseline: "default scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q1_AggPush 66x less S3 MiB" }),
    "opt.semi.pq_nvme_x": c("9.87", "x", { scale: "6M sorted lineitem semi-join", storage: NVME, baseline: "default scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q3_SortedSemi PQ NVMe 9.87x (1.19 ms)" }),
    "opt.semi.vx_nvme_x": c("8.34", "x", { scale: "6M sorted lineitem semi-join", storage: NVME, baseline: "default scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q3_SortedSemi VX NVMe 8.34x (0.88 ms)" }),
    "opt.anti.pq_nvme_x": c("1.41", "x", { scale: "6M sorted lineitem anti-join", storage: NVME, baseline: "default scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q4_SortedAnti PQ NVMe 1.41x (8.25 vs 11.68 ms)" }),
    "opt.anti.vx_nvme_x": c("2.40", "x", { scale: "6M sorted lineitem anti-join", storage: NVME, baseline: "default scan", src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q4_SortedAnti VX NVMe 2.40x (1.59 vs 3.82 ms)" }),
    "opt.anti.pq_ms": c("8.25", "ms", { scale: "6M sorted lineitem anti-join", storage: NVME, src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q4_SortedAnti PQ NVMe 8.25 ms" }),
    "opt.anti.vx_ms": c("1.59", "ms", { scale: "6M sorted lineitem anti-join", storage: NVME, src: "crates/scandal-bench/benches/optimizer_rules_bench.rs :: Q4_SortedAnti VX NVMe 1.59 ms" }),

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
    "sorted_probe.sf1.s3_speedup": c("1.93", "x", { scale: "semi-join 0.01% keys, SF=1 Vortex, 8 threads", machine: "", tag: "M", baseline: "full scan", src: "data.js benchmarks semijoin_vx: 409.46 / 211.82 ms" }),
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
    "tpch.s3.total_ratio.pq_vs_df_parquet": c("3.34", "x", { scale: "TPC-H SF=1, 22 queries, simulated S3", machine: "", tag: "D", baseline: "df-parquet", src: "37.27 s / 11.15 s" }),
    "q9.s3.gets_reduction": c("19.5", "x", { scale: "TPC-H Q9, SF=1, simulated S3", machine: "", tag: "D", baseline: "df-parquet", src: "234 / 12 coalesced GETs" }),
    "cb.q23.10m.speedup": c("1.53", "x", { scale: "ClickBench Q23, 10M rows, S3", machine: "", tag: "D", baseline: "", src: "data.js per-query arrays" }),
    "cb.q20.10m.speedup": c("1.52", "x", { scale: "ClickBench Q20, 10M rows, S3", machine: "", tag: "D", baseline: "df-parquet", src: "data.js per-query arrays: 2217.18 / 1461.87 ms" }),
    "evidence.gets_scatter.plotted": c("22", "queries", { scale: "all 22 TPC-H queries with coalesced GET counts", machine: "", tag: "D", baseline: "", src: "data.js per-query arrays (22q S3 coalesced sweep)" }),
    "evidence.gets_scatter.rho": c("0.42", "", { scale: "Spearman rank correlation, GET ratio vs time ratio", machine: "", tag: "D", baseline: "", src: "computed over 22 TPC-H S3 queries" }),
    "evidence.transfer.vortex_df_s": c("22.6", "s", { scale: "2,260.1 MiB at 100 MiB/s", machine: "", tag: "D", baseline: "", src: "bytes / bandwidth" }),
    "evidence.transfer.scandal_pq_s": c("11.1", "s", { scale: "1,114.7 MiB at 100 MiB/s", machine: "", tag: "D", baseline: "", src: "bytes / bandwidth" }),
    "evidence.transfer.scandal_vx_s": c("4.4", "s", { scale: "444.7 MiB at 100 MiB/s", machine: "", tag: "D", baseline: "", src: "bytes / bandwidth" }),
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
    "pump.s3_waves": c("1–18", "waves", { scale: "DataFusion queries", storage: S3, src: NOTES + " :: collapses S3 reads into `1–18` waves" }),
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
    "split.footer_gets": c("0", "GETs", { scale: "tests/splitter_e2e.rs", src: MXN + " :: **`0` remote metadata/footer GETs**" }),

    // ---- Slice 4 v3 open-vocabulary & EvidenceSource ROI metrics (a98c05b) ----
    "tpch.nvme.v3_vx_geomean_ms": c("11.64", "ms", { scale: TPCH, storage: NVME, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: v3 Vortex NVMe geomean" }),
    "tpch.nvme.v3_pq_geomean_ms": c("18.18", "ms", { scale: TPCH, storage: NVME, src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs :: v3 Parquet NVMe geomean" }),
    "roi.nvme_speedup": c("1.273", "x", { scale: "6M rows, 80% interior satisfied zones", storage: NVME, baseline: "leaf filter decode", src: "crates/scandal-bench/benches/evidence_roi_bench.rs :: ConjunctSatisfaction::All speedup" }),
    "roi.gate_speedup": c("2.71", "x", { scale: "cold index > 20% of leaf bytes", storage: NVME, baseline: "ungated index fetch", src: "crates/scandal-bench/benches/evidence_roi_bench.rs :: Tier-1 ROI gate speedup" }),
    "roi.s3_get_amp_pct": c("48", "%", { scale: "cold uncoalesced index on simulated S3", storage: S3, text: "+48%", src: "crates/scandal-bench/benches/evidence_roi_bench.rs :: prevented S3 GET amplification" }),
    "roi.idx_leaf_pct": c("20", "%", { scale: "Tier-1 ROI byte-cost threshold", machine: "", src: "crates/scandal-vortex/src/lib.rs :: idx_bytes * 5 > leaf_bytes" }),
    "roi.s3_floor_mib": c("1", "MiB", { scale: "Tier-1 ROI remote byte-saving floor", machine: "", src: "crates/scandal-vortex/src/lib.rs :: OBJECT_STORE_COALESCE_DEFAULT (1 MiB)" }),
    "merge.writer.lww_mib_s": c("746.3", "MiB/s", { scale: "4-way Vortex LSM compaction, 524K rows", storage: NVME, src: README + " :: `746.3 MiB/s`" }),
    "float.diff_queries": c("94", "queries", { scale: "differential SQL suite (±0.0, NaN, ±Inf, NULL)", machine: "", src: "crates/scandal-datafusion/tests/open_expr_and_float_parity.rs :: 94 SQL queries" }),
    "variant.leaves": c("38", "leaves", { scale: "shredded Variant, 200K rows", machine: "", src: "data.js suites.parquet_vs_parquet_rs :: variant" }),
    "variant.s3_gets_base": c("393", "GETs", { scale: "shredded Variant, 200K rows, 38 leaves", storage: S3, baseline: "parquet-rs", src: "data.js suites.parquet_vs_parquet_rs :: variant" }),
    "variant.s3_gets": c("2", "GETs", { scale: "shredded Variant, 200K rows, 38 leaves", storage: S3, src: "data.js suites.parquet_vs_parquet_rs :: variant" }),
    "plan.variants": c("8", "variants", { scale: "enum Plan", machine: "", src: "crates/scandal/src/plan/mod.rs :: enum Plan" }),
    "plan.traits": c("6", "traits", { scale: "Plan extension traits", machine: "", src: "crates/scandal/src/plan/traits.rs" }),
    "q6.conjuncts": c("5", "conjuncts", { scale: "TPC-H Q6 filter", machine: "", tag: "D", src: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs:353" }),
    "q6.projected": c("2", "columns", { scale: "TPC-H Q6 projection", machine: "", tag: "D", src: "l_extendedprice, l_discount" })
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
    "q6.zones.contained": d("82", "zones", "zones whose whole l_shipdate range lies inside [8766, 9131); StatsRewriteRule::satisfy proves ConjunctSatisfaction::All when exact bounds and zero nulls hold and the Tier-1 ROI gate passes"),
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
      rev: "a98c05b",
      vortexRev: "abf3b3aa",
      datafusion: "56",
      s3Profile: "In-process throttled object store: 50 ms time to first byte, 100 MiB/s, connection-reset injection.",
      getCounting: "GET counts are steady-state data GETs. An untimed warmup run caches footers for every engine and metrics are reset before timed iterations, so footer reads are excluded for all engines.",
      updated: "2026-12-05"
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
      { label: "vortex-scan", today: "crates/scandal/src/{plan,compile,scan,probe,merge,split,sync,kernel,runtime}/", upstream: "vortex-scan", status: "being upstreamed",
        paths: ["crates/scandal/src/plan/", "crates/scandal/src/compile/", "crates/scandal/src/scan/", "crates/scandal/src/probe/", "crates/scandal/src/merge/", "crates/scandal/src/split/", "crates/scandal/src/sync/", "crates/scandal/src/kernel/", "crates/scandal/src/morsel/", "crates/scandal/src/runtime.rs", "crates/scandal/src/lib.rs"] },
      { label: "vortex-io", today: "crates/scandal/src/io/, crates/scandal/src/budget/", upstream: "vortex-io (the I/O scheduler is Vortex PR #12594, unmerged)", status: "being upstreamed",
        paths: ["crates/scandal/src/io/", "crates/scandal/src/budget/"] },
      { label: "vortex-scan (host)", today: "crates/scandal/src/host/", upstream: "vortex-scan host module behind the arrow feature", status: "being upstreamed",
        paths: ["crates/scandal/src/host/"] },
      { label: "vortex-layout", today: "crates/scandal-vortex", upstream: "vortex-layout / vortex-file", status: "being upstreamed",
        paths: ["crates/scandal-vortex/"] },
      { label: "vortex-parquet (proposed)", today: "crates/scandal-parquet", upstream: "a Parquet lowering crate, proposed vortex-parquet", status: "proposed",
        paths: ["crates/scandal-parquet/"] },
      { label: "experimental", today: "crates/scandal-duckdb-format, crates/scandal-iceberg, crates/scandal-orc", upstream: "experimental lowerings outside the core", status: "experimental",
        paths: ["crates/scandal-duckdb-format/", "crates/scandal-iceberg/", "crates/scandal-orc/"] },
      { label: "vortex-datafusion", today: "crates/scandal-datafusion", upstream: "vortex-datafusion", status: "being upstreamed",
        paths: ["crates/scandal-datafusion/"] },
      { label: "vortex-duckdb", today: "crates/scandal-duckdb", upstream: "vortex-duckdb", status: "being upstreamed",
        paths: ["crates/scandal-duckdb/"] },
      { label: "upstream gap", today: "docs/UPSTREAM_VORTEX.md (buffer detach, wide-footer O(N))", upstream: "vortex-buffer / vortex-file", status: "proposed upstream",
        paths: ["docs/UPSTREAM_VORTEX.md"] }
    ],

    // M formats x N engines (F1.3). status: live | model | synthetic | not-built. series = chart slot.
    formats: [
      { id: "vortex", name: "Vortex", status: "live", series: 1, note: "Layout lowerers in crates/scandal-vortex." },
      { id: "parquet", name: "Parquet", status: "live", series: 2, note: "Footer, page index, Bloom filters and Dremel levels lowered in crates/scandal-parquet." },
      { id: "duckdb-fmt", name: ".duckdb", status: "live", series: 5, note: "Pure-Rust v1.5.2 format reader (Scan + Probe + deletes) in crates/scandal-duckdb-format." },
      { id: "iceberg", name: "Iceberg", status: "model", series: 3, note: "Snapshot pruning, positional deletes and deletion vectors in crates/scandal-iceberg." },
      { id: "orc", name: "ORC", status: "synthetic", series: 4, note: "Stripe/Bloom lowering in crates/scandal-orc." }
    ],
    hosts: [
      { id: "datafusion", name: "DataFusion", status: "live", series: 1, note: "TableProvider, ExecutionPlan and optimizer rules in crates/scandal-datafusion." },
      { id: "duckdb", name: "DuckDB", status: "live", series: 2, note: "Table functions in crates/scandal-duckdb with projection pushdown." },
      { id: "postgres", name: "Postgres (blocks)", status: "not-built", series: 3, note: "Future pg_mooncake-style block-backed Vortex segment host via one ObjectId per block." },
      { id: "clickhouse", name: "ClickHouse", status: "not-built", series: 4 },
      { id: "velox", name: "Velox / Spark", status: "not-built", series: 5 },
      { id: "gpu", name: "GPU engines", status: "not-built", series: 6, note: "MemoryPlacement::Device and split Host/VRAM SegmentBudget are plumbed in vortex-io." }
    ],

    // The worked example: TPC-H Q6 against lineitem on simulated S3 (spec section 5).
    thread: {
      q6: {
        sql: "SELECT SUM(l_extendedprice * l_discount) AS revenue\nFROM lineitem\nWHERE l_shipdate >= 8766 AND l_shipdate < 9131\n  AND l_discount >= 0.05 AND l_discount <= 0.07\n  AND l_quantity < 24.0",
        sqlSrc: "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs:353",
        setup: "One file per format, SF=1, DataFusion 56, 16 partitions, Apple M5 Max, simulated S3 (50 ms first byte, 100 MiB/s).",
        endpointNote: "The 1 GET and 110.24 ms endpoint is recorded for the Parquet file through the same core (Vortex finishes in 274.24 ms and 5.0 MiB).",
        // Generator constants for Fig.q6Zones / Fig.zoneStrip (tpch_gen.rs).
        rows: 6000008, orderGroups: 214286, linesPerGroup: 28, ordersPerGroup: 7,
        zoneRows: 8192, rgRows: 122880, morselRows: 16384,
        dayMin: 8035, daySpan: 2404, jitter: 5, shipLo: 8766, shipHi: 9131, shipOffMin: 1, shipOffMax: 90,
        discRates: [0.00, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10], discLo: 0.05, discHi: 0.07,
        qtyMax: 50, qtyLt: 24,
        stages: [
          { n: 0, title: "Request", chapters: ["why", "plan"],
            what: "DataFusion keeps SUM(a * b) and pushes two projected columns plus five filter conjuncts across three columns into Blueprint.",
            numbers: [{ tag: "D", key: "q6.columns_touched", text: "4 of 15 columns touched" }] },
          { n: 1, title: "File and plan", chapters: ["why", "plan"],
            what: "Warm footers issue zero metadata reads; surviving zones lower into Plan::Struct over FieldTable (one window on S3, 70 windows on NVMe).",
            numbers: [{ tag: "D", key: "q6.rows", text: "6,000,008 rows" }, { tag: "D", key: "q6.zones.total", text: "733 zones of 8,192 rows" }, { tag: "D", key: "q6.rg.total", text: "Parquet: 49 row groups of 122,880" }] },
          { n: 2, title: "Pruning", chapters: ["plan"],
            what: "EvidenceSource statistics falsify 593 zones; 82 interior zones qualify for ConjunctSatisfaction::All when the Tier-1 ROI gate passes, leaving 58 fringe zones.",
            numbers: [{ tag: "D", key: "q6.zones.kept", text: "140 of 733 zones kept" }, { tag: "D", key: "q6.zones.contained", text: "82 wholly inside 1994" }, { tag: "D", key: "q6.zones.fringe", text: "58 straddle a bound" }, { tag: "D", key: "q6.rg.kept", text: "Parquet: 11 of 49 RGs" }] },
          { n: 3, title: "I/O schedule", chapters: ["io"],
            what: "IoIntent::Announce registers projected and filter ranges up front; the object-store coalescer (1 MiB gap, 16 MiB max) merges contiguous ranges into 1 GET.",
            numbers: [{ tag: "M", key: "q6.s3.gets_scandal", text: "1 GET" }, { tag: "M", key: "q6.s3.gets_baseline", text: "vs 45 coalesced GETs" }] },
          { n: 4, title: "Decode", chapters: ["execution"],
            what: "ConjunctEwmaTable orders filters most-selective-first, Plan::Dict evaluates values before codes, and l_extendedprice decodes only for surviving rows.",
            numbers: [{ tag: "D", key: "q6.date_pct", text: "15.2% pass date" }, { tag: "D", key: "q6.disc_pct", text: "27.3% pass discount" }, { tag: "D", key: "q6.qty_pct", text: "46% pass quantity" }, { tag: "D", key: "q6.rows_out_pct", text: "1.9% rows out" }] },
          { n: 5, title: "Handoff", chapters: ["why", "io"],
            what: "Workers emit Vortex ArrayRef batches that export zero-copy to Arrow RecordBatch streams for DataFusion's final SUM.",
            numbers: [{ tag: "M", key: "host.stream_pct", text: "stream overhead +0.7–4.6%" }] },
          { n: 6, title: "Result", chapters: ["index", "evidence"],
            what: "1 GET instead of 45 coalesced GETs on simulated S3, finishing 12.0× faster than DataFusion's built-in Parquet scan.",
            numbers: [{ tag: "M", key: "q6.s3.speedup", text: "12.0× vs DataFusion Parquet" }, { tag: "M", key: "q6.s3.speedup_vs_vortex_df", text: "7.10× vs vortex-datafusion" }] }
        ]
      }
    },

    // Per-query TPC-H SF=1 values (complete 22-query S3 coalesced sweep + recorded NVMe values).
    tpch: {
      queries: 22,
      perQuery: (function () {
        var S3_RUN = "22-query S3 coalesced sweep (object_store 1 MiB coalescing)";
        var S3_SRC = "crates/scandal-bench/benches/datafusion_tpch_clickbench.rs";
        var s3Sweep = [
          // [q, vx_ms, vx_gets, pq_ms, pq_gets, df_pq_ms, df_pq_gets, vx_df_ms, vx_df_gets]
          [1, 239.99, 6, 607.29, 8, 958.59, 52, 798.52, 2],
          [2, 227.79, 11, 178.33, 9, 1660.66, 73, 554.78, 32],
          [3, 393.57, 9, 407.49, 7, 1367.10, 36, 1019.23, 6],
          [4, 223.24, 5, 296.83, 50, 1076.60, 10, 954.20, 5],
          [5, 230.59, 11, 684.01, 12, 1419.57, 45, 1269.40, 50],
          [6, 281.30, 6, 110.24, 1, 1322.49, 45, 782.60, 2],
          [7, 223.92, 14, 350.97, 8, 1863.97, 116, 1146.38, 22],
          [8, 421.35, 14, 699.89, 14, 2406.14, 108, 1410.60, 50],
          [9, 518.92, 12, 798.17, 13, 2434.06, 234, 1524.24, 65],
          [10, 333.71, 8, 358.73, 7, 1390.34, 25, 1039.28, 13],
          [11, 222.00, 6, 236.46, 6, 765.55, 46, 449.35, 19],
          [12, 478.03, 11, 181.57, 13, 1520.04, 51, 937.81, 9],
          [13, 179.44, 3, 130.03, 2, 291.81, 44, 182.45, 7],
          [14, 177.06, 6, 124.70, 2, 1451.35, 16, 842.44, 4],
          [15, 291.18, 11, 185.23, 3, 2293.66, 29, 1678.44, 6],
          [16, 122.49, 3, 114.63, 3, 1135.39, 37, 220.20, 9],
          [17, 425.81, 16, 1305.89, 16, 2966.98, 211, 2057.27, 51],
          [18, 326.03, 14, 1369.30, 18, 2612.89, 229, 2101.65, 44],
          [19, 317.68, 10, 677.93, 6, 2437.88, 259, 854.45, 4],
          [20, 327.39, 11, 187.22, 5, 1829.68, 73, 953.40, 22],
          [21, 587.94, 20, 2022.16, 28, 3618.30, 235, 2904.22, 72],
          [22, 176.80, 4, 169.86, 3, 442.56, 31, 280.69, 17]
        ];
        var rows = s3Sweep.map(function (s) {
          var bestMs = Math.min(s[1], s[3]);
          return {
            q: s[0],
            s3: {
              vx_ms: s[1], vx_gets: s[2], pq_ms: s[3], pq_gets: s[4], unattributed: null,
              df_parquet_ms: s[5], df_parquet_gets: s[6], vortex_df_ms: s[7], vortex_df_gets: s[8],
              speedup_vs_df_parquet: Number((s[5] / bestMs).toFixed(2)),
              speedup_vs_vortex_df: Number((s[7] / bestMs).toFixed(2))
            },
            nvme: { vx_ms: null, pq_ms: null, df_parquet_ms: null, vortex_df_ms: null },
            run: S3_RUN, src: S3_SRC
          };
        });
        function setNvme(q, obj) { Object.assign(rows[q - 1].nvme, obj); }
        setNvme(2, { df_parquet_ms: 23.17 });
        setNvme(4, { vx_ms: 6.62, vortex_df_ms: 7.78 });
        setNvme(7, { unattributed_after_ms: 10.90 });
        setNvme(8, { unattributed_after_ms: 11.43 });
        setNvme(9, { pq_ms: 64.89, df_parquet_ms: 67.59 });
        setNvme(10, { vx_ms: 16.59, vortex_df_ms: 29.75, df_parquet_ms: 46.32 });
        setNvme(11, { vx_ms: 5.91 });
        setNvme(14, { pq_ms: 7.15, df_parquet_ms: 19.15 });
        setNvme(15, { vx_ms: 6.52, pq_ms: 12.06, vortex_df_ms: 9.71, df_parquet_ms: 26.52 });
        setNvme(17, { df_parquet_ms: 36.64 });
        setNvme(18, { vx_ms: 69.83, pq_ms: 71.16, df_parquet_ms: 101.89 });
        setNvme(19, { vx_ms: 16.25, pq_ms: 28.98, vortex_df_ms: 8.18, df_parquet_ms: 21.90 });
        setNvme(20, { vx_ms: 12.19 });
        setNvme(21, { df_parquet_ms: 43.23, unattributed_after_ms: 18.46 });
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
