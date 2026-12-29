// Illustrative Q6 model for the explainer. Published measurements live on the benchmarks page.
(function () {
  "use strict";

  function value(v, unit, note) {
    var text = v.toLocaleString("en-US");
    if (unit === "%") text += "%";
    return { v: v, text: text, unit: unit, scale: "Illustrative Q6 layout", tag: note ? "D" : "I", note: note };
  }

  // The figures and chapter text share these values. tools/smoke.js checks the model below.
  var canon = {
    "q6.zone_rows": value(8192, "rows"),
    "q6.rg_rows": value(1000000, "rows"),
    "q6.rows": value(6000008, "rows", "214,286 order groups × 28 line items"),
    "q6.columns_touched": value(4, "columns", "Ship date, discount, quantity and extended price"),
    "q6.zones.total": value(733, "zones", "6,000,008 rows divided into zones of up to 8,192 rows"),
    "q6.zones.kept": value(140, "zones", "Zones whose ship date range overlaps 1994"),
    "q6.zones.skipped": value(593, "zones", "733 − 140"),
    "q6.zones.contained": value(82, "zones", "All ship dates in the zone fall in 1994"),
    "q6.zones.fringe": value(58, "zones", "Kept zones that straddle a date boundary"),
    "q6.rows_kept": value(1146880, "rows", "140 zones × 8,192 rows"),
    "q6.rg.total": value(7, "row groups", "Six groups of 1,000,000 rows and a final group of eight"),
    "q6.rg.kept": value(2, "row groups", "The second and third groups overlap 1994"),
    "q6.pq.rule_reads": value(2, "reads", "One read per kept row group when all four columns are announced and the gap is bridged"),
    "q6.rows_date": value(911000, "rows", "About 365 / 2,404 of the rows"),
    "q6.date_pct": value(15.2, "%", "365 / 2,404 days"),
    "q6.disc_pct": value(27.3, "%", "Three of eleven equally likely discount rates"),
    "q6.qty_pct": value(46, "%", "23 of 50 equally likely quantities"),
    "q6.rows_out": value(114000, "rows", "911,000 × 3/11 × 23/50 ≈ 114,000"),
    "q6.rows_out_pct": value(1.9, "%", "114,000 / 6,000,008")
  };

  var data = {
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
      { label: "scandal-core", paths: ["crates/scandal-core/"] },
      { label: "scandal", paths: ["crates/scandal/"] },
      { label: "scandal-list", paths: ["crates/scandal-list/"] },
      { label: "scandal-formats", paths: ["crates/scandal-formats/"] },
      { label: "scandal-parquet", paths: ["crates/scandal-parquet/"] },
      { label: "scandal-vortex", paths: ["crates/scandal-vortex/"] },
      { label: "scandal-lance-file", paths: ["crates/scandal-lance-file/"] },
      { label: "scandal-lance-table", paths: ["crates/scandal-lance-table/"] },
      { label: "scandal-delta", paths: ["crates/scandal-delta/"] },
      { label: "scandal-iceberg", paths: ["crates/scandal-iceberg/"] },
      { label: "scandal-duckdb-format", paths: ["crates/scandal-duckdb-format/"] },
      { label: "scandal-arrow", paths: ["crates/scandal-arrow/"] },
      { label: "scandal-tablet", paths: ["crates/scandal-tablet/", "crates/scandal-toy/"] },
      { label: "scandal-datafusion", paths: ["crates/scandal-datafusion/"] },
      { label: "scandal-duckdb", paths: ["crates/scandal-duckdb/"] },
      { label: "scandal-polars", paths: ["crates/scandal-polars/", "python/scandal/"] }
    ],

    // Nodes in the illustrative integration graph in Figure 1.3.
    formats: [
      { id: "parquet", name: "Parquet" },
      { id: "vortex", name: "Vortex" },
      { id: "lance", name: "Lance" },
      { id: "iceberg", name: "Iceberg" },
      { id: "duckdb", name: ".duckdb" },
      { id: "arrow", name: "Arrow IPC" }
    ],
    hosts: [
      { id: "datafusion", name: "DataFusion" },
      { id: "duckdb", name: "DuckDB" },
      { id: "clickhouse", name: "ClickHouse" },
      { id: "spark-trino", name: "Spark / Trino" },
      { id: "velox", name: "Velox" },
      { id: "gpu", name: "GPU engines" }
    ],

    // Q6 model inputs.
    thread: {
      q6: {
        sql: "SELECT SUM(l_extendedprice * l_discount) AS revenue\nFROM lineitem\nWHERE l_shipdate >= 8766 AND l_shipdate < 9131\n  AND l_discount >= 0.05 AND l_discount <= 0.07\n  AND l_quantity < 24.0",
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
            what: "The query multiplies extended price by discount for each qualifying row and sums the products into one revenue figure.",
            numbers: [{ tag: "D", key: "q6.rows_out", text: "About 114,000 rows contribute to the sum" }] }
        ]
      }
    }
  };

  window.SCANDAL_EXPLAINER_DATA = data;
})();
