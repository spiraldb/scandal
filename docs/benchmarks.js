// All comparisons pair readers within one engine, format and storage backend.
(() => {
  "use strict";
  const records = window.scanResults;
  const { local, summary } = records.sql.data;
  const { pairs: taxi, files } = records.taxi.data;
  const { data: scaling, workers } = records.scaling;
  const storage = records.storage.data;
  for (const note of document.querySelectorAll("[data-source]")) {
    const suite = note.dataset.source;
    const record = records[suite];
    const details = [record.label.replace(/\.$/, "")];
    if (typeof record.workers === "number") details.push(`${record.workers} workers`);
    if (record.rounds) details.push(`${record.rounds - (suite === "taxi" ? 1 : 0)} warm runs`);
    note.textContent = details.join(" · ") + " · ";
    const link = document.createElement("a");
    link.href = record.source;
    link.textContent = record.name;
    note.append(link);
  }
  const patterns = ["Full scan", "Filtered scan", "LIMIT 1,024"];
  const ms = value => value === null ? "—" : value.toFixed(value < 10 ? 3 : 2);
  const readers = [
    { id: "df-pq", host: "DataFusion", format: "Parquet" },
    { id: "df-vx", host: "DataFusion", format: "Vortex" },
    { id: "duck-pq", host: "DuckDB", format: "Parquet" },
    { id: "duck-vx", host: "DuckDB", format: "Vortex" },
  ];

  // All sections use the same column order. Narrow screens repeat the labels per row.
  function matrix(title, column, labels, render) {
    return `<table class="matrix"><caption>${title}</caption>
      <thead><tr><th scope="col">${column}</th>${readers.map(({host, format}) =>
        `<th scope="col"><span>${host}</span>${format}</th>`).join("")}</tr></thead>
      <tbody>${labels.map((label, i) =>
        `<tr><th scope="row">${label}</th>${readers.map(({id, host, format}) =>
          `<td><span class="cell-heading" aria-hidden="true">${host} · ${format}</span>${render(id, i)}</td>`
        ).join("")}</tr>`
      ).join("")}</tbody></table>`;
  }

  const legend = `<div class="legend"><span class="base">Native Parquet or Vortex v1</span>
    <span class="scan">ScanDAL</span><span>Median time (ms) · Lower is better</span></div>`;

  function bars(rows, index) {
    const maximum = Math.max(...rows.flat());
    return rows[index].map((value, j) => `<div class="timing ${j ? "scan" : "base"}">
      <span class="sr-only">${j ? "ScanDAL" : "Baseline"}</span>
      <span class="track">${value === null ? "" : `<span style="width:${100 * value / maximum}%"></span>`}</span>
      <span class="value">${ms(value)}</span></div>`).join("");
  }

  // Each query contributes one warm median, independent of its duration.
  function geometricMeans(rows) {
    return [0, 1].map(column => {
      if (rows.some(row => row[column] === null)) return null;
      const sum = rows.reduce((total, row) => total + Math.log(row[column]), 0);
      return Math.exp(sum / rows.length);
    });
  }

  function taxiTable(title, store) {
    return matrix(title, "Workload", ["Overall", ...patterns], (id, i) => {
      const rows = taxi[id][store];
      if (i > 0) {
        const [base, scan] = rows[i - 1];
        const speed = base === null ? null : base / scan;
        return bars(rows, i - 1) + `<span class="timing-speed">${speedLabel(speed)}</span>`;
      }
      const [base, scan] = geometricMeans(rows);
      return speedCell(base === null ? null : base / scan, `${ms(base)} → ${ms(scan)}`);
    });
  }

  const taxiFigure = document.querySelector("[data-taxi]");
  if (taxiFigure) {
    taxiFigure.innerHTML = legend
      + taxiTable("Local files", "local")
      + taxiTable("Amazon S3", "s3")
      + `<p class="chart-key">Overall speedup is the geometric mean across the three queries. Times show baseline → ScanDAL in ms. A dash marks a missing baseline. Timing bars share a scale within each column and storage backend.</p>`;
    if (document.body.dataset.site === "benchmarks") {
      const downloads = ["dense", "selective", "limit"].map((query, index) =>
        `<tr><th scope="row">${patterns[index]}</th>
        ${["DF", "DuckDB"].map(host => `<td>${["local", "s3"].map(store =>
          `<a download href="${records.taxi.directory}/${files[[store, query, host].join("/")]}">${store === "local" ? "Local" : "S3"}</a>`
        ).join(" · ")}</td>`).join("")}</tr>`
      ).join("");
      taxiFigure.insertAdjacentHTML("beforeend", `<details><summary>Download taxi samples (CSV)</summary>
        <table><thead><tr><th>Query</th><th>DataFusion</th><th>DuckDB</th></tr></thead>
        <tbody>${downloads}</tbody></table></details>`);
    }
  }

  function speedLabel(speedup) {
    if (speedup === null) return "—";
    if (speedup >= 1.005) return `${speedup.toFixed(2)}× faster`;
    const change = (1 / speedup - 1) * 100;
    if (Math.abs(change) < 0.05) return "Same time";
    return `${Math.abs(change).toFixed(1)}% ${change > 0 ? "longer" : "less time"}`;
  }

  function speedCell(speedup, detail) {
    // Equal distances from the center represent a doubling and a halving.
    const width = speedup === null ? 0 : Math.min(50, Math.abs(Math.log2(speedup)) * 20);
    const delta = speedup === null ? "" :
      `<span class="delta ${speedup < 1 ? "loss" : ""}" aria-hidden="true"><span style="width:${width}%"></span></span>`;
    return `<div class="speedup">${delta}<span>${speedLabel(speedup)}</span></div>
      <span class="detail">${detail}</span>`;
  }

  const sql = document.querySelector("[data-sql]");
  if (sql) {
    const suites = ["TPC-H SF1", "ClickBench 10M"];
    const queries = suites.map(suite =>
      Object.keys(local.df).filter(q => q.startsWith("CB-") === (suite === "ClickBench 10M"))
    );

    function times(id, query) {
      const [host, format] = id.split("-");
      const offset = format === "pq" ? 0 : 2;
      return local[host][query].slice(offset, offset + 2);
    }

    sql.innerHTML = matrix("Overall speedup by suite", "Suite", suites, (id, i) => {
      const { ratio, slower, count } = summary[suites[i]][id];
      const [base, scan] = geometricMeans(queries[i].map(q => times(id, q)));
      return speedCell(1 / ratio, `${base.toFixed(3)} → ${scan.toFixed(3)}`)
        + `<span class="detail">${slower} of ${count} slower</span>`;
    });
    suites.forEach((suite, i) => {
      sql.insertAdjacentHTML("beforeend", matrix(suite + " · Speedup and median times (ms)", "Query", queries[i], (id, j) => {
        const [base, scan] = times(id, queries[i][j]);
        return speedCell(base / scan, `${base.toFixed(3)} → ${scan.toFixed(3)}`);
      }));
    });
  }

  const sweep = document.querySelector("[data-scaling]");
  if (sweep) {
    sweep.innerHTML = legend + matrix("ClickBench Q2", "Workers", [...workers, "Speedup"], (id, i) => {
      const rows = scaling[id];
      if (i < rows.length) return bars(rows, i);
      const speedup = j => (rows[0][j] / rows.at(-1)[j]).toFixed(2) + "×";
      return `<span class="detail">Baseline ${speedup(0)}</span><strong>ScanDAL ${speedup(1)}</strong>`;
    }) + `<p class="chart-key">Bars share a scale down each column. Speedup compares the first and last worker counts for each reader.</p>`;
  }

  document.querySelectorAll("[data-storage]").forEach(figure => {
    const { format, baseline: base, scandal: scan } = storage[figure.dataset.storage];
    const baseline = format === "Parquet" ? "Native Parquet" : "Vortex v1";
    const metrics = ["Time (ms)", "HEADs", "GETs", "Bytes requested", "Peak in flight"];
    figure.innerHTML = `<table><caption>ScanDAL · ${speedLabel(base[0] / scan[0])}</caption>
      <thead><tr><th>${figure.dataset.storage}</th><th>${baseline}</th><th>ScanDAL</th></tr></thead>
      <tbody>${metrics.map((label, i) =>
        `<tr><th scope="row">${label}</th><td>${base[i].toLocaleString("en-US")}</td><td>${scan[i].toLocaleString("en-US")}</td></tr>`
      ).join("")}</tbody>
    </table>`;
  });

  const probes = document.querySelector("[data-probes]");
  if (probes) {
    probes.innerHTML = Object.entries(records.probes.data).map(([format, row]) =>
      `<tr><th scope="row">${format}</th><td>${row.p50_ms.toFixed(2)} ms</td>
        <td>${row.hit_pct.toFixed(1)}%</td><td>${row.speedup.toFixed(1)}×</td></tr>`
    ).join("");
  }
  const merge = document.querySelector("[data-merge]");
  if (merge) {
    merge.innerHTML = records.merge.data.map(row =>
      `<tr><th scope="row">${row.store === "local" ? "Local" : "Simulated"}</th>
        <td>${row.page_rows.toLocaleString("en-US")}</td><td>${ms(row.first_ms)}</td>
        <td>${ms(row.total_ms)}</td><td>${row.gets ?? "—"}</td></tr>`
    ).join("");
  }
})();
