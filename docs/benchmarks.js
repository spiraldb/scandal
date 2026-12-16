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
    if (speedup <= 0.5) return `${(1 / speedup).toFixed(2)}× as long`;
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

  // Derive every current comparison from the same published measurements.
  function table(headings, rows, caption = "") {
    return `<table class="evidence">${caption ? `<caption>${caption}</caption>` : ""}
      <thead><tr>${headings.map(h => `<th scope="col">${h}</th>`).join("")}</tr></thead>
      <tbody>${rows.map(([label, ...cells]) => `<tr><th scope="row">${label}</th>
        ${cells.map(value => `<td>${value}</td>`).join("")}</tr>`).join("")}</tbody></table>`;
  }

  const { rules_off: off } = records.sql.data;
  const hasPairs = off && Object.keys(off).length > 0;
  const pair = (q, j) => [off[q][j], local.df[q][2 * j + 1]];
  const impact = ([a, b]) => `<strong>${speedLabel(a / b)}</strong><span class="detail">${ms(a)} → ${ms(b)}</span>`;
  const ruleTable = (labels, caption) => table(["Query", "Parquet", "Vortex"],
    labels.map(q => [q, impact(pair(q, 0)), impact(pair(q, 1))]), caption);

  for (const el of document.querySelectorAll("[data-rule-query], [data-rules]")) {
    if (!hasPairs) {
      el.textContent = "This SQL run has no matching measurements with rules disabled.";
      continue;
    }
    if (el.dataset.ruleQuery) {
      el.innerHTML = ruleTable(el.dataset.ruleQuery.split(" "), "DataFusion · ScanDAL rules off → on (ms)");
      continue;
    }

    const labels = Object.keys(local.df);
    const rows = Object.keys(summary).map(suite => {
      const subset = labels.filter(q => q.startsWith("CB-") === suite.startsWith("ClickBench"));
      return [suite, ...[0, 1].map(j => impact(geometricMeans(subset.map(q => pair(q, j)))))];
    });
    const ranked = [0, 1].map(j => labels.map(q => {
      const times = pair(q, j);
      return { q, times, speed: times[0] / times[1] };
    }).sort((a, b) => b.speed - a.speed));
    for (const [name, index] of [["Highest speedup", 0], ["Lowest speedup", -1]]) {
      rows.push([name, ...ranked.map(group => {
        const { q, times } = group.at(index);
        return `<span class="detail">${q}</span>${impact(times)}`;
      })]);
    }
    el.innerHTML = table(["Local NVMe", "Parquet", "Vortex"], rows);
    if (el.dataset.rules === "all") {
      el.insertAdjacentHTML("beforeend",
        ruleTable(labels.filter(q => !q.startsWith("CB-")), "TPC-H · Rules off → on (ms)") +
        ruleTable(labels.filter(q => q.startsWith("CB-")), "ClickBench · Rules off → on (ms)"));
    }
    el.insertAdjacentHTML("beforeend",
      `<div class="links"><a href="${records.sql.directory}/df-${records.sql.workers}.txt">DataFusion samples</a></div>`);
  }

  const variation = document.querySelector("[data-variation]");
  if (variation) {
    const ranges = records.taxi.data.warm_ranges["s3/limit/DF"];
    const range = engine => ranges[engine].map(v => v.toFixed(1)).join("–");
    variation.innerHTML = `For the DataFusion Parquet limit on S3, the ${records.taxi.rounds - 1} warm runs ranged from
      ${range("df-parquet")} ms with the native reader and ${range("scandal-df-parquet+opt")} ms with ScanDAL.
      The headline compares medians. <a href="${records.taxi.directory}/${files["s3/limit/DF"]}" download>Download these samples</a>`;
  }

  const probeRows = records.probes.data;
  const totals = document.querySelector("[data-probe-totals]");
  if (totals && probeRows.Vortex.total_ms) {
    totals.innerHTML = table(["Format", "Uncached", "Cached", "Change"],
      Object.entries(probeRows).map(([format, row]) => [format, ms(row.uncached_total_ms),
        ms(row.total_ms), speedLabel(row.uncached_total_ms / row.total_ms)]),
      "Ten batches · Simulated storage (ms)");
  } else if (totals) {
    totals.textContent = "This capture only includes warm measurements.";
  }

  const io = document.querySelector("[data-io]");
  if (io) {
    io.innerHTML = table(["Query", "GETs", "Peak", "Time (ms)"], ["Q6", "CB-Q2"].map(q => {
      const { baseline, scandal } = storage[q];
      return [q, ...[2, 4].map(i => `${baseline[i]} → ${scandal[i]}`), impact([baseline[0], scandal[0]])];
    }));
  }

  const mergeRows = records.merge.data;
  const pageCost = document.querySelector("[data-page-cost]");
  if (pageCost) {
    pageCost.innerHTML = table(["Storage", "First batch", "Completion"], ["Local", "Simulated"].map(label => {
      const pages = mergeRows.filter(r => (r.store === "local") === (label === "Local"));
      const large = pages.find(r => r.page_rows === 65536);
      const small = pages.find(r => r.page_rows === 8192);
      return [label, impact([large.first_ms, small.first_ms]), impact([large.total_ms, small.total_ms])];
    }), "65,536 → 8,192 rows per page (ms)");
  }
  const workerView = document.querySelector("[data-workers]");
  if (workerView) {
    workerView.innerHTML = table(["ScanDAL", "Parquet", "Vortex"], ["df", "duck"].map(host => {
      const columns = readers.filter(r => r.id.startsWith(host));
      return [columns[0].host, ...columns.map(({ id }) => impact([scaling[id][0][1], scaling[id].at(-1)[1]]))];
    }), `${workers[0]} → ${workers.at(-1)} workers (ms)`);
  }

  // Curated feature studies use separate controls from the six published suites.
  // Each link documents the fixture, measurement boundary and source.
  const findings = document.querySelector("[data-findings]");
  if (findings) {
    // DuckDB H-MIXED uses the local 8-thread pre-rule and pushed medians.
    // H-TOPK uses the warm 4-worker local Vortex medians, native vs ScanDAL.
    const study = (anchor, title, query, metric, work, control, result) =>
      `<a href="features.html#${anchor}">
        <span>${title}<small>${query}</small></span>
        <span><small>${metric}</small><strong>${work}</strong></span>
        <span><small>${control}</small><strong>${result}</strong></span>
      </a>`;
    findings.innerHTML = study("aggregate", "Aggregate pushdown", "DuckDB · Count, min, max and sum",
      "Rows sent to DuckDB", "1,000,000 → 1", "Parquet · 8 threads", speedLabel(10.5055 / 3.3155))
      + study("zones", "Answer from zone maps", "Vortex · Filtered sum of squares",
        "Zones fully covered", "4 of 8", "After metadata open", "0 data GETs")
      + study("top-k", "Top-K zone ordering", "DataFusion · Latest 32 events",
        "Scan output rows", "41,536 of 1M", "Vortex · 4 workers", speedLabel(8.745 / 5.2195))
      + study("late", "Late materialization", "Read wide columns for 10 matches",
        "Payload fetched", "24 → 3 MiB", "Simulated storage", "87.5% less")
      + study("join", "Sorted key probes", "DataFusion · Semi-join on 32 keys",
        "Parquet · Rules on", "9.87× faster", "Vortex · Rules on", "8.34× faster");
  }
})();
