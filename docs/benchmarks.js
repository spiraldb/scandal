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
    link.textContent = "Run details";
    note.append(link);
  }
  const patterns = ["Full scan", "Filtered scan", "LIMIT 1,024"];
  const ms = value => value === null ? "—" : value.toFixed(value < 10 ? 3 : 2);
  const axes = {
    host: { df: "DataFusion", duck: "DuckDB" },
    format: { pq: "Parquet", vx: "Vortex" },
    suite: { tpch: "TPC-H", cb: "ClickBench" },
  };

  function comparison(name, render, withSuite = false) {
    const figure = document.querySelector("[data-" + name + "]");
    if (!figure) return;
    const controls = document.createElement("div");
    controls.className = "filters";
    const body = document.createElement("div");
    const state = {};
    function refresh() {
      const baseline = state.format === "pq" ? "Native Parquet" : "Vortex v1";
      body.innerHTML = render(state, baseline);
    }
    for (const axis of withSuite ? ["host", "format", "suite"] : ["host", "format"]) {
      const group = document.createElement("div");
      group.setAttribute("role", "group");
      group.setAttribute("aria-label", axis);
      state[axis] = Object.keys(axes[axis])[0];
      for (const [key, label] of Object.entries(axes[axis])) {
        const button = document.createElement("button");
        button.type = "button";
        button.textContent = label;
        button.setAttribute("aria-pressed", key === state[axis]);
        button.addEventListener("click", () => {
          state[axis] = key;
          for (const option of group.children) option.setAttribute("aria-pressed", option === button);
          refresh();
        });
        group.append(button);
      }
      controls.append(group);
    }
    figure.append(controls, body);
    refresh();
  }

  function legend(baseline) {
    return `<div class="legend"><span class="base">${baseline}</span><span class="scan">ScanDAL</span>
      <span>Elapsed time (ms) · Lower is better</span></div>`;
  }

  // A pair of bars shares a zero origin. Each panel uses one scale across all its rows.
  function panel(title, labels, rows, baseline) {
    const max = Math.max(...rows.flat());
    return `<div class="panel"><div class="panel-title">${title}</div>
      ${rows.map((values, i) => `<div class="bar-row">
        <span>${labels[i]}</span>
        <div class="tracks">${values.map((value, j) => `<div class="${j ? "scan" : "base"}">
          <span class="sr-only">${j ? "ScanDAL" : baseline}</span>
          <div class="track">${value === null ? "" : `<div style="width:${100 * value / max}%"></div>`}</div>
          <span class="value">${ms(value)}</span></div>`).join("")}
        </div></div>`).join("")}</div>`;
  }

  comparison("taxi", ({ host, format }, baseline) => {
    const data = taxi[host + "-" + format];
    const [base, scan] = data.s3[2];
    const insight = base === null
      ? "The remote DuckDB run has no Vortex v1 baseline. Only the local comparison is paired."
      : `For the first 1,024 matches on S3, ScanDAL took <strong>${ms(scan)} ms</strong> against ${ms(base)} ms for ${baseline}, <strong>${Math.abs(100 * (scan / base - 1)).toFixed(0)}% ${scan < base ? "less" : "more"} time</strong>.`;
    const downloads = ["dense", "selective", "limit"].map((query, index) =>
      `<tr><th scope="row">${patterns[index]}</th>
      ${["local", "s3"].map(store => `<td><a download href="${records.taxi.directory}/${files[[store, query, host === "df" ? "DF" : "DuckDB"].join("/")]}">CSV ↓</a></td>`).join("")}</tr>`
    ).join("");
    return `${legend(baseline)}<div class="panels">
      ${panel("Local files", patterns, data.local, baseline)}
      ${panel("Amazon S3", patterns, data.s3, baseline)}
      </div><p aria-live="polite">${insight}</p>
      ${document.body.dataset.site === "benchmarks" ? `<details><summary>Download ${axes.host[host]} samples for both formats</summary>
        <table><thead><tr><th>Query</th><th>Local files</th><th>Amazon S3</th></tr></thead><tbody>${downloads}</tbody></table></details>` : ""}`;
  });

  comparison("sql", ({ host, format, suite }, baseline) => {
    const offset = format === "pq" ? 0 : 2;
    const rows = Object.entries(local[host])
      .filter(([id]) => id.startsWith("CB-") === (suite === "cb"))
      .map(([id, times]) => [id, times[offset], times[offset + 1]]);
    const workload = suite === "cb" ? "ClickBench 10M" : "TPC-H SF1";
    const { ratio, slower, count } = summary[workload][host + "-" + format];
    return `<p aria-live="polite">Geometric mean time ratio <strong>${ratio.toFixed(3)}</strong>. ScanDAL took longer on <strong>${slower} of ${count}</strong> queries.</p>
      <div class="scroll"><table>
        <thead><tr><th>Query</th><th>${baseline} (ms)</th><th>ScanDAL (ms)</th><th>Time ratio</th></tr></thead>
        <tbody>${rows.map(([id, base, scan]) => {
          const ratio = scan / base;
          // Logarithmic distance gives a doubling and a halving equal visual weight.
          const width = Math.min(50, Math.abs(Math.log2(ratio)) / 3 * 50);
          return `<tr><th scope="row">${id}</th><td>${base.toFixed(3)}</td><td>${scan.toFixed(3)}</td>
            <td><span class="delta ${ratio > 1 ? "loss" : ""}" aria-hidden="true"><span style="width:${width}%"></span></span>${ratio.toFixed(3)}</td></tr>`;
        }).join("")}</tbody>
      </table></div>`;
  }, true);

  comparison("scaling", ({ host, format }, baseline) => {
    const rows = scaling[host + "-" + format];
    const speedup = i => (rows[0][i] / rows.at(-1)[i]).toFixed(2);
    return legend(baseline) + panel("Configured workers", workers, rows, baseline)
      + `<p aria-live="polite">From ${workers[0]} to ${workers.at(-1)} workers, the speedup was <strong>${speedup(1)}×</strong> for ScanDAL and <strong>${speedup(0)}×</strong> for ${baseline}.</p>`;
  });

  document.querySelectorAll("[data-storage]").forEach(figure => {
    const { format, baseline: base, scandal: scan } = storage[figure.dataset.storage];
    const baseline = format === "Parquet" ? "Native Parquet" : "Vortex v1";
    const metrics = ["Time (ms)", "HEADs", "GETs", "Bytes requested", "Peak in flight"];
    figure.innerHTML = `<table>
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
