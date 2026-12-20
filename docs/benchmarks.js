// All comparisons pair readers within one engine, format and storage backend.
(() => {
  "use strict";
  const records = window.scanResults;
  const { pairs: taxi } = records.taxi.data;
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
  };

  function comparison(name, render) {
    const figure = document.querySelector("[data-" + name + "]");
    if (!figure) return null;
    const controls = document.createElement("div");
    controls.className = "filters";
    const body = document.createElement("div");
    const state = {};
    function refresh() {
      const baseline = state.format === "pq" ? "Native Parquet" : "Vortex v1";
      body.innerHTML = render(state, baseline);
    }
    for (const axis of ["host", "format"]) {
      const group = document.createElement("div");
      group.setAttribute("role", "group");
      group.setAttribute("aria-label", axis);
      state[axis] = Object.keys(axes[axis])[0];
      for (const [key, label] of Object.entries(axes[axis])) {
        const button = document.createElement("button");
        button.type = "button";
        button.dataset.value = key;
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
    return `<div class="legend"><span class="base">${baseline}</span><span class="scan">Scandal</span>
      <span>Elapsed time (ms) · Lower is better</span></div>`;
  }

  // A pair of bars shares a zero origin. Each panel uses one scale across all its rows.
  function panel(title, labels, rows, baseline) {
    const max = Math.max(...rows.flat().filter(v => v !== null));
    return `<div class="panel"><div class="panel-title">${title}</div>
      ${rows.map((values, i) => `<div class="bar-row">
        <span>${labels[i]}</span>
        <div class="tracks">${values.map((value, j) => `<div class="${j ? "scan" : "base"}">
          <span class="sr-only">${j ? "Scandal" : baseline}</span>
          <div class="track">${value === null ? "" : `<div style="width:${100 * value / max}%"></div>`}</div>
          <span class="value">${ms(value)}</span></div>`).join("")}
        </div></div>`).join("")}</div>`;
  }

  comparison("taxi", ({ host, format }, baseline) => {
    const data = taxi[host + "-" + format];
    const [base, scan] = data.s3[2];
    const insight = base === null
      ? "The remote DuckDB run has no Vortex v1 baseline. Only the local comparison is paired."
      : `For the first 1,024 matches on S3, Scandal took <strong>${ms(scan)} ms</strong> against ${ms(base)} ms for ${baseline}, <strong>${Math.abs(100 * (scan / base - 1)).toFixed(0)}% ${scan < base ? "less" : "more"} time</strong>.`;
    return `${legend(baseline)}<div class="panels">
      ${panel("Local files", patterns, data.local, baseline)}
      ${panel("Amazon S3", patterns, data.s3, baseline)}
      </div><p aria-live="polite">${insight}</p>`;
  });
})();
