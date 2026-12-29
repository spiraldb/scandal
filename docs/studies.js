// Progressive enhancement for benchmark tables: filtering, Wall/CPU bar switch, and sorting.
(() => {
  "use strict";
  const PARITY = 0.03;

  function classify(speedup) {
    if (speedup > 1 + PARITY) return "win";
    if (speedup < 1 - PARITY) return "loss";
    return "parity";
  }

  function updateBar(bar, speedup, bound, metric) {
    if (!bar) return;
    const fill = bar.querySelector(".bench-bar-fill");
    if (!fill) return;
    const kind = classify(speedup);
    const ratioLog = Math.log2(speedup);
    const clamped = Math.max(-bound, Math.min(bound, ratioLog));
    const offset = (50 * clamped) / bound;
    const left = 50 + Math.min(0, offset);
    const width = Math.max(1.5, Math.abs(offset));
    bar.classList.remove("is-win", "is-loss", "is-parity");
    bar.classList.add("is-" + kind);
    fill.style.left = left.toFixed(2) + "%";
    fill.style.width = width.toFixed(2) + "%";
    const verdict =
      kind === "win"
        ? `${speedup.toFixed(2)}× faster (${metric})`
        : kind === "loss"
          ? `${speedup.toFixed(2)}× slower (${metric})`
          : `${speedup.toFixed(2)}× within 3% parity (${metric})`;
    bar.setAttribute("aria-label", verdict);
  }

  const controls = document.querySelector(".bench-controls");
  const state = { host: "", format: "", metric: "wall" };

  function applyFilters() {
    for (const el of document.querySelectorAll("[data-host][data-format]")) {
      const okHost = !state.host || el.dataset.host === state.host;
      const okFmt = !state.format || el.dataset.format === state.format;
      el.hidden = !(okHost && okFmt);
    }
    window.dispatchEvent(new Event("scroll"));
  }

  function applyMetric() {
    const metric = state.metric;
    // Update overview matrix cells if present.
    for (const cell of document.querySelectorAll(".overview-matrix td.matrix-cell")) {
      const wall = Number(cell.dataset.wallGm);
      const cpu = Number(cell.dataset.cpuGm);
      const val = metric === "cpu" ? cpu : wall;
      const other = metric === "cpu" ? wall : cpu;
      const otherLabel = metric === "cpu" ? "Wall" : "CPU";
      const losses = metric === "cpu" ? cell.dataset.cpuLosses : cell.dataset.wallLosses;
      const count = cell.dataset.count;
      cell.classList.remove("is-win", "is-loss", "is-parity");
      cell.classList.add("is-" + classify(val));
      const primary = cell.querySelector(".metric-primary");
      const secondary = cell.querySelector(".metric-secondary");
      if (primary) primary.textContent = val.toFixed(2) + "×";
      if (secondary) secondary.textContent = `${otherLabel} ${other.toFixed(2)}× · ${losses}/${count} slower`;
    }
    // Update summary table bars.
    for (const row of document.querySelectorAll(".summary-table tr[data-wall-speedup]")) {
      const speedup = Number(metric === "cpu" ? row.dataset.cpuSpeedup : row.dataset.wallSpeedup);
      const bound = Number(row.dataset.bound || 1);
      updateBar(row.querySelector(".bench-bar"), speedup, bound, metric);
    }
    // Update per-query bars and row highlights.
    for (const row of document.querySelectorAll(".query-table tr.q-row")) {
      const speedup = Number(metric === "cpu" ? row.dataset.cpuSpeedup : row.dataset.wallSpeedup);
      const bound = Number(row.dataset.bound || 1);
      const outcome = metric === "cpu" ? row.dataset.cpuOutcome : row.dataset.wallOutcome;
      row.classList.remove("is-win", "is-loss", "is-parity");
      row.classList.add("is-" + outcome);
      updateBar(row.querySelector(".bench-bar"), speedup, bound, metric);
    }
    // Re-apply per-table sorts and outcome filters for the active metric.
    for (const section of document.querySelectorAll(".pair-section")) {
      if (section._refreshTable) section._refreshTable();
    }
  }

  if (controls) {
    controls.hidden = false;
    const params = new URLSearchParams(window.location.search);
    state.host = params.get("host") || "";
    state.format = params.get("format") || "";
    state.metric = params.get("metric") === "cpu" ? "cpu" : "wall";

    function syncButtons() {
      for (const btn of controls.querySelectorAll("[data-filter-host]")) {
        btn.setAttribute("aria-pressed", String(btn.dataset.filterHost === state.host));
      }
      for (const btn of controls.querySelectorAll("[data-filter-format]")) {
        btn.setAttribute("aria-pressed", String(btn.dataset.filterFormat === state.format));
      }
      for (const btn of controls.querySelectorAll("[data-metric]")) {
        btn.setAttribute("aria-pressed", String(btn.dataset.metric === state.metric));
      }
    }

    function pushParams() {
      try {
        const url = new URL(window.location.href);
        if (state.host) url.searchParams.set("host", state.host);
        else url.searchParams.delete("host");
        if (state.format) url.searchParams.set("format", state.format);
        else url.searchParams.delete("format");
        if (state.metric !== "wall") url.searchParams.set("metric", state.metric);
        else url.searchParams.delete("metric");
        window.history.replaceState(null, "", url);
      } catch (_) {
        // file:// or opaque origin: keep UI state in memory.
      }
    }

    controls.addEventListener("click", event => {
      const btn = event.target.closest("button");
      if (!btn) return;
      if ("filterHost" in btn.dataset) {
        state.host = btn.dataset.filterHost;
        syncButtons();
        pushParams();
        applyFilters();
      } else if ("filterFormat" in btn.dataset) {
        state.format = btn.dataset.filterFormat;
        syncButtons();
        pushParams();
        applyFilters();
      } else if ("metric" in btn.dataset) {
        state.metric = btn.dataset.metric;
        syncButtons();
        pushParams();
        applyMetric();
      }
    });

    syncButtons();
    applyFilters();
    applyMetric();
  }

  // Per-query table sorting and outcome filter controls.
  for (const section of document.querySelectorAll(".pair-section")) {
    const tools = section.querySelector(".table-tools");
    const tbody = section.querySelector(".query-table tbody");
    if (!tools || !tbody) continue;
    tools.hidden = false;

    const select = tools.querySelector(".sort-select");
    const outcomeGroup = tools.querySelector(".outcome-filter");
    let outcome = "all";

    function refresh() {
      const metric = state.metric;
      const rows = [...tbody.querySelectorAll("tr.q-row")];
      const mode = select ? select.value : "order";
      rows.sort((a, b) => {
        if (mode === "slower") {
          const av = Number(metric === "cpu" ? a.dataset.cpuSpeedup : a.dataset.wallSpeedup);
          const bv = Number(metric === "cpu" ? b.dataset.cpuSpeedup : b.dataset.wallSpeedup);
          return av - bv;
        }
        if (mode === "faster") {
          const av = Number(metric === "cpu" ? a.dataset.cpuSpeedup : a.dataset.wallSpeedup);
          const bv = Number(metric === "cpu" ? b.dataset.cpuSpeedup : b.dataset.wallSpeedup);
          return bv - av;
        }
        if (mode === "baseline") {
          const av = Number(metric === "cpu" ? a.dataset.baseCpu : a.dataset.baseWall);
          const bv = Number(metric === "cpu" ? b.dataset.baseCpu : b.dataset.baseWall);
          return bv - av;
        }
        return Number(a.dataset.index) - Number(b.dataset.index);
      });
      for (const row of rows) {
        const rowOutcome = metric === "cpu" ? row.dataset.cpuOutcome : row.dataset.wallOutcome;
        row.hidden = outcome !== "all" && rowOutcome !== outcome;
        tbody.appendChild(row);
      }
    }

    section._refreshTable = refresh;
    if (select) select.addEventListener("change", refresh);
    if (outcomeGroup) {
      outcomeGroup.addEventListener("click", event => {
        const btn = event.target.closest("button[data-outcome]");
        if (!btn) return;
        outcome = btn.dataset.outcome;
        for (const b of outcomeGroup.querySelectorAll("button")) {
          b.setAttribute("aria-pressed", String(b === btn));
        }
        refresh();
      });
    }
  }
})();
