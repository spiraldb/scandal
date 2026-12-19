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
  const fmtBytes = bytes => {
    if (bytes >= 1024 * 1024) return (bytes / (1024 * 1024)).toFixed(bytes >= 10 * 1024 * 1024 ? 1 : 2) + " MiB";
    if (bytes >= 1024) return (bytes / 1024).toFixed(1) + " KiB";
    return bytes.toLocaleString("en-US") + " B";
  };
  const fmtSpeed = (base, scan) => {
    if (!base || !scan) return "—";
    const gain = base / scan;
    return gain >= 1 ? `${gain.toFixed(gain >= 10 ? 1 : 2)}× faster` : `${(1 / gain).toFixed(2)}× slower`;
  };
  const axes = {
    host: { df: "DataFusion", duck: "DuckDB" },
    format: { pq: "Parquet", vx: "Vortex" },
    suite: { tpch: "TPC-H", cb: "ClickBench" },
  };

  // Short workload labels and explanations for per-query drill-down.
  const QUERY_META = {
    Q1: ["Pricing summary", "Full scan of lineitem (6M rows) with date filter and low-cardinality grouped aggregates.", "explainer/execution.html"],
    Q2: ["Minimum cost supplier", "Five-table join with correlated minimum-cost subquery over part, supplier and partsupp."],
    Q3: ["Shipping priority", "Three-table join (customer, orders, lineitem) with date predicates and Top-10 revenue sort."],
    Q4: ["Order priority check", "Semi-join of orders against lineitem with date range filter and grouped count."],
    Q5: ["Local supplier volume", "Six-table star/chain join filtered by region and order date."],
    Q6: ["Forecasting revenue", "Selective multi-column filter and scalar SUM on lineitem; exercises zone pruning and late materialization.", "explainer/plan.html#fig-zone-strip"],
    Q7: ["Volume shipping", "Six-table join with bilateral nation filter and grouped yearly revenue."],
    Q8: ["National market share", "Eight-table join filtered on part type, region and order year."],
    Q9: ["Product type profit", "Six-table join with substring LIKE filter on p_name and grouped profit aggregation."],
    Q10: ["Returned item reporting", "Four-table join with selective lineitem return flag filter and customer Top-20 revenue.", "explainer/materialization.html"],
    Q11: ["Important stock", "Filtered partsupp/supplier/nation join with HAVING threshold subquery."],
    Q12: ["Shipping modes", "Two-table join (orders, lineitem) with ship-mode IN list and receipt-date comparison."],
    Q13: ["Customer distribution", "Left outer join of customer to orders (with NOT LIKE comment filter) plus two-stage aggregation; exercises distinct-count stats and eager partial aggregation.", "explainer/execution.html"],
    Q14: ["Promotion effect", "Two-table join (lineitem, part) with narrow 1-month date range and conditional SUM."],
    Q15: ["Top supplier", "Filtered lineitem revenue grouped by supplier with scalar max-revenue filter."],
    Q16: ["Parts/supplier relationship", "Anti-join and COUNT(DISTINCT) with string prefix/exclusion filters on part and supplier."],
    Q17: ["Small-quantity revenue", "Correlated average-quantity threshold over lineitem joined to filtered part."],
    Q18: ["Large volume customer", "High-cardinality lineitem GROUP BY HAVING pushed into three-table Top-100 join."],
    Q19: ["Discounted revenue", "Disjunctive OR predicates across lineitem and part testing late materialization and compressed evaluation."],
    Q20: ["Potential part promotion", "Nested semi-joins combining filtered part, partsupp and lineitem."],
    Q21: ["Waiting suppliers", "Self semi-join and anti-join on lineitem joined with orders, supplier and nation; sensitive to join-order cardinality estimates."],
    Q22: ["Global sales opportunity", "Substring prefix filter and NOT EXISTS anti-join on customer and orders; exercises pipeline thread scaling."],
    "CB-Q0": ["Metadata COUNT(*)", "Unfiltered row count over 10M rows answered directly from resident footer/zone metadata.", "explainer/evidence.html"],
    "CB-Q1": ["Filtered COUNT(*)", "Selective predicate count over 10M rows exercising zone pruning and compressed evaluation."],
    "CB-Q2": ["Filtered SUM/COUNT/AVG", "Multi-measure scalar aggregate with filter; exercises parallel reduction and aggregate pushdown.", "explainer/evidence.html#measured-overlap"],
    "CB-Q6": ["Metadata MIN/MAX", "Unfiltered extrema over EventDate answered from column/zone statistics."],
    "CB-Q20": ["Exact string filter", "High-selectivity point filter on integer/string columns with late materialization.", "explainer/materialization.html"],
    "CB-Q23": ["String LIKE + group Top-10", "Substring search over URL/SearchPhrase with grouped COUNT and Top-10 ranking."],
    "CB-Q24": ["Ordered Top-10", "Filtered ORDER BY EventTime, WatchID LIMIT 10; exercises zone ordering and early top-K pruning.", "explainer/patterns.html#topk"],
    "CB-Q29": ["Regexp / wide string group", "Multi-column string grouping and ordering across 10M rows."],
    "CB-Q33": ["High-cardinality group-by", "Large hash aggregation over URL + UserID across 10M rows; stresses batch handoff and memory locality."],
  };

  // Track interactive controller for #local so the overview matrix can jump & preselect.
  let selectSqlSlice = null;

  function renderOverview() {
    const hl = document.querySelector("[data-highlights]");
    const matrixEl = document.querySelector("[data-matrix]");
    if (!hl && !matrixEl) return;

    const suites = [
      ["TPC-H SF1", "tpch", "TPC-H SF1 · 22 queries"],
      ["ClickBench 10M", "cb", "ClickBench 10M · 9 queries"],
    ];
    const cols = [
      ["df", "pq", "DataFusion Parquet"],
      ["df", "vx", "DataFusion Vortex"],
      ["duck", "pq", "DuckDB Parquet"],
      ["duck", "vx", "DuckDB Vortex"],
    ];

    if (hl) {
      const allRatios = suites.flatMap(([w]) => cols.map(([h, f]) => summary[w][`${h}-${f}`].ratio));
      const suitesFaster = allRatios.filter(r => r < 1).length;
      const bestRatio = Math.min(...allRatios);

      const cb24 = storage["CB-Q24"];
      const cb24Gain = cb24.baseline[0] / cb24.scandal[0];
      const cb24BytesSaved = (1 - cb24.scandal[3] / cb24.baseline[3]) * 100;

      const corePanel = window.scanCoreScaling && window.scanCoreScaling["duck-vx"] && window.scanCoreScaling["duck-vx"].SF10;
      const coreGain = corePanel ? corePanel.native.at(-1) / corePanel.scandal.at(-1) : null;
      const coreScan = corePanel ? corePanel.scandal.at(-1) : null;
      const coreBase = corePanel ? corePanel.native.at(-1) : null;

      const vxProbe = records.probes.data.Vortex;
      const pqProbe = records.probes.data.Parquet;

      const cards = [
        {
          href: "#local",
          kicker: "Local SQL suites",
          stat: `${suitesFaster} / ${allRatios.length} faster`,
          detail: `Beats every native baseline across DataFusion & DuckDB (best geomean ${bestRatio.toFixed(3)}×).`,
        },
        {
          href: "#storage",
          kicker: "30 ms cloud storage",
          stat: `${cb24Gain.toFixed(1)}× faster`,
          detail: `CB-Q24 in ${ms(cb24.scandal[0])} ms vs ${ms(cb24.baseline[0])} ms (${cb24BytesSaved.toFixed(1)}% fewer bytes, ${cb24.scandal[2]} vs ${cb24.baseline[2]} GETs).`,
        },
        coreGain ? {
          href: "#scaling",
          kicker: "16-core SF10 scaling",
          stat: `${coreGain.toFixed(2)}× faster`,
          detail: `DuckDB Vortex SF10 total ${coreScan.toFixed(0)} ms vs Vortex v1 ${coreBase.toFixed(0)} ms on 16 physical cores.`,
        } : null,
        {
          href: "#probes",
          kicker: "Cached point lookups",
          stat: `${vxProbe.speedup.toFixed(1)}× faster`,
          detail: `S3-FIFO block cache: ${vxProbe.p50_ms.toFixed(2)} ms (${vxProbe.hit_pct.toFixed(1)}% hit) on Vortex; ${pqProbe.speedup.toFixed(1)}× on Parquet.`,
        },
      ].filter(Boolean);

      hl.innerHTML = cards.map(c => `<a class="highlight-card" href="${c.href}">
        <span class="highlight-kicker">${c.kicker}</span>
        <span class="highlight-stat">${c.stat}</span>
        <span class="highlight-detail">${c.detail}</span>
      </a>`).join("");
    }

    if (matrixEl) {
      matrixEl.innerHTML = `<div class="scroll"><table class="matrix-table">
        <thead><tr><th>Workload</th>${cols.map(([,, label]) => `<th>${label}</th>`).join("")}</tr></thead>
        <tbody>${suites.map(([workload, suiteKey, title]) => `<tr>
          <th scope="row">${title}</th>
          ${cols.map(([host, format]) => {
            const { ratio, slower, count } = summary[workload][`${host}-${format}`];
            const wins = count - slower;
            const pct = Math.abs((1 - ratio) * 100).toFixed(1);
            return `<td><button type="button" class="matrix-btn ${ratio > 1 ? "is-loss" : ""}"
              data-jump-host="${host}" data-jump-format="${format}" data-jump-suite="${suiteKey}">
              <span class="matrix-ratio">${ratio.toFixed(3)}×</span>
              <span class="matrix-sub">${ratio <= 1 ? `${pct}% faster` : `${pct}% slower`} · ${wins}/${count} wins</span>
            </button></td>`;
          }).join("")}
        </tr>`).join("")}</tbody>
      </table></div>`;

      matrixEl.addEventListener("click", e => {
        const btn = e.target.closest("[data-jump-host]");
        if (!btn || !selectSqlSlice) return;
        selectSqlSlice(btn.dataset.jumpHost, btn.dataset.jumpFormat, btn.dataset.jumpSuite);
        const target = document.getElementById("local");
        if (target) target.scrollIntoView({ behavior: "smooth", block: "start" });
      });
    }
  }

  function comparison(name, render, withSuite = false) {
    const figure = document.querySelector("[data-" + name + "]");
    if (!figure) return null;
    const controls = document.createElement("div");
    controls.className = "filters";
    const body = document.createElement("div");
    const state = {};
    const groups = {};
    function refresh() {
      const baseline = state.format === "pq" ? "Native Parquet" : "Vortex v1";
      body.innerHTML = render(state, baseline, refresh);
      if (render.afterRender) render.afterRender(body, state, refresh);
    }
    for (const axis of withSuite ? ["host", "format", "suite"] : ["host", "format"]) {
      const group = document.createElement("div");
      group.setAttribute("role", "group");
      group.setAttribute("aria-label", axis);
      groups[axis] = group;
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
    return (next) => {
      for (const [axis, val] of Object.entries(next)) {
        if (!(axis in state)) continue;
        state[axis] = val;
        for (const option of groups[axis].children) {
          option.setAttribute("aria-pressed", option.dataset.value === val);
        }
      }
      refresh();
    };
  }

  function legend(baseline) {
    return `<div class="legend"><span class="base">${baseline}</span><span class="scan">ScanDAL</span>
      <span>Elapsed time (ms) · Lower is better</span></div>`;
  }

  // A pair of bars shares a zero origin. Each panel uses one scale across all its rows.
  function panel(title, labels, rows, baseline) {
    const max = Math.max(...rows.flat().filter(v => v !== null));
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

  // SQL Explorer state (filter, sort, expanded query row)
  const sqlUi = { filter: "all", sort: "order", expanded: null };
  function renderSql({ host, format, suite }, baseline) {
    const offset = format === "pq" ? 0 : 2;
    const allRows = Object.entries(local[host])
      .filter(([id]) => id.startsWith("CB-") === (suite === "cb"))
      .map(([id, times], idx) => ({ id, idx, base: times[offset], scan: times[offset + 1], ratio: times[offset + 1] / times[offset] }));

    const wins = allRows.filter(r => r.ratio <= 1).length;
    const losses = allRows.length - wins;
    const totalBase = allRows.reduce((s, r) => s + r.base, 0);
    const totalScan = allRows.reduce((s, r) => s + r.scan, 0);

    let rows = allRows.filter(r =>
      sqlUi.filter === "wins" ? r.ratio <= 1 :
      sqlUi.filter === "losses" ? r.ratio > 1 : true
    );
    if (sqlUi.sort === "gain") rows = [...rows].sort((a, b) => a.ratio - b.ratio);
    else if (sqlUi.sort === "loss") rows = [...rows].sort((a, b) => b.ratio - a.ratio);
    else if (sqlUi.sort === "slow") rows = [...rows].sort((a, b) => b.scan - a.scan);

    const workload = suite === "cb" ? "ClickBench 10M" : "TPC-H SF1";
    const { ratio, slower, count } = summary[workload][host + "-" + format];
    const detailPanel = (id) => {
      const meta = QUERY_META[id];
      const dfTimes = local.df[id];
      const duckTimes = local.duck[id];
      const pairs = [
        ["df", "pq", "DataFusion · Parquet", dfTimes[0], dfTimes[1]],
        ["df", "vx", "DataFusion · Vortex", dfTimes[2], dfTimes[3]],
        ["duck", "pq", "DuckDB · Parquet", duckTimes[0], duckTimes[1]],
        ["duck", "vx", "DuckDB · Vortex", duckTimes[2], duckTimes[3]],
      ];
      return `<tr class="sql-detail"><td colspan="4">
        ${meta ? `<p class="sql-detail-desc"><strong>${id} — ${meta[0]}:</strong> ${meta[1]}</p>` : ""}
        <table class="sql-detail-grid">
          <thead><tr><th>Engine &amp; format</th><th>Baseline (ms)</th><th>ScanDAL (ms)</th><th>Comparison</th></tr></thead>
          <tbody>${pairs.map(([h, f, label, b, s]) => `<tr class="${h === host && f === format ? "is-active" : ""}">
            <th scope="row">${label}</th><td>${ms(b)}</td><td>${ms(s)}</td><td>${fmtSpeed(b, s)} (${(s / b).toFixed(3)}×)</td>
          </tr>`).join("")}</tbody>
        </table>
        ${meta && meta[2] ? `<a class="sql-detail-link" href="${meta[2]}">Read how ScanDAL optimizes this pattern →</a>` : ""}
      </td></tr>`;
    };

    return `<div class="sql-meta">
      <p aria-live="polite">Geomean <strong>${ratio.toFixed(3)}×</strong> (${fmtSpeed(1, ratio)}) · Total <strong>${totalScan.toFixed(0)} ms</strong> vs ${totalBase.toFixed(0)} ms · Faster on <strong>${count - slower} of ${count}</strong> queries.</p>
      <div class="sql-controls">
        <label><span class="sr-only">Filter queries</span>
          <select data-sql-filter>
            <option value="all" ${sqlUi.filter === "all" ? "selected" : ""}>All (${allRows.length})</option>
            <option value="wins" ${sqlUi.filter === "wins" ? "selected" : ""}>ScanDAL faster (${wins})</option>
            <option value="losses" ${sqlUi.filter === "losses" ? "selected" : ""}>Baseline faster (${losses})</option>
          </select>
        </label>
        <label><span class="sr-only">Sort queries</span>
          <select data-sql-sort>
            <option value="order" ${sqlUi.sort === "order" ? "selected" : ""}>Sort: Query order</option>
            <option value="gain" ${sqlUi.sort === "gain" ? "selected" : ""}>Sort: Biggest ScanDAL gain</option>
            <option value="loss" ${sqlUi.sort === "loss" ? "selected" : ""}>Sort: Slowest vs baseline</option>
            <option value="slow" ${sqlUi.sort === "slow" ? "selected" : ""}>Sort: Longest runtime</option>
          </select>
        </label>
      </div>
    </div>
    <div class="scroll"><table>
      <thead><tr><th>Query</th><th>${baseline} (ms)</th><th>ScanDAL (ms)</th><th>Time ratio</th></tr></thead>
      <tbody>${rows.length ? rows.map(({ id, base, scan, ratio }) => {
        const width = Math.min(50, Math.abs(Math.log2(ratio)) / 3 * 50);
        const open = sqlUi.expanded === id;
        const tag = QUERY_META[id] ? QUERY_META[id][0] : "";
        return `<tr class="sql-row" data-query="${id}" aria-expanded="${open}">
          <th scope="row"><button type="button" class="sql-toggle" aria-expanded="${open}">
            <span class="sql-caret" aria-hidden="true">▸</span><span>${id}</span>
            ${tag ? `<span class="sql-tag">${tag}</span>` : ""}
          </button></th>
          <td>${base.toFixed(3)}</td><td>${scan.toFixed(3)}</td>
          <td><span class="delta ${ratio > 1 ? "loss" : ""}" aria-hidden="true"><span style="width:${width}%"></span></span>${ratio.toFixed(3)}</td>
        </tr>${open ? detailPanel(id) : ""}`;
      }).join("") : `<tr><td colspan="4" style="text-align:center;color:var(--sp-ink-muted)">No queries match this filter.</td></tr>`}</tbody>
    </table></div>`;
  }
  renderSql.afterRender = (body, _state, refresh) => {
    const filterEl = body.querySelector("[data-sql-filter]");
    const sortEl = body.querySelector("[data-sql-sort]");
    if (filterEl) filterEl.onchange = () => { sqlUi.filter = filterEl.value; refresh(); };
    if (sortEl) sortEl.onchange = () => { sqlUi.sort = sortEl.value; refresh(); };
    for (const row of body.querySelectorAll("tr.sql-row")) {
      row.addEventListener("click", () => {
        const id = row.dataset.query;
        sqlUi.expanded = sqlUi.expanded === id ? null : id;
        refresh();
      });
    }
  };
  const setSql = comparison("sql", renderSql, true);
  if (setSql) {
    selectSqlSlice = (host, format, suite) => {
      sqlUi.filter = "all";
      sqlUi.expanded = null;
      setSql({ host, format, suite });
    };
  }

  comparison("scaling", ({ host, format }, baseline) => {
    const rows = scaling[host + "-" + format];
    const speedup = i => (rows[0][i] / rows.at(-1)[i]).toFixed(2);
    return legend(baseline) + panel("Configured workers", workers, rows, baseline)
      + `<p aria-live="polite">From ${workers[0]} to ${workers.at(-1)} workers, the speedup was <strong>${speedup(1)}×</strong> for ScanDAL and <strong>${speedup(0)}×</strong> for ${baseline}.</p>`;
  });

  document.querySelectorAll("[data-storage]").forEach(figure => {
    const id = figure.dataset.storage;
    const { format, baseline: base, scandal: scan } = storage[id];
    const baseline = format === "Parquet" ? "Native Parquet" : "Vortex v1";
    const maxMs = Math.max(base[0], scan[0]);
    const byteDelta = ((scan[3] - base[3]) / base[3]) * 100;
    const byteNote = byteDelta <= -1 ? ` (${Math.abs(byteDelta).toFixed(1)}% less)` :
      byteDelta >= 1 ? ` (+${byteDelta.toFixed(1)}%)` : " (same)";
    figure.innerHTML = `<div class="storage-card">
      <div class="storage-head">
        <strong>${id} · ${format}</strong>
        <span class="storage-gain">${fmtSpeed(base[0], scan[0])}</span>
      </div>
      <div class="bar-row">
        <span>Elapsed</span>
        <div class="tracks">
          <div class="base"><span class="sr-only">${baseline}</span><div class="track"><div style="width:${100 * base[0] / maxMs}%"></div></div><span class="value">${ms(base[0])} ms</span></div>
          <div class="scan"><span class="sr-only">ScanDAL</span><div class="track"><div style="width:${100 * scan[0] / maxMs}%"></div></div><span class="value">${ms(scan[0])} ms</span></div>
        </div>
      </div>
      <div class="storage-metrics">
        <div class="storage-metric"><span>HEAD requests</span><strong>${scan[1]} <em>vs ${base[1]}</em></strong></div>
        <div class="storage-metric"><span>GET requests</span><strong>${scan[2]} <em>vs ${base[2]}</em></strong></div>
        <div class="storage-metric"><span>Bytes requested</span><strong>${fmtBytes(scan[3])} <em>vs ${fmtBytes(base[3])}${byteNote}</em></strong></div>
        <div class="storage-metric"><span>Peak in flight</span><strong>${scan[4]} <em>vs ${base[4]}</em></strong></div>
      </div>
    </div>`;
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

  renderOverview();
})();
