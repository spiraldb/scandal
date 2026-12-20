// Earlier storage, scaling and scan experiments.
(() => {
  "use strict";

  const V2 = window.scanBenchmarksV2;
  if (!V2) return;

  const SVG_NS = "http://www.w3.org/2000/svg";

  // ---------- Helpers ----------
  const esc = str => String(str == null ? "" : str)
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;");

  const fmtInt = n => n == null ? "—" : Number(n).toLocaleString("en-US");
  const fmtMs = v => {
    if (v == null || !Number.isFinite(v)) return "—";
    if (v < 1) return v.toFixed(2);
    if (v < 10) return v.toFixed(2);
    if (v < 100) return v.toFixed(1);
    return Math.round(v).toLocaleString("en-US");
  };
  const fmtMsExact = v => {
    if (v == null || !Number.isFinite(v)) return "—";
    if (v < 10) return v.toFixed(2);
    if (v < 1000) return v.toFixed(1);
    return v.toLocaleString("en-US", { maximumFractionDigits: 0 });
  };
  const fmtBytes = bytes => {
    if (bytes == null || !Number.isFinite(bytes)) return "—";
    if (bytes === 0) return "0 B";
    const gib = 1024 * 1024 * 1024;
    const mib = 1024 * 1024;
    if (bytes >= gib) return `${(bytes / gib).toFixed(2)} GiB`;
    if (bytes >= mib) return `${(bytes / mib).toFixed(bytes >= 100 * mib ? 0 : bytes >= 10 * mib ? 1 : 2)} MiB`;
    if (bytes >= 1024) return `${(bytes / 1024).toFixed(1)} KiB`;
    return `${fmtInt(bytes)} B`;
  };
  const fmtMib = mib => {
    if (mib == null || !Number.isFinite(mib)) return "—";
    if (mib >= 1024) return `${(mib / 1024).toFixed(2)} GiB`;
    if (mib >= 100) return `${mib.toFixed(0)} MiB`;
    if (mib >= 10) return `${mib.toFixed(1)} MiB`;
    return `${mib.toFixed(2)} MiB`;
  };
  const fmtPctOf = (bytes, total) => {
    if (bytes == null || !total || total <= 0) return "";
    const pct = (bytes / total) * 100;
    return `${pct < 1 ? pct.toFixed(2) : pct < 10 ? pct.toFixed(1) : pct.toFixed(0)}%`;
  };
  const fmtSpeed = (base, scan) => {
    if (!base || !scan || base <= 0 || scan <= 0) return "—";
    const gain = base / scan;
    if (base === scan) return "Equal";
    return gain >= 1
      ? `${gain.toFixed(gain >= 10 ? 1 : 2)}× faster`
      : `${(1 / gain).toFixed(2)}× slower`;
  };
  const fmtX = (base, scan) => {
    if (!base || !scan || base <= 0 || scan <= 0) return "—";
    const g = base / scan;
    return `${g.toFixed(g >= 10 ? 1 : 2)}×`;
  };
  const classify = ratio => {
    if (ratio == null || !Number.isFinite(ratio)) return "parity";
    if (ratio < 1) return "win";
    if (ratio > 1) return "loss";
    return "parity";
  };
  const geomean = ratios => {
    const valid = ratios.filter(r => r != null && Number.isFinite(r) && r > 0);
    if (!valid.length) return null;
    return Math.exp(valid.reduce((acc, r) => acc + Math.log(r), 0) / valid.length);
  };
  const datasetMap = new Map(V2.datasets.map(d => [d.id, d]));
  const getDataset = id => datasetMap.get(id) || null;

  const HOST_LABELS = { df: "DataFusion 56", duck: "DuckDB 2.0" };
  const FMT_LABELS = { pq: "Parquet", vx: "Vortex" };
  const SERIES_COLORS = {
    accent: "var(--sp-chart-1)",
    accentPair: "var(--sp-chart-1-pair)",
    muted: "var(--sp-ink-muted)",
    warm: "var(--sp-chart-2)",
    green: "var(--sp-chart-3)",
    pink: "var(--sp-chart-4)",
    teal: "var(--sp-chart-5)",
    purple: "var(--sp-chart-6)",
  };

  // ---------- Footprint Pill ----------
  function renderFootprint(datasetId, extraText) {
    const ds = getDataset(datasetId);
    if (!ds) return "";
    const parts = [
      `<span class="v2-fp-name">${esc(ds.name)}</span>`,
      `<span><strong>${fmtInt(ds.rows)}</strong> rows</span>`,
      `<span><strong>${esc(ds.columns)}</strong> cols</span>`,
      `<span><strong>${fmtInt(ds.files)}</strong> ${ds.files === 1 ? "file" : "files"}</span>`,
    ];
    if (ds.parquet_bytes != null) parts.push(`<span>Parquet <strong>${fmtBytes(ds.parquet_bytes)}</strong></span>`);
    if (ds.vortex_bytes != null) {
      let delta = "";
      if (ds.parquet_bytes) {
        const pct = ((ds.vortex_bytes - ds.parquet_bytes) / ds.parquet_bytes) * 100;
        const cls = pct < -1 ? "is-smaller" : pct > 1 ? "is-larger" : "";
        const label = pct < 0 ? `${Math.abs(pct).toFixed(Math.abs(pct) >= 10 ? 0 : 1)}% smaller`
          : pct > 0 ? `${pct.toFixed(pct >= 10 ? 0 : 1)}% larger` : "same";
        delta = `<span class="v2-size-delta ${cls}">(${label})</span>`;
      }
      parts.push(`<span>Vortex <strong>${fmtBytes(ds.vortex_bytes)}</strong>${delta}</span>`);
    }
    if (ds.duckdb_bytes != null) parts.push(`<span>DuckDB <strong>${fmtBytes(ds.duckdb_bytes)}</strong></span>`);
    if (extraText) parts.push(`<span class="v2-muted">${esc(extraText)}</span>`);
    return `<div class="v2-footprint">${parts.join('<span class="v2-fp-sep" aria-hidden="true">·</span>')}</div>`;
  }

  // ---------- Segmented Button Helper ----------
  function segGroup(label, name, options, active) {
    return `<div class="v2-seg" role="group" aria-label="${esc(label)}">${
      options.map(([val, text]) =>
        `<button type="button" data-seg="${esc(name)}" data-val="${esc(val)}" aria-pressed="${val === active}">${esc(text)}</button>`
      ).join("")
    }</div>`;
  }

  function restoreFocus(root, focusSpec) {
    if (!focusSpec) return;
    const el = root.querySelector(focusSpec);
    if (el && typeof el.focus === "function") el.focus();
  }

  // =========================================================================
  // 3 Unified Chart Primitives
  // =========================================================================

  /**
   * Primitive 1: Diverging horizontal log-ratio bar centered at 1.000x
   */
  function renderDivergingRatio(ratio, maxLog = Math.log(4)) {
    if (ratio == null || !Number.isFinite(ratio) || ratio <= 0) {
      return `<span class="v2-ratio-num is-parity">—</span>`;
    }
    const cls = classify(ratio);
    const logVal = Math.log(ratio);
    const mag = Math.min(1, Math.abs(logVal) / maxLog) * 50;
    const barStyle = cls === "win"
      ? `right:50%;width:${Math.max(1.5, mag).toFixed(1)}%`
      : cls === "loss"
        ? `left:50%;width:${Math.max(1.5, mag).toFixed(1)}%`
        : `left:${(50 - Math.max(1.2, mag)).toFixed(1)}%;width:${Math.max(2.4, mag * 2).toFixed(1)}%`;
    return `<span class="v2-div-wrap">` +
      `<span class="v2-div" aria-hidden="true">` +
        `<span class="v2-div-fill is-${cls}" style="${barStyle}"></span>` +
      `</span>` +
      `<span class="v2-ratio-num is-${cls}">${ratio.toFixed(3)}×</span>` +
    `</span>`;
  }

  /**
   * Primitive 2: Paired horizontal bars supporting 2..5 series per row.
   * rows: [{ label, sub?, values: [{ key, value, text?, meta?, strong? }] }]
   * opts: { series: [{ key, label, color, strong? }], unit?, maxVal?, compact?, valueWidth? }
   */
  function renderPairedBars(rows, opts = {}) {
    const series = opts.series || [];
    const maxVal = opts.maxVal || Math.max(
      1e-6,
      ...rows.flatMap(r => r.values.map(v => (v && v.value != null && Number.isFinite(v.value)) ? v.value : 0))
    );
    const seriesMap = new Map(series.map(s => [s.key, s]));
    const valW = opts.valueWidth ? ` style="--v2-val-w:${opts.valueWidth}"` : "";

    const legendHtml = series.length ? `<div class="v2-bar-legend">${
      series.map(s =>
        `<span class="v2-bar-legend-item"><span class="v2-swatch" style="background:${s.color}"></span>${esc(s.label)}</span>`
      ).join("")
    }${opts.unit ? `<span class="v2-bar-legend-unit">${esc(opts.unit)}</span>` : ""}</div>` : "";

    const listHtml = rows.map(row => {
      const tracks = row.values.map(v => {
        const s = seriesMap.get(v.key) || { color: SERIES_COLORS.muted, label: v.key };
        const isNull = v.value == null || !Number.isFinite(v.value);
        const pct = isNull ? 0 : Math.min(100, Math.max(0.8, (v.value / maxVal) * 100));
        const valText = v.text != null ? v.text : (isNull ? "—" : fmtMs(v.value));
        const meta = v.meta ? ` <em>${esc(v.meta)}</em>` : "";
        return `<div class="v2-pbar-line" title="${esc(s.label)}: ${esc(valText)}${v.meta ? " " + esc(v.meta) : ""}">` +
          `<div class="v2-pbar-track"><div class="v2-pbar-fill${isNull ? " is-null" : ""}" style="${isNull ? "" : `width:${pct.toFixed(2)}%;background:${s.color}`}"></div></div>` +
          `<span class="v2-pbar-val${(v.strong || s.strong) ? " is-strong" : ""}">${esc(valText)}${meta}</span>` +
        `</div>`;
      }).join("");
      return `<div class="v2-pbar-row${opts.compact ? " is-compact" : ""}">` +
        `<div class="v2-pbar-label">${esc(row.label)}${row.sub ? `<small>${esc(row.sub)}</small>` : ""}</div>` +
        `<div class="v2-pbar-tracks"${valW}>${tracks}</div>` +
      `</div>`;
    }).join("");

    return `${legendHtml}<div class="v2-pbar-list">${listHtml}</div>`;
  }

  /**
   * Primitive 3: Responsive interactive SVG sweep chart with ResizeObserver,
   * pointer/select cursor inspection, optional reference line, and readout table.
   */
  const sweepObservers = new WeakMap();
  function renderSvgSweep(wrapEl, cfg) {
    // cfg: { xLabels, series: [{key,label,color,dash?,primary?,values:number[]}],
    //        yLabel, yFormat, yMax?, refLine?: {label, values}, activeIdx, onSelectIdx,
    //        columns: [{label, align?}], buildRow: (s, idx) => string[] }
    const svg = wrapEl.querySelector("svg.v2-sweep-svg");
    const tbody = wrapEl.querySelector("tbody.v2-sweep-tbody");
    const selectEl = wrapEl.querySelector("select.v2-sweep-select");
    if (!svg || !tbody) return;

    const xCount = cfg.xLabels.length;
    let activeIdx = Math.max(0, Math.min(xCount - 1, cfg.activeIdx ?? xCount - 1));

    const obsKey = wrapEl.closest("[data-v2-latency],[data-v2-cores],[data-v2-selectivity],[data-v2-iceberg]") || wrapEl;
    const prevObs = sweepObservers.get(obsKey);
    if (prevObs) prevObs.disconnect();

    function niceMax(raw) {
      if (!Number.isFinite(raw) || raw <= 0) return 1;
      const mag = Math.pow(10, Math.floor(Math.log10(raw)));
      const norm = raw / mag;
      if (norm <= 1) return mag;
      if (norm <= 2) return 2 * mag;
      if (norm <= 2.5) return 2.5 * mag;
      if (norm <= 5) return 5 * mag;
      return 10 * mag;
    }

    function drawTable() {
      if (selectEl) selectEl.value = String(activeIdx);
      tbody.innerHTML = cfg.series.map(s => {
        const cells = cfg.buildRow(s, activeIdx);
        const swatch = `<span class="v2-sweep-swatch-cell"><span class="v2-sweep-key${s.dash === "dashed" ? " is-dashed" : s.dash === "dotted" ? " is-dotted" : ""}" style="--series:${s.color}"></span>${esc(s.label)}</span>`;
        return `<tr class="${s.primary ? "is-primary" : ""}">` +
          `<th scope="row" class="v2-left">${swatch}</th>` +
          cells.map(c => `<td>${c}</td>`).join("") +
        `</tr>`;
      }).join("");
    }

    function drawPlot() {
      const width = Math.max(300, Math.round(svg.clientWidth || 680));
      const height = Math.max(210, Math.round(svg.clientHeight || 280));
      svg.setAttribute("viewBox", `0 0 ${width} ${height}`);
      const pad = { top: 22, right: 20, bottom: 40, left: 54 };
      const plotW = Math.max(120, width - pad.left - pad.right);
      const plotH = Math.max(100, height - pad.top - pad.bottom);

      const allVals = cfg.series.flatMap(s => s.values.filter(v => v != null && Number.isFinite(v)));
      if (cfg.refLine) allVals.push(...cfg.refLine.values.filter(v => v != null && Number.isFinite(v)));
      const yMax = cfg.yMax || niceMax(Math.max(...allVals, 1) * 1.08);
      const xPos = i => xCount <= 1 ? pad.left + plotW / 2 : pad.left + (i / (xCount - 1)) * plotW;
      const yPos = v => pad.top + plotH - (Math.max(0, v) / yMax) * plotH;

      const make = (tag, attrs = {}, text = null) => {
        const el = document.createElementNS(SVG_NS, tag);
        for (const [k, v] of Object.entries(attrs)) el.setAttribute(k, String(v));
        if (text != null) el.textContent = text;
        return el;
      };

      svg.replaceChildren();

      // Horizontal gridlines & ticks
      const ticks = 4;
      for (let t = 0; t <= ticks; t++) {
        const val = (yMax / ticks) * t;
        const y = yPos(val);
        svg.append(make("line", { class: "v2-sweep-grid", x1: pad.left, x2: width - pad.right, y1: y, y2: y }));
        svg.append(make("text", { x: pad.left - 8, y: y + 4, "text-anchor": "end" }, cfg.yFormat(val)));
      }

      // Y-axis title
      if (cfg.yLabel) {
        svg.append(make("text", { class: "v2-axis-title", x: pad.left, y: 12 }, cfg.yLabel));
      }

      // X-axis labels
      const thinLabels = plotW < 340 && xCount >= 7;
      cfg.xLabels.forEach((lbl, i) => {
        const x = xPos(i);
        svg.append(make("line", { class: "v2-sweep-grid", x1: x, x2: x, y1: pad.top + plotH, y2: pad.top + plotH + 5 }));
        if (!thinLabels || i === 0 || i === xCount - 1 || i % 2 === 0) {
          svg.append(make("text", { x, y: height - 12, "text-anchor": "middle" }, lbl));
        }
      });

      // Active cursor vertical guide
      const cx = xPos(activeIdx);
      svg.append(make("line", { class: "v2-sweep-cursor", x1: cx, x2: cx, y1: pad.top, y2: pad.top + plotH }));

      // Optional dashed reference line (e.g., linear speedup)
      if (cfg.refLine) {
        const pts = cfg.refLine.values.map((v, i) => `${xPos(i).toFixed(1)},${yPos(v).toFixed(1)}`).join(" ");
        svg.append(make("polyline", { class: "v2-sweep-ref", points: pts }));
      }

      // Series lines + dots
      for (const s of cfg.series) {
        const segs = [];
        let cur = [];
        s.values.forEach((v, i) => {
          if (v == null || !Number.isFinite(v)) {
            if (cur.length) { segs.push(cur); cur = []; }
          } else {
            cur.push([xPos(i), yPos(v), i]);
          }
        });
        if (cur.length) segs.push(cur);
        for (const seg of segs) {
          if (seg.length > 1) {
            const poly = make("polyline", {
              points: seg.map(([x, y]) => `${x.toFixed(1)},${y.toFixed(1)}`).join(" "),
              stroke: s.color,
            });
            if (s.dash === "dashed") poly.setAttribute("stroke-dasharray", "6 4");
            if (s.dash === "dotted") poly.setAttribute("stroke-dasharray", "2 4");
            if (s.primary) poly.setAttribute("stroke-width", "2.6");
            svg.append(poly);
          }
          for (const [x, y, i] of seg) {
            svg.append(make("circle", {
              cx: x.toFixed(1),
              cy: y.toFixed(1),
              r: i === activeIdx ? (s.primary ? 5.2 : 4.4) : 2.9,
              fill: s.color,
            }));
          }
        }
      }

      svg._pickIdx = clientX => {
        const rect = svg.getBoundingClientRect();
        if (!rect.width) return activeIdx;
        const x = ((clientX - rect.left) / rect.width) * width;
        let best = 0, bestD = Infinity;
        for (let i = 0; i < xCount; i++) {
          const d = Math.abs(xPos(i) - x);
          if (d < bestD) { bestD = d; best = i; }
        }
        return best;
      };
    }

    function setIdx(idx) {
      const clamped = Math.max(0, Math.min(xCount - 1, idx));
      if (clamped === activeIdx) return;
      activeIdx = clamped;
      drawPlot();
      drawTable();
      if (cfg.onSelectIdx) cfg.onSelectIdx(activeIdx);
    }

    svg.onpointerdown = e => { if (svg._pickIdx) setIdx(svg._pickIdx(e.clientX)); };
    svg.onpointermove = e => {
      if ((e.buttons || e.pointerType === "mouse") && svg._pickIdx) setIdx(svg._pickIdx(e.clientX));
    };
    if (selectEl) {
      selectEl.onchange = () => {
        setIdx(Number(selectEl.value));
      };
    }

    drawPlot();
    drawTable();

    if (typeof ResizeObserver === "function") {
      const ro = new ResizeObserver(() => drawPlot());
      ro.observe(svg);
      sweepObservers.set(obsKey, ro);
    }
  }

  // =========================================================================
  // =========================================================================
  function renderLatencySweep() {
    const root = document.querySelector("[data-v2-latency]");
    if (!root) return;
    const data = V2.storage.latency_sweep;
    const ds = getDataset(data.dataset_id);
    const state = { query: data.queries[0], idx: data.ttfb_ms.length - 1 };

    const engines = [
      { key: "scandal-df-vx", label: "Scandal Vortex", color: SERIES_COLORS.accent, primary: true, fmtBytes: ds.vortex_bytes, base: "vortex-datafusion" },
      { key: "vortex-datafusion", label: "Vortex v1", color: SERIES_COLORS.accentPair, dash: "dotted", fmtBytes: ds.vortex_bytes, base: null },
      { key: "scandal-df-pq", label: "Scandal Parquet", color: SERIES_COLORS.teal, primary: true, fmtBytes: ds.parquet_bytes, base: "df-parquet" },
      { key: "df-parquet", label: "df-parquet", color: SERIES_COLORS.muted, dash: "dashed", fmtBytes: ds.parquet_bytes, base: null },
    ];

    function draw(focusSel = null) {
      const qData = data.series[state.query];
      const xLabels = data.ttfb_ms.map(t => `${t} ms`);
      const series = engines.map(e => ({
        ...e,
        values: qData[e.key].map(p => p.warm_ms),
        points: qData[e.key],
      }));

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">
          ${segGroup("Query", "query", data.queries.map(q => [q, q]), state.query)}
        </div>
        <span class="v2-card-sub">Simulated TTFB sweep · 100 MiB/s · <a href="${esc(data.source)}">Raw log</a></span>
      </div>
      ${renderFootprint(data.dataset_id)}
      <div class="v2-sweep-wrap">
        <svg class="v2-sweep-svg" role="img" aria-label="Elapsed time across object storage TTFB"></svg>
        <div class="scroll"><table class="v2-sweep-table">
          <thead><tr>
            <th scope="col"><select class="v2-select v2-sweep-select" aria-label="Inspect TTFB latency">${
              data.ttfb_ms.map((t, i) => `<option value="${i}"${i === state.idx ? " selected" : ""}>TTFB ${t} ms</option>`).join("")
            }</select></th>
            <th scope="col">Elapsed ms</th>
            <th scope="col">First-run first-batch</th>
            <th scope="col">GETs</th>
            <th scope="col">Bytes (% SF1)</th>
            <th scope="col">vs. Baseline</th>
          </tr></thead>
          <tbody class="v2-sweep-tbody"></tbody>
        </table></div>
      </div>
      <p class="v2-tbl-note"><code>First-run first-batch</code> is captured on the initial run; <code>Elapsed ms</code> is the warm median.</p>`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state.query = btn.dataset.val;
          draw(`button[data-seg="query"][data-val="${state.query}"]`);
        });
      }

      renderSvgSweep(root.querySelector(".v2-sweep-wrap"), {
        xLabels,
        series,
        yLabel: "Warm elapsed (ms)",
        yFormat: v => fmtMs(v),
        activeIdx: state.idx,
        onSelectIdx: idx => { state.idx = idx; },
        buildRow: (s, idx) => {
          const p = s.points[idx];
          const bytesStr = p.bytes > 0 ? `${fmtBytes(p.bytes)} (${fmtPctOf(p.bytes, s.fmtBytes)})` : "Local NVMe";
          let vs = "—";
          if (s.base) {
            const bp = qData[s.base][idx];
            vs = `<span class="${p.warm_ms < bp.warm_ms ? "v2-win" : p.warm_ms > bp.warm_ms ? "v2-loss" : "v2-muted"}">${fmtSpeed(bp.warm_ms, p.warm_ms)}</span>`;
          }
          return [
            fmtMs(p.warm_ms),
            fmtMs(p.first_ms),
            p.gets > 0 ? fmtInt(p.gets) : "—",
            bytesStr,
            vs,
          ];
        },
      });
      restoreFocus(root, focusSel);
    }
    draw();
  }

  function renderColdNvme() {
    const root = document.querySelector("[data-v2-cold]");
    if (!root) return;
    const data = V2.storage.cold_nvme;
    const ds = getDataset(data.dataset_id);
    const state = { query: data.queries[0] };
    const series = [
      { key: "warm", label: "Warm page cache", color: SERIES_COLORS.muted },
      { key: "cold", label: "Cold NVMe (evicted)", color: SERIES_COLORS.accent, strong: true },
    ];
    const engineLabel = {
      "df-parquet": "df-parquet",
      "scandal-df-pq+opt": "Scandal Parquet (+opt)",
      "vortex-datafusion": "Vortex v1",
      "scandal-df-vx+opt": "Scandal Vortex (+opt)",
    };

    function draw(focusSel = null) {
      const rows = data.rows.filter(r => r.query === state.query);
      const barRows = rows.map(r => ({
        label: engineLabel[r.engine] || r.engine,
        sub: `${fmtBytes(r.cold_disk_bytes)} read`,
        values: [
          { key: "warm", value: r.warm_ms, text: `${fmtMs(r.warm_ms)} ms` },
          { key: "cold", value: r.cold_ms, text: `${fmtMs(r.cold_ms)} ms` },
        ],
      }));
      const tblRows = rows.map(r => {
        const isVx = r.engine.includes("vx") || r.engine.includes("vortex");
        const denom = isVx ? ds.vortex_bytes : ds.parquet_bytes;
        return `<tr>
          <th scope="row" class="v2-left">${esc(engineLabel[r.engine] || r.engine)}</th>
          <td>${fmtMs(r.warm_ms)}</td>
          <td>${fmtMs(r.cold_ms)}</td>
          <td>${(r.cold_ms / r.warm_ms).toFixed(2)}×</td>
          <td>${fmtBytes(r.cold_disk_bytes)} <span class="v2-muted">(${fmtPctOf(r.cold_disk_bytes, denom)})</span></td>
        </tr>`;
      }).join("");

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">${segGroup("Query", "query", data.queries.map(q => [q, q]), state.query)}</div>
        <span class="v2-card-sub"><code>/proc/self/io</code> read bytes · <a href="${esc(data.source)}">Raw log</a></span>
      </div>
      ${renderFootprint(data.dataset_id)}
      <div class="v2-block">${renderPairedBars(barRows, { series, unit: "Elapsed ms (lower is better)", valueWidth: "5.4rem" })}</div>
      <div class="scroll v2-block"><table>
        <thead><tr><th scope="col">Reader</th><th scope="col">Warm ms</th><th scope="col">Cold ms</th><th scope="col">Cold / Warm</th><th scope="col">Disk read (% SF10)</th></tr></thead>
        <tbody>${tblRows}</tbody>
      </table></div>`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state.query = btn.dataset.val;
          draw(`button[data-seg="query"][data-val="${state.query}"]`);
        });
      }
      restoreFocus(root, focusSel);
    }
    draw();
  }

  function renderDuckS3FiveWay() {
    const root = document.querySelector("[data-v2-duck-s3]");
    if (!root) return;
    const data = V2.storage.duckdb_s3_5way;
    const series = [
      { key: "duckdb_db", label: ".duckdb native", color: SERIES_COLORS.muted },
      { key: "duckdb_pq", label: ".parquet native", color: SERIES_COLORS.warm },
      { key: "scandal_db", label: "Scandal .duckdb", color: SERIES_COLORS.purple },
      { key: "scandal_pq", label: "Scandal .parquet", color: SERIES_COLORS.teal },
      { key: "scandal_vx", label: "Scandal .vortex", color: SERIES_COLORS.accent, strong: true },
    ];
    const barRows = data.queries.map(q => ({
      label: q.name,
      values: series.map(s => ({
        key: s.key,
        value: q[s.key].ms,
        text: `${fmtMs(q[s.key].ms)} ms`,
        meta: `(${q[s.key].gets}G)`,
      })),
    }));
    const t = data.totals;
    root.innerHTML = `<div class="v2-summary-bar">
      <span>Total (5 queries): Scandal Vortex <strong>${fmtMs(t.scandal_vx.ms)} ms (${t.scandal_vx.gets}G)</strong> vs <code>.duckdb</code> <strong>${fmtMs(t.duckdb_db.ms)} ms (${t.duckdb_db.gets}G)</strong> · <code>.parquet</code> <strong>${fmtMs(t.duckdb_pq.ms)} ms (${t.duckdb_pq.gets}G)</strong></span>
      <span class="v2-card-sub"><a href="${esc(data.source)}">Raw log</a></span>
    </div>
    ${renderPairedBars(barRows, { series, unit: "ms (GETs) · cold data / warm catalog", valueWidth: "7.3rem" })}
    <p class="v2-tbl-note">Fair cold-data / warm-catalog isolation on simulated 30 ms object storage (100 MiB/s) across TPC-H SF1.</p>`;
  }

  function renderCoreScaling() {
    const root = document.querySelector("[data-v2-cores]");
    if (!root) return;
    const data = V2.scaling.pinned_cores;
    const state = {
      host: "duck",
      format: "vx",
      query: "SF10",
      metric: "time",
      coreIdx: data.cores.length - 1,
    };
    const QUERY_NAMES = {
      SF10: "SF10 · H-Q1 + Q6 + Q12",
      "H-Q1": "H-Q1 · Grouped aggregate",
      "H-Q6": "H-Q6 · Filtered sum",
      "H-Q12": "H-Q12 · Join",
      "CB-Q2": "CB-Q2 · Sum, count & avg",
      "CB-SUM": "CB-SUM · Sum",
      "CB-AVG": "CB-AVG · Average",
      "CB-Q23": "CB-Q23 · String group",
    };

    function draw(focusSel = null) {
      const panelKey = `${state.host}-${state.format}`;
      const panel = data.panels[panelKey];
      const available = Object.keys(panel);
      if (!available.includes(state.query)) state.query = available.includes("SF10") ? "SF10" : available[0];
      const qObj = panel[state.query];
      const cores = qObj.cores;
      state.coreIdx = Math.min(state.coreIdx, cores.length - 1);

      const isSpeed = state.metric === "speed";
      const scanVals = isSpeed ? qObj.scandal.map(v => qObj.scandal[0] / v) : qObj.scandal;
      const baseVals = isSpeed ? qObj.native.map(v => qObj.native[0] / v) : qObj.native;

      const series = [
        { key: "scan", label: "Scandal", color: SERIES_COLORS.accent, primary: true, values: scanVals, raw: qObj.scandal },
        { key: "native", label: `${HOST_LABELS[state.host]} ${FMT_LABELS[state.format]}`, color: SERIES_COLORS.muted, dash: "dotted", values: baseVals, raw: qObj.native },
      ];

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">
          ${segGroup("Host", "host", [["duck", "DuckDB 2.0"], ["df", "DataFusion 56"]], state.host)}
          ${segGroup("Format", "format", [["vx", "Vortex"], ["pq", "Parquet"]], state.format)}
          <select data-ctl="query" aria-label="Workload">${
            available.map(q => `<option value="${esc(q)}"${q === state.query ? " selected" : ""}>${esc(QUERY_NAMES[q] || q)}</option>`).join("")
          }</select>
        </div>
        <div class="v2-toolbar-group">
          ${segGroup("Metric", "metric", [["speed", "Speedup"], ["time", "Elapsed ms"]], state.metric)}
        </div>
      </div>
      <div class="v2-sweep-wrap">
        <svg class="v2-sweep-svg" role="img" aria-label="Pinned physical core scaling chart"></svg>
        <div class="scroll"><table class="v2-sweep-table">
          <thead><tr>
            <th scope="col"><select class="v2-select v2-sweep-select" aria-label="Inspect physical core count">${
              cores.map((c, i) => `<option value="${i}"${i === state.coreIdx ? " selected" : ""}>${c} ${c === 1 ? "core" : "cores"}</option>`).join("")
            }</select></th>
            <th scope="col">Elapsed ms</th>
            <th scope="col">Speedup</th>
            <th scope="col">vs. Baseline</th>
          </tr></thead>
          <tbody class="v2-sweep-tbody"></tbody>
        </table></div>
      </div>
      <p class="v2-tbl-note">In speedup mode, the dashed diagonal marks linear scaling. Runs above 8 cores span two NUMA nodes. Sources: <a href="${esc(data.sources.duck)}">DuckDB CSV</a> · <a href="${esc(data.sources.df)}">DataFusion CSV</a>.</p>`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state[btn.dataset.seg] = btn.dataset.val;
          draw(`button[data-seg="${btn.dataset.seg}"][data-val="${btn.dataset.val}"]`);
        });
      }
      const qSel = root.querySelector('select[data-ctl="query"]');
      if (qSel) qSel.addEventListener("change", () => { state.query = qSel.value; draw('select[data-ctl="query"]'); });

      renderSvgSweep(root.querySelector(".v2-sweep-wrap"), {
        xLabels: cores.map(c => `${c}c`),
        series,
        yLabel: isSpeed ? "Speedup vs. 1 core (×)" : "Elapsed (ms)",
        yFormat: v => isSpeed ? `${v.toFixed(0)}×` : fmtMs(v),
        refLine: isSpeed ? { label: "Linear", values: cores } : null,
        activeIdx: state.coreIdx,
        onSelectIdx: idx => { state.coreIdx = idx; },
        buildRow: (s, idx) => {
          const msVal = s.raw[idx];
          const spd = s.raw[0] / msVal;
          let vs = "—";
          if (s.key === "scan") {
            const c = classify(msVal / qObj.native[idx]);
            vs = `<span class="${c === "win" ? "v2-win" : c === "loss" ? "v2-loss" : "v2-muted"}">${fmtSpeed(qObj.native[idx], msVal)}</span>`;
          }
          return [fmtMs(msVal), `${spd.toFixed(2)}×`, vs];
        },
      });
      restoreFocus(root, focusSel);
    }


    draw();
  }

  function renderLayoutRg() {
    const root = document.querySelector("[data-v2-rg]");
    if (!root) return;
    const data = V2.scaling.layout_rg;
    const state = { host: "duck", format: "pq" };

    function draw(focusSel = null) {
      const idx = state.format === "pq" ? 0 : 2;
      const rows = data.queries.map(q => {
        const a122 = data.rg122k[state.host][q];
        const a1m = data.rg1m[state.host][q];
        const r122 = a122[idx + 1] / a122[idx];
        const r1m = a1m[idx + 1] / a1m[idx];
        return { q, b122: a122[idx], s122: a122[idx + 1], r122, b1m: a1m[idx], s1m: a1m[idx + 1], r1m };
      });
      const gm122 = geomean(rows.map(r => r.r122));
      const gm1m = geomean(rows.map(r => r.r1m));
      const h13 = rows.find(r => r.q === "H-Q13");

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">
          ${segGroup("Host", "host", [["duck", "DuckDB 2.0"], ["df", "DataFusion 56"]], state.host)}
          ${segGroup("Format", "format", [["pq", "Parquet"], ["vx", "Vortex"]], state.format)}
        </div>
        <span class="v2-card-sub"><a href="${esc(data.sources[state.host])}">Raw ${esc(HOST_LABELS[state.host])} log</a></span>
      </div>
      ${renderFootprint(data.dataset_id)}
      <div class="v2-summary-bar">
        <span>Geomean ratio: 122K RG <strong>${gm122.toFixed(3)}×</strong> → 1M RG <strong>${gm1m.toFixed(3)}×</strong></span>
        ${h13 ? `<span class="v2-badge is-${classify(h13.r1m)}">H-Q13 at 1M RG: ${fmtX(h13.b1m, h13.s1m)} (${fmtMs(h13.s1m)} vs ${fmtMs(h13.b1m)} ms)</span>` : ""}
      </div>
      <div class="scroll"><table>
        <thead><tr>
          <th scope="col">Query</th>
          <th scope="col">122K RG (Base / Scan)</th>
          <th scope="col">122K ratio</th>
          <th scope="col">1M RG (Base / Scan)</th>
          <th scope="col">1M ratio</th>
        </tr></thead>
        <tbody>${rows.map(r => {
          const c122 = classify(r.r122);
          const c1m = classify(r.r1m);
          return `<tr>
          <th scope="row" class="v2-mono-left">${esc(r.q)}</th>
          <td>${fmtMs(r.b122)} / <span class="${c122 === "win" ? "v2-win" : c122 === "loss" ? "v2-loss" : ""}">${fmtMs(r.s122)}</span></td>
          <td>${renderDivergingRatio(r.r122, Math.log(6.5))}</td>
          <td>${fmtMs(r.b1m)} / <span class="${c1m === "win" ? "v2-win" : c1m === "loss" ? "v2-loss" : ""}">${fmtMs(r.s1m)}</span></td>
          <td>${renderDivergingRatio(r.r1m, Math.log(6.5))}</td>
        </tr>`;
        }).join("")}</tbody>
      </table></div>`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state[btn.dataset.seg] = btn.dataset.val;
          draw(`button[data-seg="${btn.dataset.seg}"][data-val="${btn.dataset.val}"]`);
        });
      }
      restoreFocus(root, focusSel);
    }


    draw();
  }

  function renderWideSchema() {
    const root = document.querySelector("[data-v2-wide]");
    if (!root) return;
    const data = V2.scaling.wide_schema;
    const series = [
      { key: "parquet-rs", label: "parquet-rs", color: SERIES_COLORS.muted },
      { key: "scandal-pq", label: "Scandal Parquet", color: SERIES_COLORS.teal, strong: true },
      { key: "vortex-v1", label: "vortex-v1", color: SERIES_COLORS.warm },
      { key: "vortex-v2", label: "vortex-v2", color: SERIES_COLORS.accentPair },
      { key: "scandal-vortex", label: "Scandal Vortex", color: SERIES_COLORS.accent, strong: true },
    ];
    const pick = (query, store) => series
      .map(s => {
        const hit = data.rows.find(r => r.query === query && r.store === store && r.engine === s.key);
        if (!hit) return null;
        const meta = store === "s3_30ms" ? `(${hit.gets}G, ${fmtBytes(hit.bytes)})` : `(${(hit.rows_per_s / 1e6).toFixed(2)}M r/s)`;
        return { key: s.key, value: hit.wall_ms, text: `${fmtMs(hit.wall_ms)} ms`, meta };
      })
      .filter(Boolean);

    root.innerHTML = `${renderFootprint(data.dataset_id, "K=5 columns projected")}
      <div class="v2-two-col">
        <div>
          <h4 class="v2-subhead">Local NVMe (1K → 10K columns)</h4>
          ${renderPairedBars([
            { label: "1,000 cols", values: pick("wide_1k", "nvme") },
            { label: "10,000 cols", values: pick("wide_10k", "nvme") },
          ], { series, compact: true, valueWidth: "8.2rem" })}
        </div>
        <div>
          <h4 class="v2-subhead">Simulated 30 ms S3 (10K columns)</h4>
          ${renderPairedBars([
            { label: "10,000 cols", values: pick("wide_10k", "s3_30ms") },
          ], { series, compact: true, valueWidth: "8.9rem" })}
        </div>
      </div>
      <p class="v2-tbl-note">Source: <a href="${esc(data.source)}">Wide schema log</a>.</p>`;
  }

  function renderMemoryBudget() {
    const root = document.querySelector("[data-v2-memory]");
    if (!root) return;
    const data = V2.scaling.memory_budget;
    const series = [
      { key: "df-parquet", label: "df-parquet", color: SERIES_COLORS.muted },
      { key: "vortex-datafusion", label: "Vortex v1", color: SERIES_COLORS.warm },
      { key: "scandal-pq(64M)", label: "Scandal PQ (64M)", color: SERIES_COLORS.teal },
      { key: "scandal-pq(128M)", label: "Scandal PQ (128M)", color: SERIES_COLORS.green },
      { key: "scandal-vx(64M)", label: "Scandal VX (64M)", color: SERIES_COLORS.accentPair },
      { key: "scandal-vx(128M)", label: "Scandal VX (128M)", color: SERIES_COLORS.accent, strong: true },
    ];
    const barCards = ["H-Q1", "H-Q6"].map(q => {
      const rows = data.suite2.filter(r => r.query === q);
      return `<div class="v2-card">
        <div class="v2-card-head">
          <span class="v2-card-title">${esc(q)} · 60M lineitem rows</span>
          <span class="v2-card-sub">Elapsed ms &amp; Peak RSS (separate scales)</span>
        </div>
        <div class="v2-two-col">
          <div>
            <h4 class="v2-subhead">Wall time (ms)</h4>
            ${renderPairedBars(rows.map(r => ({
              label: series.find(s => s.key === r.engine)?.label || r.engine,
              values: [{ key: r.engine, value: r.med_ms, text: `${fmtMs(r.med_ms)} ms`, meta: `(+${r.delta_rss_mib.toFixed(1)}M)` }],
            })), { series: [], compact: true, valueWidth: "7.8rem" })}
          </div>
          <div>
            <h4 class="v2-subhead">Peak RSS (MiB)</h4>
            ${renderPairedBars(rows.map(r => ({
              label: series.find(s => s.key === r.engine)?.label || r.engine,
              values: [{ key: r.engine, value: r.pk_rss_mib, text: fmtMib(r.pk_rss_mib), meta: `(pool ${r.pool_mib.toFixed(0)}M)` }],
            })), { series: [], compact: true, valueWidth: "8.2rem" })}
          </div>
        </div>
      </div>`;
    }).join("");

    root.innerHTML = `${renderFootprint(data.dataset_id)}
      <div class="v2-card-grid is-single">${barCards}</div>
      <h4 class="v2-subhead" style="margin-top:1.15rem">Shared FairSpillPool stress (H-Q1)</h4>
      <div class="scroll"><table>
        <thead><tr><th scope="col">Pool cap</th><th scope="col">Engine</th><th scope="col">Elapsed ms</th><th scope="col">Peak RSS</th><th scope="col">Pool peak</th><th scope="col">Leak check</th></tr></thead>
        <tbody>${data.suite3.map(r => `<tr>
          <td class="v2-mono-left">${r.spill_pool_mib} MiB</td>
          <th scope="row" class="v2-left">${esc(r.engine)}</th>
          <td>${fmtMs(r.med_ms)}</td>
          <td>${fmtMib(r.pk_rss_mib)}</td>
          <td>${fmtMib(r.pool_pk_mib)}</td>
          <td><span class="v2-badge is-ok">${esc(r.status)}</span></td>
        </tr>`).join("")}</tbody>
      </table></div>
      <p class="v2-tbl-note">Source: <a href="${esc(data.source)}">Bounded memory log</a>.</p>`;
  }

  // =========================================================================
  // Pillar 4: Beyond Flat Scans (#primitives)
  // =========================================================================
  function renderSelectivitySweep() {
    const root = document.querySelector("[data-v2-selectivity]");
    if (!root) return;
    const data = V2.primitives.selectivity_sweep;
    const ds = getDataset(data.dataset_id);
    const state = { store: "s3_30ms", idx: 2 };
    const readers = [
      { key: "scandal-vx-adaptive", label: "Scandal VX (adaptive)", color: SERIES_COLORS.accent, primary: true, fileBytes: ds.vortex_bytes },
      { key: "scandal-vx-eager", label: "Scandal VX (eager)", color: SERIES_COLORS.accentPair, dash: "dashed", fileBytes: ds.vortex_bytes },
      { key: "scandal-vx-late", label: "Scandal VX (late)", color: SERIES_COLORS.purple, dash: "dotted", fileBytes: ds.vortex_bytes },
      { key: "scandal-pq", label: "Scandal PQ", color: SERIES_COLORS.teal, primary: true, fileBytes: ds.parquet_bytes },
      { key: "parquet-rs", label: "parquet-rs", color: SERIES_COLORS.muted, dash: "dashed", fileBytes: ds.parquet_bytes },
    ];

    function draw(focusSel = null) {
      const sData = data.stores[state.store];
      const xLabels = data.selectivities.map(v => `${v}%`);
      const series = readers.map(r => ({
        ...r,
        values: sData[r.key].map(p => p.ms),
        points: sData[r.key],
      }));

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">${segGroup("Store", "store", [["s3_30ms", "Simulated 30 ms S3"], ["nvme", "Local NVMe"]], state.store)}</div>
        <span class="v2-card-sub">Evenly spaced selectivity ticks · <a href="${esc(data.source)}">Raw log</a></span>
      </div>
      ${renderFootprint(data.dataset_id)}
      <div class="v2-sweep-wrap">
        <svg class="v2-sweep-svg" role="img" aria-label="Late materialization selectivity crossover chart"></svg>
        <div class="scroll"><table class="v2-sweep-table">
          <thead><tr>
            <th scope="col"><select class="v2-select v2-sweep-select" aria-label="Inspect selectivity">${
              xLabels.map((l, i) => `<option value="${i}"${i === state.idx ? " selected" : ""}>Selectivity ${l}</option>`).join("")
            }</select></th>
            <th scope="col">Elapsed ms</th>
            <th scope="col">GETs</th>
            <th scope="col">Bytes (% of file)</th>
            <th scope="col">Rows</th>
          </tr></thead>
          <tbody class="v2-sweep-tbody"></tbody>
        </table></div>
      </div>`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state.store = btn.dataset.val;
          draw(`button[data-seg="store"][data-val="${state.store}"]`);
        });
      }

      renderSvgSweep(root.querySelector(".v2-sweep-wrap"), {
        xLabels,
        series,
        yLabel: "Elapsed (ms)",
        yFormat: v => fmtMs(v),
        activeIdx: state.idx,
        onSelectIdx: idx => { state.idx = idx; },
        buildRow: (s, idx) => {
          const p = s.points[idx];
          const bytesStr = p.bytes > 0 ? `${fmtBytes(p.bytes)} (${fmtPctOf(p.bytes, s.fileBytes)})` : "—";
          return [fmtMs(p.ms), p.gets > 0 ? fmtInt(p.gets) : "—", bytesStr, fmtInt(p.rows)];
        },
      });
      restoreFocus(root, focusSel);
    }
    draw();
  }

  function renderHippodrome() {
    const root = document.querySelector("[data-v2-hippodrome]");
    if (!root) return;
    const data = V2.primitives.hippodrome;
    const state = { store: "s3_30ms", format: "vx" };
    const families = [
      ["count", "Counts (HIP-C1–C3)"],
      ["groupby", "Group-bys (HIP-G1–G3)"],
      ["fetch", "Selective Log Fetches (HIP-F1–F3)"],
    ];
    const allSeries = {
      df_pq: { key: "df_pq", label: "df-parquet", color: SERIES_COLORS.muted },
      sc_pq: { key: "sc_pq", label: "Scandal Parquet", color: SERIES_COLORS.teal, strong: true },
      vx_v1: { key: "vx_v1", label: "Vortex v1", color: SERIES_COLORS.accentPair },
      sc_vx: { key: "sc_vx", label: "Scandal Vortex", color: SERIES_COLORS.accent, strong: true },
    };

    function draw(focusSel = null) {
      const items = data.stores[state.store];
      const activeKeys = state.format === "vx" ? ["vx_v1", "sc_vx"]
        : state.format === "pq" ? ["df_pq", "sc_pq"]
          : ["df_pq", "sc_pq", "vx_v1", "sc_vx"];
      const series = activeKeys.map(k => allSeries[k]);
      const baseKey = state.format === "pq" ? "df_pq" : "vx_v1";
      const scanKey = state.format === "pq" ? "sc_pq" : "sc_vx";
      const gm = state.format === "all" ? null : geomean(items.map(r => r[scanKey].ms / r[baseKey].ms));

      const sections = families.map(([fid, fname]) => {
        const fItems = items.filter(r => r.family === fid);
        const barRows = fItems.map(r => ({
          label: r.query,
          sub: `${fmtInt(r.sc_vx.rows)} ${r.sc_vx.rows === 1 ? "row" : "rows"}`,
          values: activeKeys.map(k => {
            const p = r[k];
            const meta = state.store === "s3_30ms" ? `(${p.gets}G, ${fmtBytes(p.bytes)})` : "";
            return { key: k, value: p.ms, text: `${fmtMs(p.ms)} ms`, meta };
          }),
        }));
        return `<div class="v2-block">
          <h4 class="v2-subhead">${esc(fname)}</h4>
          ${renderPairedBars(barRows, { series, compact: true, valueWidth: state.store === "s3_30ms" ? "9.2rem" : "5rem" })}
        </div>`;
      }).join("");

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">
          ${segGroup("Store", "store", [["s3_30ms", "Cold 30 ms S3"], ["nvme", "Local NVMe"]], state.store)}
          ${segGroup("Format", "format", [["vx", "Vortex"], ["pq", "Parquet"], ["all", "All 4"]], state.format)}
        </div>
        <span class="v2-card-sub"><a href="${esc(data.source)}">Raw log</a></span>
      </div>
      ${renderFootprint(data.dataset_id)}
      ${gm ? `<div class="v2-summary-bar"><span>${esc(state.format === "vx" ? "Vortex" : "Parquet")} geomean: <strong>${gm.toFixed(3)}×</strong></span></div>` : ""}
      ${sections}`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state[btn.dataset.seg] = btn.dataset.val;
          draw(`button[data-seg="${btn.dataset.seg}"][data-val="${btn.dataset.val}"]`);
        });
      }
      restoreFocus(root, focusSel);
    }


    draw();
  }

  function renderPushdowns() {
    const root = document.querySelector("[data-v2-pushdowns]");
    if (!root) return;
    const data = V2.primitives.pushdowns;
    const state = { store: "s3_30ms" };
    const series = [
      { key: "df", label: "df-parquet", color: SERIES_COLORS.muted },
      { key: "pq_def", label: "Scandal Parquet (control)", color: SERIES_COLORS.accentPair },
      { key: "pq_opt", label: "Scandal Parquet + rules", color: SERIES_COLORS.teal, strong: true },
      { key: "vx_def", label: "Scandal Vortex (control)", color: SERIES_COLORS.warm },
      { key: "vx_opt", label: "Scandal Vortex + rules", color: SERIES_COLORS.accent, strong: true },
    ];

    function draw(focusSel = null) {
      const isS3 = state.store === "s3_30ms";
      const rows = data[state.store];
      const barRows = rows.map(r => {
        if (isS3) {
          return {
            label: r.query,
            sub: r.rule,
            values: [
              { key: "df", value: r.df_pq.ms, text: `${fmtMs(r.df_pq.ms)} ms`, meta: `(${r.df_pq.gets}G/${r.df_pq.mib}M)` },
              { key: "pq_def", value: r.sc_pq_def.ms, text: `${fmtMs(r.sc_pq_def.ms)} ms`, meta: `(${r.sc_pq_def.gets}G/${r.sc_pq_def.mib}M)` },
              { key: "pq_opt", value: r.sc_pq_opt.ms, text: `${fmtMs(r.sc_pq_opt.ms)} ms`, meta: `(${r.sc_pq_opt.gets}G/${r.sc_pq_opt.mib}M)` },
              { key: "vx_def", value: r.sc_vx_def.ms, text: `${fmtMs(r.sc_vx_def.ms)} ms`, meta: `(${r.sc_vx_def.gets}G/${r.sc_vx_def.mib}M)` },
              { key: "vx_opt", value: r.sc_vx_opt.ms, text: `${fmtMs(r.sc_vx_opt.ms)} ms`, meta: `(${r.sc_vx_opt.gets}G/${r.sc_vx_opt.mib}M)` },
            ],
          };
        }
        return {
          label: r.query,
          sub: r.rule,
          values: [
            { key: "df", value: r.df_pq_ms, text: `${fmtMs(r.df_pq_ms)} ms` },
            { key: "pq_def", value: r.sc_pq_def_ms, text: `${fmtMs(r.sc_pq_def_ms)} ms` },
            { key: "pq_opt", value: r.sc_pq_opt_ms, text: `${fmtMs(r.sc_pq_opt_ms)} ms` },
            { key: "vx_def", value: r.sc_vx_def_ms, text: `${fmtMs(r.sc_vx_def_ms)} ms` },
            { key: "vx_opt", value: r.sc_vx_opt_ms, text: `${fmtMs(r.sc_vx_opt_ms)} ms` },
          ],
        };
      });

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">${segGroup("Store", "store", [["s3_30ms", "30 ms S3"], ["nvme", "Local NVMe"]], state.store)}</div>
        <span class="v2-card-sub"><a href="${esc(data.source)}">Raw log</a></span>
      </div>
      <div class="v2-block">${renderPairedBars(barRows, { series, valueWidth: isS3 ? "9.5rem" : "5.2rem" })}</div>`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state.store = btn.dataset.val;
          draw(`button[data-seg="store"][data-val="${state.store}"]`);
        });
      }
      restoreFocus(root, focusSel);
    }
    draw();
  }

  function renderNested() {
    const root = document.querySelector("[data-v2-nested]");
    if (!root) return;
    const data = V2.primitives.nested_s3;
    const series = [
      { key: "parquet-rs", label: "parquet-rs", color: SERIES_COLORS.muted },
      { key: "scandal-pq (shredded)", label: "Scandal PQ (shredded)", color: SERIES_COLORS.teal, strong: true },
      { key: "scandal-vx (always-late)", label: "Scandal VX (always-late)", color: SERIES_COLORS.accentPair },
      { key: "scandal-vx (adaptive)", label: "Scandal VX (adaptive)", color: SERIES_COLORS.accent, strong: true },
    ];
    const barRows = data.workloads.map(w => ({
      label: w.name,
      sub: `${fmtInt(w.rows)} rows`,
      values: series.map(s => {
        const p = w.engines[s.key];
        return { key: s.key, value: p.ms, text: `${fmtMs(p.ms)} ms`, meta: `(${p.gets}G/${p.mib.toFixed(2)}M)` };
      }),
    }));
    root.innerHTML = `${renderPairedBars(barRows, { series, unit: "30 ms S3 · ms (GETs/MiB)", valueWidth: "8.8rem" })}
      <p class="v2-tbl-note">Source: <a href="${esc(data.source)}">Nested S3 log</a>.</p>`;
  }

  function renderLsm() {
    const root = document.querySelector("[data-v2-lsm]");
    const mergeEl = document.querySelector("[data-v2-merge-pages]");
    const data = V2.primitives.lsm_compaction;

    if (root) {
      const state = { mode: "vortex" };
      function draw(focusSel = null) {
        let html = "";
        if (state.mode === "vortex") {
          const series = [
            { key: "base", label: "Full decode & recompress", color: SERIES_COLORS.muted },
            { key: "pt", label: "Zero-recompression passthrough", color: SERIES_COLORS.accent, strong: true },
          ];
          const barRows = data.vortex_4way.map(r => ({
            label: `${r.policy} · ${r.disjoint_pct}% disjoint`,
            sub: `${r.pt_zones} pt zones · ${r.out_mib} MiB out`,
            values: [
              { key: "base", value: r.baseline_ms, text: `${fmtMs(r.baseline_ms)} ms` },
              { key: "pt", value: r.passthrough_ms, text: `${fmtMs(r.passthrough_ms)} ms`, meta: `(${fmtSpeed(r.baseline_ms, r.passthrough_ms)})` },
            ],
          }));
          html = renderPairedBars(barRows, { series, unit: "ms (lower is better)", valueWidth: "9.8rem" });
        } else {
          const rows = data.df_parquet[state.mode];
          const series = [
            { key: "df", label: "DataFusion 56 + Parquet(Zstd3)", color: SERIES_COLORS.muted },
            { key: "sc", label: "Scandal + Vortex passthrough", color: SERIES_COLORS.accent, strong: true },
          ];
          const barRows = [];
          for (const policy of ["KeepAll", "LWW"]) {
            for (const pct of [20, 50, 80]) {
              const df = rows.find(r => r.policy === policy && r.disjoint_pct === pct && r.compactor.startsWith("DataFusion"));
              const sc = rows.find(r => r.policy === policy && r.disjoint_pct === pct && r.compactor.startsWith("Scandal"));
              if (!df || !sc) continue;
              barRows.push({
                label: `${policy} · ${pct}% disjoint`,
                sub: `${sc.pt_zones} pt zones · ${sc.in_mib_s} vs ${df.in_mib_s} MiB/s`,
                values: [
                  { key: "df", value: df.wall_ms, text: `${fmtMs(df.wall_ms)} ms`, meta: `(${df.out_mib}M)` },
                  { key: "sc", value: sc.wall_ms, text: `${fmtMs(sc.wall_ms)} ms`, meta: `(${fmtSpeed(df.wall_ms, sc.wall_ms)})` },
                ],
              });
            }
          }
          html = renderPairedBars(barRows, { series, unit: "ms (lower is better)", valueWidth: "10.2rem" });
        }

        root.innerHTML = `<div class="v2-toolbar">
          <div class="v2-toolbar-group">${segGroup("LSM comparison", "mode", [
            ["vortex", "Vortex 4-Way Passthrough"],
            ["single_key", "vs. DF56+Parquet (Single-Key)"],
            ["composite_key", "Composite Key"],
          ], state.mode)}</div>
          <span class="v2-card-sub"><a href="${esc(state.mode === "vortex" ? data.sources.vortex : data.sources.df_parquet)}">Raw log</a></span>
        </div>
        ${renderFootprint(data.dataset_id)}
        <div class="v2-block">${html}</div>`;

        for (const btn of root.querySelectorAll("button[data-seg]")) {
          btn.addEventListener("click", () => {
            state.mode = btn.dataset.val;
            draw(`button[data-seg="mode"][data-val="${state.mode}"]`);
          });
        }
        restoreFocus(root, focusSel);
      }
      draw();
    }

    if (mergeEl) {
      mergeEl.innerHTML = `<div class="scroll"><table>
        <thead><tr><th scope="col">Storage</th><th scope="col">Rows per page</th><th scope="col">First batch ms</th><th scope="col">Total ms</th><th scope="col">GETs</th></tr></thead>
        <tbody>${data.merge_pages.map(r => `<tr>
          <th scope="row" class="v2-left">${esc(r.store === "local" ? "Local NVMe" : "Simulated 30 ms S3")}</th>
          <td>${fmtInt(r.page_rows)}</td>
          <td>${fmtMs(r.first_ms)}</td>
          <td>${fmtMs(r.total_ms)}</td>
          <td>${r.gets != null ? fmtInt(r.gets) : "—"}</td>
        </tr>`).join("")}</tbody>
      </table></div>
      <p class="v2-tbl-note">Source: <a href="${esc(data.sources.merge_pages)}">Merge manifest</a>.</p>`;
    }
  }

  function renderProbes() {
    const root = document.querySelector("[data-v2-probes]");
    if (!root) return;
    const data = V2.primitives.probes;
    const ds = getDataset(data.dataset_id);
    const pqConc = data.baselines["parquet-rs-concurrent"];
    const pqStream = data.baselines["parquet-rs-stream"];
    const vxHit = data.strategies.find(s => s.format === "Vortex" && s.strategy.includes("S3Fifo"));
    const vxUnc = data.strategies.find(s => s.format === "Vortex" && s.strategy.includes("Uncached"));
    const pqHit = data.strategies.find(s => s.format === "Parquet" && s.strategy.includes("S3Fifo"));
    const pqUnc = data.strategies.find(s => s.format === "Parquet" && s.strategy.includes("Uncached"));

    const series = [
      { key: "p50", label: "Warm batch p50 (ms)", color: SERIES_COLORS.accent, strong: true },
    ];
    const barRows = [
      { label: "parquet-rs-concurrent", sub: "baseline · parallel RGs + PageIndex", values: [{ key: "p50", value: pqConc.p50_ms, text: `${fmtMs(pqConc.p50_ms)} ms`, meta: `(${pqConc.gets}G, ${(pqConc.bytes / (1024 * 1024)).toFixed(1)} MiB)` }] },
      { label: "Scandal PQ Uncached", sub: "0 MiB cache", values: [{ key: "p50", value: pqUnc.p50_ms, text: `${fmtMs(pqUnc.p50_ms)} ms`, meta: `(${pqUnc.gets}G, ${pqUnc.read_mib} MiB)` }] },
      { label: "Scandal VX Uncached", sub: "0 MiB cache", values: [{ key: "p50", value: vxUnc.p50_ms, text: `${fmtMs(vxUnc.p50_ms)} ms`, meta: `(${vxUnc.gets}G, ${vxUnc.read_mib} MiB)` }] },
      { label: "Scandal PQ + S3-FIFO", sub: `${pqHit.hit_pct}% warm hit rate`, values: [{ key: "p50", value: pqHit.p50_ms, text: `${fmtMs(pqHit.p50_ms)} ms`, meta: `(${pqHit.gets}G, ${pqHit.read_mib} MiB)` }] },
      { label: "Scandal VX + S3-FIFO", sub: `${vxHit.hit_pct}% warm hit rate`, values: [{ key: "p50", value: vxHit.p50_ms, text: `${fmtMs(vxHit.p50_ms)} ms`, meta: `(${vxHit.gets}G, ${vxHit.read_mib} MiB)` }] },
    ];

    root.innerHTML = `${renderFootprint(data.dataset_id, "6 MiB S3-FIFO + 2 MiB pinned")}
      <div class="v2-block">${renderPairedBars(barRows, { series, valueWidth: "10.6rem" })}</div>
      <p class="v2-tbl-note">Chart plots steel-manned <code>parquet-rs-concurrent</code> (${fmtMs(pqConc.p50_ms)} ms p50) so Scandal bars remain legible; sequential <code>parquet-rs-stream</code> (${fmtMs(pqStream.p50_ms)} ms p50, ${pqStream.gets}G) is listed in the table below.</p>
      <div class="scroll v2-block"><table>
        <thead><tr><th scope="col">Format · Strategy</th><th scope="col">10-wave ms</th><th scope="col">Warm p50</th><th scope="col">Warm max</th><th scope="col">Hit %</th><th scope="col">GETs</th><th scope="col">10-wave read (vs. 1× file)</th></tr></thead>
        <tbody>
          <tr><th scope="row" class="v2-left">Parquet · parquet-rs-concurrent</th><td>—</td><td>${fmtMs(pqConc.p50_ms)}</td><td>${fmtMs(pqConc.p99_ms)} p99</td><td>—</td><td>${pqConc.gets}</td><td>${fmtBytes(pqConc.bytes)} (${fmtPctOf(pqConc.bytes, ds.parquet_bytes)})</td></tr>
          <tr><th scope="row" class="v2-left">Parquet · parquet-rs-stream</th><td>—</td><td>${fmtMs(pqStream.p50_ms)}</td><td>${fmtMs(pqStream.p99_ms)} p99</td><td>—</td><td>${pqStream.gets}</td><td>${fmtBytes(pqStream.bytes)} (${fmtPctOf(pqStream.bytes, ds.parquet_bytes)})</td></tr>
          ${data.strategies.map(s => {
            const denom = s.format === "Vortex" ? ds.vortex_bytes : ds.parquet_bytes;
            const bytes = s.read_mib * 1024 * 1024;
            return `<tr>
              <th scope="row" class="v2-left">${esc(s.format)} · ${esc(s.strategy)}</th>
              <td>${fmtMsExact(s.total_ms)}</td>
              <td>${s.p50_ms != null ? fmtMs(s.p50_ms) : "—"}</td>
              <td>${s.max_ms != null ? fmtMs(s.max_ms) : "—"}</td>
              <td>${s.hit_pct != null ? `${s.hit_pct.toFixed(1)}%` : "—"}</td>
              <td>${fmtInt(s.gets)}</td>
              <td>${fmtMib(s.read_mib)} (${fmtPctOf(bytes, denom)})</td>
            </tr>`;
          }).join("")}
        </tbody>
      </table></div>
      <p class="v2-tbl-note">Source: <a href="${esc(data.source)}">RandomProbe v2 log</a>.</p>`;
  }

  function renderRuntime() {
    const root = document.querySelector("[data-v2-runtime]");
    if (!root) return;
    const data = V2.runtime.concurrent;
    const series = [
      { key: "ms", label: "Median wall time (ms)", color: SERIES_COLORS.accent, strong: true },
      { key: "rss", label: "+RSS delta (MiB)", color: SERIES_COLORS.teal },
    ];
    const msRows = data.rows.map(r => ({
      label: r.mode,
      values: [{ key: "ms", value: r.med_ms, text: `${fmtMs(r.med_ms)} ms` }],
    }));
    const rssRows = data.rows.map(r => ({
      label: r.mode,
      values: [{ key: "rss", value: r.rss_delta_mib, text: `+${r.rss_delta_mib.toFixed(1)} MiB` }],
    }));

    root.innerHTML = `<div class="v2-summary-bar">
      <span>Simultaneous queries (${data.queries.length}): <strong>${esc(data.queries.join(", "))}</strong></span>
      <span class="v2-badge is-ok">0 B leaked across all modes</span>
    </div>
    <div class="v2-two-col">
      <div>
        <h4 class="v2-subhead">Wall time (7 concurrent queries)</h4>
        ${renderPairedBars(msRows, { series: [series[0]], unit: "ms (lower is better)", compact: true, valueWidth: "5.8rem" })}
      </div>
      <div>
        <h4 class="v2-subhead">Process RSS delta</h4>
        ${renderPairedBars(rssRows, { series: [series[1]], unit: "MiB (lower is better)", compact: true, valueWidth: "6.4rem" })}
      </div>
    </div>
    <div class="scroll v2-block"><table>
      <thead><tr><th scope="col">Mode</th><th scope="col">Median ms</th><th scope="col">Min ms</th><th scope="col">Pool peak</th><th scope="col">Seg peak</th><th scope="col">RSS peak</th><th scope="col">+RSS delta</th></tr></thead>
      <tbody>${data.rows.map(r => `<tr>
        <th scope="row" class="v2-left">${esc(r.mode)}</th>
        <td>${fmtMs(r.med_ms)}</td>
        <td>${fmtMs(r.min_ms)}</td>
        <td>${fmtMib(r.pool_pk_mib)}</td>
        <td>${r.seg_pk_mib != null ? fmtMib(r.seg_pk_mib) : "—"}</td>
        <td>${fmtMib(r.rss_pk_mib)}</td>
        <td>+${r.rss_delta_mib.toFixed(1)} MiB</td>
      </tr>`).join("")}</tbody>
    </table></div>
    <p class="v2-tbl-note">Source: <a href="${esc(data.source)}">Concurrent runtime log</a>.</p>`;
  }

  function renderKvCache() {
    const root = document.querySelector("[data-v2-kvcache]");
    if (!root) return;
    const data = V2.runtime.kv_cache;
    const state = { format: "parquet" };
    const wlLabels = {
      tier2_split: "Tier-2 Split Cache",
      tier2_agg: "Tier-2 Aggregate Cache",
      tier1_conjunct: "Tier-1 Cross-Query Bitmap",
      second_hit: "Second-Hit Admission Policy",
    };

    function draw(focusSel = null) {
      const rows = data.rows.filter(r => r.format === state.format);
      const series = [{ key: "ms", label: "Median latency (ms)", color: SERIES_COLORS.accent, strong: true }];
      const sections = Object.keys(wlLabels).map(wl => {
        const items = rows.filter(r => r.workload === wl);
        if (!items.length) return "";
        const barRows = items.map(r => ({
          label: r.mode,
          sub: `${r.gets} GETs · ${r.kv_hits} hits / ${r.kv_writes} writes`,
          values: [{ key: "ms", value: r.med_ms, text: `${fmtMs(r.med_ms)} ms`, meta: r.read_mib > 0 ? `(${r.read_mib.toFixed(3)}M)` : "(0 B)" }],
        }));
        return `<div class="v2-block">
          <h4 class="v2-subhead">${esc(wlLabels[wl])}</h4>
          ${renderPairedBars(barRows, { series, compact: true, valueWidth: "8.2rem" })}
        </div>`;
      }).join("");

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">${segGroup("Format", "format", [["parquet", "Parquet (30 ms S3)"], ["vortex", "Vortex"]], state.format)}</div>
        <span class="v2-card-sub"><a href="${esc(data.source)}">Raw log</a></span>
      </div>${sections}`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state.format = btn.dataset.val;
          draw(`button[data-seg="format"][data-val="${state.format}"]`);
        });
      }
      restoreFocus(root, focusSel);
    }
    draw();
  }

  // =========================================================================
  // Section 7 & 8: Datasets & Method
  // =========================================================================
  function renderDatasets() {
    const root = document.querySelector("[data-v2-datasets]");
    if (!root) return;
    root.innerHTML = `<table class="v2-datasets-table">
      <thead><tr>
        <th scope="col">Dataset</th>
        <th scope="col">Rows</th>
        <th scope="col">Cols</th>
        <th scope="col">Files</th>
        <th scope="col">Parquet</th>
        <th scope="col">Vortex (vs. PQ)</th>
        <th scope="col">.duckdb</th>
        <th scope="col">Layout notes</th>
      </tr></thead>
      <tbody>${V2.datasets.map(d => {
        let delta = "";
        if (d.parquet_bytes && d.vortex_bytes) {
          const pct = ((d.vortex_bytes - d.parquet_bytes) / d.parquet_bytes) * 100;
          const cls = pct < -1 ? "is-smaller" : pct > 1 ? "is-larger" : "";
          delta = ` <span class="v2-size-delta ${cls}">${pct > 0 ? "+" : ""}${pct.toFixed(Math.abs(pct) >= 10 ? 0 : 1)}%</span>`;
        }
        return `<tr>
          <th scope="row" class="v2-left">${esc(d.name)}</th>
          <td>${fmtInt(d.rows)}</td>
          <td>${esc(d.columns)}</td>
          <td>${fmtInt(d.files)}</td>
          <td>${fmtBytes(d.parquet_bytes)}</td>
          <td>${fmtBytes(d.vortex_bytes)}${delta}</td>
          <td>${fmtBytes(d.duckdb_bytes)}</td>
          <td class="v2-notes-cell">${esc(d.notes)}</td>
        </tr>`;
      }).join("")}</tbody>
    </table>`;
  }

  renderLatencySweep();
  renderColdNvme();
  renderDuckS3FiveWay();
  renderCoreScaling();
  renderLayoutRg();
  renderWideSchema();
  renderMemoryBudget();
  renderSelectivitySweep();
  renderHippodrome();
  renderPushdowns();
  renderNested();
  renderLsm();
  renderProbes();
  renderRuntime();
  renderKvCache();
  renderDatasets();
})();
