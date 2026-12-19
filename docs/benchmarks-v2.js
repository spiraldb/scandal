// ScanDAL Benchmarks v2 — Scoreboard + 5-Pillar Progressive Disclosure Taxonomy.
// Powered 100% by window.scanBenchmarksV2 (docs/benchmarks-data.js), zero dependencies.
(() => {
  "use strict";

  const V2 = window.scanBenchmarksV2;
  if (!V2) return;

  const BAND = typeof V2.meta.parity_band === "number" ? V2.meta.parity_band : 0.03;
  const BAND_PCT = Math.round(BAND * 100);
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
    if (Math.abs(1 - scan / base) <= BAND) return "Parity";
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
    if (ratio < 1 - BAND) return "win";
    if (ratio > 1 + BAND) return "loss";
    return "parity";
  };
  const geomean = ratios => {
    const valid = ratios.filter(r => r != null && Number.isFinite(r) && r > 0);
    if (!valid.length) return null;
    return Math.exp(valid.reduce((acc, r) => acc + Math.log(r), 0) / valid.length);
  };
  const countWPL = ratios => {
    let wins = 0, parity = 0, losses = 0;
    for (const r of ratios) {
      const c = classify(r);
      if (c === "win") wins++;
      else if (c === "loss") losses++;
      else parity++;
    }
    return { wins, parity, losses, n: ratios.length };
  };
  const datasetMap = new Map(V2.datasets.map(d => [d.id, d]));
  const getDataset = id => datasetMap.get(id) || null;

  const HOST_LABELS = { df: "DataFusion 56", duck: "DuckDB 2.0" };
  const FMT_LABELS = { pq: "Parquet", vx: "Vortex" };
  const COL_KEYS = [
    ["df", "pq", "DataFusion", "Parquet"],
    ["df", "vx", "DataFusion", "Vortex"],
    ["duck", "pq", "DuckDB", "Parquet"],
    ["duck", "vx", "DuckDB", "Vortex"],
  ];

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
   * with explicit ±parity_band shading.
   */
  function renderDivergingRatio(ratio, maxLog = Math.log(4)) {
    if (ratio == null || !Number.isFinite(ratio) || ratio <= 0) {
      return `<span class="v2-ratio-num is-parity">—</span>`;
    }
    const cls = classify(ratio);
    const logVal = Math.log(ratio);
    const mag = Math.min(1, Math.abs(logVal) / maxLog) * 50;
    const bandHalf = Math.min(12, (Math.log(1 + BAND) / maxLog) * 50);
    const barStyle = cls === "win"
      ? `right:50%;width:${Math.max(1.5, mag).toFixed(1)}%`
      : cls === "loss"
        ? `left:50%;width:${Math.max(1.5, mag).toFixed(1)}%`
        : `left:${(50 - Math.max(1.2, mag)).toFixed(1)}%;width:${Math.max(2.4, mag * 2).toFixed(1)}%`;
    return `<span class="v2-div-wrap">` +
      `<span class="v2-div" aria-hidden="true">` +
        `<span class="v2-div-band" style="left:${(50 - bandHalf).toFixed(1)}%;width:${(bandHalf * 2).toFixed(1)}%"></span>` +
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
  // Query Metadata & Pattern Grouping (ALL 22 H-Q* + ALL 43 CB-Q* + 3 Taxi)
  // =========================================================================
  const PATTERN_GROUPS = [
    ["meta", "Metadata & Aggregate Pushdown"],
    ["topk", "Ordered Top-K & Early Exit"],
    ["selective", "Selective Filter & Late Materialization"],
    ["full", "Full & Compute-Heavy Scans"],
    ["joins", "Joins & High-Cardinality Group-By"],
  ];

  const QUERY_META = {
    // --- TPC-H SF1 (22 queries) ---
    "H-Q1": ["full", "Pricing summary", "Full scan of lineitem (6M rows) with date filter and low-cardinality grouped aggregates.", "explainer/execution.html"],
    "H-Q2": ["joins", "Minimum cost supplier", "Five-table join with correlated minimum-cost subquery over part, supplier, and partsupp."],
    "H-Q3": ["joins", "Shipping priority", "Three-table join (customer, orders, lineitem) with date predicates and Top-10 revenue sort."],
    "H-Q4": ["joins", "Order priority check", "Semi-join of orders against lineitem with date range filter and grouped count."],
    "H-Q5": ["joins", "Local supplier volume", "Six-table star/chain join filtered by region and order date."],
    "H-Q6": ["meta", "Forecasting revenue", "Selective multi-column filter and scalar SUM on lineitem; exercises zone pruning and late materialization.", "explainer/plan.html#fig-zone-strip"],
    "H-Q7": ["joins", "Volume shipping", "Six-table join with bilateral nation filter and grouped yearly revenue."],
    "H-Q8": ["joins", "National market share", "Eight-table join filtered on part type, region, and order year."],
    "H-Q9": ["full", "Product type profit", "Six-table join with substring LIKE filter on p_name and grouped profit aggregation."],
    "H-Q10": ["joins", "Returned item reporting", "Four-table join with selective return flag filter and customer Top-20 revenue.", "explainer/materialization.html"],
    "H-Q11": ["joins", "Important stock", "Filtered partsupp/supplier/nation join with HAVING threshold subquery."],
    "H-Q12": ["joins", "Shipping modes", "Two-table join (orders, lineitem) with ship-mode IN list and receipt-date comparison."],
    "H-Q13": ["joins", "Customer distribution", "Left outer join of customer to orders (with NOT LIKE comment filter) plus two-stage aggregation.", "explainer/execution.html"],
    "H-Q14": ["selective", "Promotion effect", "Two-table join (lineitem, part) with narrow 1-month date range and conditional SUM."],
    "H-Q15": ["selective", "Top supplier", "Filtered lineitem revenue grouped by supplier with scalar max-revenue filter."],
    "H-Q16": ["joins", "Parts/supplier relationship", "Anti-join and COUNT(DISTINCT) with string prefix/exclusion filters on part and supplier."],
    "H-Q17": ["joins", "Small-quantity revenue", "Correlated average-quantity threshold over lineitem joined to filtered part."],
    "H-Q18": ["full", "Large volume customer", "High-cardinality lineitem GROUP BY HAVING pushed into three-table Top-100 join."],
    "H-Q19": ["selective", "Discounted revenue", "Disjunctive OR predicates across lineitem and part testing late materialization and compressed evaluation."],
    "H-Q20": ["joins", "Potential part promotion", "Nested semi-joins combining filtered part, partsupp, and lineitem."],
    "H-Q21": ["joins", "Waiting suppliers", "Self semi-join and anti-join on lineitem joined with orders, supplier, and nation."],
    "H-Q22": ["joins", "Global sales opportunity", "Substring prefix filter and NOT EXISTS anti-join on customer and orders."],

    // --- Real ClickBench (43 queries: CB-Q0..CB-Q42) ---
    "CB-Q0": ["meta", "Metadata COUNT(*)", "Unfiltered row count over 99.997M hits answered from resident footer/zone metadata.", "explainer/evidence.html"],
    "CB-Q1": ["meta", "Filtered COUNT(*)", "Count where AdvEngineID != 0 across 100 files, testing zone pruning and predicate pushdown."],
    "CB-Q2": ["meta", "SUM/COUNT/AVG", "Multi-measure scalar aggregate over AdvEngineID and ResolutionWidth with parallel reduction.", "explainer/evidence.html#measured-overlap"],
    "CB-Q3": ["meta", "AVG(UserID)", "Unfiltered 64-bit integer average across all 99.997M rows."],
    "CB-Q4": ["meta", "COUNT(DISTINCT UserID)", "Global distinct user count stressing dictionary and hash-set throughput."],
    "CB-Q5": ["meta", "COUNT(DISTINCT SearchPhrase)", "Global distinct search phrase count over wide string column."],
    "CB-Q6": ["meta", "MIN/MAX EventDate", "Unfiltered date extrema answered from zone/column statistics when available."],
    "CB-Q7": ["meta", "AdvEngineID frequency", "Filtered group-by on AdvEngineID with frequency ordering."],
    "CB-Q8": ["joins", "Users by RegionID", "COUNT(DISTINCT UserID) grouped by RegionID, ordered Top-10."],
    "CB-Q9": ["joins", "RegionID engagement stats", "RegionID group-by combining MIN/MAX/AVG/COUNT(DISTINCT) across five columns."],
    "CB-Q10": ["joins", "MobilePhoneModel users", "Filtered distinct UserID by phone model with Top-10 limit."],
    "CB-Q11": ["joins", "PhoneModel × Phone", "Two-column device grouping with distinct user count and Top-10 ordering."],
    "CB-Q12": ["joins", "Top search phrases", "Filtered COUNT(*) grouped by SearchPhrase ordered descending."],
    "CB-Q13": ["joins", "SearchPhrase distinct users", "Filtered COUNT(DISTINCT UserID) grouped by SearchPhrase."],
    "CB-Q14": ["joins", "SearchEngineID × Phrase", "Composite engine and phrase grouping across nonempty searches."],
    "CB-Q15": ["joins", "Top UserIDs", "High-cardinality GROUP BY UserID with Top-10 count ordering."],
    "CB-Q16": ["joins", "UserID × SearchPhrase", "Very high-cardinality composite group-by stressing hash table spilling and batching."],
    "CB-Q17": ["joins", "UserID × Phrase (no order)", "High-cardinality composite group-by returning 10 rows without global sort."],
    "CB-Q18": ["joins", "UserID × Minute × Phrase", "Three-column extreme-cardinality group-by across 100 shards."],
    "CB-Q19": ["selective", "Point lookup UserID/Time", "Exact integer filter returning matching UserID and EventTime rows.", "explainer/materialization.html"],
    "CB-Q20": ["selective", "Exact URL substring COUNT", "Count matching '%google%' across the wide URL string column."],
    "CB-Q21": ["selective", "URL LIKE + Phrase group", "Substring match on URL and nonempty SearchPhrase with MIN(URL) aggregation."],
    "CB-Q22": ["selective", "URL LIKE + exclusions", "Selective URL match with exclusion predicates and grouped phrase summary."],
    "CB-Q23": ["selective", "URL LIKE + ordered Top-10", "Selective URL substring filter ordered by EventTime with Top-10 projection."],
    "CB-Q24": ["topk", "Ordered Top-10 phrase", "Nonempty SearchPhrase ordered by EventTime LIMIT 10; exercises zone ordering and early exit.", "explainer/patterns.html#topk"],
    "CB-Q25": ["topk", "Ordered Top-10 WatchID", "Nonempty SearchPhrase ordered by WatchID LIMIT 10."],
    "CB-Q26": ["topk", "Ordered Top-10 Time+ID", "Nonempty SearchPhrase ordered by EventTime, WatchID LIMIT 10."],
    "CB-Q27": ["full", "AVG(length(URL)) by CounterID", "Full scan computing string lengths per CounterID with HAVING threshold."],
    "CB-Q28": ["full", "URL domain extraction", "Regexp domain extraction and grouping across all 99.997M URLs."],
    "CB-Q29": ["full", "Wide multi-column SUM", "Dense summation across 90+ numeric ResolutionWidth/ClientIP offset columns."],
    "CB-Q30": ["full", "SearchEngine × ClientIP", "Filtered composite group-by with AVG/COUNT over integer columns."],
    "CB-Q31": ["full", "Phrase × WatchID agg", "Wide grouped scan computing AVG/COUNT over WatchID and ClientIP."],
    "CB-Q32": ["full", "WatchID × ClientIP (full)", "Unfiltered high-cardinality numeric group-by across 100 files."],
    "CB-Q33": ["full", "Top URLs", "High-cardinality GROUP BY URL returning top 10 most frequent pages."],
    "CB-Q34": ["full", "URL group with constant", "High-cardinality URL group-by with projection constant and Top-10 sort."],
    "CB-Q35": ["full", "ClientIP + deltas", "Arithmetic deltas over ClientIP grouped for Top-10 traffic sources."],
    "CB-Q36": ["selective", "CounterID + date + URLs", "Narrow CounterID/date window aggregating top URLs with late materialization."],
    "CB-Q37": ["selective", "CounterID + date + Referer", "Selective window over CounterID and date grouping Referer."],
    "CB-Q38": ["selective", "CounterID + date + Title", "Selective window extracting Top-10 page titles."],
    "CB-Q39": ["selective", "CounterID + URL + IsRefresh", "Multi-predicate window aggregating page views and distinct users."],
    "CB-Q40": ["selective", "Selective time slice + IP", "Narrow date and CounterID slice computing traffic histogram by ClientIP."],
    "CB-Q41": ["selective", "Selective slice + Window", "Filtered date/CounterID slice grouping WindowClientWidth and height."],
    "CB-Q42": ["selective", "Selective minute bucket", "One-day CounterID slice grouped by truncated minute timestamp."],

    // --- Taxi local ---
    "dense": ["full", "Full scan", "Full count and tip sum over all 3.34M November 2023 trips."],
    "selective": ["selective", "Filtered scan", "Multi-column predicate on trip_distance, fare_amount, and tip_amount.", "explainer/materialization.html"],
    "limit": ["topk", "LIMIT 1,024", "Early-exit scan stopping as soon as 1,024 matching $2 tips are found."],
  };

  // =========================================================================
  // Cross-section Navigation Controller (wired by Scoreboard Matrix)
  // =========================================================================
  const controllers = {};

  function jumpToMatrixCell(row, colKey) {
    const [host, format] = colKey.split("-");
    const behavior = window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches ? "auto" : "smooth";
    if (row.target_section === "sql") {
      if (controllers.sql) controllers.sql({ host, format, suite: row.target_suite });
      document.getElementById("sql")?.scrollIntoView({ behavior });
    } else if (row.target_suite === "layout_rg") {
      if (controllers.rg) controllers.rg({ host, format });
      document.getElementById("scaling-rg")?.scrollIntoView({ behavior });
    } else if (row.target_suite === "pinned_cores") {
      if (controllers.cores) controllers.cores({ host, format, query: "SF10", coreIdx: V2.scaling.pinned_cores.cores.length - 1 });
      document.getElementById("scaling-cores")?.scrollIntoView({ behavior });
    } else if (row.target_suite === "hippodrome") {
      if (controllers.hippodrome) controllers.hippodrome({ store: "s3_30ms", format });
      document.getElementById("primitives-hippodrome")?.scrollIntoView({ behavior });
    } else {
      document.getElementById(row.target_section)?.scrollIntoView({ behavior });
    }
  }

  // =========================================================================
  // Meta Strip + Section 0: Scoreboard & Taxonomy
  // =========================================================================
  function renderOverview() {
    const metaStrip = document.querySelector("[data-v2-meta-strip]");
    if (metaStrip) {
      metaStrip.innerHTML = [
        `<span>${esc(V2.meta.hardware)}</span>`,
        `<span>rev <code>${esc(V2.meta.revision)}</code></span>`,
        `<span>${esc(V2.meta.date)}</span>`,
        `<span>parity band ±${BAND_PCT}%</span>`,
        `<a href="${esc(V2.meta.manifest)}">manifest.json</a>`,
      ].join('<span class="v2-fp-sep">·</span>');
    }

    const pillarsEl = document.querySelector("[data-v2-pillars]");
    if (pillarsEl) {
      const mById = new Map(V2.scoreboard.matrix.map(r => [r.id, r]));
      const cbDfPq = mById.get("cb_real").cells["df-pq"];
      const cb24 = V2.storage.s3_work.items.find(x => x.query === "CB-Q24");
      const cb24Gain = cb24 ? cb24.baseline[0] / cb24.scandal[0] : null;
      const rgDuckPq = mById.get("layout_rg1m").cells["duck-pq"];
      const hipVx = mById.get("hippodrome_s3").cells["df-vx"];
      const vxRt = V2.runtime.concurrent.rows.find(r => r.mode === "scandal-vx(rt-shared)");
      const vxBase = V2.runtime.concurrent.rows.find(r => r.mode === "vortex-datafusion");
      const vxRtGain = vxRt && vxBase ? vxBase.med_ms / vxRt.med_ms : null;
      const rssDrop = vxRt && vxBase ? Math.round((1 - vxRt.rss_delta_mib / vxBase.rss_delta_mib) * 100) : null;

      const tiles = [
        {
          href: "#sql",
          kicker: "Pillar 1 · SQL",
          stat: fmtSpeed(1, cbDfPq.ratio),
          thesis: `Real 99.997M ClickBench on DF Parquet (${cbDfPq.wins}/${cbDfPq.parity}/${cbDfPq.losses} W/P/L).`,
        },
        {
          href: "#storage",
          kicker: "Pillar 2 · Storage",
          stat: cb24 ? `${cb24Gain.toFixed(1)}× faster` : "—",
          thesis: cb24 ? `CB-Q24 on 30 ms S3: ${cb24.scandal[2]} GETs vs ${cb24.baseline[2]} for Vortex v1.` : "Simulated 30 ms S3 work accounting.",
        },
        {
          href: "#scaling",
          kicker: "Pillar 3 · Scaling",
          stat: fmtSpeed(1, rgDuckPq.ratio),
          thesis: `Coarse 1M-RG TPC-H on DuckDB Parquet (${rgDuckPq.wins}/${rgDuckPq.n} wins).`,
        },
        {
          href: "#primitives",
          kicker: "Pillar 4 · Primitives",
          stat: fmtSpeed(1, hipVx.ratio),
          thesis: `Cold Hippodrome OTel logs on 30 ms S3, DF Vortex (${hipVx.wins}/${hipVx.n} wins).`,
        },
        {
          href: "#runtime",
          kicker: "Pillar 5 · Runtime",
          stat: `${vxRtGain ? vxRtGain.toFixed(2) : "—"}× faster`,
          thesis: `7 concurrent SF1 queries, shared Vortex (${rssDrop}% lower +RSS).`,
        },
      ];
      pillarsEl.innerHTML = tiles.map(t =>
        `<a class="v2-pillar-tile" href="${t.href}">` +
          `<span class="v2-pillar-kicker">${esc(t.kicker)}</span>` +
          `<span class="v2-pillar-stat">${esc(t.stat)}</span>` +
          `<span class="v2-pillar-thesis">${esc(t.thesis)}</span>` +
          `<span class="v2-pillar-link">Explore →</span>` +
        `</a>`
      ).join("");
    }

    const matrixEl = document.querySelector("[data-v2-matrix]");
    if (matrixEl) {
      matrixEl.innerHTML = `<div class="scroll"><table class="matrix-table">
        <thead><tr>
          <th scope="col">Workload regime</th>
          ${COL_KEYS.map(([, , h, f]) => `<th scope="col">${esc(h)}<br>${esc(f)}</th>`).join("")}
        </tr></thead>
        <tbody>
          ${V2.scoreboard.matrix.map((row, ri) => `<tr>
            <th scope="row" class="matrix-row-head">
              <span class="matrix-row-title">${esc(row.label)}</span>
              <span class="matrix-row-sub">${esc(row.sublabel)}</span>
            </th>
            ${COL_KEYS.map(([h, f]) => {
              const key = `${h}-${f}`;
              const cell = row.cells[key];
              if (!cell) return `<td><div class="matrix-na" title="Not measured on this engine">—</div></td>`;
              const cls = classify(cell.ratio);
              const wpl = `${cell.wins}/${cell.parity}/${cell.losses}`;
              const title = `${row.label} · ${HOST_LABELS[h]} ${FMT_LABELS[f]}: geomean ${cell.ratio.toFixed(3)}×, ${fmtMs(cell.scan_ms)} ms vs ${fmtMs(cell.base_ms)} ms (${wpl} W/P/L)`;
              return `<td><button type="button" class="matrix-btn is-${cls}" data-ri="${ri}" data-col="${key}" title="${esc(title)}">
                <span class="matrix-ratio">${cell.ratio.toFixed(3)}×</span>
                <span class="matrix-sub">${cell.n === 1 ? fmtSpeed(cell.base_ms, cell.scan_ms) : `${wpl} W/P/L`}</span>
              </button></td>`;
            }).join("")}
          </tr>`).join("")}
        </tbody>
      </table></div>
      <p class="v2-tbl-note">Cell ratios are geometric mean <code>ScanDAL / Baseline</code> (lower is better). Indigo tint: faster (&lt; ${(1 - BAND).toFixed(2)}×) · Neutral: parity (±${BAND_PCT}%) · Warm orange: slower (&gt; ${(1 + BAND).toFixed(2)}×).</p>`;

      for (const btn of matrixEl.querySelectorAll("button.matrix-btn")) {
        btn.addEventListener("click", () => {
          jumpToMatrixCell(V2.scoreboard.matrix[Number(btn.dataset.ri)], btn.dataset.col);
        });
      }
    }

    const calloutEl = document.querySelector("[data-v2-callout]");
    if (calloutEl) {
      const mById = new Map(V2.scoreboard.matrix.map(r => [r.id, r]));
      const cbDuckVx = mById.get("cb_real").cells["duck-vx"];
      const cbDuckTotalRatio = cbDuckVx.scan_ms / cbDuckVx.base_ms;
      const rgDuckH13 = V2.scaling.layout_rg.rg1m.duck["H-Q13"];
      const rgDfH13 = V2.scaling.layout_rg.rg1m.df["H-Q13"];
      const wideDs = getDataset("wide_10k");
      const probeConc = V2.primitives.probes.baselines["parquet-rs-concurrent"];
      const probeVx = V2.primitives.probes.strategies.find(s => s.format === "Vortex" && s.strategy.includes("S3Fifo"));
      const probePq = V2.primitives.probes.strategies.find(s => s.format === "Parquet" && s.strategy.includes("S3Fifo"));
      const cores16Vx = mById.get("cores_16").cells["duck-vx"];
      const pushTopk = V2.primitives.pushdowns.s3_30ms.find(r => r.query === "Q2_TopKZone");
      const rtPqIso = V2.runtime.concurrent.rows.find(r => r.mode === "scandal-pq(isolated)");
      const rtPqSh = V2.runtime.concurrent.rows.find(r => r.mode === "scandal-pq(rt-shared)");

      calloutEl.innerHTML = `<div class="v2-callout-col is-wins">
        <h3>Verified architectural wins</h3>
        <ul>
          <li><strong>Coarse row-group resilience:</strong> on 1M-RG <code>H-Q13</code>, ScanDAL speeds up DuckDB Parquet by <strong>${fmtX(rgDuckH13[0], rgDuckH13[1])}</strong> and DataFusion Parquet by <strong>${fmtX(rgDfH13[0], rgDfH13[1])}</strong>.</li>
          <li><strong>16-core scaling:</strong> on pinned SF10 totals (<code>H-Q1+6+12</code>), DuckDB Vortex finishes <strong>${fmtX(cores16Vx.base_ms, cores16Vx.scan_ms)}</strong> faster (${fmtMs(cores16Vx.scan_ms)} ms vs ${fmtMs(cores16Vx.base_ms)} ms).</li>
          <li><strong>Steel-manned point lookups:</strong> S3-FIFO + pinned cache hits <strong>${probeVx.hit_pct}%</strong> (Vortex, ${probeVx.p50_ms} ms p50) and <strong>${probePq.hit_pct}%</strong> (Parquet, ${probePq.p50_ms} ms p50) vs <strong>${probeConc.p50_ms.toFixed(1)} ms</strong> for concurrent <code>parquet-rs</code>.</li>
          <li><strong>Wide-schema compactness:</strong> the 10K-column dataset stores in <strong>${fmtBytes(wideDs.vortex_bytes)}</strong> as Vortex vs <strong>${fmtBytes(wideDs.parquet_bytes)}</strong> as Parquet.</li>
        </ul>
      </div>
      <div class="v2-callout-col is-caveats">
        <h3>Current tight spots &amp; honest caveats</h3>
        <ul>
          <li><strong>DuckDB Vortex on 100-file ClickBench:</strong> geomean ratio is <strong>${cbDuckVx.ratio.toFixed(3)}×</strong> vs <strong>${cbDuckTotalRatio.toFixed(3)}×</strong> total wall time (${cbDuckVx.wins}/${cbDuckVx.parity}/${cbDuckVx.losses} W/P/L), reflecting repeated footer opens across 100 shards on a 16-entry LRU.</li>
          <li><strong>Opt-in rule regressions:</strong> <code>TopKZoneOrderRule</code> on Vortex regresses on 30 ms S3 (${fmtMs(pushTopk.sc_vx_def.ms)} → ${fmtMs(pushTopk.sc_vx_opt.ms)} ms); inspect Pillar 4C for both wins and regressions.</li>
          <li><strong>Shared runtime trade-off:</strong> under 7 concurrent SF1 Parquet queries, <code>rt-shared</code> cuts <code>+RSS</code> delta in half but runs at ${fmtMs(rtPqSh.med_ms)} ms vs ${fmtMs(rtPqIso.med_ms)} ms isolated.</li>
          <li><strong>Live cloud WAN:</strong> AWS S3 Taxi runs originate from a GCP host (cross-cloud RTT); controlled simulated storage isolates I/O scheduling cleanly.</li>
        </ul>
      </div>`;
    }
  }

  // =========================================================================
  // Pillar 1: Analytical SQL Workbench (#sql)
  // =========================================================================
  function renderSqlWorkbench() {
    const root = document.querySelector("[data-v2-sql]");
    if (!root) return;

    const state = {
      suite: "clickbench_43q",
      host: "df",
      format: "pq",
      group: "pattern",
      filter: "all",
      sort: "order",
      open: new Set(),
    };

    function getSuiteEntries() {
      const pairIdx = state.format === "pq" ? 0 : 2;
      if (state.suite === "taxi_local") {
        const taxi = V2.sql.taxi_local;
        const key = `${state.host}-${state.format}`;
        return taxi.patterns.map((id, i) => {
          const [base, scan] = taxi.pairs[key][i];
          const grid = {};
          for (const [h, f] of COL_KEYS) {
            const p = taxi.pairs[`${h}-${f}`][i];
            grid[`${h}-${f}`] = { base: p[0], scan: p[1], firstBase: null, firstScan: null };
          }
          return { id, base, scan, ratio: scan / base, firstBase: null, firstScan: null, rows: null, grid };
        });
      }
      const s = V2.sql[state.suite];
      return s.queries.map(id => {
        const arr = s.data[state.host][id];
        const base = arr[pairIdx], scan = arr[pairIdx + 1];
        const firstMap = s.first_ms && s.first_ms[state.host] ? s.first_ms[state.host][id] : null;
        const grid = {};
        for (const [h, f] of COL_KEYS) {
          const a = s.data[h][id];
          const idx = f === "pq" ? 0 : 2;
          const fm = s.first_ms && s.first_ms[h] ? s.first_ms[h][id] : null;
          grid[`${h}-${f}`] = {
            base: a[idx], scan: a[idx + 1],
            firstBase: fm ? fm[idx] : null,
            firstScan: fm ? fm[idx + 1] : null,
          };
        }
        return {
          id, base, scan, ratio: scan / base,
          firstBase: firstMap ? firstMap[pairIdx] : null,
          firstScan: firstMap ? firstMap[pairIdx + 1] : null,
          rows: s.rows ? s.rows[id] : null,
          grid,
        };
      });
    }

    function draw(focusSelector = null) {
      const suiteObj = V2.sql[state.suite];
      const allEntries = getSuiteEntries();
      const filtered = allEntries.filter(e => {
        if (state.filter === "all") return true;
        return classify(e.ratio) === state.filter;
      });
      const sortFn = {
        order: () => 0,
        gain: (a, b) => a.ratio - b.ratio,
        loss: (a, b) => b.ratio - a.ratio,
        runtime: (a, b) => Math.max(b.base, b.scan) - Math.max(a.base, a.scan),
      }[state.sort];

      const gmAll = geomean(filtered.map(e => e.ratio));
      const baseSum = filtered.reduce((acc, e) => acc + e.base, 0);
      const scanSum = filtered.reduce((acc, e) => acc + e.scan, 0);
      const wpl = countWPL(filtered.map(e => e.ratio));
      const hasFirst = filtered.some(e => e.firstScan != null);
      const maxLog = Math.log(4);

      const renderRow = e => {
        const meta = QUERY_META[e.id] || ["full", e.id, ""];
        const isOpen = state.open.has(e.id);
        const cls = classify(e.ratio);
        const mainRow = `<tr class="sql-row${isOpen ? " is-open" : ""}" data-qrow="${esc(e.id)}">
          <th scope="row">
            <button type="button" class="sql-toggle" data-q="${esc(e.id)}" aria-expanded="${isOpen}">
              <span class="sql-caret" aria-hidden="true">▸</span><span>${esc(e.id)}</span>
            </button>
            <span class="sql-tag">${esc(meta[1])}</span>
          </th>
          <td>${fmtMs(e.base)}</td>
          <td class="${cls === "win" ? "v2-win" : cls === "loss" ? "v2-loss" : ""}">${fmtMs(e.scan)}</td>
          <td>${renderDivergingRatio(e.ratio, maxLog)}</td>
        </tr>`;
        if (!isOpen) return mainRow;
        const detailMeta = [];
        if (e.rows != null) detailMeta.push(`<span>output rows: <strong>${fmtInt(e.rows)}</strong></span>`);
        if (hasFirst && e.firstScan != null) {
          detailMeta.push(`<span>first batch: <strong>${fmtMs(e.firstScan)} ms</strong> vs ${fmtMs(e.firstBase)} ms</span>`);
        }
        const gridRows = COL_KEYS.map(([h, f, hl, fl]) => {
          const g = e.grid[`${h}-${f}`];
          const r = g.scan / g.base;
          const active = h === state.host && f === state.format;
          const c = classify(r);
          return `<tr class="${active ? "is-active" : ""}">
            <th scope="row" class="v2-left">${esc(hl)} ${esc(fl)}${active ? " · active" : ""}</th>
            <td>${fmtMs(g.base)}</td>
            <td>${fmtMs(g.scan)}</td>
            <td>${g.firstScan != null ? `${fmtMs(g.firstScan)}` : "—"}</td>
            <td class="${c === "win" ? "v2-win" : c === "loss" ? "v2-loss" : "v2-muted"}">${r.toFixed(3)}×</td>
          </tr>`;
        }).join("");
        return mainRow + `<tr class="sql-detail"><td colspan="4">
          <p class="sql-detail-desc"><strong>${esc(e.id)} — ${esc(meta[1])}:</strong> ${esc(meta[2])}</p>
          ${detailMeta.length ? `<div class="sql-detail-meta">${detailMeta.join("")}</div>` : ""}
          <table class="sql-detail-grid">
            <thead><tr><th scope="col">Engine · Format</th><th scope="col">Baseline ms</th><th scope="col">ScanDAL ms</th><th scope="col">First batch</th><th scope="col">Ratio</th></tr></thead>
            <tbody>${gridRows}</tbody>
          </table>
          ${meta[3] ? `<a class="sql-detail-link" href="${esc(meta[3])}">Read how ScanDAL handles this pattern →</a>` : ""}
        </td></tr>`;
      };

      let tbodyHtml = "";
      if (!filtered.length) {
        tbodyHtml = `<tr><td colspan="4" class="v2-empty v2-left">No queries match this filter.</td></tr>`;
      } else if (state.group === "pattern") {
        for (const [pid, pname] of PATTERN_GROUPS) {
          const items = filtered.filter(e => (QUERY_META[e.id]?.[0] || "full") === pid);
          if (!items.length) continue;
          if (state.sort !== "order") items.sort(sortFn);
          const pgm = geomean(items.map(e => e.ratio));
          const pcls = classify(pgm);
          tbodyHtml += `<tr class="sql-group-row"><th colspan="4">
            <div class="sql-group-head">
              <span>${esc(pname)} <span class="v2-muted">(${items.length})</span></span>
              <span class="v2-badge is-${pcls}">${pgm.toFixed(3)}× geomean</span>
            </div>
          </th></tr>` + items.map(renderRow).join("");
        }
      } else {
        const sorted = state.sort === "order" ? filtered : [...filtered].sort(sortFn);
        tbodyHtml = sorted.map(renderRow).join("");
      }

      const workersNote = suiteObj.workers ? `${suiteObj.workers} workers · ${suiteObj.rounds} rounds` : "4 warm rounds rotated";
      const srcLink = suiteObj.source
        ? `<a href="${esc(suiteObj.source)}">Run manifest</a>`
        : suiteObj.sources && suiteObj.sources[state.host]
          ? `<a href="${esc(suiteObj.sources[state.host])}">Raw ${esc(HOST_LABELS[state.host])} log</a>`
          : "";

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">
          ${segGroup("Suite", "suite", [
            ["clickbench_43q", "ClickBench Real (43q)"],
            ["tpch_sf1", "TPC-H SF1 (22q)"],
            ["taxi_local", "NYC Taxi (3q)"],
          ], state.suite)}
          ${segGroup("Host", "host", [["df", "DataFusion 56"], ["duck", "DuckDB 2.0"]], state.host)}
          ${segGroup("Format", "format", [["pq", "Parquet"], ["vx", "Vortex"]], state.format)}
        </div>
        <div class="v2-toolbar-group">
          <select data-ctl="group" aria-label="Grouping">
            <option value="pattern"${state.group === "pattern" ? " selected" : ""}>By scan pattern</option>
            <option value="id"${state.group === "id" ? " selected" : ""}>By query ID</option>
          </select>
          <select data-ctl="filter" aria-label="Filter results">
            <option value="all"${state.filter === "all" ? " selected" : ""}>All (${allEntries.length})</option>
            <option value="win"${state.filter === "win" ? " selected" : ""}>Faster (&lt;${(1 - BAND).toFixed(2)})</option>
            <option value="parity"${state.filter === "parity" ? " selected" : ""}>Parity (±${BAND_PCT}%)</option>
            <option value="loss"${state.filter === "loss" ? " selected" : ""}>Slower (&gt;${(1 + BAND).toFixed(2)})</option>
          </select>
          <select data-ctl="sort" aria-label="Sort queries">
            <option value="order"${state.sort === "order" ? " selected" : ""}>Query order</option>
            <option value="gain"${state.sort === "gain" ? " selected" : ""}>Biggest gain</option>
            <option value="loss"${state.sort === "loss" ? " selected" : ""}>Slowest vs baseline</option>
            <option value="runtime"${state.sort === "runtime" ? " selected" : ""}>Longest runtime</option>
          </select>
        </div>
      </div>
      ${renderFootprint(suiteObj.dataset_id, workersNote)}
      <div class="v2-summary-bar">
        <span>Geomean <strong>${gmAll ? gmAll.toFixed(3) + "×" : "—"}</strong> · Total <strong>${fmtMsExact(scanSum)} ms</strong> vs ${fmtMsExact(baseSum)} ms ${srcLink ? `· ${srcLink}` : ""}</span>
        <span class="v2-summary-counts">
          <span class="v2-badge is-win">${wpl.wins} faster</span>
          <span class="v2-badge is-parity">${wpl.parity} parity</span>
          <span class="v2-badge is-loss">${wpl.losses} slower</span>
        </span>
      </div>
      <div class="scroll"><table class="sql-table">
        <thead><tr>
          <th scope="col">Query</th>
          <th scope="col">Baseline ms</th>
          <th scope="col">ScanDAL ms</th>
          <th scope="col">ScanDAL / Baseline</th>
        </tr></thead>
        <tbody>${tbodyHtml}</tbody>
      </table></div>`;

      // Bind segmented controls
      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state[btn.dataset.seg] = btn.dataset.val;
          if (btn.dataset.seg === "suite") state.open.clear();
          draw(`button[data-seg="${btn.dataset.seg}"][data-val="${btn.dataset.val}"]`);
        });
      }
      // Bind selects with focus restoration
      for (const sel of root.querySelectorAll("select[data-ctl]")) {
        sel.addEventListener("change", () => {
          state[sel.dataset.ctl] = sel.value;
          draw(`select[data-ctl="${sel.dataset.ctl}"]`);
        });
      }
      // Bind toggle buttons (aria-expanded ONLY on button!)
      for (const btn of root.querySelectorAll("button.sql-toggle")) {
        btn.addEventListener("click", e => {
          e.stopPropagation();
          const q = btn.dataset.q;
          if (state.open.has(q)) state.open.delete(q);
          else state.open.add(q);
          draw(`button.sql-toggle[data-q="${q}"]`);
        });
      }
      // Row click convenience (delegates to button toggle & restores focus)
      for (const tr of root.querySelectorAll("tr.sql-row")) {
        tr.addEventListener("click", () => {
          const q = tr.dataset.qrow;
          if (state.open.has(q)) state.open.delete(q);
          else state.open.add(q);
          draw(`button.sql-toggle[data-q="${q}"]`);
        });
      }
      restoreFocus(root, focusSelector);
    }

    controllers.sql = next => {
      if (next.suite) state.suite = next.suite;
      if (next.host) state.host = next.host;
      if (next.format) state.format = next.format;
      state.open.clear();
      draw();
    };

    draw();
  }

  // =========================================================================
  // Pillar 2: Storage & I/O Adaptation (#storage)
  // =========================================================================
  function renderLatencySweep() {
    const root = document.querySelector("[data-v2-latency]");
    if (!root) return;
    const data = V2.storage.latency_sweep;
    const ds = getDataset(data.dataset_id);
    const state = { query: data.queries[0], idx: data.ttfb_ms.length - 1 };

    const engines = [
      { key: "scandal-df-vx", label: "ScanDAL Vortex", color: SERIES_COLORS.accent, primary: true, fmtBytes: ds.vortex_bytes, base: "vortex-datafusion" },
      { key: "vortex-datafusion", label: "Vortex v1", color: SERIES_COLORS.accentPair, dash: "dotted", fmtBytes: ds.vortex_bytes, base: null },
      { key: "scandal-df-pq", label: "ScanDAL Parquet", color: SERIES_COLORS.teal, primary: true, fmtBytes: ds.parquet_bytes, base: "df-parquet" },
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
            vs = `<span class="${p.warm_ms < bp.warm_ms * (1 - BAND) ? "v2-win" : p.warm_ms > bp.warm_ms * (1 + BAND) ? "v2-loss" : "v2-muted"}">${fmtSpeed(bp.warm_ms, p.warm_ms)}</span>`;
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

  function renderS3Work() {
    const root = document.querySelector("[data-v2-s3work]");
    if (!root) return;
    const notes = {
      "CB-Q24": ["Zone ordering satisfies LIMIT 10 early, avoiding the rest of the file.", "explainer/patterns.html#topk"],
      "CB-Q2": ["Same GETs and bytes, driven by far higher parallel I/O concurrency.", "explainer/evidence.html#measured-overlap"],
      "H-Q6": ["Range coalescing trades modest extra bytes to cut round trips in half.", "explainer/io.html#coalesce"],
    };
    const series = [
      { key: "base", label: "Baseline", color: SERIES_COLORS.muted },
      { key: "scan", label: "ScanDAL", color: SERIES_COLORS.accent, strong: true },
    ];
    root.innerHTML = V2.storage.s3_work.items.map(item => {
      const [bMs, bHead, bGet, bBytes, bPeak] = item.baseline;
      const [sMs, sHead, sGet, sBytes, sPeak] = item.scandal;
      const gain = fmtSpeed(bMs, sMs);
      const cls = classify(sMs / bMs);
      const [takeaway, href] = notes[item.query] || ["", null];
      return `<div class="v2-card">
        <div class="v2-card-head">
          <div>
            <span class="v2-card-title">${esc(item.query)} · ${esc(item.title)}</span>
            <span class="v2-card-sub"> (${esc(item.format)})</span>
          </div>
          <span class="v2-badge is-${cls}">${esc(gain)}</span>
        </div>
        ${renderPairedBars([{
          label: `${item.format} reader`,
          sub: `${fmtBytes(item.file_bytes)} file`,
          values: [
            { key: "base", value: bMs, text: `${fmtMs(bMs)} ms` },
            { key: "scan", value: sMs, text: `${fmtMs(sMs)} ms` },
          ],
        }], { series, compact: true, valueWidth: "5.2rem" })}
        <div class="storage-metrics">
          <div class="storage-metric"><span>HEAD requests</span><strong>${sHead} <em>vs ${bHead}</em></strong></div>
          <div class="storage-metric"><span>GET requests</span><strong>${sGet} <em>vs ${bGet}</em></strong></div>
          <div class="storage-metric"><span>Bytes (% of file)</span><strong>${fmtBytes(sBytes)} (${fmtPctOf(sBytes, item.file_bytes)}) <em>vs ${fmtBytes(bBytes)}</em></strong></div>
          <div class="storage-metric"><span>Peak in-flight</span><strong>${sPeak} <em>vs ${bPeak}</em></strong></div>
        </div>
        ${takeaway ? `<p class="storage-takeaway">${esc(takeaway)}${href ? ` <a href="${esc(href)}">Details →</a>` : ""}</p>` : ""}
      </div>`;
    }).join("") + `<p class="v2-tbl-note">Source: <a href="${esc(V2.storage.s3_work.source)}">Simulated 30 ms S3 manifest</a>.</p>`;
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
      "scandal-df-pq+opt": "ScanDAL Parquet (+opt)",
      "vortex-datafusion": "Vortex v1",
      "scandal-df-vx+opt": "ScanDAL Vortex (+opt)",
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
      { key: "scandal_db", label: "ScanDAL .duckdb", color: SERIES_COLORS.purple },
      { key: "scandal_pq", label: "ScanDAL .parquet", color: SERIES_COLORS.teal },
      { key: "scandal_vx", label: "ScanDAL .vortex", color: SERIES_COLORS.accent, strong: true },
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
      <span>Total (5 queries): ScanDAL Vortex <strong>${fmtMs(t.scandal_vx.ms)} ms (${t.scandal_vx.gets}G)</strong> vs <code>.duckdb</code> <strong>${fmtMs(t.duckdb_db.ms)} ms (${t.duckdb_db.gets}G)</strong> · <code>.parquet</code> <strong>${fmtMs(t.duckdb_pq.ms)} ms (${t.duckdb_pq.gets}G)</strong></span>
      <span class="v2-card-sub"><a href="${esc(data.source)}">Raw log</a></span>
    </div>
    ${renderPairedBars(barRows, { series, unit: "ms (GETs) · cold data / warm catalog", valueWidth: "7.3rem" })}
    <p class="v2-tbl-note">Fair cold-data / warm-catalog isolation on simulated 30 ms object storage (100 MiB/s) across TPC-H SF1.</p>`;
  }

  function renderTaxiShift() {
    const root = document.querySelector("[data-v2-taxi]");
    const noteEl = document.querySelector("[data-v2-cloud-note]");
    if (noteEl) noteEl.textContent = V2.meta.cloud_note;
    if (!root) return;
    const data = V2.storage.taxi_shift;
    const state = { pattern: 0 };
    const series = [
      { key: "base", label: "Baseline", color: SERIES_COLORS.muted },
      { key: "scan", label: "ScanDAL", color: SERIES_COLORS.accent, strong: true },
    ];

    function draw(focusSel = null) {
      const pi = state.pattern;
      const buildRows = storeKey => COL_KEYS.map(([h, f, hl, fl]) => {
        const [b, s] = data.pairs[`${h}-${f}`][storeKey][pi];
        return {
          label: `${hl} ${fl}`,
          values: [
            { key: "base", value: b, text: b == null ? "N/A" : `${fmtMs(b)} ms` },
            { key: "scan", value: s, text: `${fmtMs(s)} ms` },
          ],
        };
      });

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">${segGroup("Taxi pattern", "pattern", data.patterns.map((p, i) => [String(i), p]), String(state.pattern))}</div>
        <span class="v2-card-sub"><a href="${esc(data.source)}">Run manifest</a></span>
      </div>
      ${renderFootprint(data.dataset_id, "public S3 mirror")}
      <div class="v2-two-col">
        <div>
          <h4 class="v2-subhead">Local NVMe</h4>
          ${renderPairedBars(buildRows("local"), { series, compact: true, valueWidth: "5.2rem" })}
        </div>
        <div>
          <h4 class="v2-subhead">Live public AWS S3</h4>
          ${renderPairedBars(buildRows("s3"), { series, compact: true, valueWidth: "5.2rem" })}
        </div>
      </div>`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state.pattern = Number(btn.dataset.val);
          draw(`button[data-seg="pattern"][data-val="${state.pattern}"]`);
        });
      }
      restoreFocus(root, focusSel);
    }
    draw();
  }

  // =========================================================================
  // Pillar 3: Scaling, Layout & Memory (#scaling)
  // =========================================================================
  function renderCoreScaling() {
    const root = document.querySelector("[data-v2-cores]");
    if (!root) return;
    const data = V2.scaling.pinned_cores;
    const state = {
      host: "duck",
      format: "vx",
      query: "SF10",
      metric: "speed",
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
        { key: "scan", label: "ScanDAL", color: SERIES_COLORS.accent, primary: true, values: scanVals, raw: qObj.scandal },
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
      <p class="v2-tbl-note">Dashed diagonal marks linear speedup. Runs above 8 cores span two NUMA nodes. Sources: <a href="${esc(data.sources.duck)}">DuckDB CSV</a> · <a href="${esc(data.sources.df)}">DataFusion CSV</a>.</p>`;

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

    controllers.cores = next => {
      if (next.host) state.host = next.host;
      if (next.format) state.format = next.format;
      if (next.query) state.query = next.query;
      if (typeof next.coreIdx === "number") state.coreIdx = next.coreIdx;
      draw();
    };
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

    controllers.rg = next => {
      if (next.host) state.host = next.host;
      if (next.format) state.format = next.format;
      draw();
    };
    draw();
  }

  function renderWideSchema() {
    const root = document.querySelector("[data-v2-wide]");
    if (!root) return;
    const data = V2.scaling.wide_schema;
    const series = [
      { key: "parquet-rs", label: "parquet-rs", color: SERIES_COLORS.muted },
      { key: "scandal-pq", label: "ScanDAL Parquet", color: SERIES_COLORS.teal, strong: true },
      { key: "vortex-v1", label: "vortex-v1", color: SERIES_COLORS.warm },
      { key: "vortex-v2", label: "vortex-v2", color: SERIES_COLORS.accentPair },
      { key: "scandal-vortex", label: "ScanDAL Vortex", color: SERIES_COLORS.accent, strong: true },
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
      { key: "scandal-pq(64M)", label: "ScanDAL PQ (64M)", color: SERIES_COLORS.teal },
      { key: "scandal-pq(128M)", label: "ScanDAL PQ (128M)", color: SERIES_COLORS.green },
      { key: "scandal-vx(64M)", label: "ScanDAL VX (64M)", color: SERIES_COLORS.accentPair },
      { key: "scandal-vx(128M)", label: "ScanDAL VX (128M)", color: SERIES_COLORS.accent, strong: true },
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
      { key: "scandal-vx-adaptive", label: "ScanDAL VX (adaptive)", color: SERIES_COLORS.accent, primary: true, fileBytes: ds.vortex_bytes },
      { key: "scandal-vx-eager", label: "ScanDAL VX (eager)", color: SERIES_COLORS.accentPair, dash: "dashed", fileBytes: ds.vortex_bytes },
      { key: "scandal-vx-late", label: "ScanDAL VX (late)", color: SERIES_COLORS.purple, dash: "dotted", fileBytes: ds.vortex_bytes },
      { key: "scandal-pq", label: "ScanDAL PQ", color: SERIES_COLORS.teal, primary: true, fileBytes: ds.parquet_bytes },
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
      sc_pq: { key: "sc_pq", label: "ScanDAL Parquet", color: SERIES_COLORS.teal, strong: true },
      vx_v1: { key: "vx_v1", label: "Vortex v1", color: SERIES_COLORS.accentPair },
      sc_vx: { key: "sc_vx", label: "ScanDAL Vortex", color: SERIES_COLORS.accent, strong: true },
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
      ${gm ? `<div class="v2-summary-bar"><span>${esc(state.format === "vx" ? "Vortex" : "Parquet")} geomean: <strong>${gm.toFixed(3)}×</strong></span><span class="v2-badge is-${classify(gm)}">${items.filter(r => r[scanKey].ms < r[baseKey].ms * (1 - BAND)).length}/${items.length} faster</span></div>` : ""}
      ${sections}`;

      for (const btn of root.querySelectorAll("button[data-seg]")) {
        btn.addEventListener("click", () => {
          state[btn.dataset.seg] = btn.dataset.val;
          draw(`button[data-seg="${btn.dataset.seg}"][data-val="${btn.dataset.val}"]`);
        });
      }
      restoreFocus(root, focusSel);
    }

    controllers.hippodrome = next => {
      if (next.store) state.store = next.store;
      if (next.format) state.format = next.format;
      draw();
    };
    draw();
  }

  function renderPushdowns() {
    const root = document.querySelector("[data-v2-pushdowns]");
    if (!root) return;
    const data = V2.primitives.pushdowns;
    const state = { store: "s3_30ms" };
    const series = [
      { key: "df", label: "df-parquet", color: SERIES_COLORS.muted },
      { key: "pq_def", label: "ScanDAL PQ (default)", color: SERIES_COLORS.accentPair },
      { key: "pq_opt", label: "ScanDAL PQ (+rules)", color: SERIES_COLORS.teal, strong: true },
      { key: "vx_def", label: "ScanDAL VX (default)", color: SERIES_COLORS.warm },
      { key: "vx_opt", label: "ScanDAL VX (+rules)", color: SERIES_COLORS.accent, strong: true },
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
      { key: "scandal-pq (shredded)", label: "ScanDAL PQ (shredded)", color: SERIES_COLORS.teal, strong: true },
      { key: "scandal-vx (always-late)", label: "ScanDAL VX (always-late)", color: SERIES_COLORS.accentPair },
      { key: "scandal-vx (adaptive)", label: "ScanDAL VX (adaptive)", color: SERIES_COLORS.accent, strong: true },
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
            { key: "sc", label: "ScanDAL + Vortex passthrough", color: SERIES_COLORS.accent, strong: true },
          ];
          const barRows = [];
          for (const policy of ["KeepAll", "LWW"]) {
            for (const pct of [20, 50, 80]) {
              const df = rows.find(r => r.policy === policy && r.disjoint_pct === pct && r.compactor.startsWith("DataFusion"));
              const sc = rows.find(r => r.policy === policy && r.disjoint_pct === pct && r.compactor.startsWith("ScanDAL"));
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
      { label: "ScanDAL PQ Uncached", sub: "0 MiB cache", values: [{ key: "p50", value: pqUnc.p50_ms, text: `${fmtMs(pqUnc.p50_ms)} ms`, meta: `(${pqUnc.gets}G, ${pqUnc.read_mib} MiB)` }] },
      { label: "ScanDAL VX Uncached", sub: "0 MiB cache", values: [{ key: "p50", value: vxUnc.p50_ms, text: `${fmtMs(vxUnc.p50_ms)} ms`, meta: `(${vxUnc.gets}G, ${vxUnc.read_mib} MiB)` }] },
      { label: "ScanDAL PQ + S3-FIFO", sub: `${pqHit.hit_pct}% warm hit rate`, values: [{ key: "p50", value: pqHit.p50_ms, text: `${fmtMs(pqHit.p50_ms)} ms`, meta: `(${pqHit.gets}G, ${pqHit.read_mib} MiB)` }] },
      { label: "ScanDAL VX + S3-FIFO", sub: `${vxHit.hit_pct}% warm hit rate`, values: [{ key: "p50", value: vxHit.p50_ms, text: `${fmtMs(vxHit.p50_ms)} ms`, meta: `(${vxHit.gets}G, ${vxHit.read_mib} MiB)` }] },
    ];

    root.innerHTML = `${renderFootprint(data.dataset_id, "6 MiB S3-FIFO + 2 MiB pinned")}
      <div class="v2-block">${renderPairedBars(barRows, { series, valueWidth: "10.6rem" })}</div>
      <p class="v2-tbl-note">Chart plots steel-manned <code>parquet-rs-concurrent</code> (${fmtMs(pqConc.p50_ms)} ms p50) so ScanDAL bars remain legible; sequential <code>parquet-rs-stream</code> (${fmtMs(pqStream.p50_ms)} ms p50, ${pqStream.gets}G) is listed in the table below.</p>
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

  function renderIcebergDeletes() {
    const root = document.querySelector("[data-v2-iceberg]");
    if (!root) return;
    const data = V2.primitives.iceberg_deletes;
    const ds = getDataset(data.dataset_id);
    const state = { store: "s3_30ms", idx: data.delete_pcts.length - 1 };

    function draw(focusSel = null) {
      const sData = data.stores[state.store];
      const xLabels = data.delete_pcts.map(p => `${p}%`);
      const series = [
        { key: "scandal-iceberg", label: "ScanDAL delete pushdown", color: SERIES_COLORS.accent, primary: true, values: sData["scandal-iceberg"].map(p => p.ms), points: sData["scandal-iceberg"] },
        { key: "native-post-filter", label: "Native post-filter", color: SERIES_COLORS.muted, dash: "dashed", values: sData["native-post-filter"].map(p => p.ms), points: sData["native-post-filter"] },
      ];

      root.innerHTML = `<div class="v2-toolbar">
        <div class="v2-toolbar-group">${segGroup("Store", "store", [["s3_30ms", "Simulated 30 ms S3"], ["nvme", "Local NVMe"]], state.store)}</div>
        <span class="v2-card-sub"><a href="${esc(data.source)}">Raw log</a></span>
      </div>
      ${renderFootprint(data.dataset_id)}
      <div class="v2-sweep-wrap">
        <svg class="v2-sweep-svg" role="img" aria-label="Iceberg positional delete sweep chart"></svg>
        <div class="scroll"><table class="v2-sweep-table">
          <thead><tr>
            <th scope="col"><select class="v2-select v2-sweep-select" aria-label="Inspect delete density">${
              xLabels.map((l, i) => `<option value="${i}"${i === state.idx ? " selected" : ""}>${l} deleted</option>`).join("")
            }</select></th>
            <th scope="col">Elapsed ms</th>
            <th scope="col">GETs</th>
            <th scope="col">Bytes (% of dataset)</th>
            <th scope="col">Surviving rows</th>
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
          const bytesStr = p.bytes > 0 ? `${fmtBytes(p.bytes)} (${fmtPctOf(p.bytes, ds.parquet_bytes)})` : "—";
          return [fmtMs(p.ms), p.gets > 0 ? fmtInt(p.gets) : "—", bytesStr, fmtInt(p.rows)];
        },
      });
      restoreFocus(root, focusSel);
    }
    draw();
  }

  // =========================================================================
  // Pillar 5: Multi-Query Runtime & Caching (#runtime)
  // =========================================================================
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

  function renderMethod() {
    const root = document.querySelector("[data-v2-method]");
    if (!root) return;
    const namingHtml = Object.entries(V2.meta.naming)
      .map(([k, v]) => `<code>${esc(k)}</code> = ${esc(v)}`)
      .join(" · ");
    root.innerHTML = `
      <dt>Naming convention</dt><dd>${namingHtml}</dd>
      <dt>Hardware &amp; build</dt><dd>${esc(V2.meta.hardware)} · revision <code>${esc(V2.meta.revision)}</code> · ${esc(V2.meta.date)}. Release binaries built with the repo’s standard profile; CPU profiling uses <code>samply</code> on isolated runs.</dd>
      <dt>Parity band</dt><dd>Time ratios within <strong>±${BAND_PCT}%</strong> (${(1 - BAND).toFixed(2)}×–${(1 + BAND).toFixed(2)}×) are classified as parity rather than a win or loss.</dd>
      <dt>Live cloud caveat</dt><dd>${esc(V2.meta.cloud_note)}</dd>
      <dt>Steel-manned baselines</dt><dd>DataFusion native Parquet uses filter/projection pushdown. DuckDB native Parquet and Vortex v1 run unaltered against the exact same input files. Point-lookup baselines include both sequential streaming and concurrent row-group <code>parquet-rs</code> with <code>PageIndexPolicy::Required</code>.</dd>
      <dt>Manifest &amp; source</dt><dd><a href="${esc(V2.meta.manifest)}">${esc(V2.meta.manifest)}</a> (SHA-256 pinned logs under <code>${esc(V2.meta.source_dir)}</code>).</dd>
    `;
  }

  // ---------- Boot ----------
  renderOverview();
  renderSqlWorkbench();
  renderLatencySweep();
  renderS3Work();
  renderColdNvme();
  renderDuckS3FiveWay();
  renderTaxiShift();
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
  renderIcebergDeletes();
  renderRuntime();
  renderKvCache();
  renderDatasets();
  renderMethod();
})();
