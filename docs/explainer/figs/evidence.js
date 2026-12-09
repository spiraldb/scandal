// evidence.html figures: F8.1 fig-gets-vs-time and F8.2 fig-bench-explorer.
// Both read data.js only (tpch.perQuery, suites.parquet_vs_parquet_rs, suites.vortex_standalone, canon).
// Per-query arrays are sparse in places: a value that no source records is drawn as "not recorded",
// never interpolated. GET counts are coalesced requests on both sides (see the method section).
(function () {
  "use strict";

  // ------------------------------------------------------------------ data adapters (pure)
  var MISSING = null;
  function num(v) { return typeof v === "number" && isFinite(v) ? v : MISSING; }
  function pt(id, v, o) { o = o || {}; return { id: id, v: num(v), derived: !!o.derived, cls: o.cls, name: o.name }; }
  function ratioPts(claim, bases) {
    // bases: [{id, v}] -> baseline / claim, derived from the two wall times
    return bases.map(function (b) { return pt(b.id, claim !== null && b.v !== null && claim > 0 ? b.v / claim : null, { derived: true }); });
  }

  // Row: {label, full, run, time: [pt], gets: [pt], speed: [pt]}. Speed points are coloured by the scan-engine
  // format they measure, and the legend names the baseline.
  function tpchRows(D, medium) {
    return D.tpch.perQuery.map(function (r) {
      var s = r[medium] || {}, row = { label: "Q" + r.q, full: "TPC-H SF=1 Q" + r.q, run: r.run || "no run recorded" };
      row.time = [pt("scandal-df-vx", s.vx_ms), pt("scandal-df-pq", s.pq_ms), pt("df-parquet", s.df_parquet_ms)];
      row.gets = medium === "s3" ? [pt("scandal-df-vx", s.vx_gets), pt("scandal-df-pq", s.pq_gets), pt("df-parquet", s.df_parquet_gets)] : [];
      row.speed = [
        pt("scandal-df-vx", s.speedup_vx, { name: "ScanDAL · Vortex over DataFusion Parquet" }),
        pt("scandal-df-pq", s.speedup_pq, { name: "ScanDAL · Parquet over DataFusion Parquet" })
      ];
      return row;
    });
  }

  function standaloneRows(D, medium) {
    var out = [];
    function add(group, engId, defaultBase) {
      group.cases.forEach(function (c) {
        var base = defaultBase;
        if (/vs vortex-v2/.test(c.base_note || "")) base = "vortex-v2";
        if (c.id === "wide_1k" && medium === "s3") base = "parquet-rs";
        if (c.id === "wide_1k" && medium === "nvme") base = "vortex-v2";
        var e = medium === "s3" ? c.s3_ms : c.nvme_ms, b = medium === "s3" ? c.s3_base_ms : c.nvme_base_ms;
        out.push({ label: c.id, full: c.label, run: "standalone reader run", time: [pt(engId, e), pt(base, b)],
          gets: medium === "s3" ? [pt(engId, c.s3_gets), pt(base, c.s3_base_gets)] : [],
          speed: ratioPts(num(e), [{ id: base, v: num(b) }]) });
      });
    }
    add(D.suites.parquet_vs_parquet_rs, "scandal-pq-vs-parquet-rs", "parquet-rs");
    add(D.suites.vortex_standalone, "scandal-vortex", "vortex-v1");
    return out;
  }

  var SUITES = {
    tpch: { rows: tpchRows, def: 5 },
    standalone: { rows: standaloneRows, def: 0 }
  };

  // Spearman rank correlation with average ranks for ties.
  function ranks(a) {
    var s = a.map(function (v, i) { return [v, i]; }).sort(function (p, q) { return p[0] - q[0]; }), r = [], i = 0;
    while (i < s.length) {
      var j = i;
      while (j + 1 < s.length && s[j + 1][0] === s[i][0]) j++;
      for (var k = i; k <= j; k++) r[s[k][1]] = (i + j) / 2 + 1;
      i = j + 1;
    }
    return r;
  }
  function spearman(xs, ys) {
    var a = ranks(xs), b = ranks(ys), n = a.length, ma = 0, mb = 0, i;
    for (i = 0; i < n; i++) { ma += a[i]; mb += b[i]; }
    ma /= n; mb /= n;
    var sab = 0, sa = 0, sb = 0;
    for (i = 0; i < n; i++) { sab += (a[i] - ma) * (b[i] - mb); sa += (a[i] - ma) * (a[i] - ma); sb += (b[i] - mb) * (b[i] - mb); }
    return sab / Math.sqrt(sa * sb);
  }

  // The scatter pairs the Parquet file's GET reduction with its speedup, both against DataFusion Parquet on
  // the same file, which is how evidence.gets_scatter.rho is defined.
  function scatterPoints(D) {
    var pts = [];
    D.tpch.perQuery.forEach(function (r) {
      var s = r.s3 || {}, g = num(s.pq_gets), b = num(s.df_parquet_gets), t = num(s.pq_ms), u = num(s.df_parquet_ms);
      if (g === null || b === null || t === null || u === null || g <= 0 || t <= 0) return;
      pts.push({ q: r.q, x: b / g, y: u / t, base: b, gets: g, ms: t, baseMs: u, run: r.run || "" });
    });
    return pts;
  }

  if (typeof module !== "undefined" && module.exports) module.exports = { SUITES: SUITES, spearman: spearman, scatterPoints: scatterPoints };
  if (typeof Fig === "undefined" || typeof document === "undefined") return;

  // ------------------------------------------------------------------ helpers
  function clsOf(p) { return p.cls || Fig.seriesClass(p.id); }
  function nameOf(p) { return p.name || Fig.label(p.id, { short: true }); }
  function longOf(p) { return p.name || Fig.label(p.id); }
  function tickText(metric, t) {
    if (metric === "time") return t >= 1000 ? Fig.fmt.num(t / 1000, 0) + " s" : t < 1 ? Fig.fmt.num(t * 1000, 0) + " µs" : Fig.fmt.num(t, 0) + " ms";
    if (metric === "gets") return Fig.fmt.int(t);
    return Fig.fmt.num(t, t < 1 ? 1 : 0) + "×";
  }
  function fmtVal(metric, v) {
    if (metric === "time") return Fig.fmt.ms(v);
    if (metric === "gets") return Fig.fmt.int(v) + (v === 1 ? " GET" : " GETs");
    return Fig.fmt.ratio(v);
  }

  // ------------------------------------------------------------------ F8.1 fig-gets-vs-time
  Fig.mount("fig-gets-vs-time", function (ctx) {
    var pts = scatterPoints(ctx.data), total = ctx.data.tpch.perQuery.length, shown = null;
    var rho = ctx.data.canon["evidence.gets_scatter.rho"];
    var NAMED = { 4: 1, 6: 1, 13: 1, 14: 1, 19: 1 };

    function readout(p) {
      if (!p) {
        Fig.readout(ctx.readout, [
          { label: "Rank correlation", value: rho ? rho.text : "", claim: true },
          { label: "Queries plotted", value: pts.length + " of " + total },
          { note: "Left of the dashed line the ScanDAL Parquet path sends more GETs than DataFusion Parquet does, as Q4 and Q6 do, and is still faster. Hover or focus a dot for its values." }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: "TPC-H Q" + p.q, value: "", claim: p.q === 6 },
        { label: "GETs", value: Fig.fmt.int(p.base) + " to " + Fig.fmt.int(p.gets) },
        { label: "GET ratio", value: Fig.fmt.ratio(p.x, p.x < 10 ? 2 : p.x < 100 ? 1 : 0) },
        { label: "Time", value: Fig.fmt.ms(p.baseMs) + " to " + Fig.fmt.ms(p.ms) },
        { label: "Speedup", value: Fig.fmt.ratio(p.y) }
      ]);
    }

    function draw() {
      Fig.select(ctx.root, null);
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h, narrow = W < 560;
      var padL = narrow ? 44 : 58, padR = 18, padT = 14, padB = 44;
      var x = Fig.scale.log([0.1, 100], [padL, W - padR]), y = Fig.scale.log([1, 20], [H - padB, padT]);
      [1, 2, 5, 10, 20].forEach(function (t) {
        el("line", { x1: padL, x2: W - padR, y1: y(t), y2: y(t), "class": "grid" }, el("g", { "class": "grid" }));
        el("text", { x: padL - 6, y: y(t) + 4, "text-anchor": "end", "class": "mono", style: "font-size:10px", text: t + "×" });
      });
      [0.1, 1, 10, 100].forEach(function (t) {
        el("line", { x1: x(t), x2: x(t), y1: padT, y2: H - padB, "class": t === 1 ? "rule dashed" : "grid" }, el("g", { "class": "grid" }));
        el("text", { x: x(t), y: H - padB + 16, "text-anchor": "middle", "class": "mono", style: "font-size:10px", text: t + "×" });
      });
      el("text", { x: (padL + W - padR) / 2, y: H - 6, "text-anchor": "middle", "class": "mono", style: "font-size:10px", text: narrow ? "GET reduction (log, 1× = equal)" : "GET reduction against DataFusion Parquet (log scale, 1× = equal)" });
      el("text", { x: 12, y: (padT + H - padB) / 2, "text-anchor": "middle", "class": "mono", style: "font-size:10px", transform: "rotate(-90 12 " + (padT + H - padB) / 2 + ")", text: "speedup (log scale)" });
      var groups = [];
      pts.forEach(function (p) {
        var g = el("g", { "class": "gv-dot", "data-q": p.q, role: "img", "aria-label": "TPC-H Q" + p.q + ": " + Fig.fmt.ratio(p.x) + " GET ratio, " + Fig.fmt.ratio(p.y) + " faster" });
        el("circle", { cx: x(p.x), cy: y(p.y), r: 11, "class": "is-track", opacity: 0 }, g);
        el("circle", { cx: x(p.x), cy: y(p.y), r: 5.5, "class": p.q === 6 ? "is-claim" : "is-keep" }, g);
        groups.push(g);
        if (NAMED[p.q]) {
          var right = p.x > 20;
          el("text", { x: x(p.x) + (right ? -9 : 9), y: y(p.y) + 4, "text-anchor": right ? "end" : "start", "class": "mono ink", style: "font-size:11px", text: "Q" + p.q }, g);
        }
      });
      Fig.selectable(ctx.root, groups);
      readout(shown);
    }

    ctx.root.addEventListener("fig:select", function (ev) {
      var n = ev.detail, q = n ? Number(n.getAttribute("data-q")) : null;
      shown = null;
      pts.forEach(function (p) { if (p.q === q) shown = p; });
      readout(shown);
    });
    return draw;
  });

  // ------------------------------------------------------------------ F8.2 fig-bench-explorer
  Fig.mount("fig-bench-explorer", function (ctx) {
    var segs = ctx.controls.querySelectorAll(".seg");
    var suite = Fig.seg(segs[0], function () { sel = null; draw(); });
    var medium = Fig.seg(segs[1], function () { sel = null; draw(); });
    var metric = Fig.seg(segs[2], function () { draw(); });
    var sel = null, model = null;
    var ROW = 26, TOP = 40;

    function annotate(idx) {
      if (!model) return;
      var i = idx === null || idx === undefined ? model.def : idx;
      model.rows.forEach(function (r, k) { if (r.lbl) r.lbl.setAttribute("visibility", k === i ? "visible" : "hidden"); });
      var r = model.rows[i];
      if (!r) return;
      var items = [], any = false;
      r.pts.forEach(function (p) {
        if (p.v === null) return;
        any = true;
        items.push({ label: nameOf(p) + (p.derived ? " (derived)" : ""), value: fmtVal(model.metric, p.v) });
      });
      items.unshift({ note: r.full + ". " + (any ? "" : "No value recorded for this medium and metric.") });
      items.push({ note: "Source: " + r.run + "." });
      Fig.readout(ctx.readout, items);
    }

    function draw() {
      Fig.select(ctx.root, null);
      var s = suite.value(), m = medium.value(), met = metric.value();
      var all = SUITES[s].rows(ctx.data, m);
      var rows = all.map(function (r) { return { label: r.label, full: r.full, run: r.run, pts: r[met] || [] }; });
      var vals = [];
      rows.forEach(function (r) { r.pts.forEach(function (p) { if (p.v !== null) vals.push(met === "gets" ? Math.max(p.v, 0.5) : p.v); }); });
      var def = Math.min(SUITES[s].def, rows.length - 1);
      model = { rows: [], metric: met, def: def };

      var noData = !vals.length;
      var lo = noData ? 1 : Math.pow(10, Math.floor(Math.log10(Math.min.apply(null, vals))));
      var hi = noData ? 10 : Math.pow(10, Math.ceil(Math.log10(Math.max.apply(null, vals) * 1.0001)));
      if (met === "speed") { lo = Math.min(lo, 1); }
      if (hi <= lo) hi = lo * 10;
      var W = Math.max(1, ctx.stage.clientWidth), H = TOP + rows.length * ROW + 10;
      var el = Fig.svg(ctx.stage, W, H);
      el.svg.style.height = H + "px";
      var narrow = W < 560, padL = narrow ? 70 : Math.min(260, Math.round(W * 0.34)), padR = 16;
      var x = Fig.scale.log([lo, hi], [padL, W - padR]);
      var maxCh = Math.floor((padL - 14) / 6.4);

      var ticks = x.ticks();
      var axis = el("g", { "class": "axis" });
      ticks.forEach(function (t) {
        el("line", { x1: x(t), x2: x(t), y1: TOP - 6, y2: H - 6, "class": "grid" }, el("g", { "class": "grid" }));
        el("text", { x: x(t), y: 16, "text-anchor": "middle", "class": "mono", style: "font-size:10px", text: tickText(met, t) }, axis);
      });
      if (met === "speed" && lo <= 1) el("line", { x1: x(1), x2: x(1), y1: TOP - 6, y2: H - 6, "class": "rule" });
      el("text", { x: padL, y: 32, "class": "mono", style: "font-size:10px", text: (met === "time" ? "wall time, log scale" : met === "gets" ? "object-store GETs, log scale" : "speedup over the baseline in the legend, log scale") + "   ○ derived" });

      rows.forEach(function (r, k) {
        var y = TOP + k * ROW, cy = y + ROW / 2;
        var g = el("g", { "class": "bx-row", "data-i": k, role: "group", "aria-label": r.full });
        el("rect", { x: 2, y: y, width: W - 4, height: ROW - 2, "class": "is-track", opacity: 0 }, g);
        var lab = r.label.length > maxCh ? r.label.slice(0, maxCh - 1) + "…" : r.label;
        el("text", { x: 8, y: cy + 4, "class": "ink", text: lab }, g).appendChild(Fig.el("title", { text: r.full }));
        var have = r.pts.filter(function (p) { return p.v !== null; });
        if (!have.length) {
          el("text", { x: padL + 6, y: cy + 4, "class": "mono", style: "font-size:10px", text: "not recorded" }, g);
        } else {
          var xs = have.map(function (p) { return x(met === "gets" ? Math.max(p.v, 0.5) : p.v); });
          el("line", { x1: Math.min.apply(null, xs), x2: Math.max.apply(null, xs), y1: cy, y2: cy, "class": "line is-track", "stroke-width": 2 }, g);
          have.forEach(function (p, j) {
            var cx = xs[j], c = clsOf(p);
            if (p.derived) el("circle", { cx: cx, cy: cy, r: 5, "class": "stroke " + c, "stroke-width": 2, style: "fill:var(--sp-surface-shade)" }, g);
            else el("circle", { cx: cx, cy: cy, r: 5, "class": c }, g);
          });
          var lbl = el("g", { visibility: "hidden", "pointer-events": "none" }, g), order = have.map(function (p, j) { return j; }).sort(function (a, b) { return xs[a] - xs[b]; });
          order.forEach(function (j, n) {
            var p = have[j], tx = Math.max(padL + 24, Math.min(W - 30, xs[j]));
            el("text", { x: tx, y: n % 2 ? cy + 17 : cy - 8, "text-anchor": "middle", "class": "mono ink halo", style: "font-size:10px", text: fmtVal(met, p.v) }, lbl);
          });
          model.rows[k] = { lbl: lbl, pts: r.pts, full: r.full, run: r.run };
        }
        if (!model.rows[k]) model.rows[k] = { lbl: null, pts: r.pts, full: r.full, run: r.run };
      });

      var seen = {}, items = [];
      rows.forEach(function (r) { r.pts.forEach(function (p) { if (p.v === null) return; var key = clsOf(p) + "|" + longOf(p); if (!seen[key]) { seen[key] = 1; items.push({ label: met === "speed" && !p.name ? "over " + longOf(p) : longOf(p), cls: clsOf(p) }); } }); });
      Fig.legend(ctx.root, items.length ? items : [{ label: "no values recorded in this view", cls: "is-skip" }]);
      if (noData) el("text", { x: W / 2, y: H / 2, "text-anchor": "middle", text: met === "gets" && m === "nvme" ? "Request counts apply to object storage; none were recorded on local NVMe." : "No source records this view." });

      var groups = el.svg.querySelectorAll(".bx-row");
      Fig.selectable(ctx.root, groups);
      annotate(sel);
    }

    ctx.root.addEventListener("fig:select", function (ev) {
      var n = ev.detail;
      sel = n ? Number(n.getAttribute("data-i")) : null;
      annotate(sel);
    });
    return draw;
  });
})();
