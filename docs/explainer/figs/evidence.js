// evidence.html figure: F9.1 fig-bench-explorer, per-query TPC-H SF=1 wall time and speedup.
// Reads data.js tpch.perQuery only. A value that no source records is drawn as "not recorded",
// never interpolated.
(function () {
  "use strict";

  var SERIES = ["scandal-df-vx", "scandal-df-pq", "df-parquet"];
  var SHORT = { "scandal-df-vx": "Vortex", "scandal-df-pq": "Parquet", "df-parquet": "DataFusion" };
  var DEFAULT_ROW = 5; // Q6

  function num(v) { return typeof v === "number" && isFinite(v) ? v : null; }

  // Row: {label, full, time: [pt], speed: [pt]}, pt = {id, v}. In the speedup view the baseline sits at 1x,
  // so every view draws the same three series and the legend never changes.
  function tpchRows(D, medium) {
    return D.tpch.perQuery.map(function (r) {
      var s = r[medium] || {}, base = num(s.df_parquet_ms);
      return {
        label: "Q" + r.q, full: "TPC-H SF=1 Q" + r.q,
        time: [{ id: SERIES[0], v: num(s.vx_ms) }, { id: SERIES[1], v: num(s.pq_ms) }, { id: SERIES[2], v: base }],
        speed: [{ id: SERIES[0], v: num(s.speedup_vx) }, { id: SERIES[1], v: num(s.speedup_pq) }, { id: SERIES[2], v: base === null ? null : 1 }]
      };
    });
  }

  if (typeof module !== "undefined" && module.exports) module.exports = { tpchRows: tpchRows };
  if (typeof Fig === "undefined" || typeof document === "undefined") return;

  function tickText(metric, t) {
    if (metric === "time") return t >= 1000 ? Fig.fmt.num(t / 1000, 0) + " s" : t < 1 ? Fig.fmt.num(t * 1000, 0) + " µs" : Fig.fmt.num(t, 0) + " ms";
    return Fig.fmt.num(t, t < 1 ? 1 : 0) + "×";
  }
  function fmtVal(metric, v) { return metric === "time" ? Fig.fmt.ms(v) : Fig.fmt.ratio(v); }

  Fig.mount("fig-bench-explorer", function (ctx) {
    var segs = ctx.controls.querySelectorAll(".seg");
    var medium = Fig.seg(segs[0], function () { sel = null; draw(); });
    var metric = Fig.seg(segs[1], function () { draw(); });
    var sel = null, model = null;
    var ROW = 26, TOP = 40;

    Fig.legend(ctx.root, SERIES.map(function (id) { return { label: Fig.label(id), cls: Fig.seriesClass(id) }; }));

    function annotate(idx) {
      if (!model) return;
      var i = idx === null || idx === undefined ? DEFAULT_ROW : idx;
      model.rows.forEach(function (r, k) { if (r.lbl) r.lbl.setAttribute("visibility", k === i ? "visible" : "hidden"); });
      var r = model.rows[i];
      if (!r) return;
      var items = [{ label: r.label, value: "", claim: true }];
      r.pts.forEach(function (p) {
        if (p.v === null || (model.metric === "speed" && p.id === "df-parquet")) return;
        items.push({ label: SHORT[p.id], value: fmtVal(model.metric, p.v) });
      });
      if (items.length === 1) items.push({ label: "Value", value: "not recorded" });
      Fig.readout(ctx.readout, items);
    }

    function draw() {
      Fig.select(ctx.root, null);
      var m = medium.value(), met = metric.value();
      var rows = tpchRows(ctx.data, m).map(function (r) { return { label: r.label, full: r.full, pts: r[met] }; });
      var vals = [];
      rows.forEach(function (r) { r.pts.forEach(function (p) { if (p.v !== null) vals.push(p.v); }); });
      model = { rows: [], metric: met };

      var lo = vals.length ? Math.pow(10, Math.floor(Math.log10(Math.min.apply(null, vals)))) : 1;
      var hi = vals.length ? Math.pow(10, Math.ceil(Math.log10(Math.max.apply(null, vals) * 1.0001))) : 10;
      if (hi <= lo) hi = lo * 10;
      var W = Math.max(1, ctx.stage.clientWidth), H = TOP + rows.length * ROW + 10;
      var el = Fig.svg(ctx.stage, W, H);
      el.svg.style.height = H + "px";
      var padL = W < 560 ? 44 : 64, padR = 16;
      var x = Fig.scale.log([lo, hi], [padL, W - padR]);

      var axis = el("g", { "class": "axis" });
      x.ticks().forEach(function (t) {
        el("line", { x1: x(t), x2: x(t), y1: TOP - 6, y2: H - 6, "class": "grid" }, el("g", { "class": "grid" }));
        el("text", { x: x(t), y: 16, "text-anchor": "middle", "class": "mono", style: "font-size:10px", text: tickText(met, t) }, axis);
      });
      if (met === "speed") el("line", { x1: x(1), x2: x(1), y1: TOP - 6, y2: H - 6, "class": "rule" });
      el("text", { x: padL, y: 32, "class": "mono", style: "font-size:10px", text: met === "time" ? "wall time, log scale" : "speedup, log scale" });

      rows.forEach(function (r, k) {
        var y = TOP + k * ROW, cy = y + ROW / 2;
        var g = el("g", { "class": "bx-row", "data-i": k, role: "group", "aria-label": r.full });
        el("rect", { x: 2, y: y, width: W - 4, height: ROW - 2, "class": "is-track", opacity: 0 }, g);
        el("text", { x: 8, y: cy + 4, "class": "ink", text: r.label }, g);
        var have = r.pts.filter(function (p) { return p.v !== null; }), lbl = null;
        if (!have.length) {
          el("text", { x: padL + 6, y: cy + 4, "class": "mono", style: "font-size:10px", text: "not recorded" }, g);
        } else {
          var xs = have.map(function (p) { return x(p.v); });
          el("line", { x1: Math.min.apply(null, xs), x2: Math.max.apply(null, xs), y1: cy, y2: cy, "class": "line is-track", "stroke-width": 2 }, g);
          have.forEach(function (p, j) { el("circle", { cx: xs[j], cy: cy, r: 5, "class": Fig.seriesClass(p.id) }, g); });
          lbl = el("g", { visibility: "hidden", "pointer-events": "none" }, g);
          have.map(function (p, j) { return j; }).sort(function (a, b) { return xs[a] - xs[b]; }).forEach(function (j, n) {
            var tx = Math.max(padL + 24, Math.min(W - 30, xs[j]));
            el("text", { x: tx, y: n % 2 ? cy + 17 : cy - 8, "text-anchor": "middle", "class": "mono ink halo", style: "font-size:10px", text: fmtVal(met, have[j].v) }, lbl);
          });
        }
        model.rows[k] = { lbl: lbl, pts: r.pts, label: r.label };
      });

      Fig.selectable(ctx.root, el.svg.querySelectorAll(".bx-row"));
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
