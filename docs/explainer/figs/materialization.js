(function () {
  "use strict";

  // ======================================================================= F10.1
  // Q6 on the Vortex file, filter by filter. Row counts are the derived Q6 values from data.js, summed
  // over the kept zones; "decodes" is the values each step decodes. The date conjuncts are proved in on
  // the zones inside the year (chapter 6), so l_shipdate is decoded on the straddling zones only.
  // l_discount was decoded by its filter, so the projection decodes l_extendedprice alone.
  Fig.mount("fig-morsel-phases", function (ctx) {
    var C = ctx.data.canon;
    var kept = C["q6.rows_kept"].v, afterDate = C["q6.rows_date"].v;
    var afterDisc = Math.round(afterDate * 3 / 11), out = C["q6.rows_out"].v;
    var fringeRows = C["q6.zones.fringe"].v * C["q6.zone_rows"].v;
    var STEPS = [
      { phase: "Start", what: "kept zones", rows: kept, decoded: 0 },
      { phase: "Filter", what: "l_shipdate in 1994", rows: afterDate, decoded: fringeRows, note: "straddling zones" },
      { phase: "Filter", what: "l_discount 0.05–0.07", rows: afterDisc, decoded: afterDate },
      { phase: "Filter", what: "l_quantity < 24", rows: out, decoded: afterDisc },
      { phase: "Project", what: "price", rows: out, decoded: out }
    ];
    var baseline = 4 * kept;
    var cur = STEPS.length - 1;
    Fig.stepper(ctx.root, { steps: STEPS.length, initial: "last", onStep: function (i) { cur = i; draw(); } });
    Fig.legend(ctx.root, [
      { label: "current step", cls: "is-claim" },
      { label: "earlier steps", cls: "is-pair" },
      { label: "later steps", cls: "is-muted" }
    ]);
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 600;
      var rowH = (H - 8) / STEPS.length;
      var textW = narrow ? 0 : Math.min(360, W * 0.48);
      var bx0 = narrow ? 0 : textW + 12, bx1 = W - 70;
      var x = Fig.scale.linear([0, kept], [bx0, bx1]);
      var groups = [];
      STEPS.forEach(function (s, i) {
        var y = 4 + i * rowH;
        var g = el("g", { "aria-label": s.phase + ": " + s.what });
        el("rect", { x: 0, y: y, width: W, height: rowH, fill: "transparent" }, g);
        var cls = i === cur ? "is-claim" : i < cur ? "is-pair" : "is-muted";
        el("text", { x: 0, y: y + 14, "class": i === cur ? "strong" : "ink", text: s.phase + " · " + s.what }, g);
        el("text", { x: 0, y: y + 28, text: s.decoded ? "decodes " + Fig.fmt.int(s.decoded) + (s.note ? " · " + s.note : "") : "nothing decoded" }, g);
        var barY = narrow ? y + 34 : y + 8, barH = narrow ? Math.max(6, rowH - 40) : rowH - 18;
        el("rect", { x: bx0, y: barY, width: bx1 - bx0, height: barH, "data-cell": "" }, g);
        el("rect", { x: bx0, y: barY, width: Math.max(1, x(s.rows) - bx0), height: barH, rx: 2, "class": cls }, g);
        el("text", { x: Math.min(x(s.rows) + 6, bx1 + 4), y: barY + barH / 2 + 4, "class": "mono ink", text: Fig.fmt.int(s.rows) }, g);
        g._i = i;
        groups.push(g);
      });
      Fig.selectable(ctx.root, groups);
      readout(cur);
    }
    ctx.root.addEventListener("fig:select", function (ev) { readout(ev.detail && ev.detail._i != null ? ev.detail._i : cur); });
    function readout(i) {
      var dec = 0;
      for (var k = 0; k <= i; k++) dec += STEPS[k].decoded;
      Fig.readout(ctx.readout, [
        { label: "Rows alive", value: Fig.fmt.int(STEPS[i].rows), claim: true },
        { label: "Decoded", value: Fig.fmt.int(dec) },
        { label: "Decode all", value: Fig.fmt.int(baseline) }
      ]);
    }
    return draw;
  });
})();
