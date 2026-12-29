(function () {
  "use strict";

  // Shorten an SVG <text> to maxW pixels with an ellipsis. No-op where text cannot be measured.
  function fit(t, maxW) {
    if (!t.getComputedTextLength) return t;
    var s = t.textContent;
    if (maxW <= 0) { t.textContent = ""; return t; }
    if (t.getComputedTextLength() <= maxW) return t;
    while (s.length > 1 && t.getComputedTextLength() > maxW) { s = s.slice(0, -1); t.textContent = s + "…"; }
    return t;
  }
  function onSelect(root, fn) { root.addEventListener("fig:select", function (ev) { fn(ev.detail ? ev.detail._d : null); }); }

  // ------------------------------------------------------------------ F4.1 fig-request-anatomy
  // side "above" stays in the query engine; "below" is pushed to the scan.
  var operations = [
    { sql: "LIMIT 2", to: "two approved rows", name: "Wanted::First / host limit" },
    { sql: "approved(id)", to: "reject 6", name: "host residual / Query::filter" },
    { sql: "price DESC, id ASC", to: "ranked candidates", name: "Wanted::TopN" },
    { sql: "id, price", to: "two fields", name: "Emit::Project" },
    { sql: "quantity > 10", to: "keep 2, 3, 5, 6", name: "Query::filter" },
    { sql: "FROM orders_p", to: "eight rows", name: "Plan" }
  ];
  Fig.mount("fig-request-anatomy", function (ctx) {
    Fig.legend(ctx.root, [
      { label: "pushed to the scan", cls: "is-claim" },
      { label: "stays in the query engine", cls: "is-keep" }
    ]);
    var mode = Fig.seg(ctx.controls, function () { draw(); });
    function show(d) {
      if (!d) {
        Fig.readout(ctx.readout, [
          { label: "Scan sends", value: mode.value() === "exact" ? "5, 3" : "6, 5 · 3, 2", claim: true },
          { label: "Result", value: "5, 3" }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: "Clause", value: d.name },
        { label: "Becomes", value: d.to, claim: d.side === "below" }
      ]);
    }
    onSelect(ctx.root, show);
    function draw() {
      var cut = mode.value() === "exact" ? 0 : 2;
      var el = Fig.svg(ctx.stage), W = el.w;
      var pw = Math.min(W - 16, 620), x = (W - pw) / 2;
      var rh = 36, groups = [];
      var y = 18;
      el("text", { x: x, y: y, "class": "strong", text: "Approved rows" });
      y += 10;
      function row(c, yy, where) {
        var g = el("g", { "aria-label": c.sql + ": " + c.to, role: "img" });
        el("rect", { x: x, y: yy, width: pw, height: rh - 6, rx: 2, "class": "stroke is-keep", "pointer-events": "all" }, g);
        el("rect", { x: x + 8, y: yy + (rh - 6) / 2 - 4, width: 8, height: 8, rx: 1, "class": where === "below" ? "is-claim" : "is-keep" }, g);
        var to = el("text", { x: x + pw - 8, y: yy + 19, "text-anchor": "end", "class": where === "below" ? "strong" : null, text: c.to }, g);
        var toW = to.getComputedTextLength ? to.getComputedTextLength() : c.to.length * 7;
        fit(el("text", { x: x + 24, y: yy + 19, "class": "mono ink", text: c.sql }, g), pw - toW - 44);
        g._d = { name: c.name, to: c.to, side: where };
        groups.push(g);
      }
      operations.slice(0, cut).forEach(function (c, i) { row(c, y + i * rh, "above"); });
      y += cut * rh + 14;
      el("line", { x1: x, x2: x + pw, y1: y, y2: y, "class": "line is-keep dashed", "stroke-width": 1.25 });
      el("text", { x: x + pw, y: y - 4, "text-anchor": "end", text: "query engine" });
      el("text", { x: x + pw, y: y + 13, "text-anchor": "end", text: "scan" });
      y += 24;
      operations.slice(cut).forEach(function (c, i) { row(c, y + i * rh, "below"); });
      Fig.selectable(ctx.root, groups);
      show(null);
    }
    return draw;
  });

})();
