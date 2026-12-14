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

  // ------------------------------------------------------------------ F2.1 fig-plan-tree
  function leaf(label) { return { k: "Leaf", label: label }; }
  function fields(bounds) {
    return { k: "Struct", label: "fields", c: [
      { k: "Dict", label: "country", c: [leaf("codes"), leaf("values")] },
      { k: "Zoned", label: bounds, c: [leaf("quantity")] },
      leaf("price")
    ] };
  }
  var TREES = [
    { title: "Vortex", root: { k: "PartitionSequence", label: "chunks", c: [
      fields("zones")
    ] } },
    { title: "Parquet", root: { k: "PartitionSequence", label: "row groups", c: [
      { k: "Zoned", label: "row group", c: [fields("pages")] }
    ] } }
  ];
  var SERVED = {
    Zoned: "Prune by bounds",
    Dict: "Filter distinct values",
    Leaf: "Read selected rows"
  };

  Fig.mount("fig-plan-tree", function (ctx) {
    var cur = "Zoned";
    var seg = Fig.seg(ctx.controls, function (v) { cur = v; draw(); });
    cur = seg.value() || cur;
    Fig.legend(ctx.root, [
      { label: "the chosen kind", cls: "is-claim" },
      { label: "other kinds", cls: "is-keep" }
    ]);
    function show(d) {
      if (!d) {
        Fig.readout(ctx.readout, [
          { label: "Kind", value: cur, claim: true },
          { label: "Operation", value: SERVED[cur] }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: d.fmt, value: d.k, claim: d.k === cur },
        { label: d.k === "Zoned" ? "Bounds" : "Data", value: d.label }
      ]);
    }
    onSelect(ctx.root, show);

    // Assign each node a leaf span [l0, l1) and a depth; x is the span's centre.
    function layout(n, depth, next) {
      n.depth = depth;
      if (!n.c) { n.l0 = next; n.l1 = next + 1; return n.l1; }
      var at = next;
      n.c.forEach(function (c) { at = layout(c, depth + 1, at); });
      n.l0 = next; n.l1 = at;
      return at;
    }
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var stacked = H > 400, pad = 6, gap = 24, head = 22;
      var levels = stacked ? 9 : 5;
      var tw = stacked ? W - 2 * pad : (W - 2 * pad - gap) / 2;
      var th = stacked ? H - gap - head - 6 : H;
      var rowH = (th - head - 6) / levels;
      var bh = Math.min(40, rowH - 13);
      var groups = [];
      TREES.forEach(function (t, ti) {
        var x0 = stacked ? pad : pad + ti * (tw + gap);
        var y0 = stacked ? ti * (4 * rowH + head + 6 + gap) : 0;
        var leaves = layout(t.root, 0, 0);
        var slot = tw / leaves;
        function bwOf(n) { return Math.min(96, (n.l1 - n.l0) * slot - 5); }
        el("text", { x: x0, y: y0 + 15, "class": "strong", text: t.title });
        function cx(n) { return x0 + slot * (n.l0 + n.l1) / 2; }
        function cy(n) {
          // Line up corresponding fields when the trees sit side by side.
          var level = !stacked && ti === 0 && n.depth > 0 ? n.depth + 1 : n.depth;
          return y0 + head + level * rowH + (rowH - bh) / 2;
        }
        (function edges(n) {
          (n.c || []).forEach(function (c) {
            var px = cx(n), py = cy(n) + bh, qx = cx(c), qy = cy(c), my = (py + qy) / 2;
            el("path", { d: "M" + px + "," + py + "V" + my + "H" + qx + "V" + qy, "class": "rule" });
            edges(c);
          });
        })(t.root);
        (function nodes(n) {
          var hit = n.k === cur, bw = bwOf(n), x = cx(n) - bw / 2, y = cy(n);
          var g = el("g", { "aria-label": t.title + ": " + n.k + ", " + n.label, role: "img" });
          el("rect", { x: x, y: y, width: bw, height: bh, rx: 3, "class": hit ? "is-pair" : "is-track", "fill-opacity": hit ? 0.23 : 1, "pointer-events": "all" }, g);
          el("rect", { x: x, y: y, width: bw, height: bh, rx: 3, "class": "stroke " + (hit ? "is-claim" : "is-keep"), "stroke-width": hit ? 2 : 1 }, g);
          fit(el("text", { x: cx(n), y: y + bh / 2 - 3, "text-anchor": "middle", "class": hit ? "strong" : "ink", text: n.k }, g), bw - 3);
          fit(el("text", { x: cx(n), y: y + bh / 2 + 11, "text-anchor": "middle", "class": "ink", text: n.label }, g), bw - 3);
          g._d = { fmt: t.title, k: n.k, label: n.label };
          groups.push(g);
          (n.c || []).forEach(nodes);
        })(t.root);
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    }
    return draw;
  });

})();
