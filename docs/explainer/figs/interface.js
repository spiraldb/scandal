// interface.html figures, in page order:
//   F3.1 fig-request-anatomy: where each clause of Q6 goes, above or below the engine/scan line.
//   F3.2 fig-plan-tree: the Vortex and Parquet plans for Q6's columns as two node-link trees.
//   F3.3 fig-pull-loop: the four hand-offs between the host and the core.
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

  // ------------------------------------------------------------------ F3.1 fig-request-anatomy
  // side "above" stays in the query engine; "below" is pushed to the scan.
  var Q6 = {
    above: [{ sql: "SUM(l_extendedprice * l_discount)", to: "stays in the engine", name: "sum" }],
    below: [
      { sql: "FROM lineitem", to: "the table", name: "table" },
      { sql: "l_extendedprice, l_discount", to: "2 columns back", name: "columns" },
      { sql: "l_shipdate >= … AND l_shipdate < …", to: "2 conjuncts", name: "date range" },
      { sql: "l_discount BETWEEN 0.05 AND 0.07", to: "2 conjuncts", name: "discount range" },
      { sql: "l_quantity < 24", to: "1 conjunct", name: "quantity" }
    ]
  };
  Fig.mount("fig-request-anatomy", function (ctx) {
    Fig.legend(ctx.root, [
      { label: "pushed to the scan", cls: "is-claim" },
      { label: "stays in the query engine", cls: "is-keep" }
    ]);
    function show(d) {
      if (!d) {
        Fig.readout(ctx.readout, [
          { label: "Pushed", value: "5 conjuncts", claim: true },
          { label: "Returned", value: "2 of 4 columns" },
          { label: "Kept", value: "the sum" }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: "Clause", value: d.name },
        { label: "Becomes", value: d.to, claim: d.side === "below" }
      ]);
    }
    onSelect(ctx.root, show);
    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w;
      var pw = Math.min(W - 16, 620), x = (W - pw) / 2;
      var rh = 36, groups = [];
      var y = 18;
      el("text", { x: x, y: y, "class": "strong", text: "TPC-H Q6" });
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
      Q6.above.forEach(function (c, i) { row(c, y + i * rh, "above"); });
      y += Q6.above.length * rh + 14;
      el("line", { x1: x, x2: x + pw, y1: y, y2: y, "class": "line is-keep dashed", "stroke-width": 1.25 });
      el("text", { x: x + pw, y: y - 4, "text-anchor": "end", text: "query engine" });
      el("text", { x: x + pw, y: y + 13, "text-anchor": "end", text: "scan" });
      y += 24;
      Q6.below.forEach(function (c, i) { row(c, y + i * rh, "below"); });
      Fig.selectable(ctx.root, groups);
      show(null);
    };
  });

  // ------------------------------------------------------------------ F3.2 fig-plan-tree
  // Node: {k: kind, c: children, stack: true when it stands for many identical siblings}.
  function L() { return { k: "Leaf" }; }
  function D() { return { k: "Dict", c: [L(), L()] }; }
  var TREES = [
    { title: "Vortex", root: { k: "Sequence", c: [
      { k: "Struct", stack: true, c: [
        { k: "Indexed", c: [L()] },
        { k: "Indexed", c: [D()] },
        { k: "Indexed", c: [L()] },
        { k: "Indexed", c: [L()] }
      ] }
    ] } },
    { title: "Parquet", root: { k: "Concat", c: [
      { k: "Indexed", stack: true, c: [
        { k: "Struct", c: [L(), D(), L(), L()] }
      ] }
    ] } }
  ];
  var SERVED = { Indexed: "same pruning code", Dict: "same dictionary filter", Leaf: "same read scheduler" };

  Fig.mount("fig-plan-tree", function (ctx) {
    var cur = "Indexed";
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
          { label: "Both formats", value: SERVED[cur] }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: d.fmt, value: d.k, claim: d.k === cur },
        { label: "Depth", value: d.depth }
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
      var levels = 5;
      var tw = stacked ? W - 2 * pad : (W - 2 * pad - gap) / 2;
      var th = stacked ? (H - gap) / 2 : H;
      var rowH = (th - head - 6) / levels;
      var bh = Math.min(26, rowH - 14);
      var groups = [];
      TREES.forEach(function (t, ti) {
        var x0 = stacked ? pad : pad + ti * (tw + gap);
        var y0 = stacked ? ti * (th + gap) : 0;
        var leaves = layout(t.root, 0, 0);
        var slot = tw / leaves;
        function bwOf(n) { return Math.min(76, (n.l1 - n.l0) * slot - 8); }
        el("text", { x: x0, y: y0 + 15, "class": "strong", text: t.title });
        function cx(n) { return x0 + slot * (n.l0 + n.l1) / 2; }
        function cy(n) { return y0 + head + n.depth * rowH + (rowH - bh) / 2; }
        (function edges(n) {
          (n.c || []).forEach(function (c) {
            var px = cx(n), py = cy(n) + bh, qx = cx(c), qy = cy(c), my = (py + qy) / 2;
            el("path", { d: "M" + px + "," + py + "V" + my + "H" + qx + "V" + qy, "class": "rule" });
            edges(c);
          });
        })(t.root);
        (function nodes(n) {
          var hit = n.k === cur, bw = bwOf(n), x = cx(n) - bw / 2, y = cy(n);
          var g = el("g", { "aria-label": t.title + ": " + n.k + (n.stack ? ", repeated" : ""), role: "img" });
          if (n.stack) {
            el("rect", { x: x + 6, y: y - 6, width: bw, height: bh, rx: 3, "class": "stroke is-muted" }, g);
            el("rect", { x: x + 3, y: y - 3, width: bw, height: bh, rx: 3, "class": "stroke is-muted" }, g);
          }
          el("rect", { x: x, y: y, width: bw, height: bh, rx: 3, "class": hit ? "is-pair" : "is-track", "pointer-events": "all" }, g);
          el("rect", { x: x, y: y, width: bw, height: bh, rx: 3, "class": "stroke " + (hit ? "is-claim" : "is-keep"), "stroke-width": hit ? 2 : 1 }, g);
          fit(el("text", { x: cx(n), y: y + bh / 2 + 4, "text-anchor": "middle", "class": hit ? "strong" : "ink", text: n.k }, g), bw - 4);
          g._d = { fmt: t.title, k: n.k, depth: n.depth };
          groups.push(g);
          (n.c || []).forEach(nodes);
        })(t.root);
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F3.3 fig-pull-loop
  // Host chips (top to bottom) receive or send the four hand-offs; the core keeps only decisions.
  var HOST = ["engine", "threads", "storage I/O"];
  var CORE = ["walks the plan", "prunes zones", "queues reads"];
  var ARROWS = [
    { label: "batch", chip: 0, dir: -1, who: "Core → host", what: "rows for the engine" },
    { label: "CPU work", chip: 1, dir: -1, claim: true, who: "Core → host", what: "run on any thread" },
    { label: "reads", chip: 2, dir: -1, claim: true, off: -1, who: "Core → host", what: "issue on host I/O" },
    { label: "bytes", chip: 2, dir: 1, off: 1, who: "Host → core", what: "wake the worker" }
  ];
  Fig.mount("fig-pull-loop", function (ctx) {
    function show(a) {
      if (!a) {
        Fig.readout(ctx.readout, [
          { label: "Core owns", value: "no threads, no I/O", claim: true },
          { label: "Host owns", value: "both" }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: a.who, value: a.label, claim: !!a.claim },
        { label: "Then", value: a.what }
      ]);
    }
    onSelect(ctx.root, show);
    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 520, pad = 6;
      var bw = narrow ? Math.max(112, W * 0.34) : Math.min(220, W * 0.28);
      var hx = pad, kx = W - pad - bw, top = 30, bot = H - 8;
      el("text", { x: hx + bw / 2, y: 18, "text-anchor": "middle", "class": "strong", text: "Host" });
      el("text", { x: kx + bw / 2, y: 18, "text-anchor": "middle", "class": "strong", text: "Core" });
      el("rect", { x: hx, y: top, width: bw, height: bot - top, rx: 4, "class": "stroke is-keep" });
      el("rect", { x: kx, y: top, width: bw, height: bot - top, rx: 4, "class": "stroke is-claim", "stroke-width": 1.5 });
      var ch = (bot - top - 16) / 3;
      function chipY(i) { return top + 8 + i * ch; }
      HOST.forEach(function (s, i) {
        el("rect", { x: hx + 8, y: chipY(i) + 4, width: bw - 16, height: ch - 8, rx: 3, "class": "stroke is-keep" });
        el("text", { x: hx + bw / 2, y: chipY(i) + ch / 2 + 4, "text-anchor": "middle", "class": "ink", text: s });
      });
      CORE.forEach(function (s, i) {
        el("text", { x: kx + bw / 2, y: chipY(i) + ch / 2 + 4, "text-anchor": "middle", "class": "ink", text: s });
      });
      fit(el("text", { x: kx + bw / 2, y: bot - 6, "text-anchor": "middle", text: "no threads · no I/O" }), bw - 8);
      var x1 = hx + bw, x2 = kx, groups = [];
      ARROWS.forEach(function (a) {
        var y = chipY(a.chip) + ch / 2 + (a.off || 0) * Math.min(16, ch / 4);
        var g = el("g", { "aria-label": a.who + ": " + a.label, role: "img" });
        el("rect", { x: x1, y: y - 14, width: x2 - x1, height: 20, fill: "transparent", "pointer-events": "all" }, g);
        var cls = a.claim ? "is-claim" : "is-keep", sw = a.claim ? 2 : 1.25;
        var from = a.dir < 0 ? x2 : x1, to = a.dir < 0 ? x1 : x2, d = a.dir;
        el("line", { x1: from, x2: to - d * 7, y1: y, y2: y, "class": "line " + cls, "stroke-width": sw }, g);
        el("path", { d: "M" + (to - d * 8) + "," + (y - 4) + "L" + to + "," + y + "L" + (to - d * 8) + "," + (y + 4) + "z", "class": cls }, g);
        el("text", { x: (x1 + x2) / 2, y: y - 5, "text-anchor": "middle", "class": a.claim ? "strong" : "ink", text: a.label }, g);
        g._d = a;
        groups.push(g);
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    };
  });
})();
