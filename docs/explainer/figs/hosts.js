(function () {
  "use strict";

  function fit(t, maxW) {
    if (!t.getComputedTextLength) return t;
    var s = t.textContent;
    if (maxW <= 0) { t.textContent = ""; return t; }
    if (t.getComputedTextLength() <= maxW) return t;
    while (s.length > 1 && t.getComputedTextLength() > maxW) { s = s.slice(0, -1); t.textContent = s + "…"; }
    return t;
  }
  function onSelect(root, fn) { root.addEventListener("fig:select", function (ev) { fn(ev.detail ? ev.detail._d : null); }); }

  // ------------------------------------------------------------------ F18.1 fig-pull-loop
  // Host owns engine, worker threads/tasks, and storage I/O.
  // Core owns plan/lattice, time pricing, and the weak pull-read queue (no threads, no I/O).
  var HOST = ["engine", "worker seats", "storage I/O"];
  var CORE = ["plan & lattice", "price in time", "pull-read queue"];
  var ARROWS = [
    { label: "Output(Batch)", chip: 0, dir: -1, who: "Core → host", what: "projected rows or partial aggregates" },
    { label: "step(now)", chip: 1, dir: 1, claim: true, who: "Host → core", what: "runs synchronous frontier or CPU turn" },
    { label: "next_read → Read", chip: 2, dir: -1, claim: true, off: -1, who: "Core → host", what: "coalesces & charges only on pull" },
    { label: "complete_timed", chip: 2, dir: 1, off: 1, who: "Host → core", what: "lands bytes, updates Link, wakes slots" }
  ];
  Fig.mount("fig-pull-loop", function (ctx) {
    function show(a) {
      if (!a) {
        Fig.readout(ctx.readout, [
          { label: "Core owns", value: "no threads, no I/O, no clock", claim: true },
          { label: "Host owns", value: "workers, storage, clock" }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: a.who, value: a.label, claim: !!a.claim },
        { label: "Effect", value: a.what }
      ]);
    }
    onSelect(ctx.root, show);
    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 520, pad = 6;
      var bw = narrow ? Math.max(106, W * 0.32) : Math.min(216, W * 0.28);
      var hx = pad, kx = W - pad - bw, top = 30, bot = H - 8;
      el("text", { x: hx + bw / 2, y: 18, "text-anchor": "middle", "class": "strong", text: "Host" });
      el("text", { x: kx + bw / 2, y: 18, "text-anchor": "middle", "class": "strong", text: "ScanDAL core" });
      el("rect", { x: hx, y: top, width: bw, height: bot - top, rx: 4, "class": "stroke is-keep" });
      el("rect", { x: kx, y: top, width: bw, height: bot - top, rx: 4, "class": "stroke is-claim", "stroke-width": 1.5 });
      var ch = (bot - top - 16) / 3;
      function chipY(i) { return top + 8 + i * ch; }
      HOST.forEach(function (s, i) {
        el("rect", { x: hx + 8, y: chipY(i) + 4, width: bw - 16, height: ch - 8, rx: 3, "class": "stroke is-keep" });
        fit(el("text", { x: hx + bw / 2, y: chipY(i) + ch / 2 + 4, "text-anchor": "middle", "class": "ink", text: s }), bw - 22);
      });
      CORE.forEach(function (s, i) {
        fit(el("text", { x: kx + bw / 2, y: chipY(i) + ch / 2 + 4, "text-anchor": "middle", "class": "ink", text: s }), bw - 14);
      });
      fit(el("text", { x: kx + bw / 2, y: bot - 6, "text-anchor": "middle", text: "no threads · no I/O · no clock" }), bw - 8);
      var x1 = hx + bw, x2 = kx, groups = [];
      ARROWS.forEach(function (a) {
        var y = chipY(a.chip) + ch / 2 + (a.off || 0) * Math.min(17, ch / 4);
        var g = el("g", { "aria-label": a.who + ": " + a.label, role: "img" });
        el("rect", { x: x1, y: y - 14, width: x2 - x1, height: 20, fill: "transparent", "pointer-events": "all" }, g);
        var cls = a.claim ? "is-claim" : "is-keep", sw = a.claim ? 2 : 1.25;
        var from = a.dir < 0 ? x2 : x1, to = a.dir < 0 ? x1 : x2, d = a.dir;
        el("line", { x1: from, x2: to - d * 7, y1: y, y2: y, "class": "line " + cls, "stroke-width": sw }, g);
        el("path", { d: "M" + (to - d * 8) + "," + (y - 4) + "L" + to + "," + y + "L" + (to - d * 8) + "," + (y + 4) + "z", "class": cls }, g);
        fit(el("text", { x: (x1 + x2) / 2, y: y - 5, "text-anchor": "middle", "class": a.claim ? "strong" : "ink", text: a.label }, g), x2 - x1 - 12);
        g._d = a;
        groups.push(g);
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    };
  });
})();
