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

  // ------------------------------------------------------------------ F18.1 fig-pull-loop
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
