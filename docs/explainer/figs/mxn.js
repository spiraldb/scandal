// M × N versus M + N, shared by the preface and Chapter 1.
(function () {
  "use strict";

  // Marks every element carrying data-key === key as active (after Fig.select picked one).
  function activateKey(root, key) {
    if (!key) return;
    root.querySelectorAll('[data-key="' + key + '"]').forEach(function (n) { n.setAttribute("data-active", ""); });
  }

  // Formats and engines are example nodes from data.js.
  Fig.mxn = function (ctx) {
    var D = ctx.data, F = D.formats || [], E = D.hosts || [];
    var OPS = ["projection and filter", "limit and top-K", "aggregates from statistics", "runtime join filters", "key probes", "merges", "deletes"];
    // Show roles in an illustrative integration graph.
    function stateOf(it) { return F.includes(it) ? "layout" : "adapter"; }
    Fig.legend(ctx.root, [
      { label: "format or engine", cls: "is-keep" },
      { label: "shared planner", cls: "is-claim" }
    ]);

    var onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });

    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var stacked = W < 640;
      var L = stacked ? { x: 0, y: 0, w: W, h: H * 0.48 } : { x: 0, y: 0, w: W * 0.5, h: H };
      var R = stacked ? { x: 0, y: H * 0.52, w: W, h: H * 0.48 } : { x: W * 0.54, y: 0, w: W * 0.46, h: H };
      var targets = [];

      // ---- left: the M x N grid
      var labW = stacked ? 92 : 104, headH = stacked ? 80 : 74;
      el("text", { x: L.x, y: L.y + 13, text: "Without a scan engine", "class": "strong" });
      var gx = L.x + labW, gy = L.y + headH, gw = L.w - labW - 44, gh = L.h - headH - 26;
      var cw = gw / E.length, chh = gh / F.length;
      E.forEach(function (h, j) {
        var g = el("g", { "data-key": "h:" + h.id, "aria-label": h.name + ": " + F.length + " readers without a scan engine, one adapter with; " + stateOf(h) });
        var tx = gx + cw * j + cw / 2, ty = gy - 6;
        Fig.el("rect", { x: gx + cw * j, y: gy - headH + 22, width: cw, height: headH - 22, "class": "is-track", "fill-opacity": 0 }, g);
        Fig.el("text", { x: tx, y: ty, "class": "ink", transform: "rotate(" + (stacked ? -60 : -35) + " " + tx + " " + ty + ")", text: stacked && h.name.length > 10 ? h.name.split(" ")[0] : h.name }, g);
        targets.push(g);
      });
      F.forEach(function (f, i) {
        var g = el("g", { "data-key": "f:" + f.id, "aria-label": f.name + ": " + E.length + " readers without a scan engine, one description with; " + stateOf(f) });
        Fig.el("rect", { x: L.x, y: gy + chh * i, width: labW - 4, height: chh, "class": "is-track", "fill-opacity": 0 }, g);
        Fig.el("text", { x: L.x, y: gy + chh * i + chh / 2 + 4, "class": "ink", text: f.name }, g);
        targets.push(g);
        E.forEach(function (h, j) {
          var x = gx + cw * j, y = gy + chh * i, pad = 2;
          var cell = el("g", { "data-sel": "", "data-cell": f.id + "|" + h.id });
          Fig.el("rect", { x: x + pad, y: y + pad, width: cw - 2 * pad, height: chh - 2 * pad, "class": "is-muted" }, cell);
          // operator ticks per cell: the planning each integration writes for its pair
          var tw = (cw - 2 * pad - 8) / OPS.length;
          if (tw >= 2.5) for (var k = 0; k < OPS.length; k++)
            Fig.el("rect", { x: x + pad + 4 + k * tw, y: y + chh * 0.3, width: Math.max(1, tw - 1.5), height: chh * 0.4, "class": "is-keep" }, cell);
        });
      });
      el("text", { x: stacked ? L.x : gx, y: gy + gh + 18, text: F.length * E.length + " readers", "class": "mono" });

      // ---- right: M + N around one core
      el("text", { x: R.x, y: R.y + 13, text: "With a scan engine", "class": "strong" });
      var colW = Math.min(stacked ? 110 : 116, R.w * (stacked ? 0.28 : 0.3));
      var coreW = Math.min(160, Math.max(R.w * 0.32, R.w - 2 * colW - 20));
      var core = { x: R.x + R.w / 2 - coreW / 2, y: R.y + 26 + (R.h - 26) / 2 - 36, w: coreW, h: 72 };
      function stackOf(list, x, side) {
        var top = R.y + 26, avail = R.h - 30, bh = Math.min(26, avail / list.length - 6), step = avail / list.length;
        return list.map(function (it, i) {
          var y = top + step * i + (step - bh) / 2;
          var key = (side === "f" ? "f:" : "h:") + it.id;
          var ln = el("line", { x1: side === "f" ? x + colW : x, y1: y + bh / 2, x2: side === "f" ? core.x : core.x + core.w, y2: core.y + core.h / 2,
            "class": "line is-keep", "data-sel": "", "data-key": key });
          var g = el("g", { "data-key": key, "aria-label": it.name + (side === "f" ? " description: " : " adapter: ") + stateOf(it) });
          Fig.el("rect", { x: x, y: y, width: colW, height: bh, "class": "is-keep" }, g);
          var label = it.name.length > 10 && colW < 110 ? it.name.split(" ")[0] : it.name;
          var t = Fig.el("text", { x: x + colW / 2, y: y + bh / 2 + 4, "text-anchor": "middle", "class": "ink", text: label }, g);
          t.setAttribute("style", "fill: var(--sp-surface)");
          targets.push(g);
          return ln;
        });
      }
      stackOf(F, R.x, "f");
      stackOf(E, R.x + R.w - colW, "h");
      var cg = el("g", { "data-sel": "" });
      Fig.el("rect", { x: core.x, y: core.y, width: core.w, height: core.h, "class": "is-claim" }, cg);
      Fig.el("text", { x: core.x + core.w / 2, y: core.y + 30, "text-anchor": "middle", "class": "mono", style: "fill: var(--sp-on-accent)", text: "ScanDAL" }, cg);
      Fig.el("text", { x: core.x + core.w / 2, y: core.y + 48, "text-anchor": "middle", style: "fill: var(--sp-on-accent)", text: "planning" }, cg);

      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, targets);
      onSel = function (sel) {
        if (!sel) { readout(); return; }
        var key = sel.getAttribute("data-key");
        activateKey(ctx.root, key);
        cg.setAttribute("data-active", "");
        var kind = key.slice(0, 2), id = key.slice(2);
        ctx.root.querySelectorAll("[data-cell]").forEach(function (c) {
          var parts = c.getAttribute("data-cell").split("|");
          if ((kind === "f:" && parts[0] === id) || (kind === "h:" && parts[1] === id)) c.setAttribute("data-active", "");
        });
        var it = (kind === "f:" ? F : E).filter(function (x) { return x.id === id; })[0];
        var n = kind === "f:" ? E.length : F.length;
        Fig.readout(ctx.readout, [
          { label: "Without", value: n + " readers" },
          { label: "With", value: kind === "f:" ? "1 description" : "1 adapter", claim: true },
          { label: it.name, value: stateOf(it) }
        ]);
      };
      function readout() {
        Fig.readout(ctx.readout, [
          { label: "Without", value: F.length * E.length + " readers" },
          { label: "With", value: "1 core", claim: true },
          { label: "Around it", value: F.length + " formats, " + E.length + " engines" }
        ]);
      }
      readout();
    };
  };
})();
