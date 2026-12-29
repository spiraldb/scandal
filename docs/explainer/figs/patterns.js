// patterns.html figures:
// F8.1 fig-topn-visit (Top-N best-bound visit order vs physical order)
// F8.2 fig-gather-share (Gather sharing reads & blocks across shuffled batches with deletes)
(function () {
  "use strict";

  // ------------------------------------------------------------------ F8.1 fig-topn-visit
  // 12 zones with score ranges [min, max] and concrete top scores inside each zone.
  // Compares visiting zones by descending upper bound vs physical order for ORDER BY score DESC LIMIT K.
  Fig.mount("fig-topn-visit", function (ctx) {
    var ZONES = [
      { id: 0, lo: 10, hi: 38, scores: [38, 22, 14] },
      { id: 1, lo: 15, hi: 52, scores: [52, 41, 18] },
      { id: 2, lo: 20, hi: 48, scores: [48, 30, 21] },
      { id: 3, lo: 40, hi: 85, scores: [85, 72, 45] },
      { id: 4, lo: 5, hi: 31, scores: [31, 19, 8] },
      { id: 5, lo: 22, hi: 60, scores: [60, 44, 29] },
      { id: 6, lo: 65, hi: 98, scores: [98, 91, 68] },
      { id: 7, lo: 12, hi: 44, scores: [44, 28, 15] },
      { id: 8, lo: 50, hi: 94, scores: [94, 79, 55] },
      { id: 9, lo: 8, hi: 35, scores: [35, 24, 11] },
      { id: 10, lo: 30, hi: 74, scores: [74, 62, 33] },
      { id: 11, lo: 18, hi: 58, scores: [58, 39, 20] }
    ];
    var seg = Fig.seg(ctx.controls, function () { draw(); });
    var kInput = ctx.controls.querySelector('input[type="range"]');
    kInput.addEventListener("input", draw);

    Fig.legend(ctx.root, [
      { label: "visited (read scores)", cls: "is-claim" },
      { label: "skipped (max < cutoff)", cls: "is-skip" },
      { label: "cutoff line", cls: "is-keep" }
    ]);

    function simulate(mode, K) {
      var order = ZONES.map(function (_, i) { return i; });
      if (mode === "ranked") order.sort(function (a, b) { return ZONES[b].hi - ZONES[a].hi; });
      var heap = []; // descending top K
      var visited = {}, skipped = {}, stepOf = {};
      order.forEach(function (zi, step) {
        var z = ZONES[zi];
        var cutoff = heap.length >= K ? heap[K - 1] : -Infinity;
        if (z.hi < cutoff) {
          skipped[zi] = true;
        } else {
          visited[zi] = true;
          stepOf[zi] = step + 1;
          z.scores.forEach(function (s) { heap.push(s); });
          heap.sort(function (a, b) { return b - a; });
          if (heap.length > K) heap.length = K;
        }
      });
      return { visited: visited, skipped: skipped, stepOf: stepOf, cutoff: heap[K - 1], nVisited: Object.keys(visited).length, nSkipped: Object.keys(skipped).length };
    }

    function draw() {
      var mode = seg.value() || "ranked", K = Number(kInput.value);
      ctx.controls.querySelector("[data-k]").textContent = String(K);
      var sim = simulate(mode, K);
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var padL = 32, padR = 12, top = 20, bot = H - 26;
      var y = Fig.scale.linear([0, 100], [bot, top]);
      var colW = (W - padL - padR) / ZONES.length;

      // Y axis ticks
      [0, 50, 100].forEach(function (v) {
        el("line", { x1: padL, x2: W - padR, y1: y(v), y2: y(v), "class": "rule dashed" });
        el("text", { x: padL - 5, y: y(v) + 4, "text-anchor": "end", "class": "mono", text: String(v) });
      });

      // Zones as vertical [lo, hi] bars in physical order
      ZONES.forEach(function (z, i) {
        var cx = padL + (i + 0.5) * colW;
        var bw = Math.max(8, colW - 8);
        var cls = sim.visited[i] ? "is-claim" : "is-skip";
        el("rect", { x: cx - bw / 2, y: y(z.hi), width: bw, height: Math.max(3, y(z.lo) - y(z.hi)), rx: 2, "class": cls });
        el("text", { x: cx, y: bot + 14, "text-anchor": "middle", "class": "mono", text: "Z" + i });
        if (sim.visited[i]) {
          el("text", { x: cx, y: y(z.hi) - 4, "text-anchor": "middle", "class": "mono strong", text: "#" + sim.stepOf[i] });
        }
      });

      // Final cutoff line
      var cy = y(sim.cutoff);
      el("line", { x1: padL, x2: W - padR, y1: cy, y2: cy, "class": "line is-keep", "stroke-width": 1.75 });
      el("text", { x: W - padR, y: cy - 5, "text-anchor": "end", "class": "strong", text: "cutoff = " + sim.cutoff });

      Fig.readout(ctx.readout, [
        { label: "Zones read", value: sim.nVisited + " of " + ZONES.length, claim: true },
        { label: "Skipped unread", value: sim.nSkipped + " zones" },
        { label: "Kth score cutoff", value: String(sim.cutoff) }
      ]);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F8.2 fig-gather-share
  // Three shuffled position batches across 4 mini-blocks (rows 0..15):
  //   Batch 0: [5, 2, 13, 2]   (repeat of 2, hit on 5)
  //   Batch 1: [14, 1, 5]      (overlaps blocks 0, 1, 3)
  //   Batch 2: [0, 12, 6]      (overlaps blocks 0, 1, 3)
  // Notice Block 2 (rows 8..11) is never touched!
  Fig.mount("fig-gather-share", function (ctx) {
    var BATCHES = [
      { id: 0, pos: [5, 2, 13, 2] },
      { id: 1, pos: [14, 1, 5] },
      { id: 2, pos: [0, 12, 6] }
    ];
    var BLOCKS = [
      { id: 0, range: "0–3" },
      { id: 1, range: "4–7" },
      { id: 2, range: "8–11" },
      { id: 3, range: "12–15" }
    ];
    var segs = ctx.controls.querySelectorAll(".seg");
    var modeSeg = Fig.seg(segs[0], function () { draw(); });
    var delSeg = Fig.seg(segs[1], function () { draw(); });

    Fig.legend(ctx.root, [
      { label: "block decoded (shared or repeated)", cls: "is-claim" },
      { label: "untouched mini-block", cls: "is-track" },
      { label: "deleted row (missing ordinal)", cls: "is-series-2" }
    ]);

    function draw() {
      var shared = (modeSeg.value() || "shared") === "shared";
      var hasDel = (delSeg.value() || "del") === "del";
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var pad = 8, narrow = W < 520;
      var leftW = narrow ? W * 0.44 : W * 0.42;
      var rightX = leftW + (narrow ? 24 : 56);
      var rightW = W - rightX - pad;

      // Left column: 3 announced batches
      el("text", { x: pad, y: 14, "class": "strong", text: "Announced position batches" });
      var bh = (H - 36) / 3 - 8;
      var missingCount = 0;
      BATCHES.forEach(function (b, bi) {
        var y = 26 + bi * (bh + 10);
        el("rect", { x: pad, y: y, width: leftW - pad, height: bh, rx: 4, "class": "stroke is-keep", fill: "var(--sp-surface-raised)" });
        el("text", { x: pad + 8, y: y + 16, "class": "strong", text: "Batch " + bi });
        var px = pad + 8, pw = (leftW - pad - 16) / b.pos.length;
        b.pos.forEach(function (p, pi) {
          var isDel = hasDel && p === 5;
          if (isDel) missingCount++;
          el("rect", { x: px + pi * pw, y: y + 22, width: Math.max(16, pw - 4), height: Math.max(16, bh - 28), rx: 2, "class": isDel ? "is-series-2" : "is-keep" });
          var t = el("text", { x: px + pi * pw + Math.max(16, pw - 4) / 2, y: y + 22 + Math.max(16, bh - 28) / 2 + 4, "text-anchor": "middle", "class": "mono", text: isDel ? p + "×" : String(p) });
          t.setAttribute("style", "fill: var(--sp-surface)");
        });
      });

      // Count touches per block
      var touches = [0, 0, 0, 0];
      var lastBatch = [-1, -1, -1, -1];
      BATCHES.forEach(function (b, bi) {
        var seen = {};
        b.pos.forEach(function (p) {
          var bk = Math.floor(p / 4);
          if (!seen[bk]) { seen[bk] = true; touches[bk]++; lastBatch[bk] = bi; }
        });
      });

      // Right column: 4 physical mini-blocks
      el("text", { x: rightX, y: 14, "class": "strong", text: "Physical mini-blocks (block_end)" });
      var mh = (H - 36) / 4 - 6;
      var totalDecodes = 0;
      BLOCKS.forEach(function (bk, k) {
        var y = 26 + k * (mh + 8);
        var used = touches[k] > 0;
        var decodes = used ? (shared ? 1 : touches[k]) : 0;
        totalDecodes += decodes;
        el("rect", { x: rightX, y: y, width: rightW, height: mh, rx: 4, "class": used ? "is-claim" : "is-track" });
        var label = "Block " + k + " (rows " + bk.range + ")";
        var info = !used ? "skipped" : shared ? "1 decode · kept to B" + lastBatch[k] : decodes + " decodes";
        var t1 = el("text", { x: rightX + 8, y: y + mh / 2 + 4, "class": used ? "strong" : "ink", text: narrow ? "B" + k + " (" + bk.range + ")" : label });
        var t2 = el("text", { x: rightX + rightW - 8, y: y + mh / 2 + 4, "text-anchor": "end", "class": "mono", text: info });
        if (used) {
          t1.setAttribute("style", "fill: var(--sp-on-accent)");
          t2.setAttribute("style", "fill: var(--sp-on-accent)");
        }
      });

      // Connecting lines from batches to touched blocks
      BATCHES.forEach(function (b, bi) {
        var by = 26 + bi * (bh + 10) + bh / 2;
        var seen = {};
        b.pos.forEach(function (p) {
          var bk = Math.floor(p / 4);
          if (seen[bk]) return;
          seen[bk] = true;
          var my = 26 + bk * (mh + 8) + mh / 2;
          el("line", { x1: leftW, x2: rightX, y1: by, y2: my, "class": "line is-keep", opacity: 0.45 });
        });
      });

      Fig.readout(ctx.readout, [
        { label: "Block decodes", value: totalDecodes + " (of 4 blocks)", claim: true },
        { label: "Untouched blocks", value: "1 skipped" },
        { label: "Missing ordinals", value: hasDel ? missingCount + " (row 5 deleted)" : "0" }
      ]);
    }
    return draw;
  });
})();
