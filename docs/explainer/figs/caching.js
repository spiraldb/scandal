// caching.html figures: F8.1 fig-cache-key, F8.2 fig-table-change, F8.3 fig-tier-path.
// F8.1 lists the inputs each key constructor hashes (cache/fingerprint.rs: block_key, conjunct_key,
// scan_result_key over PlanCacheIdentity::fingerprint_bytes). F8.2 replays which keys move when a
// table changes: a filter bitmap is keyed without the delete digest, a result with it
// (scan/worker/kv_cache.rs). F8.3 replays TieredKvCache::lookup, promote and store (cache/tiered/mod.rs).
(function () {
  "use strict";
  if (typeof Fig === "undefined" || typeof document === "undefined") return;

  var SMALL = "font-size:10px";

  // A class sets `fill` in CSS and would beat the attribute, so a hatched rect drops its class.
  function hatchRect(rect, el, cls) { rect.setAttribute("class", ""); rect.setAttribute("fill", Fig.pattern(el, "hatch", { cls: cls })); return rect; }

  // ------------------------------------------------------------------ F8.1 fig-cache-key
  Fig.mount("fig-cache-key", function (ctx) {
    // Every input a key can hash, in the order the fingerprint reads them, and the levels that use it.
    var INPUTS = [
      { group: "file", label: "object location", block: 1, bitmap: 1, result: 1 },
      { group: "file", label: "version token", block: 1, bitmap: 1, result: 1 },
      { group: "file", label: "block number and size", block: 1 },
      { group: "fragment", label: "format", bitmap: 1, result: 1 },
      { group: "fragment", label: "row range", bitmap: 1, result: 1 },
      { group: "fragment", label: "deleted and pruned rows", result: 1 },
      { group: "evaluation", label: "semantics epoch", bitmap: 1, result: 1 },
      { group: "evaluation", label: "schema", bitmap: 1, result: 1 },
      { group: "question", label: "one filter", bitmap: 1 },
      { group: "question", label: "all unsettled filters", result: 1 },
      { group: "question", label: "output asked for", result: 1 }
    ];
    var UNMOVED = { block: "deletes, any query", bitmap: "deletes, other filters", result: "other fragments" };
    var keyBytes = ctx.data.canon["cache.key_bytes"].v;
    var seg = Fig.seg(ctx.controls, function () { draw(); });
    Fig.legend(ctx.root, [
      { label: "hashed into this key", cls: "is-claim" },
      { label: "not part of this key", cls: "is-skip" },
      { label: "level byte", cls: "is-keep" }
    ]);

    function draw() {
      if (!seg) return;
      var level = seg.value() || "result";
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h, narrow = W < 560;
      var gutter = narrow ? 12 : 104, labelX = gutter, markX = labelX + (narrow ? 152 : 170);
      var barY = H - 44, barH = 16, top = 14, groupGap = narrow ? 14 : 8;
      var groups = 0, prev = null;
      INPUTS.forEach(function (inp) { if (inp.group !== prev) { groups++; prev = inp.group; } });
      var rowH = (barY - 18 - top - (narrow ? groups : groups - 1) * groupGap) / INPUTS.length;
      var hx = Math.max(markX + 70, Math.min(W - 44, markX + (W - markX) * 0.6)), hy = top + (barY - 18 - top) / 2;

      var y = top, used = 0;
      prev = null;
      var marks = [];
      INPUTS.forEach(function (inp) {
        if (inp.group !== prev) {
          if (narrow) { el("text", { x: labelX, y: y + 8, "class": "mono", style: SMALL, text: inp.group }); y += groupGap; }
          else {
            if (prev !== null) y += groupGap;
            el("text", { x: 12, y: y + rowH / 2 + 4, "class": "mono", style: SMALL, text: inp.group });
          }
          prev = inp.group;
        }
        var on = !!inp[level], cy = y + rowH / 2;
        if (on) used++;
        el("text", { x: labelX, y: cy + 4, "class": on ? "ink" : "", text: inp.label });
        marks.push({ on: on, cy: cy });
        y += rowH;
      });
      // Lines first, then the marks and the hash node over them.
      marks.forEach(function (m) {
        if (!m.on) return;
        var x1 = markX + 10, mid = x1 + (hx - x1) / 2;
        el("path", { d: "M" + x1 + "," + m.cy + " C" + mid + "," + m.cy + " " + mid + "," + hy + " " + hx + "," + hy, "class": "line is-claim", opacity: 0.55 });
      });
      marks.forEach(function (m) {
        el("rect", { x: markX, y: m.cy - 5, width: 10, height: 10, rx: 2, "class": m.on ? "is-claim" : "is-skip" });
      });
      el("line", { x1: hx, y1: hy, x2: hx, y2: barY - 7, "class": "line is-claim" });
      el("path", { d: "M" + (hx - 4) + "," + (barY - 9) + " l4,7 l4,-7 z", "class": "is-claim" });
      el("circle", { cx: hx, cy: hy, r: 9, "class": "is-claim" });
      el("text", { x: hx, y: hy - 16, "text-anchor": "middle", "class": "ink", text: "hash" });

      // The key: one level byte, then the hash.
      var barX = 12, cell = (W - 24) / keyBytes;
      for (var i = 0; i < keyBytes; i++) {
        el("rect", { x: barX + i * cell, y: barY, width: Math.max(1, cell - 1.5), height: barH, "class": i === 0 ? "is-keep" : "is-claim" });
      }
      el("text", { x: barX, y: barY + barH + 14, "class": "mono", style: SMALL, text: "level" });
      el("text", { x: W - 12, y: barY + barH + 14, "text-anchor": "end", "class": "mono", style: SMALL, text: "hash of the inputs" });

      Fig.readout(ctx.readout, [
        { label: "Inputs hashed", value: used + " of " + INPUTS.length, claim: true },
        { label: "Key", value: keyBytes + " bytes" },
        { label: "Unmoved by", value: UNMOVED[level] }
      ]);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F8.2 fig-table-change
  Fig.mount("fig-table-change", function (ctx) {
    // Six files, one fragment each; every fragment had a filter bitmap and a result cached before the
    // change. A slot is {span, changed, bitmap, result, orphans}: "hit" reuses the entry, "new" computes it.
    var FILES = 6, SLOTS = 7;
    function scenario(kind) {
      var slots = [], i;
      if (kind === "compact") {
        slots.push({ at: 0, span: 2, changed: true, bitmap: "new", result: "new", orphans: [2, 2] });
        for (i = 2; i < FILES; i++) slots.push({ at: i, span: 1, bitmap: "hit", result: "hit" });
        return { slots: slots, note: "two files rewritten as one" };
      }
      for (i = 0; i < FILES; i++) {
        var del = kind === "delete" && i === 2;
        slots.push({ at: i, span: 1, changed: del, bitmap: "hit", result: del ? "new" : "hit", orphans: del ? [1] : null });
      }
      if (kind === "append") slots.push({ at: FILES, span: 1, changed: true, bitmap: "new", result: "new" });
      return { slots: slots, note: kind === "append" ? "one file appended" : "rows deleted from one file" };
    }
    var seg = Fig.seg(ctx.controls, function () { draw(); });
    Fig.legend(ctx.root, [
      { label: "entry reused", cls: "is-claim" },
      { label: "changed, or computed again", cls: "is-keep" },
      { label: "unchanged file", cls: "is-skip" },
      { label: "left to expire", pattern: "hatch", cls: "is-keep" }
    ]);

    function draw() {
      if (!seg) return;
      var sc = scenario(seg.value() || "delete");
      var el = Fig.svg(ctx.stage), W = el.w, pad = 12, slotW = (W - 2 * pad) / SLOTS, laneH = 24, step = 54, top = 26;
      var lanes = ["table after: " + sc.note, "filter bitmaps", "fragment results", "old entries"];
      lanes.forEach(function (name, li) { el("text", { x: pad, y: top + li * step - 7, "class": "mono", style: SMALL, text: name }); });
      var count = { bitmap: [0, 0], result: [0, 0] }, orphaned = 0;
      sc.slots.forEach(function (s) {
        var x = pad + s.at * slotW, w = Math.max(2, s.span * slotW - 3);
        el("rect", { x: x, y: top, width: w, height: laneH, rx: 2, "class": s.changed ? "is-keep" : "is-skip" });
        ["bitmap", "result"].forEach(function (kind, k) {
          var hit = s[kind] === "hit";
          count[kind][1]++; if (hit) count[kind][0]++;
          el("rect", { x: x, y: top + (k + 1) * step, width: w, height: laneH, rx: 2, "class": hit ? "is-claim" : "is-keep" });
        });
        (s.orphans || []).forEach(function (n, oi) {
          for (var j = 0; j < n; j++) {
            orphaned++;
            var r = el("rect", { x: pad + (s.at + oi) * slotW, y: top + 3 * step + j * 13, width: Math.max(2, slotW - 3), height: 11, rx: 2, "class": "is-keep" });
            hatchRect(r, el, "is-keep");
          }
        });
      });
      Fig.readout(ctx.readout, [
        { label: "Results kept", value: count.result[0] + " of " + count.result[1], claim: true },
        { label: "Bitmaps kept", value: count.bitmap[0] + " of " + count.bitmap[1] },
        { label: "Left to expire", value: orphaned + (orphaned === 1 ? " entry" : " entries") }
      ]);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F8.3 fig-tier-path
  Fig.mount("fig-tier-path", function (ctx) {
    // An example stack, fastest first. The bucket holds only the levels computed by evaluation.
    var TIERS = [
      { name: "Memory", short: "memory", holds: "every level" },
      { name: "Local disk", short: "local disk", holds: "every level" },
      { name: "Shared bucket", short: "shared bucket", holds: "bitmaps, results, partials" }
    ];
    // asked: the outcome at each tier the lookup reaches. copied: tiers a hit is promoted into.
    // written: tiers that take the value once the scan has computed it.
    var CASES = {
      memory: { asked: ["hit"], copied: [], written: [] },
      disk: { asked: ["miss", "hit"], copied: [0], written: [] },
      bucket: { asked: ["miss", "miss", "hit"], copied: [0, 1], written: [] },
      fail: { asked: ["miss", "error", "hit"], copied: [0], written: [] },
      miss: { asked: ["miss", "miss", "miss"], copied: [], written: [0, 1, 2] }
    };
    var NODE = { hit: "is-claim", miss: "is-skip", error: "is-error" };
    var seg = Fig.seg(ctx.controls, function () { draw(); });
    Fig.legend(ctx.root, [
      { label: "found here", cls: "is-claim" },
      { label: "copied up", cls: "is-pair" },
      { label: "asked, not found", cls: "is-skip" },
      { label: "tier failed", cls: "is-error" },
      { label: "written after the scan", cls: "is-keep" }
    ]);

    function names(list) { return list.length ? list.map(function (i) { return TIERS[i].short; }).join(", ") : "none"; }

    function draw() {
      if (!seg) return;
      var c = CASES[seg.value()] || CASES.bucket;
      var el = Fig.svg(ctx.stage), W = el.w, narrow = W < 560, pad = 12, laneH = 50, step = 70, top = 34;
      var xL = narrow ? W * 0.60 : W * 0.55, xP = narrow ? W * 0.84 : W * 0.78, n = 14;
      var cy = function (i) { return top + i * step + laneH / 2; };
      var hitAt = c.asked.indexOf("hit"), second = c.written.length ? c.written : c.copied;

      el("text", { x: xL, y: 16, "text-anchor": "middle", "class": "mono", style: SMALL, text: "lookup" });
      if (second.length) el("text", { x: xP, y: 16, "text-anchor": "middle", "class": "mono", style: SMALL, text: c.written.length ? "write" : "copy up" });
      TIERS.forEach(function (t, i) {
        el("rect", { x: pad, y: top + i * step, width: W - 2 * pad, height: laneH, rx: 4, "data-lane": i });
        el("text", { x: pad + 12, y: top + i * step + 21, "class": "strong", text: t.name });
        el("text", { x: pad + 12, y: top + i * step + 38, style: "font-size:11px", text: narrow && i === 2 ? "no blocks" : t.holds });
      });

      // The lookup walks down until a tier answers.
      var lastAsked = c.asked.length - 1;
      el("line", { x1: xL, y1: 22, x2: xL, y2: cy(lastAsked), "class": "line is-keep" });
      c.asked.forEach(function (st, i) {
        el("rect", { x: xL - n / 2, y: cy(i) - n / 2, width: n, height: n, rx: 3, "class": NODE[st] });
      });
      // A hit is copied into the faster tiers; a full miss is written to every tier after the scan.
      if (c.copied.length) {
        var topCopy = c.copied[0];
        el("path", { d: "M" + (xL + n / 2) + "," + cy(hitAt) + " L" + xP + "," + cy(hitAt) + " L" + xP + "," + cy(topCopy), "class": "line is-pair" });
        c.copied.forEach(function (i) { el("rect", { x: xP - n / 2, y: cy(i) - n / 2, width: n, height: n, rx: 3, "class": "is-pair" }); });
      }
      if (c.written.length) {
        el("line", { x1: xP, y1: 22, x2: xP, y2: cy(c.written[c.written.length - 1]), "class": "line is-keep dashed" });
        c.written.forEach(function (i) { el("rect", { x: xP - n / 2, y: cy(i) - n / 2, width: n, height: n, rx: 3, "class": "is-keep" }); });
      }

      Fig.readout(ctx.readout, [
        { label: "Tiers asked", value: c.asked.length },
        { label: "Served by", value: hitAt >= 0 ? TIERS[hitAt].short : "the scan", claim: true },
        c.written.length ? { label: "Written to", value: c.written.length === TIERS.length ? "every tier" : names(c.written) } : { label: "Copied into", value: names(c.copied) }
      ]);
    }
    return draw;
  });
})();
