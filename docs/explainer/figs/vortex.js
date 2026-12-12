// vortex.html figures: F5.1 fig-encoding-tree, F5.2 fig-compressed-filter.
(function () {
  "use strict";

  var ROWS = 6000008;                                     // lineitem rows at SF=1 (q6.rows)

  function text(el, x, y, s, cls, extra) {
    var a = { x: x, y: y, text: s, "class": cls || "" };
    if (extra) Object.keys(extra).forEach(function (k) { a[k] = extra[k]; });
    return el("text", a);
  }
  // Thousands with commas, as the prose writes them (Fig.fmt.int uses thin spaces).
  function commas(n) { return String(n).replace(/\B(?=(\d{3})+(?!\d))/g, ","); }
  function activateKey(root, key) {
    if (!key) return;
    root.querySelectorAll('[data-key="' + key + '"]').forEach(function (n) { n.setAttribute("data-active", ""); });
  }

  // ================================================================== F5.1 an encoding tree
  // l_discount as a Vortex dictionary tree beside the same column as a flat Arrow buffer. The encoding
  // is a plausible choice for the generated column, not read from the benchmark file; byte counts are
  // arithmetic over ROWS.
  Fig.mount("fig-encoding-tree", function (ctx) {
    var ARROW = { label: "Arrow Float64", bytes: 8 * ROWS };
    var TREE = { id: "dict", name: "Dict", sub: "6,000,008 rows",
      learn: "A comparison on 11 values gives one result per dictionary entry.",
      kids: [
        { id: "values", name: "values", sub: "11 doubles", bytes: 11 * 8,
          learn: "Each distinct discount rate needs one comparison." },
        { id: "codes", name: "codes", sub: "4 bits per row", bytes: ROWS / 2,
          learn: "The codes map matching entries to row positions." }
      ] };
    function treeBytes(n) { return (n.bytes || 0) + (n.kids || []).reduce(function (a, k) { return a + treeBytes(k); }, 0); }
    function flatten(n, depth, out) { n.depth = depth; out.push(n); (n.kids || []).forEach(function (k) { flatten(k, depth + 1, out); }); return out; }

    var onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });
    Fig.legend(ctx.root, [
      { label: "Vortex array tree", cls: "is-claim" },
      { label: "flat Arrow buffer", cls: "is-muted" }
    ]);

    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var stacked = W < 560;
      var T = stacked ? { x: 0, y: 0, w: W, h: H * 0.6 } : { x: 0, y: 0, w: W * 0.56, h: H };
      var B = stacked ? { x: 0, y: H * 0.64, w: W, h: H * 0.36 } : { x: W * 0.62, y: 0, w: W * 0.38, h: H };
      var nodes = flatten(TREE, 0, []);
      var bw = Math.min(150, T.w / 2 - 12), bh = 40, vgap = Math.min(64, T.h - 16 - 2 * bh);
      var top = T.y + Math.max(8, (T.h - 2 * bh - vgap) / 2);
      nodes.forEach(function (n) {
        var row = nodes.filter(function (m) { return m.depth === n.depth; }), i = row.indexOf(n);
        n.x = T.x + T.w * (2 * i + 1) / (2 * row.length) - bw / 2;
        n.y = top + n.depth * (bh + vgap);
      });
      nodes.forEach(function (n) {
        (n.kids || []).forEach(function (k) {
          el("line", { x1: n.x + bw / 2, y1: n.y + bh, x2: k.x + bw / 2, y2: k.y, "class": "line is-keep", "data-sel": "", "data-key": k.id });
        });
      });
      var targets = nodes.map(function (n) {
        var g = el("g", { "data-key": n.id, "aria-label": n.name + " (" + n.sub + "): " + n.learn });
        var root = n.depth === 0;
        Fig.el("rect", { x: n.x, y: n.y, width: bw, height: bh, rx: 2, "class": root ? "is-claim" : "is-track" }, g);
        var t1 = Fig.el("text", { x: n.x + bw / 2, y: n.y + 17, "text-anchor": "middle", "class": "strong", text: n.name }, g);
        var t2 = Fig.el("text", { x: n.x + bw / 2, y: n.y + 32, "text-anchor": "middle", "class": "mono", text: n.sub }, g);
        if (root) { t1.setAttribute("style", "fill: var(--sp-on-accent)"); t2.setAttribute("style", "fill: var(--sp-on-accent)"); }
        return g;
      });

      // size bars: the flat Arrow buffer against the whole tree, on one byte scale
      var vx = treeBytes(TREE), barH = Math.min(22, B.h / 5);
      var scale = (B.w - 4) / ARROW.bytes;
      var y0 = B.y + (stacked ? 4 : B.h / 2 - 2 * barH - 12);
      text(el, B.x, y0 + 10, "Arrow · " + Fig.fmt.bytes(ARROW.bytes), "mono ink");
      el("rect", { x: B.x, y: y0 + 16, width: Math.max(1, ARROW.bytes * scale), height: barH, "class": "is-muted" });
      var y1 = y0 + 16 + barH + 18;
      text(el, B.x, y1 + 10, "Vortex · " + Fig.fmt.bytes(vx), "mono ink");
      el("rect", { x: B.x, y: y1 + 16, width: Math.max(2, vx * scale), height: barH, "class": "is-claim" });

      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, targets);
      onSel = function (sel) {
        if (!sel) { readout(); return; }
        var id = sel.getAttribute("data-key"), n = nodes.filter(function (m) { return m.id === id; })[0];
        activateKey(ctx.root, id);
        Fig.readout(ctx.readout, [
          { label: n.name, value: n.sub },
          { label: "Bytes", value: Fig.fmt.bytes(treeBytes(n)) }
        ]);
      };
      function readout() {
        Fig.readout(ctx.readout, [
          { label: "Arrow", value: Fig.fmt.bytes(ARROW.bytes) },
          { label: "Vortex tree", value: Fig.fmt.bytes(vx), claim: true },
          { label: "Ratio", value: Fig.fmt.ratio(ARROW.bytes / vx) }
        ]);
      }
      readout();
    }
    return draw;
  });

  // ================================================================== F5.2 filter on a dictionary
  // Eleven discount values (tpch_gen DISC_RATES), a 64-row sample of codes, and the work each strategy
  // does over all ROWS. Q6 keeps 0.05, 0.06 and 0.07.
  Fig.mount("fig-compressed-filter", function (ctx) {
    var VALUES = [0, 0.01, 0.02, 0.03, 0.04, 0.05, 0.06, 0.07, 0.08, 0.09, 0.10];
    var SAMPLE = 64;
    var rng = Fig.rng(7), codes = [];
    for (var i = 0; i < SAMPLE; i++) codes.push(Math.floor(rng() * VALUES.length));
    var segs = ctx.controls.querySelectorAll(".seg");
    var strat = "dict", pred = "q6", onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });
    var s1 = Fig.seg(segs[0], function (v) { strat = v; draw(); });
    var s2 = Fig.seg(segs[1], function (v) { pred = v; draw(); });
    strat = s1.value() || strat; pred = s2.value() || pred;
    Fig.legend(ctx.root, [
      { label: "matches the predicate", cls: "is-claim" },
      { label: "read, no match", cls: "is-keep" },
      { label: "not read", cls: "is-track" }
    ]);

    function matches(v) {
      if (pred === "q6") return v >= 0.05 - 1e-9 && v <= 0.07 + 1e-9;
      if (pred === "all") return v <= 0.10 + 1e-9;
      return v > 0.10 + 1e-9;
    }

    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 480;
      var labW = narrow ? 0 : 120, x0 = labW, gw = W - labW - 2;
      var anyMatch = VALUES.some(matches), allMatch = VALUES.every(matches);
      // Dictionary first: no match ends the range; an all-match proves the conjunct (codes unread when
      // the column is not needed later and has no nulls; filter.rs apply_cached_dict_values_step).
      var codesRead = strat === "decode" || (anyMatch && !allMatch);

      // row 1: dictionary values
      var rowGap = narrow ? 34 : 26, vy = narrow ? 18 : 8;
      var vh = Math.max(24, Math.min(48, (H - vy - 2 * rowGap - 6) / 3)), vw = gw / VALUES.length;
      text(el, narrow ? 0 : 0, narrow ? vy - 6 : vy + vh / 2 + 4, narrow ? "discount rates (%)" : "values (11)", "ink");
      var valueEls = VALUES.map(function (v, k) {
        var cls = strat === "decode" ? "is-track" : matches(v) ? "is-claim" : "is-keep";
        var g = el("g", { "data-key": "v" + k, "aria-label": "Value " + v.toFixed(2) + ", code " + k + (strat === "dict" ? (matches(v) ? ": matches" : ": no match") : ": not evaluated on its own") });
        Fig.el("rect", { x: x0 + k * vw + 1, y: vy, width: vw - 2, height: vh, "class": cls }, g);
        var t = Fig.el("text", { x: x0 + k * vw + vw / 2, y: vy + vh / 2 + 4, "text-anchor": "middle", "class": "mono" + (cls === "is-claim" ? "" : " ink"), text: narrow ? String(Math.round(v * 100)) : v.toFixed(2) }, g);
        if (cls === "is-claim") t.setAttribute("style", "fill: var(--sp-on-accent)");
        if (cls === "is-keep") t.setAttribute("style", "fill: var(--sp-surface)");
        return g;
      });

      // row 2: codes (sample)
      var cy = vy + vh + rowGap, ch = vh, cw = gw / SAMPLE;
      text(el, 0, narrow ? cy - 6 : cy + ch / 2 + 4, narrow ? "codes, 64 of 6,000,008 rows" : "codes", "ink");
      codes.forEach(function (c, r) {
        var cls = !codesRead ? "is-track" : matches(VALUES[c]) ? "is-claim" : "is-keep";
        el("rect", { x: x0 + r * cw + 0.5, y: cy, width: Math.max(0.5, cw - 1), height: ch, "class": cls, "data-sel": "", "data-key": "v" + c });
      });

      // row 3: decoded doubles (decode-first only)
      var dy = cy + ch + rowGap;
      text(el, 0, narrow ? dy - 6 : dy + ch / 2 + 4, narrow ? "decoded doubles" : "doubles built", "ink");
      codes.forEach(function (c, r) {
        var cls = strat !== "decode" ? "is-track" : matches(VALUES[c]) ? "is-claim" : "is-keep";
        el("rect", { x: x0 + r * cw + 0.5, y: dy, width: Math.max(0.5, cw - 1), height: ch, "class": cls, "data-sel": "", "data-key": "v" + c });
      });

      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, valueEls);
      onSel = function (sel) {
        if (!sel) { readout(); return; }
        var key = sel.getAttribute("data-key"), k = Number(key.slice(1));
        activateKey(ctx.root, key);
        var n = codes.filter(function (c) { return c === k; }).length;
        Fig.readout(ctx.readout, [
          { label: "Value", value: VALUES[k].toFixed(2) },
          { label: "Sample rows", value: n + " of " + SAMPLE },
          { label: "Predicate", value: matches(VALUES[k]) ? "matches" : "no match", claim: matches(VALUES[k]) }
        ]);
      };
      function readout() {
        var dict = strat === "dict";
        Fig.readout(ctx.readout, [
          { label: "Comparisons", value: commas(dict ? VALUES.length : ROWS), claim: dict },
          { label: "Codes read", value: commas(codesRead ? ROWS : 0), claim: dict && !codesRead },
          { label: "Doubles built", value: commas(dict ? 0 : ROWS), claim: dict }
        ]);
      }
      readout();
    }
    return draw;
  });

})();
