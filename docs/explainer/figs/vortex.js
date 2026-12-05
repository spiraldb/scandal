// vortex.html figures: F2.1 fig-encoding-tree, F2.2 fig-compressed-filter, F2.3 fig-vector-handoff.
(function () {
  "use strict";

  var ROWS = 6000008;                                     // lineitem rows at SF=1 (q6.rows)

  function text(el, x, y, s, cls, extra) {
    var a = { x: x, y: y, text: s, "class": cls || "" };
    if (extra) Object.keys(extra).forEach(function (k) { a[k] = extra[k]; });
    return el("text", a);
  }
  function activateKey(root, key) {
    if (!key) return;
    root.querySelectorAll('[data-key="' + key + '"]').forEach(function (n) { n.setAttribute("data-active", ""); });
  }

  // ================================================================== F2.1 an encoding tree
  // One column as a Vortex array tree beside the same column as a flat Arrow buffer. Encodings are
  // plausible choices for the generated columns, not read from the benchmark file; byte counts are
  // arithmetic over ROWS.
  Fig.mount("fig-encoding-tree", function (ctx) {
    var SHIP_MODE_BYTES = (7 + 3 + 4 + 4 + 5 + 4 + 3) / 7;  // REG AIR, AIR, RAIL, SHIP, TRUCK, MAIL, FOB
    var COLS = {
      disc: {
        arrow: { label: "Arrow Float64", bytes: 8 * ROWS },
        tree: { id: "dict", name: "Dict", sub: "6,000,008 rows",
          learn: "The column holds 11 distinct values. A predicate on the column is a predicate on 11 values; when none match, every row is ruled out.",
          kids: [
            { id: "values", name: "values", sub: "f64 × 11", bytes: 11 * 8,
              learn: "Evaluate 0.05 ≤ d ≤ 0.07 on these 11 doubles: 3 match. This is the only place the comparison runs." },
            { id: "codes", name: "codes", sub: "BitPacked, 4 bits", bytes: ROWS / 2,
              learn: "Row i holds values[code i]. Read only when some value matched; the 3 matching codes become a row mask by lookup." }
          ] }
      },
      price: {
        arrow: { label: "Arrow Float64", bytes: 8 * ROWS },
        tree: { id: "alp", name: "ALP", sub: "exponent 0",
          learn: "The generator's prices are whole dollars, so every double is exactly an integer and there are no patches. Vortex ships compare and between kernels for ALP that run on those integers.",
          kids: [
            { id: "for", name: "FoR", sub: "reference = minimum",
              learn: "Stores each value minus the column minimum. The reference and the bit width bound every value under it; Vortex has a compare kernel here too.",
              kids: [
                { id: "bp", name: "BitPacked", sub: "17 bits", bytes: ROWS * 17 / 8,
                  learn: "After subtracting 900, values up to 94,050 fit in 17 bits, packed in blocks of 1,024 values. This leaf holds all the bytes." }
              ] }
          ] }
      },
      mode: {
        arrow: { label: "Arrow Utf8", bytes: 4 * (ROWS + 1) + ROWS * SHIP_MODE_BYTES },
        tree: { id: "sdict", name: "Dict", sub: "6,000,008 rows",
          learn: "The column holds 7 distinct strings. An equality or IN predicate compares 7 strings, never 6 million.",
          kids: [
            { id: "svalues", name: "values", sub: "VarBinView × 7", bytes: 7 * 16,
              learn: "Each ship mode is at most 7 bytes, so it is stored inside its 16-byte view: no separate string buffer." },
            { id: "scodes", name: "codes", sub: "BitPacked, 3 bits", bytes: ROWS * 3 / 8,
              learn: "Seven values need 3 bits per row. A matched value set becomes a row mask by lookup on these codes." }
          ] }
      }
    };
    var MAX_ARROW = Math.max(COLS.disc.arrow.bytes, COLS.price.arrow.bytes, COLS.mode.arrow.bytes);
    function treeBytes(n) { return (n.bytes || 0) + (n.kids || []).reduce(function (a, k) { return a + treeBytes(k); }, 0); }
    function flatten(n, depth, out) { n.depth = depth; out.push(n); (n.kids || []).forEach(function (k) { flatten(k, depth + 1, out); }); return out; }

    var col = "disc", onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });
    var seg = Fig.seg(ctx.controls, function (v) { col = v; draw(); });
    col = seg.value() || col;
    Fig.legend(ctx.root, [
      { label: "Vortex array tree", cls: "is-claim" },
      { label: "flat Arrow buffer", cls: "is-muted" }
    ]);

    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h, C = COLS[col];
      var stacked = W < 560;
      var T = stacked ? { x: 0, y: 0, w: W, h: H * 0.62 } : { x: 0, y: 0, w: W * 0.6, h: H };
      var B = stacked ? { x: 0, y: H * 0.66, w: W, h: H * 0.34 } : { x: W * 0.64, y: 0, w: W * 0.36, h: H };
      var nodes = flatten(C.tree, 0, []);
      var depthN = nodes.reduce(function (a, n) { return Math.max(a, n.depth); }, 0) + 1;
      var maxRow = 1;
      nodes.forEach(function (n) { maxRow = Math.max(maxRow, nodes.filter(function (m) { return m.depth === n.depth; }).length); });
      var bw = Math.min(150, T.w / maxRow - 12), bh = 40, vgap = (T.h - 16 - depthN * bh) / Math.max(1, depthN - 1);
      vgap = Math.min(vgap, 64);
      var top = T.y + Math.max(8, (T.h - depthN * bh - (depthN - 1) * vgap) / 2);

      // lay out: each depth row spreads its nodes evenly
      var byDepth = {};
      nodes.forEach(function (n) { (byDepth[n.depth] = byDepth[n.depth] || []).push(n); });
      Object.keys(byDepth).forEach(function (d) {
        var row = byDepth[d];
        row.forEach(function (n, i) {
          n.x = T.x + T.w * (2 * i + 1) / (2 * row.length) - bw / 2;
          n.y = top + Number(d) * (bh + vgap);
        });
      });
      var links = [];
      nodes.forEach(function (n) {
        (n.kids || []).forEach(function (k) {
          links.push(el("line", { x1: n.x + bw / 2, y1: n.y + bh, x2: k.x + bw / 2, y2: k.y, "class": "line is-keep", "data-sel": "", "data-key": k.id }));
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
      var vx = treeBytes(C.tree), barH = Math.min(22, B.h / 5);
      var scale = (B.w - 4) / MAX_ARROW;
      var y0 = B.y + (stacked ? 4 : B.h / 2 - 2 * barH - 12);
      text(el, B.x, y0 + 10, C.arrow.label + " · " + Fig.fmt.bytes(C.arrow.bytes), "mono ink");
      el("rect", { x: B.x, y: y0 + 16, width: Math.max(1, C.arrow.bytes * scale), height: barH, "class": "is-muted" });
      var y1 = y0 + 16 + barH + 18;
      text(el, B.x, y1 + 10, "Vortex tree · " + Fig.fmt.bytes(vx), "mono ink");
      el("rect", { x: B.x, y: y1 + 16, width: Math.max(2, vx * scale), height: barH, "class": "is-claim" });

      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, targets);
      onSel = function (sel) {
        if (!sel) { readout(); return; }
        var id = sel.getAttribute("data-key"), n = nodes.filter(function (m) { return m.id === id; })[0];
        activateKey(ctx.root, id);
        Fig.readout(ctx.readout, [
          { label: n.name, value: n.sub },
          { label: "Bytes in subtree", value: Fig.fmt.bytes(treeBytes(n)) },
          { note: n.learn }
        ]);
      };
      function readout() {
        Fig.readout(ctx.readout, [
          { label: C.arrow.label, value: Fig.fmt.bytes(C.arrow.bytes) },
          { label: "Vortex tree", value: Fig.fmt.bytes(vx), claim: true },
          { label: "Ratio", value: Fig.fmt.ratio(C.arrow.bytes / vx) }
        ]);
      }
      readout();
    }
    return draw;
  });

  // ================================================================== F2.2 filter on a dictionary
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

    function matches(v) { return pred === "q6" ? v >= 0.05 - 1e-9 && v <= 0.07 + 1e-9 : v > 0.10 + 1e-9; }

    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 480;
      var labW = narrow ? 0 : 120, x0 = labW, gw = W - labW - 2;
      var anyMatch = VALUES.some(matches);
      var codesRead = strat === "decode" || anyMatch;

      // row 1: dictionary values
      var rowGap = narrow ? 34 : 26, vy = narrow ? 18 : 8;
      var vh = Math.max(24, Math.min(48, (H - vy - 2 * rowGap - 6) / 3)), vw = gw / VALUES.length;
      text(el, narrow ? 0 : 0, narrow ? vy - 6 : vy + vh / 2 + 4, narrow ? "dictionary values (11)" : "values (11)", "ink");
      var valueEls = VALUES.map(function (v, k) {
        var cls = strat === "decode" ? "is-track" : matches(v) ? "is-claim" : "is-keep";
        var g = el("g", { "data-key": "v" + k, "aria-label": "Value " + v.toFixed(2) + ", code " + k + (strat === "dict" ? (matches(v) ? ": matches" : ": no match") : ": not evaluated on its own") });
        Fig.el("rect", { x: x0 + k * vw + 1, y: vy, width: vw - 2, height: vh, "class": cls }, g);
        var t = Fig.el("text", { x: x0 + k * vw + vw / 2, y: vy + vh / 2 + 4, "text-anchor": "middle", "class": "mono" + (cls === "is-claim" ? "" : " ink"), text: narrow ? String(Math.round(v * 100)) : v.toFixed(2) }, g);
        if (cls === "is-claim") t.setAttribute("style", "fill: var(--sp-on-accent)");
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
      var note = strat === "decode" ? "every code is decoded to a double, then compared"
        : anyMatch ? "the 3 matching codes become a row mask; no doubles are built"
        : "no value matches: the codes are never read";

      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, valueEls);
      onSel = function (sel) {
        if (!sel) { readout(); return; }
        var key = sel.getAttribute("data-key"), k = Number(key.slice(1));
        activateKey(ctx.root, key);
        var n = codes.filter(function (c) { return c === k; }).length;
        Fig.readout(ctx.readout, [
          { label: "Value", value: VALUES[k].toFixed(2) + ", code " + k },
          { label: "Sample rows", value: n + " of " + SAMPLE },
          { label: "Predicate", value: matches(VALUES[k]) ? "matches" : "no match", claim: matches(VALUES[k]) }
        ]);
      };
      function readout() {
        var dict = strat === "dict";
        Fig.readout(ctx.readout, [
          { label: "Comparisons", value: dict ? VALUES.length : ROWS, claim: dict },
          { label: "Codes read", value: codesRead ? ROWS : 0, claim: dict && !codesRead },
          { label: "Doubles built", value: dict ? 0 : ROWS, claim: dict },
          { note: note }
        ]);
      }
      readout();
    }
    return draw;
  });

  // ================================================================== F2.3 Vortex arrays as the hub
  // Sources lower into Vortex arrays; host adapters hand them to engine vectors. Status is the
  // engine's today, from the code: only the Arrow edge is live and copy-free for canonical arrays.
  Fig.mount("fig-vector-handoff", function (ctx) {
    var SRC = [
      { id: "vortex", name: "Vortex file", kind: "live", edge: "Layouts lower to Vortex arrays as stored: dictionary, run-end and bit-packed arrays stay encoded." },
      { id: "parquet", name: "Parquet file", kind: "live", edge: "Pages decode into Vortex arrays; an all-dictionary chunk arrives as a dictionary array." },
      { id: "iceberg", name: "Iceberg table", kind: "model", edge: "In-memory model of snapshots and deletes over the same arrays; no catalog integration." }
    ];
    var DST = [
      { id: "arrow", name: "Arrow → DataFusion", kind: "claim", edge: "Canonical arrays export without copying their buffers when the schema declares text as Utf8View and no dictionaries; compressed arrays decode once on the way out." },
      { id: "duckdb", name: "DuckDB vectors", kind: "live", edge: "The adapter converts to Arrow and copies into flat vectors today; upstream vortex-duckdb keeps constant, dictionary and sequence vectors." },
      { id: "velox", name: "Velox vectors", kind: "not-built", edge: "Not built. Velox has flat, constant, dictionary, sequence and biased vectors to receive encoded arrays." },
      { id: "device", name: "Device memory", kind: "not-built", edge: "Placement plumbing only: the I/O layer can reserve device bytes; no plan node requests it and no GPU engine is integrated." }
    ];
    var STATUS = { live: "live", claim: "live, copy-free", model: "in-memory model", "not-built": "not built" };
    Fig.legend(ctx.root, [
      { label: "live, copy-free", cls: "is-claim" },
      { label: "live", cls: "is-keep" },
      { label: "in-memory model", pattern: "dots" },
      { label: "not built", pattern: "hatch" }
    ]);
    var onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });

    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var stacked = W < 560;
      var bw = stacked ? Math.min(150, W / 2 - 24) : Math.min(170, W * 0.24), bh = 30;
      var hubW = stacked ? Math.min(220, W * 0.7) : Math.min(200, W * 0.26), hubH = 56;
      var hub, srcPos, dstPos;
      if (!stacked) {
        hub = { x: W / 2 - hubW / 2, y: H / 2 - hubH / 2 };
        srcPos = SRC.map(function (s, i) { return { x: 0, y: H * (i + 1) / (SRC.length + 1) - bh / 2 }; });
        dstPos = DST.map(function (d, i) { return { x: W - bw, y: H * (i + 1) / (DST.length + 1) - bh / 2 }; });
      } else {
        // sources on top in a row, hub in the middle, destinations as a 2 x 2 grid below
        var sw = (W - 8) / SRC.length - 6;
        srcPos = SRC.map(function (s, i) { return { x: i * (sw + 6) + 4, y: 6, w: sw }; });
        hub = { x: W / 2 - hubW / 2, y: H * 0.36 };
        dstPos = DST.map(function (d, i) { return { x: (i % 2) * (W / 2) + (W / 2 - bw) / 2, y: H * 0.64 + Math.floor(i / 2) * (bh + 30), row: Math.floor(i / 2), col: i % 2 }; });
      }
      function fillFor(kind) {
        if (kind === "claim") return { cls: "is-claim" };
        if (kind === "live") return { cls: "is-keep" };
        if (kind === "model") return { fill: Fig.pattern(el, "dots") };
        return { fill: Fig.pattern(el, "hatch") };
      }
      function box(it, p, side) {
        var w = p.w || bw, key = side + ":" + it.id;
        var d;
        if (!stacked) {
          d = side === "s" ? "M" + (p.x + w) + "," + (p.y + bh / 2) + " L" + hub.x + "," + (hub.y + hubH / 2)
            : "M" + (hub.x + hubW) + "," + (hub.y + hubH / 2) + " L" + p.x + "," + (p.y + bh / 2);
        } else if (side === "s") {
          d = "M" + (p.x + w / 2) + "," + (p.y + bh) + " L" + W / 2 + "," + hub.y;
        } else if (p.row === 0) {
          d = "M" + W / 2 + "," + (hub.y + hubH) + " L" + (p.x + w / 2) + "," + p.y;
        } else {
          // second row: leave the hub sideways and run down the outer gutter, clear of the first row
          var left = p.col === 0, gx = left ? 5 : W - 5, hx = left ? hub.x : hub.x + hubW;
          d = "M" + hx + "," + (hub.y + hubH / 2) + " L" + gx + "," + (hub.y + hubH / 2) + " L" + gx + "," + (p.y + bh / 2) + " L" + (left ? p.x : p.x + w) + "," + (p.y + bh / 2);
        }
        var lineCls = it.kind === "claim" ? "is-claim" : it.kind === "live" ? "is-keep" : "is-muted";
        el("path", { d: d, "class": "line " + lineCls + (it.kind === "live" || it.kind === "claim" ? "" : " dashed"), "data-sel": "", "data-key": key });
        var g = el("g", { "data-key": key, "aria-label": it.name + ", " + STATUS[it.kind] + ": " + it.edge });
        var f = fillFor(it.kind);
        Fig.el("rect", { x: p.x, y: p.y, width: w, height: bh, rx: 2, "class": f.cls || "is-track", fill: f.fill }, g);
        var t = Fig.el("text", { x: p.x + w / 2, y: p.y + bh / 2 + 4, "text-anchor": "middle", "class": "strong", text: stacked && it.name.length > 14 ? it.name.split(" ")[0] : it.name }, g);
        if (f.cls) t.setAttribute("style", "fill: var(--sp-surface)");
        return g;
      }
      var targets = SRC.map(function (s, i) { return box(s, srcPos[i], "s"); }).concat(DST.map(function (d, i) { return box(d, dstPos[i], "d"); }));
      var hg = el("g", { "data-sel": "" });
      Fig.el("rect", { x: hub.x, y: hub.y, width: hubW, height: hubH, rx: 2, "class": "is-track" }, hg);
      Fig.el("text", { x: hub.x + hubW / 2, y: hub.y + 24, "text-anchor": "middle", "class": "strong", text: "Vortex arrays" }, hg);
      Fig.el("text", { x: hub.x + hubW / 2, y: hub.y + 41, "text-anchor": "middle", "class": "mono", text: "compressed, in memory" }, hg);

      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, targets);
      onSel = function (sel) {
        if (!sel) { readout(); return; }
        var key = sel.getAttribute("data-key");
        activateKey(ctx.root, key);
        hg.setAttribute("data-active", "");
        var id = key.slice(2), it = SRC.concat(DST).filter(function (x) { return x.id === id; })[0];
        Fig.readout(ctx.readout, [
          { label: it.name.split(" ")[0], value: STATUS[it.kind], claim: it.kind === "claim" },
          { note: it.edge }
        ]);
      };
      function readout() {
        Fig.readout(ctx.readout, [
          { label: "Live sources", value: "2 of " + SRC.length },
          { label: "Live destinations", value: "2 of " + DST.length },
          { label: "Copy-free", value: "Arrow", claim: true },
          { note: "Canonical arrays export to Arrow without copying under a Utf8View, non-dictionary schema; DuckDB copies into flat vectors, and Velox and device memory are not built." }
        ]);
      }
      readout();
    };
  });
})();
