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
  // Vortex and Parquet lower into the same concrete Plan shapes.
  // Evidence attaches directly to nodes; Parquet exposes page splits via with_refine.
  function leaf(label, ev) { return { k: "Leaf", label: label, ev: ev || null }; }
  var TREES = [
    { title: "Vortex", root: { k: "Concat", label: "chunks", ev: "Zones", c: [
      { k: "Struct", label: "fields", c: [
        { k: "Dict", label: "country", c: [leaf("codes"), leaf("entries")] },
        { k: "Validity", label: "qty", ev: "Zones", c: [leaf("values"), leaf("valid")] },
        leaf("price")
      ] }
    ] } },
    { title: "Parquet", root: { k: "Concat", label: "groups", ev: "Zones", c: [
      { k: "Struct", label: "group", ev: "Bloom", c: [
        { k: "Dict", label: "country", c: [leaf("codes"), leaf("entries")] },
        { k: "Packed", label: "qty", refine: true, ev: "Zones", c: [leaf("pages")] },
        leaf("price")
      ] }
    ] } }
  ];
  var SERVED = {
    Evidence: "Feeds the single evidence lattice from any node",
    Dict: "Evaluates predicates on distinct entries before codes",
    Refine: "Fetches page index only when time model says it pays",
    Leaf: "Opens once via Codec and decodes masked rows"
  };

  function matchesCur(n, cur) {
    if (cur === "Evidence") return !!n.ev;
    if (cur === "Refine") return !!n.refine;
    return n.k === cur;
  }

  Fig.mount("fig-plan-tree", function (ctx) {
    var cur = "Evidence";
    var seg = Fig.seg(ctx.controls, function (v) { cur = v; draw(); });
    cur = seg.value() || cur;
    Fig.legend(ctx.root, [
      { label: "selected concept", cls: "is-claim" },
      { label: "other plan nodes", cls: "is-keep" }
    ]);
    function show(d) {
      if (!d) {
        Fig.readout(ctx.readout, [
          { label: "Highlight", value: cur, claim: true },
          { label: "Role", value: SERVED[cur] }
        ]);
        return;
      }
      var extra = [d.label];
      if (d.ev) extra.push("Evidence: " + d.ev);
      if (d.refine) extra.push("with_refine");
      Fig.readout(ctx.readout, [
        { label: d.fmt, value: d.k, claim: matchesCur(d, cur) },
        { label: "Details", value: extra.join(" · ") }
      ]);
    }
    onSelect(ctx.root, show);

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
      var stacked = H > 420, pad = 6, gap = 24, head = 22;
      var levels = 4;
      var tw = stacked ? W - 2 * pad : (W - 2 * pad - gap) / 2;
      var th = stacked ? (H - gap) / 2 : H;
      var rowH = (th - head - 6) / levels;
      var bh = Math.min(44, rowH - 12);
      var groups = [];
      TREES.forEach(function (t, ti) {
        var x0 = stacked ? pad : pad + ti * (tw + gap);
        var y0 = stacked ? ti * (th + gap) : 0;
        var leaves = layout(t.root, 0, 0);
        var slot = tw / leaves;
        function bwOf(n) { return Math.min(130, (n.l1 - n.l0) * slot - 5); }
        el("text", { x: x0, y: y0 + 15, "class": "strong", text: t.title });
        function cx(n) { return x0 + slot * (n.l0 + n.l1) / 2; }
        function cy(n) { return y0 + head + n.depth * rowH + (rowH - bh) / 2; }
        (function edges(n) {
          (n.c || []).forEach(function (c) {
            var px = cx(n), py = cy(n) + bh, qx = cx(c), qy = cy(c), my = (py + qy) / 2;
            el("path", { d: "M" + px + "," + py + "V" + my + "H" + qx + "V" + qy, "class": "rule" + (n.refine ? " dashed" : "") });
            edges(c);
          });
        })(t.root);
        (function nodes(n) {
          var hit = matchesCur(n, cur), bw = bwOf(n), x = cx(n) - bw / 2, y = cy(n);
          var sub = n.ev ? n.label + " · " + n.ev : n.label;
          var g = el("g", { "aria-label": t.title + ": " + n.k + ", " + sub, role: "img" });
          el("rect", { x: x, y: y, width: bw, height: bh, rx: 3, "class": hit ? "is-pair" : "is-track", "fill-opacity": hit ? 0.25 : 1, "pointer-events": "all" }, g);
          el("rect", { x: x, y: y, width: bw, height: bh, rx: 3, "class": "stroke " + (hit ? "is-claim" : "is-keep"), "stroke-width": hit ? 2 : 1 }, g);
          fit(el("text", { x: cx(n), y: y + bh / 2 - 3, "text-anchor": "middle", "class": hit ? "strong" : "ink", text: n.k }, g), bw - 4);
          fit(el("text", { x: cx(n), y: y + bh / 2 + 12, "text-anchor": "middle", "class": "mono", text: sub }, g), bw - 4);
          g._d = { fmt: t.title, k: n.k, label: n.label, ev: n.ev, refine: n.refine };
          groups.push(g);
          (n.c || []).forEach(nodes);
        })(t.root);
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F2.2 fig-table-deletes
  // Tables as plans made of other plans with live rows derived from delete masks.
  // Shows 3 files under a Directory: File 0 (Parquet, 8 rows), File 1 (Vortex, 6 rows),
  // File 2 (Parquet, 8 rows), each in a 10-slot sparse address bucket ([0,10), [10,20), [20,30)).
  Fig.mount("fig-table-deletes", function (ctx) {
    var FILES = [
      { id: 0, name: "part-0.parquet", fmt: "Parquet", slot: [0, 10], rows: 8, dense: true },
      { id: 1, name: "part-1.vortex", fmt: "Vortex", slot: [10, 20], rows: 6, dense: true },
      { id: 2, name: "part-2.parquet", fmt: "Parquet", slot: [20, 30], rows: 8, dense: true }
    ];
    // For each delete scenario: per-file delete masks (local positions), min/max count bounds.
    var SCENARIOS = {
      none: {
        label: "No deletes",
        files: [
          { del: [], minDel: 0, maxDel: 0, maskNote: "no delete plan" },
          { del: [], minDel: 0, maxDel: 0, maskNote: "no delete plan" },
          { del: [], minDel: 0, maxDel: 0, maskNote: "no delete plan" }
        ]
      },
      dv: {
        label: "Deletion vector (exact count)",
        files: [
          { del: [2, 5], minDel: 2, maxDel: 2, maskNote: "Puffin DV: exact 2 deleted" },
          { del: [], minDel: 0, maxDel: 0, maskNote: "no delete plan" },
          { del: [1], minDel: 1, maxDel: 1, maskNote: "Puffin DV: exact 1 deleted" }
        ]
      },
      pos: {
        label: "Position delete file (upper bound)",
        files: [
          { del: [2, 5], minDel: 0, maxDel: 3, maskNote: "Pos file (3 rows): 0..3 may hit part-0" },
          { del: [], minDel: 0, maxDel: 0, maskNote: "no delete plan" },
          { del: [1], minDel: 0, maxDel: 3, maskNote: "Pos file (3 rows): 0..3 may hit part-2" }
        ]
      }
    };
    var mode = "dv";
    var seg = Fig.seg(ctx.controls, function (v) { mode = v; draw(); });
    mode = seg.value() || mode;
    Fig.legend(ctx.root, [
      { label: "live row", cls: "is-keep" },
      { label: "deleted by mask (address kept)", cls: "is-claim" },
      { label: "directory gap (no row)", cls: "is-track" }
    ]);

    var selectedFile = null;
    ctx.root.addEventListener("fig:select", function (ev) {
      selectedFile = ev.detail && ev.detail._fi != null ? ev.detail._fi : null;
      readout();
    });

    function totals(sc) {
      var phys = 0, lo = 0, hi = 0, opens = 0;
      FILES.forEach(function (f, i) {
        var d = sc.files[i];
        phys += f.rows;
        var fLo = Math.max(0, f.rows - d.maxDel);
        var fHi = Math.max(0, f.rows - d.minDel);
        lo += fLo; hi += fHi;
        if (fLo !== fHi) opens++;
      });
      return { phys: phys, lo: lo, hi: hi, opens: opens };
    }

    function readout() {
      var sc = SCENARIOS[mode];
      if (selectedFile != null) {
        var f = FILES[selectedFile], d = sc.files[selectedFile];
        var fLo = Math.max(0, f.rows - d.maxDel), fHi = Math.max(0, f.rows - d.minDel);
        Fig.readout(ctx.readout, [
          { label: f.name, value: f.fmt + " · [" + f.slot[0] + ", " + f.slot[1] + ")" },
          { label: "Live count", value: fLo === fHi ? fLo + " (exact)" : fLo + "–" + fHi + " (open deletes)", claim: fLo === fHi },
          { label: "Mask", value: d.maskNote }
        ]);
        return;
      }
      var t = totals(sc);
      Fig.readout(ctx.readout, [
        { label: "COUNT(*) bounds", value: t.lo === t.hi ? t.lo + " (exact)" : t.lo + "–" + t.hi, claim: true },
        { label: "Files to open for COUNT(*)", value: t.opens + " of " + FILES.length },
        { label: "Address space", value: "0..30 (8 gap slots)" }
      ]);
    }

    function draw() {
      var sc = SCENARIOS[mode];
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var stacked = W < 540;
      var pad = 8, gap = stacked ? 12 : 16;
      var fw = stacked ? W - 2 * pad : (W - 2 * pad - 2 * gap) / 3;
      var fh = stacked ? (H - 36 - 2 * gap) / 3 : H - 44;
      var top = 28;
      el("text", { x: pad, y: 15, "class": "strong", text: "Directory Plan::concat (3 files, sparse addresses 0..30)" });
      var groups = [];
      FILES.forEach(function (f, i) {
        var d = sc.files[i];
        var x = stacked ? pad : pad + i * (fw + gap);
        var y = stacked ? top + i * (fh + gap) : top;
        var fLo = Math.max(0, f.rows - d.maxDel), fHi = Math.max(0, f.rows - d.minDel);
        var g = el("g", { "aria-label": f.name + ": " + f.rows + " physical rows, " + d.maskNote, role: "img" });
        g._fi = i;
        el("rect", { x: x, y: y, width: fw, height: fh, rx: 4, "class": "stroke " + (fLo === fHi ? "is-keep" : "is-claim"), "fill": "var(--sp-surface-raised)", "stroke-width": fLo === fHi ? 1 : 1.5, "pointer-events": "all" }, g);
        fit(el("text", { x: x + 8, y: y + 17, "class": "strong", text: f.name }, g), fw - 72);
        el("text", { x: x + fw - 8, y: y + 17, "text-anchor": "end", "class": "mono", text: "[" + f.slot[0] + ".." + f.slot[1] + ")" }, g);

        // Data row strip (10 slots per bucket: rows + directory gap)
        var sx = x + 8, sw = fw - 16, cellW = sw / 10;
        var rowY = y + (stacked ? 26 : 36), rowH = stacked ? 16 : 26;
        if (!stacked) el("text", { x: sx, y: rowY - 5, "class": "mono", text: "child rows + gap" }, g);
        for (var r = 0; r < 10; r++) {
          var isGap = r >= f.rows;
          var isDel = !isGap && d.del.indexOf(r) >= 0;
          var cls = isGap ? "is-track" : isDel ? "is-claim" : "is-keep";
          el("rect", { x: sx + r * cellW + 0.5, y: rowY, width: Math.max(2, cellW - 2), height: rowH, rx: 2, "class": cls }, g);
          if (!stacked && cellW >= 14) {
            var num = el("text", { x: sx + (r + 0.5) * cellW, y: rowY + rowH / 2 + 4, "text-anchor": "middle", "class": "mono", text: String(f.slot[0] + r) }, g);
            if (isDel) num.setAttribute("style", "fill: var(--sp-on-accent)");
            else if (!isGap) num.setAttribute("style", "fill: var(--sp-surface)");
          }
        }

        // Delete mask strip underneath
        var maskY = rowY + rowH + (stacked ? 8 : 26);
        var maskH = stacked ? 12 : 20;
        if (!stacked) el("text", { x: sx, y: maskY - 5, "class": "mono", text: "deleted: ColumnPlan (Bool)" }, g);
        for (var r2 = 0; r2 < f.rows; r2++) {
          var del2 = d.del.indexOf(r2) >= 0;
          el("rect", { x: sx + r2 * cellW + 0.5, y: maskY, width: Math.max(2, cellW - 2), height: maskH, rx: 2, "class": del2 ? "is-claim" : "is-muted" }, g);
          if (!stacked && cellW >= 14) {
            var t2 = el("text", { x: sx + (r2 + 0.5) * cellW, y: maskY + maskH / 2 + 4, "text-anchor": "middle", "class": "mono", text: del2 ? "T" : "F" }, g);
            if (del2) t2.setAttribute("style", "fill: var(--sp-on-accent)");
          }
        }

        // Derived count summary line
        var sumY = maskY + maskH + (stacked ? 16 : 24);
        var countTxt = fLo === fHi
          ? "Count: " + fLo + " exact (no open)"
          : "Count: " + fLo + ".." + fHi + " (resolve deletes)";
        fit(el("text", { x: sx, y: sumY, "class": fLo === fHi ? "ink" : "strong", text: countTxt }, g), sw);
        if (!stacked) fit(el("text", { x: sx, y: sumY + 18, text: d.maskNote }, g), sw);
        groups.push(g);
      });
      Fig.selectable(ctx.root, groups);
      readout();
    }
    return draw;
  });

})();
