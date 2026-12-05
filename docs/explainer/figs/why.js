// why.html figures: F1.1 fig-parquet-read, F1.2 fig-six-coupled, F1.3 fig-mxn.
(function () {
  "use strict";

  // ------------------------------------------------------------------ shared helpers
  function text(el, x, y, s, cls, extra) {
    var a = { x: x, y: y, text: s, "class": cls || "" };
    if (extra) Object.keys(extra).forEach(function (k) { a[k] = extra[k]; });
    return el("text", a);
  }
  // Marks every element carrying data-key === key as active (after Fig.select picked one).
  function activateKey(root, key) {
    if (!key) return;
    root.querySelectorAll('[data-key="' + key + '"]').forEach(function (n) { n.setAttribute("data-active", ""); });
  }

  // ================================================================== F1.1 a plain Parquet read
  // A schematic file: 6 row groups x 8 column chunks, footer at the end. Column 0 carries the
  // date filter; columns 0, 3 and 5 are projected. Column chunks have different byte sizes and
  // different page counts, so page boundaries do not line up across columns.
  Fig.mount("fig-parquet-read", function (ctx) {
    var RG = 6, COLS = 8, MiB = 1048576;
    var colSize = [1.0, 0.55, 1.35, 0.8, 1.2, 0.7, 1.6, 0.9];      // relative chunk widths
    var colPages = [4, 3, 5, 4, 3, 4, 5, 3];                         // pages per chunk
    var PROJ = [0, 3, 5];
    var KEEP_RG = { 2: [0.35, 1.0], 3: [0.0, 0.5] };                 // row fraction kept by page stats
    var FOOTER_BYTES = 0.18 * MiB;
    var BASE = 0.5 * MiB;                                            // bytes per unit width

    // Byte layout: RG by RG, chunk by chunk, then the footer.
    var chunks = [], off = 0;
    for (var g = 0; g < RG; g++) for (var c = 0; c < COLS; c++) {
      var len = Math.round(colSize[c] * BASE * (0.9 + 0.04 * ((g * 7 + c * 3) % 5)));
      chunks.push({ g: g, c: c, start: off, end: off + len });
      off += len;
    }
    var footer = { start: off, end: off + FOOTER_BYTES };
    var TOTAL = footer.end;

    function pagesOf(ch) {
      var n = colPages[ch.c], out = [];
      for (var p = 0; p < n; p++) out.push({ p: p, r0: p / n, r1: (p + 1) / n,
        start: Math.round(ch.start + (ch.end - ch.start) * p / n), end: Math.round(ch.start + (ch.end - ch.start) * (p + 1) / n) });
      return out;
    }
    // Requests issued up to and including step s; each {start, end, step, label}.
    function requests(s) {
      var out = [{ start: footer.start, end: footer.end, step: 0, label: "footer (suffix read)" }];
      if (s < 2) return out;
      chunks.forEach(function (ch) {
        if (!(ch.g in KEEP_RG) || PROJ.indexOf(ch.c) < 0) return;
        if (s === 2) { out.push({ start: ch.start, end: ch.end, step: 2, label: "row group " + ch.g + ", column " + ch.c + ", whole chunk" }); return; }
        var keep = KEEP_RG[ch.g], run = null;
        pagesOf(ch).forEach(function (pg) {
          var hit = pg.r1 > keep[0] && pg.r0 < keep[1];
          if (hit && run) { run.end = pg.end; run.p1 = pg.p; }
          else if (hit) { run = { start: pg.start, end: pg.end, step: 3, g: ch.g, c: ch.c, p0: pg.p, p1: pg.p }; out.push(run); }
          else run = null;
        });
        out.forEach(function (r) {
          if (r.p0 !== undefined) r.label = "row group " + r.g + ", column " + r.c + ", page" + (r.p1 > r.p0 ? "s " + r.p0 + "–" + r.p1 : " " + r.p0) + " of " + colPages[r.c];
        });
      });
      return out;
    }

    Fig.legend(ctx.root, [
      { label: "fetched at this step", cls: "is-claim" },
      { label: "fetched earlier", cls: "is-keep" },
      { label: "not fetched", cls: "is-muted" },
      { label: "ruled out by statistics", cls: "is-track" }
    ]);
    var step = 3, onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });
    var seg = Fig.seg(ctx.controls, function (v) { step = Number(v); draw(); });
    step = Number(seg.value());

    function fetched(rs, start, end) {
      for (var i = 0; i < rs.length; i++) if (rs[i].start <= start && rs[i].end >= end) return rs[i];
      return null;
    }

    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var left = W < 420 ? 34 : 52, top = 20, gap = W < 420 ? 3 : 4;
      var rowH = (H - top - 4 - gap * RG) / (RG + 1);
      var gw = W - left - 4;
      var unit = gw / colSize.reduce(function (a, b) { return a + b; }, 0);
      var xs = [], acc = 0;
      for (var c = 0; c < COLS; c++) { xs.push(left + acc); acc += colSize[c] * unit; }
      var rs = requests(step), reqIndex = 0;

      // column headers
      for (c = 0; c < COLS; c++) {
        var w = colSize[c] * unit;
        if (w < 16) continue;
        var lbl = c === 0 && w > 50 ? "c0 filter" : "c" + c;
        text(el, xs[c] + 2, top - 6, lbl, "mono" + (PROJ.indexOf(c) >= 0 ? " ink" : ""));
      }
      var groups = {};
      for (var g = 0; g < RG; g++) {
        var y = top + g * (rowH + gap);
        var pruned = step >= 1 && !(g in KEEP_RG);
        text(el, 2, y + rowH / 2 + 4, (W < 420 ? "" : "RG ") + g, "mono" + (pruned ? "" : " ink"));
        for (c = 0; c < COLS; c++) {
          var ch = chunks[g * COLS + c], x0 = xs[c], cw = colSize[c] * unit - 2;
          var pages = step >= 3 ? pagesOf(ch) : [{ start: ch.start, end: ch.end, r0: 0, r1: 1 }];
          pages.forEach(function (pg) {
            var px = x0 + cw * pg.r0, pw = Math.max(0.5, cw * (pg.r1 - pg.r0) - (step >= 3 ? 1 : 0));
            var rq = fetched(rs, pg.start, pg.end);
            var cls = rq ? (rq.step === step ? "is-claim" : "is-keep") : pruned ? "is-track" : "is-muted";
            var r = el("rect", { x: px, y: y, width: pw, height: rowH, "class": cls });
            if (rq) {
              var k = rs.indexOf(rq);
              (groups[k] = groups[k] || []).push(r);
            }
          });
        }
      }
      // footer
      var fy = top + RG * (rowH + gap), fw = Math.max(36, gw * 0.12), fx = W - 4 - fw;
      var fr = el("rect", { x: fx, y: fy, width: fw, height: rowH, "class": step === 0 ? "is-claim" : "is-keep" });
      (groups[0] = groups[0] || []).push(fr);
      text(el, fx - 6, fy + rowH / 2 + 4, "footer", "mono ink", { "text-anchor": "end" });

      // Each request becomes one selectable group (its rects are moved into it).
      var targets = [];
      Object.keys(groups).forEach(function (k) {
        var gEl = el("g", { "data-req": k, "aria-label": "Request " + (Number(k) + 1) + ": " + rs[k].label });
        groups[k].forEach(function (r) { gEl.appendChild(r); });
        targets.push(gEl);
      });
      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, targets);
      reqIndex = rs.length;
      onSel = function (node) { readout(node ? Number(node.getAttribute("data-req")) : null); };
      readout(null);

      function readout(k) {
        var bytes = rs.reduce(function (a, r) { return a + r.end - r.start; }, 0);
        if (k === null || k === undefined || isNaN(k)) {
          Fig.readout(ctx.readout, [
            { label: "Requests", value: reqIndex, claim: true },
            { label: "Bytes fetched", value: Fig.fmt.bytes(bytes) + " of " + Fig.fmt.bytes(TOTAL) },
            { label: "Row groups read", value: step >= 2 ? "2 of 6" : "0 of 6" },
            { note: ["Footer: schema, offsets, statistics", "Statistics rule out 4 row groups", "Whole chunks of 3 projected columns", "Page index narrows each chunk to matching rows"][step] }
          ]);
          return;
        }
        var r = rs[k];
        Fig.readout(ctx.readout, [
          { label: "Request", value: k + 1 },
          { label: "Size", value: Fig.fmt.bytes(r.end - r.start), claim: true },
          { note: r.label + "; bytes " + Fig.fmt.int(r.start) + "–" + Fig.fmt.int(r.end) }
        ]);
      }
    }
    return draw;
  });

  // ================================================================== F1.2 six coupled problems
  Fig.mount("fig-six-coupled", function (ctx) {
    var NODES = [
      { id: "skip", label: "What to skip", short: "Skip", desc: "Prove zones out (and in) from statistics, soundly for nulls, NaN and signed zero." },
      { id: "fetch", label: "What to fetch together", short: "Fetch together", desc: "Merge nearby byte ranges when a round trip costs more than the gap between them." },
      { id: "memory", label: "How much to hold", short: "Hold in memory", desc: "Bound the bytes in flight and read ahead no further than memory allows." },
      { id: "order", label: "What to decode first", short: "Decode order", desc: "Filter columns first, most selective first; projected columns only for passing rows." },
      { id: "share", label: "How threads share", short: "Share threads", desc: "Divide the file without a coordinator, rebalance, never fetch a range twice." },
      { id: "react", label: "How to react mid-query", short: "React mid-query", desc: "Use runtime filters from joins and top-K that arrive after the scan has started." }
    ];
    var EDGES = [
      ["skip", "fetch", "What survives pruning decides which byte ranges sit close enough to merge."],
      ["fetch", "memory", "A merged request is larger and holds its bytes until its rows are decoded."],
      ["memory", "fetch", "The bound on bytes in flight caps how many requests may be outstanding."],
      ["order", "fetch", "Projection reads wait for the filter's result, so they are planned separately."],
      ["order", "memory", "Rows that passed the filter are held until their projected columns arrive."],
      ["share", "fetch", "Threads that split the file must not fetch the same range twice."],
      ["skip", "share", "Only surviving zones are divided among threads, so pruning changes the balance."],
      ["react", "share", "Work already handed to a thread is not taken back when a filter tightens."],
      ["react", "skip", "A runtime filter rules out zones after the first requests are in flight.", true]
    ];
    function node(id) { for (var i = 0; i < NODES.length; i++) if (NODES[i].id === id) return NODES[i]; return null; }
    var onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });

    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var cx = W / 2, cy = H / 2;
      var narrow = W < 520;
      var rx = Math.min(W / 2 - (narrow ? 70 : 110), narrow ? 120 : 260), ry = H / 2 - 34;
      var bw = narrow ? Math.min(140, W * 0.42) : 168, bh = 30;
      // ring order on a 2 x 3 grid when narrow: skip, fetch, memory down the right, order, share, react up the left
      var GRID = [[0, 0], [1, 0], [1, 1], [1, 2], [0, 2], [0, 1]];
      NODES.forEach(function (n, i) {
        if (narrow) { n.x = W * (GRID[i][0] ? 0.74 : 0.26); n.y = 24 + GRID[i][1] * (H - 48) / 2; return; }
        var a = -Math.PI / 2 + i * 2 * Math.PI / NODES.length;
        n.x = cx + rx * Math.cos(a); n.y = cy + ry * Math.sin(a);
      });
      // arrow markers (fill from classes)
      var defs = el("defs");
      [["arr-k", "is-keep"], ["arr-c", "is-claim"]].forEach(function (m) {
        var mk = Fig.el("marker", { id: "why-" + m[0], viewBox: "0 0 8 8", refX: 7, refY: 4, markerWidth: 7, markerHeight: 7, orient: "auto-start-reverse" }, defs);
        Fig.el("path", { d: "M0,0 L8,4 L0,8 z", "class": m[1] }, mk);
      });
      // edge endpoint: where the segment from a to b leaves a's box
      function exit(a, b) {
        var dx = b.x - a.x, dy = b.y - a.y;
        var t = Math.min(Math.abs((bw / 2 + 4) / (dx || 1e-9)), Math.abs((bh / 2 + 4) / (dy || 1e-9)));
        return { x: a.x + dx * t, y: a.y + dy * t };
      }
      var edgeEls = [];
      EDGES.forEach(function (e, i) {
        var a = node(e[0]), b = node(e[1]);
        var p0 = exit(a, b), p1 = exit(b, a);
        // bow pairs that run both ways so they do not overlap
        var reverse = EDGES.some(function (f) { return f[0] === e[1] && f[1] === e[0]; });
        var mx = (p0.x + p1.x) / 2, my = (p0.y + p1.y) / 2;
        var nx = -(p1.y - p0.y), ny = p1.x - p0.x, nl = Math.hypot(nx, ny) || 1;
        var bow = reverse ? 14 : 0;
        var d = "M" + p0.x + "," + p0.y + " Q" + (mx + nx / nl * bow) + "," + (my + ny / nl * bow) + " " + p1.x + "," + p1.y;
        var g = el("g", { "data-edge": i, "aria-label": node(e[0]).label + " constrains " + node(e[1]).label + ": " + e[2] });
        Fig.el("path", { d: d, "class": "line " + (e[3] ? "is-claim" : "is-keep"), "marker-end": "url(#why-" + (e[3] ? "arr-c" : "arr-k") + ")" }, g);
        Fig.el("path", { d: d, "class": "line is-track", "stroke-width": 12, "stroke-opacity": 0, "pointer-events": "stroke" }, g);
        g.setAttribute("data-key", "e" + i);
        edgeEls.push(g);
      });
      var nodeEls = NODES.map(function (n) {
        var g = el("g", { "data-node": n.id, "aria-label": n.label + ": " + n.desc });
        Fig.el("rect", { x: n.x - bw / 2, y: n.y - bh / 2, width: bw, height: bh, rx: 2, "class": "is-track" }, g);
        Fig.el("text", { x: n.x, y: n.y + 4, "text-anchor": "middle", "class": "strong", text: narrow ? n.short : n.label }, g);
        return g;
      });
      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, nodeEls.concat(edgeEls));
      onSel = function (sel) {
        if (!sel) { readout(); return; }
        if (sel.hasAttribute("data-node")) {
          var id = sel.getAttribute("data-node"), n = node(id), outs = [], ins = [];
          EDGES.forEach(function (e, i) {
            if (e[0] !== id && e[1] !== id) return;
            edgeEls[i].setAttribute("data-active", "");
            var other = e[0] === id ? e[1] : e[0];
            nodeEls[NODES.indexOf(node(other))].setAttribute("data-active", "");
            (e[0] === id ? outs : ins).push(node(other).label);
          });
          Fig.readout(ctx.readout, [{ label: "Constrains", value: outs.length }, { label: "Constrained by", value: ins.length },
            { note: n.label + ": " + n.desc + " Constrains " + (outs.join(", ") || "none") + "; constrained by " + (ins.join(", ") || "none") + "." }]);
        } else {
          var e = EDGES[Number(sel.getAttribute("data-edge"))];
          nodeEls[NODES.indexOf(node(e[0]))].setAttribute("data-active", "");
          nodeEls[NODES.indexOf(node(e[1]))].setAttribute("data-active", "");
          Fig.readout(ctx.readout, [{ label: "From", value: node(e[0]).short, claim: !!e[3] }, { label: "To", value: node(e[1]).short, claim: !!e[3] }, { note: e[2] }]);
        }
      };
      function readout() {
        Fig.readout(ctx.readout, [{ label: "Problems", value: NODES.length }, { label: "Constraints between them", value: EDGES.length },
          { label: "Arrives last", value: "runtime filter", claim: true }]);
      }
      readout();
    };
  });

  // ================================================================== F1.3 M x N vs M + N
  // Formats and engines from data.js with honest status; Postgres is listed on the host side as a
  // future pg_mooncake-style block-backed Vortex segment host.
  Fig.mount("fig-mxn", function (ctx) {
    var D = ctx.data, F = D.formats || [], E = D.hosts || [];
    var OPS = ["projection and filter", "limit and top-K", "aggregates from statistics", "runtime join filters", "key probes", "merges", "deletes"];
    var STATUS = { live: "live", model: "in-memory model", synthetic: "synthetic container", "not-built": "not built" };

    function fillFor(el, status) {
      if (status === "live") return { cls: "is-keep" };
      if (status === "not-built") return { fill: Fig.pattern(el, "hatch") };
      return { fill: Fig.pattern(el, "dots") };
    }
    Fig.legend(ctx.root, [
      { label: "an integration per format and engine", cls: "is-muted" },
      { label: "vortex-scan core", cls: "is-claim" },
      { label: "adapter, live", cls: "is-keep" },
      { label: "adapter, model or synthetic", pattern: "dots" },
      { label: "not built", pattern: "hatch" }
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
      text(el, L.x, L.y + 13, "Without a scan engine", "strong");
      var gx = L.x + labW, gy = L.y + headH, gw = L.w - labW - 44, gh = L.h - headH - 26;
      var cw = gw / E.length, chh = gh / F.length;
      E.forEach(function (h, j) {
        var g = el("g", { "data-key": "h:" + h.id, "aria-label": h.name + ": " + F.length + " integrations without a scan engine; one adapter with, " + STATUS[h.status] });
        var tx = gx + cw * j + cw / 2, ty = gy - 6;
        Fig.el("rect", { x: gx + cw * j, y: gy - headH + 22, width: cw, height: headH - 22, "class": "is-track", "fill-opacity": 0 }, g);
        Fig.el("text", { x: tx, y: ty, "class": "ink", transform: "rotate(" + (stacked ? -60 : -35) + " " + tx + " " + ty + ")", text: stacked && h.name.length > 10 ? h.name.split(" ")[0] : h.name }, g);
        targets.push(g);
      });
      F.forEach(function (f, i) {
        var g = el("g", { "data-key": "f:" + f.id, "aria-label": f.name + ": " + E.length + " integrations without a scan engine; one adapter with, " + STATUS[f.status] });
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
      text(el, stacked ? L.x : gx, gy + gh + 18, F.length + " × " + E.length + " = " + F.length * E.length + " integration cells" + (stacked ? "" : ", each planning its own operators"), "mono");

      // ---- right: M + N around one core
      text(el, R.x, R.y + 13, "With a scan engine", "strong");
      var colW = Math.min(stacked ? 110 : 116, R.w * (stacked ? 0.28 : 0.3));
      var coreW = Math.min(160, Math.max(R.w * 0.32, R.w - 2 * colW - 20));
      var core = { x: R.x + R.w / 2 - coreW / 2, y: R.y + 26 + (R.h - 26) / 2 - 36, w: coreW, h: 72 };
      function stackOf(list, x, side) {
        var top = R.y + 26, avail = R.h - 30, bh = Math.min(26, avail / list.length - 6), step = avail / list.length;
        return list.map(function (it, i) {
          var y = top + step * i + (step - bh) / 2;
          var key = (side === "f" ? "f:" : "h:") + it.id;
          var ln = el("line", { x1: side === "f" ? x + colW : x, y1: y + bh / 2, x2: side === "f" ? core.x : core.x + core.w, y2: core.y + core.h / 2,
            "class": "line " + (it.status === "live" ? "is-keep" : "is-muted") + (it.status === "not-built" ? " dashed" : ""), "data-sel": "", "data-key": key });
          var g = el("g", { "data-key": key, "aria-label": it.name + " adapter: " + STATUS[it.status] + (it.note ? ". " + it.note : "") });
          var f = fillFor(el, it.status);
          Fig.el("rect", { x: x, y: y, width: colW, height: bh, "class": f.cls || "is-track", fill: f.fill }, g);
          var label = it.name.length > 10 && colW < 110 ? it.name.split(" ")[0] : it.name;
          var t = Fig.el("text", { x: x + colW / 2, y: y + bh / 2 + 4, "text-anchor": "middle", "class": "ink", text: label }, g);
          if (it.status === "live") { t.setAttribute("class", "strong"); t.setAttribute("style", "fill: var(--sp-surface)"); }
          targets.push(g);
          return ln;
        });
      }
      stackOf(F, R.x, "f");
      stackOf(E, R.x + R.w - colW, "h");
      var cg = el("g", { "data-sel": "" });
      Fig.el("rect", { x: core.x, y: core.y, width: core.w, height: core.h, "class": "is-claim" }, cg);
      Fig.el("text", { x: core.x + core.w / 2, y: core.y + 30, "text-anchor": "middle", "class": "mono", style: "fill: var(--sp-on-accent)", text: "vortex-scan" }, cg);
      Fig.el("text", { x: core.x + core.w / 2, y: core.y + 48, "text-anchor": "middle", style: "fill: var(--sp-on-accent)", text: core.w < 130 ? "planning" : "planning, once" }, cg);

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
          { label: "Without", value: n + " integrations" },
          { label: "With", value: "1 adapter", claim: true },
          { note: it.name + ", " + STATUS[it.status] + (it.note ? ". " + it.note : "") + " Without a scan engine, each of its " + n + " integrations plans its own operators against this format or engine." }
        ]);
      };
      function readout() {
        Fig.readout(ctx.readout, [
          { label: "Without", value: F.length * E.length + " integration cells" },
          { label: "With", value: "1 core + " + (F.length + E.length) + " adapters", claim: true },
          { note: "A count of integrations, not of engineering cost: what repeats per cell is format-internal planning (pruning, coalescing, decoding). Only DataFusion and DuckDB adapters are live, and the DuckDB one is projection only." }
        ]);
      }
      readout();
    };
  });
})();
