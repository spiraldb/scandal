// why.html figures: F1.1 fig-parquet-read, F1.2 fig-runtime-chain. (The M x N figure is F1.3.)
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
  // A schematic file: 7 row groups x 8 column chunks, footer at the end (Q6's file has 7; the second
  // and third survive the date filter, q6.rg.kept). Column 0 carries the
  // date filter; columns 0, 3 and 5 are projected. Column chunks have different byte sizes and
  // different page counts, so page boundaries do not line up across columns.
  if (document.getElementById("fig-parquet-read")) Fig.mount("fig-parquet-read", function (ctx) {
    var RG = 7, COLS = 8, MiB = 1048576;
    var colSize = [1.0, 0.55, 1.35, 0.8, 1.2, 0.7, 1.6, 0.9];      // relative chunk widths
    var colPages = [4, 3, 5, 4, 3, 4, 5, 3];                         // pages per chunk
    var PROJ = [0, 3, 5];
    var KEEP_RG = { 1: [0.35, 1.0], 2: [0.0, 0.5] };                 // row fraction kept by page stats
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
      var out = [{ start: footer.start, end: footer.end, step: 0, label: "footer" }];
      if (s < 2) return out;
      chunks.forEach(function (ch) {
        if (!(ch.g in KEEP_RG) || PROJ.indexOf(ch.c) < 0) return;
        if (s === 2) { out.push({ start: ch.start, end: ch.end, step: 2, label: "RG " + ch.g + " · c" + ch.c }); return; }
        var keep = KEEP_RG[ch.g], run = null;
        pagesOf(ch).forEach(function (pg) {
          var hit = pg.r1 > keep[0] && pg.r0 < keep[1];
          if (hit && run) { run.end = pg.end; run.p1 = pg.p; }
          else if (hit) { run = { start: pg.start, end: pg.end, step: 3, g: ch.g, c: ch.c, p0: pg.p, p1: pg.p }; out.push(run); }
          else run = null;
        });
        out.forEach(function (r) {
          if (r.p0 !== undefined) r.label = "RG " + r.g + " · c" + r.c + " · page" + (r.p1 > r.p0 ? "s " + r.p0 + "–" + r.p1 : " " + r.p0);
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
            { label: "Fetched", value: Fig.fmt.pct(bytes / TOTAL, 1) + " of file" },
            { label: "Row groups", value: (step >= 2 ? Object.keys(KEEP_RG).length : 0) + " of " + RG }
          ]);
          return;
        }
        var r = rs[k];
        Fig.readout(ctx.readout, [
          { label: "Request", value: k + 1 },
          { label: "Size", value: Fig.fmt.bytes(r.end - r.start), claim: true },
          { label: "Covers", value: r.label }
        ]);
      }
    }
    return draw;
  });

  // ================================================================== F1.2 one runtime filter, five steps
  // Schematic: 40 zones. Statistics keep two runs at open; the scheduler plans four merged reads; two
  // workers claim the head of each run; a join's runtime filter then rules out zones 10-15 and 28-31.
  // Queued zones it rules out are dropped and never requested, so the planned reads over them shrink;
  // the two reads already in flight complete unchanged (bytes already read are not recalled).
  if (document.getElementById("fig-runtime-chain")) Fig.mount("fig-runtime-chain", function (ctx) {
    var N = 40;
    var KEPT = function (i) { return (i >= 6 && i <= 17) || (i >= 22 && i <= 33); };
    var FILTERED = function (i) { return (i >= 10 && i <= 15) || (i >= 28 && i <= 31); };
    var CLAIMED = { 6: "W1", 7: "W1", 8: "W1", 22: "W2", 23: "W2", 24: "W2" };
    var READS = [
      { a: 6, b: 11, inflight: true }, { a: 12, b: 17, after: [16, 17] },
      { a: 22, b: 27, inflight: true }, { a: 28, b: 33, after: [32, 33] }
    ];
    // Each step lists the decisions it touches, as the six of the text. Re-plan shows the four the
    // filter changed, so the default state carries the claim.
    var DECISIONS = ["skip", "fetch", "decode", "hold", "share", "react"];
    var STEPS = [
      { t: "Open", touches: ["skip"] },
      { t: "Plan reads", touches: ["fetch"] },
      { t: "Claim", touches: ["share", "hold"] },
      { t: "Filter arrives", touches: ["react", "skip"] },
      { t: "Re-plan", touches: ["skip", "fetch", "hold", "share"] }
    ];
    var step = STEPS.length - 1, onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });
    Fig.legend(ctx.root, [
      { label: "skipped at open", cls: "is-track" },
      { label: "queued or planned", cls: "is-muted" },
      { label: "claimed, in flight", cls: "is-keep" },
      { label: "dropped by filter", cls: "is-claim" }
    ]);

    function zoneState(i, s) {
      if (s >= 0 && !KEPT(i)) return "skip";
      if (s >= 3 && FILTERED(i) && !CLAIMED[i]) return "dropped";
      if (s >= 2 && CLAIMED[i]) return "claimed";
      return "queued";
    }
    var CLS = { skip: "is-track", queued: "is-muted", claimed: "is-keep", dropped: "is-claim" };
    var LABEL = { skip: "skipped at open", queued: "queued", claimed: "claimed", dropped: "dropped by filter" };
    function readSpan(r, s) { return s >= 4 && r.after ? r.after : [r.a, r.b]; }
    function readState(r, s) { if (s < 1) return null; if (r.inflight && s >= 2) return s >= 4 ? "done" : "inflight"; return "planned"; }

    var st = Fig.stepper(ctx.root, { steps: STEPS.length, initial: "last", onStep: function (i) { step = i; if (drawn) draw(); } });
    var drawn = false;

    function draw() {
      drawn = true;
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 520;
      var labW = narrow ? 0 : 58, x0 = labW, gw = W - labW - 4, zw = gw / N;
      var zy = narrow ? 44 : 26, zh = 34, ry = zy + zh + 18, rh = 12, ty = ry + rh + 34, cy = ty + 40, ch = 20;
      if (!narrow) {
        el("text", { x: 0, y: zy + zh / 2 + 4, "class": "mono", text: "zones" });
        el("text", { x: 0, y: ry + rh - 1, "class": "mono", text: "reads" });
        el("text", { x: 0, y: ty + 4, "class": "mono", text: "time" });
        el("text", { x: 0, y: cy + ch / 2 + 4, "class": "mono", text: "decides" });
      } else {
        el("text", { x: 0, y: zy - 24, "class": "mono", text: "zones, with reads below" });
      }
      var targets = [];
      for (var i = 0; i < N; i++) {
        var s = zoneState(i, step);
        var g = el("g", { "data-z": i, "aria-label": "Zone " + i + ": " + LABEL[s] });
        Fig.el("rect", { x: x0 + i * zw + 0.5, y: zy, width: Math.max(1, zw - 1.5), height: zh, rx: 1, "class": CLS[s] }, g);
        targets.push(g);
      }
      if (step >= 2) Object.keys(CLAIMED).forEach(function (k) {
        var i = Number(k);
        if (i === 6 || i === 22) el("text", { x: x0 + i * zw, y: zy - 5, "class": "mono ink", text: CLAIMED[k] });
      });
      READS.forEach(function (r, k) {
        var rs = readState(r, step); if (!rs) return;
        var sp = readSpan(r, step);
        var g = el("g", { "data-r": k, "aria-label": "Read over zones " + sp[0] + "–" + sp[1] + ": " + rs });
        var cls = rs === "planned" ? "is-muted" : "is-keep";
        Fig.el("rect", { x: x0 + sp[0] * zw + 0.5, y: ry, width: (sp[1] - sp[0] + 1) * zw - 1.5, height: rh, rx: 1, "class": cls }, g);
        if (step >= 4 && r.after) Fig.el("rect", { x: x0 + r.a * zw + 0.5, y: ry, width: (r.after[0] - r.a) * zw - 1.5, height: rh, rx: 1, "class": "line is-claim dashed" }, g);
        targets.push(g);
      });
      // time axis: five moments; the filter's arrival is the claim
      var tx = function (k) { return x0 + 8 + k * (gw - 16) / (STEPS.length - 1); };
      el("line", { x1: tx(0), x2: tx(STEPS.length - 1), y1: ty, y2: ty, "class": "line is-muted" });
      STEPS.forEach(function (S, k) {
        var cur = k === step;
        el("circle", { cx: tx(k), cy: ty, r: cur ? 6 : 4, "class": k === 3 ? "is-claim" : (k <= step ? "is-keep" : "is-muted") });
        var anchor = k === 0 ? "start" : k === STEPS.length - 1 ? "end" : "middle";
        el("text", { x: tx(k), y: ty + 22, "text-anchor": anchor, "class": cur ? "strong" : "mono", text: (k + 1) + (narrow ? "" : " " + S.t) });
      });
      // the decisions this step touches, as chips
      var cgap = 6, cw = Math.min(84, (gw - cgap * (DECISIONS.length - 1)) / DECISIONS.length);
      DECISIONS.forEach(function (d, k) {
        var on = STEPS[step].touches.indexOf(d) >= 0, cx = x0 + k * (cw + cgap);
        el("rect", { x: cx, y: cy, width: cw, height: ch, rx: 3, "class": on ? "is-claim" : "is-track" });
        el("text", { x: cx + cw / 2, y: cy + ch / 2 + 4, "text-anchor": "middle", "class": on ? "strong" : "mono", style: on ? "fill: var(--sp-on-accent)" : null, text: d });
      });
      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, targets);
      onSel = function (node) {
        if (!node) { readout(); return; }
        if (node.hasAttribute("data-z")) {
          var i = Number(node.getAttribute("data-z"));
          Fig.readout(ctx.readout, [{ label: "Zone", value: String(i) }, { label: "State at step " + (step + 1), value: LABEL[zoneState(i, step)], claim: zoneState(i, step) === "dropped" }]);
        } else {
          var r = READS[Number(node.getAttribute("data-r"))], sp = readSpan(r, step);
          Fig.readout(ctx.readout, [{ label: "Read", value: "zones " + sp[0] + "–" + sp[1] }, { label: "State", value: { inflight: "in flight", done: "complete", planned: "planned" }[readState(r, step)] }]);
        }
      };
      function readout() {
        var dropped = 0, planned = 0;
        for (var i = 0; i < N; i++) if (zoneState(i, step) === "dropped") dropped++;
        READS.forEach(function (r) { if (readState(r, step)) { var sp = readSpan(r, step); planned += sp[1] - sp[0] + 1; } });
        Fig.readout(ctx.readout, [
          { label: "Step " + (step + 1), value: STEPS[step].t, claim: step === 3 },
          { label: "Zones in reads", value: step >= 1 ? planned : 0 },
          { label: "Dropped by filter", value: dropped, claim: dropped > 0 }
        ]);
      }
      readout();
    }
    return draw;
  });

  // ================================================================== F1.3 M x N vs M + N
  // Formats and engines are example nodes from data.js.
  Fig.mount("fig-mxn", function (ctx) {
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
      text(el, L.x, L.y + 13, "Without a scan engine", "strong");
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
      text(el, stacked ? L.x : gx, gy + gh + 18, F.length * E.length + " readers", "mono");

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
  });
})();
