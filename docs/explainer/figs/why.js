// why.html figures: F1.1 fig-parquet-read, F1.2 fig-runtime-chain. (The M x N figure is F0.1 in figs/index.js.)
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

  // ================================================================== F1.2 one runtime filter, five steps
  // Schematic: 40 zones. Statistics keep two runs at open; the scheduler plans four merged reads; two
  // workers lease the head of each run; a join's runtime filter then rules out zones 10-15 and 28-31.
  // Queued zones it rules out are dropped and never requested, so the planned reads over them shrink;
  // the two reads already in flight complete unchanged (bytes already read are not recalled).
  Fig.mount("fig-runtime-chain", function (ctx) {
    var N = 40;
    var KEPT = function (i) { return (i >= 6 && i <= 17) || (i >= 22 && i <= 33); };
    var FILTERED = function (i) { return (i >= 10 && i <= 15) || (i >= 28 && i <= 31); };
    var LEASED = { 6: "W1", 7: "W1", 8: "W1", 22: "W2", 23: "W2", 24: "W2" };
    var READS = [
      { a: 6, b: 11, inflight: true }, { a: 12, b: 17, after: [16, 17] },
      { a: 22, b: 27, inflight: true }, { a: 28, b: 33, after: [32, 33] }
    ];
    var STEPS = [
      { t: "Open", touches: "What to skip", note: "Statistics keep 24 of 40 zones in two runs; the rest are skipped." },
      { t: "Plan reads", touches: "What to fetch together", note: "The scheduler merges each run’s wanted ranges into reads of six zones." },
      { t: "Lease", touches: "How threads share · How much to hold", note: "Two workers take the head of each run; their two reads are in flight and hold memory." },
      { t: "Filter arrives", touches: "How to react mid-query → What to skip", note: "A join publishes its key range: 10 queued zones can no longer match and are dropped." },
      { t: "Re-plan", touches: "What to fetch together · How much to hold · How threads share", note: "Dropped zones are never requested: two planned reads shrink to two zones each. The reads in flight finish unchanged." }
    ];
    var step = STEPS.length - 1, onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });
    Fig.legend(ctx.root, [
      { label: "skipped by statistics", cls: "is-track" },
      { label: "kept, queued; read planned", cls: "is-muted" },
      { label: "leased by a worker; read issued", cls: "is-keep" },
      { label: "dropped by the runtime filter (outline: dropped from a planned read)", cls: "is-claim" }
    ]);

    function zoneState(i, s) {
      if (s >= 0 && !KEPT(i)) return "skip";
      if (s >= 3 && FILTERED(i) && !LEASED[i]) return "dropped";
      if (s >= 2 && LEASED[i]) return "leased";
      return "queued";
    }
    var CLS = { skip: "is-track", queued: "is-muted", leased: "is-keep", dropped: "is-claim" };
    var LABEL = { skip: "skipped by statistics at open", queued: "kept and queued", leased: "leased by a worker", dropped: "dropped by the runtime filter before it was read" };
    function readSpan(r, s) { return s >= 4 && r.after ? r.after : [r.a, r.b]; }
    function readState(r, s) { if (s < 1) return null; if (r.inflight && s >= 2) return s >= 4 ? "done" : "inflight"; return "planned"; }

    var st = Fig.stepper(ctx.root, { steps: STEPS.length, initial: "last", onStep: function (i) { step = i; if (drawn) draw(); } });
    var drawn = false;

    function draw() {
      drawn = true;
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 520;
      var labW = narrow ? 0 : 58, x0 = labW, gw = W - labW - 4, zw = gw / N;
      var zy = narrow ? 34 : 26, zh = 34, ry = zy + zh + 18, rh = 12, ty = H - 46;
      if (!narrow) {
        el("text", { x: 0, y: zy + zh / 2 + 4, "class": "mono", text: "zones" });
        el("text", { x: 0, y: ry + rh - 1, "class": "mono", text: "reads" });
        el("text", { x: 0, y: ty + 4, "class": "mono", text: "time" });
      } else {
        el("text", { x: 0, y: zy - 16, "class": "mono", text: "zones, with reads below" });
      }
      var targets = [];
      for (var i = 0; i < N; i++) {
        var s = zoneState(i, step);
        var g = el("g", { "data-z": i, "aria-label": "Zone " + i + ": " + LABEL[s] });
        Fig.el("rect", { x: x0 + i * zw + 0.5, y: zy, width: Math.max(1, zw - 1.5), height: zh, rx: 1, "class": CLS[s] }, g);
        targets.push(g);
      }
      if (step >= 2) Object.keys(LEASED).forEach(function (k) {
        var i = Number(k);
        if (i === 6 || i === 22) el("text", { x: x0 + i * zw, y: zy - 5, "class": "mono ink", text: LEASED[k] });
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
      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, targets);
      onSel = function (node) {
        if (!node) { readout(); return; }
        if (node.hasAttribute("data-z")) {
          var i = Number(node.getAttribute("data-z"));
          Fig.readout(ctx.readout, [{ label: "Zone", value: String(i) }, { label: "State at step " + (step + 1), value: LABEL[zoneState(i, step)], claim: zoneState(i, step) === "dropped" }]);
        } else {
          var r = READS[Number(node.getAttribute("data-r"))], sp = readSpan(r, step);
          Fig.readout(ctx.readout, [{ label: "Read", value: "zones " + sp[0] + "–" + sp[1] }, { label: "State", value: { inflight: "in flight", done: "complete", planned: "planned" }[readState(r, step)] },
            { note: r.inflight ? "Issued before the filter arrived; it completes with all six zones." : step >= 4 ? "Planned over six zones; four were dropped, so it now covers two." : "Planned, not yet issued." }]);
        }
      };
      function readout() {
        var dropped = 0, planned = 0;
        for (var i = 0; i < N; i++) if (zoneState(i, step) === "dropped") dropped++;
        READS.forEach(function (r) { if (readState(r, step)) { var sp = readSpan(r, step); planned += sp[1] - sp[0] + 1; } });
        Fig.readout(ctx.readout, [
          { label: "Step " + (step + 1), value: STEPS[step].t, claim: step === 3 },
          { label: "Zones in reads", value: step >= 1 ? planned : 0 },
          { label: "Dropped by filter", value: dropped, claim: dropped > 0 },
          { note: STEPS[step].note + " Decision: " + STEPS[step].touches + "." }
        ]);
      }
      readout();
    }
    return draw;
  });
})();
