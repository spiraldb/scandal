// index.html figures: the DotField hero (decoration), F0.1 fig-mxn and F0.2 fig-same-parquet.
(function () {
  "use strict";

  // ---- DotField: port of appkit/src/DotField.tsx. Colours come from --dot-ink / --dot-pulled /
  // --dot-core on the host (styles.css); light appearance only. Static with prefers-reduced-motion.
  function dotField(host) {
    var canvas = host.querySelector("canvas");
    if (!canvas || typeof ResizeObserver !== "function") return;
    var ctx = canvas.getContext("2d");
    if (!ctx) return;
    var RADIUS = 1, SWELL = 2.2, REACH = 9, PULL = 0.2, EASE = 0.15, RELEASE = 0.955, FALLOFF = 2;
    var WAVE_LENGTH = 3.4, WAVE_SPEED = 0.0042, IDLE = 0.004, TRAIL = 10, TRAIL_MS = 520, TRAIL_STEP = 0.6, CORE_AT = 0.3, SHADES = 12;
    var motion = window.matchMedia ? window.matchMedia("(prefers-reduced-motion: reduce)") : null;
    var reduced = motion ? motion.matches : false;
    var cols = 0, rows = 0, pitch = 18, strength = new Float32Array(0), raf = 0, ink = "", ramp = [], trail = [];
    var px = 0, py = 0, active = false, drawn = null;
    var pointerHost = host.closest("[data-dot-field-host]") || host.parentElement || host;

    function mix(a, b, t) {
      function ch(i) { return Math.round(parseInt(a.slice(i, i + 2), 16) * (1 - t) + parseInt(b.slice(i, i + 2), 16) * t).toString(16).padStart(2, "0"); }
      return "#" + ch(1) + ch(3) + ch(5);
    }
    function readColors() {
      var t = Fig.tokens();
      ink = t.dotInk;
      ramp = [];
      for (var i = 0; i < SHADES; i++) {
        var f = i / (SHADES - 1);
        ramp.push(f < CORE_AT ? mix(t.dotInk, t.dotPulled, f / CORE_AT) : mix(t.dotPulled, t.dotCore, (f - CORE_AT) / (1 - CORE_AT)));
      }
      pitch = Number(getComputedStyle(host).getPropertyValue("--grid-dot")) || 18;
    }
    function union(a, b) { return !a ? b : !b ? a : { c0: Math.min(a.c0, b.c0), c1: Math.max(a.c1, b.c1), r0: Math.min(a.r0, b.r0), r1: Math.max(a.r1, b.r1) }; }
    function all() { return cols && rows ? { c0: 0, c1: cols - 1, r0: 0, r1: rows - 1 } : null; }
    function draw(time, box) {
      if (!box) return;
      var half = pitch / 2, row, col, s, x, y;
      ctx.clearRect(box.c0 * pitch - half, box.r0 * pitch - half, (box.c1 - box.c0 + 1) * pitch, (box.r1 - box.r0 + 1) * pitch);
      ctx.beginPath();
      for (row = box.r0; row <= box.r1; row++) for (col = box.c0; col <= box.c1; col++) {
        if (strength[row * cols + col] >= IDLE) continue;
        x = col * pitch; y = row * pitch;
        ctx.moveTo(x + RADIUS, y); ctx.arc(x, y, RADIUS, 0, Math.PI * 2);
      }
      ctx.fillStyle = ink; ctx.fill();
      for (row = box.r0; row <= box.r1; row++) for (col = box.c0; col <= box.c1; col++) {
        s = strength[row * cols + col];
        if (s < IDLE) continue;
        x = col * pitch; y = row * pitch;
        var dx = px - x, dy = py - y, dist = Math.hypot(dx, dy) || 1;
        var lift = s * (0.8 + 0.2 * Math.cos(dist / (pitch * WAVE_LENGTH) - time * WAVE_SPEED));
        ctx.fillStyle = ramp[Math.min(SHADES - 1, Math.floor(lift * SHADES))];
        var shift = PULL * pitch * lift;
        ctx.beginPath(); ctx.arc(x + dx / dist * shift, y + dy / dist * shift, RADIUS * (1 + (SWELL - 1) * lift), 0, Math.PI * 2); ctx.fill();
      }
    }
    function resize() {
      var w = Math.max(1, Math.round(canvas.clientWidth)), hh = Math.max(1, Math.round(canvas.clientHeight));
      var dpr = Math.min(window.devicePixelRatio || 1, 2);
      readColors();
      canvas.width = w * dpr; canvas.height = hh * dpr;
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      cols = Math.floor(w / pitch) + 1; rows = Math.floor(hh / pitch) + 1;
      strength = new Float32Array(cols * rows); drawn = null;
      draw(0, all());
    }
    function reached() {
      if (!active || !trail.length) return null;
      var box = null;
      trail.forEach(function (sm) {
        box = union(box, { c0: Math.max(0, Math.floor(sm.x / pitch - REACH)), c1: Math.min(cols - 1, Math.ceil(sm.x / pitch + REACH)),
          r0: Math.max(0, Math.floor(sm.y / pitch - REACH)), r1: Math.min(rows - 1, Math.ceil(sm.y / pitch + REACH)) });
      });
      return box;
    }
    function tick(time) {
      var reach = pitch * REACH;
      while (trail.length && time - trail[0].at > TRAIL_MS) trail.shift();
      var update = union(drawn, reached());
      var c0 = cols, c1 = -1, r0 = rows, r1 = -1;
      if (update) for (var row = update.r0; row <= update.r1; row++) for (var col = update.c0; col <= update.c1; col++) {
        var i = row * cols + col, x = col * pitch, y = row * pitch, target = 0;
        if (active) trail.forEach(function (sm) {
          var d = Math.hypot(sm.x - x, sm.y - y);
          if (d >= reach) return;
          var pull = Math.pow(1 - d / reach, FALLOFF) * (1 - (time - sm.at) / TRAIL_MS);
          if (pull > target) target = pull;
        });
        var next = target > strength[i] ? strength[i] + (target - strength[i]) * EASE : strength[i] * RELEASE;
        strength[i] = next < IDLE ? 0 : next;
        if (strength[i] > 0) { if (col < c0) c0 = col; if (col > c1) c1 = col; if (row < r0) r0 = row; if (row > r1) r1 = row; }
      }
      var moving = c1 < 0 ? null : { c0: c0, c1: c1, r0: r0, r1: r1 };
      draw(time, union(drawn, moving));
      drawn = moving;
      raf = moving ? requestAnimationFrame(tick) : 0;
    }
    pointerHost.addEventListener("pointermove", function (ev) {
      if (reduced) return;
      var b = canvas.getBoundingClientRect();
      px = ev.clientX - b.left; py = ev.clientY - b.top; active = true;
      var last = trail[trail.length - 1];
      if (!last || Math.hypot(px - last.x, py - last.y) > pitch * TRAIL_STEP) { trail.push({ x: px, y: py, at: performance.now() }); if (trail.length > TRAIL) trail.shift(); }
      else last.at = performance.now();
      if (!raf) raf = requestAnimationFrame(tick);
    });
    pointerHost.addEventListener("pointerleave", function () { active = false; trail.length = 0; if (!raf && !reduced) raf = requestAnimationFrame(tick); });
    if (motion && motion.addEventListener) motion.addEventListener("change", function () {
      reduced = motion.matches;
      if (!reduced) return;
      cancelAnimationFrame(raf); raf = 0; active = false; trail.length = 0; strength.fill(0); drawn = null; draw(0, all());
    });
    new ResizeObserver(resize).observe(canvas);
    resize();
  }

  function initHero() { document.querySelectorAll(".hero-field").forEach(dotField); }
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", initHero); else initHero();

  // ---- F0.2 fig-same-parquet: speedup of the 22-query total over DataFusion's built-in Parquet scan,
  // same files and same DataFusion, on simulated S3 and on local NVMe. One axis (speedup), because the
  // S3 totals are seconds and the NVMe totals are milliseconds. The Parquet pair is the claim.
  Fig.mount("fig-same-parquet", function (ctx) {
    var C = ctx.data.canon;
    function v(k) { var e = C[k]; if (!e) { console.warn("[fig-same-parquet] missing canon key " + k); return null; } return e; }
    var SCALES = {
      sf1: { name: "SF=1", media: [
        { id: "s3", name: "Simulated S3", unit: "s", base: "tpch.sf1.s3.df_parquet.total_s", gets: "tpch.sf1.s3.df_parquet.gets", bars: [
          { id: "scandal-df-pq", ratio: "tpch.sf1.s3.ratio.total_pq_vs_df_parquet", total: "tpch.sf1.s3.scandal_pq.total_s", gets: "tpch.sf1.s3.scandal_pq.gets" },
          { id: "scandal-df-vx", ratio: "tpch.sf1.s3.ratio.total_vx_vs_df_parquet", total: "tpch.sf1.s3.scandal_vx.total_s", gets: "tpch.sf1.s3.scandal_vx.gets" }] },
        { id: "nvme", name: "Local NVMe", unit: "ms", base: "tpch.sf1.nvme.df_parquet.total_ms", bars: [
          { id: "scandal-df-pq", ratio: "tpch.sf1.nvme.ratio.sum_pq_vs_df_parquet", total: "tpch.sf1.nvme.scandal_pq.total_ms" },
          { id: "scandal-df-vx", ratio: "tpch.sf1.nvme.ratio.sum_vx_vs_df_parquet", total: "tpch.sf1.nvme.scandal_vx.total_ms" }] }] },
      sf10: { name: "SF=10", media: [
        { id: "s3", name: "Simulated S3", unit: "s", base: "tpch.sf10.s3.df_parquet.total_s", gets: "tpch.sf10.s3.df_parquet.gets", bars: [
          { id: "scandal-df-pq", ratio: "tpch.sf10.s3.ratio.sum_pq", total: "tpch.sf10.s3.scandal_pq.total_s", gets: "tpch.sf10.s3.scandal_pq.gets" },
          { id: "scandal-df-vx", ratio: "tpch.sf10.s3.ratio.sum_vx", total: "tpch.sf10.s3.scandal_vx.total_s", gets: "tpch.sf10.s3.scandal_vx.gets" }] },
        { id: "nvme", name: "Local NVMe", unit: "ms", base: "tpch.sf10.nvme.df_parquet.total_ms", bars: [
          { id: "scandal-df-pq", ratio: "tpch.sf10.nvme.ratio.sum_pq", total: "tpch.sf10.nvme.scandal_pq.total_ms" },
          { id: "scandal-df-vx", ratio: "tpch.sf10.nvme.ratio.sum_vx", total: "tpch.sf10.nvme.scandal_vx.total_ms" }] }] }
    };
    var scale = "sf1", onSel = function () {};
    ctx.root.addEventListener("fig:select", function (ev) { onSel(ev.detail); });
    var seg = Fig.seg(ctx.controls, function (val) { scale = val; draw(); });
    scale = seg.value() || "sf1";
    Fig.legend(ctx.root, [
      { label: Fig.label("scandal-df-pq") + " (the same files as the baseline)", cls: Fig.seriesClass("scandal-df-pq") },
      { label: Fig.label("scandal-df-vx"), cls: Fig.seriesClass("scandal-df-vx") },
      { label: Fig.label("df-parquet") + " = 1× (dashed line)", cls: "is-keep" }
    ]);

    function draw() {
      var S = SCALES[scale], el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 520;
      var labW = narrow ? 0 : 112, top = narrow ? 18 : 8, axisH = 22, right = 64;
      var plotW = W - labW - right;
      var groupGap = narrow ? 22 : 18;
      var groupH = (H - top - axisH - groupGap) / 2;
      var barH = Math.min(30, (groupH - (narrow ? 18 : 6)) / 2);
      var max = 0;
      S.media.forEach(function (m) { m.bars.forEach(function (b) { var e = v(b.ratio); if (e) max = Math.max(max, e.v); }); });
      max = Math.max(6, Math.ceil(max));
      var x = Fig.scale.linear([0, max], [labW, labW + plotW]);
      // grid and axis
      x.ticks(6).forEach(function (t) {
        el("line", { x1: x(t), x2: x(t), y1: top, y2: H - axisH, "class": "line is-track" });
        el("text", { x: x(t), y: H - 6, "text-anchor": x(t) < 12 ? "start" : "middle", "class": "mono", text: t + "×" });
      });
      el("line", { x1: x(1), x2: x(1), y1: top - 4, y2: H - axisH, "class": "line is-keep dashed" });
      var targets = [];
      S.media.forEach(function (m, gi) {
        var gy = top + gi * (groupH + groupGap);
        if (narrow) el("text", { x: 0, y: gy + 11, "class": "strong", text: m.name });
        else el("text", { x: 0, y: gy + groupH / 2 + 4, "class": "strong", text: m.name });
        var by0 = gy + (narrow ? 16 : (groupH - 2 * barH - 6) / 2);
        m.bars.forEach(function (b, bi) {
          var e = v(b.ratio); if (!e) return;
          // The same-file Parquet bar is the claim; the Vortex bar is context, drawn thinner and lighter.
          var y = by0 + bi * (barH + 6), h = bi === 0 ? barH : Math.round(barH * 0.6);
          var g = el("g", { "data-m": gi, "data-b": bi, "aria-label": m.name + ", " + Fig.label(b.id) + ": " + e.text + " over " + Fig.label("df-parquet") });
          var a = { x: x(0), y: y, width: Math.max(1, x(e.v) - x(0)), height: h, rx: 2, "class": Fig.seriesClass(b.id) };
          if (bi > 0) a["fill-opacity"] = 0.45;
          Fig.el("rect", a, g);
          Fig.el("text", { x: x(e.v) + 6, y: y + h / 2 + 4, "class": "mono ink" + (bi === 0 ? " strong" : ""), text: e.text }, g);
          targets.push(g);
        });
      });
      ctx.root.removeAttribute("data-has-active");
      Fig.selectable(ctx.root, targets);
      onSel = function (node) {
        if (!node) { readout(); return; }
        var m = S.media[Number(node.getAttribute("data-m"))], b = m.bars[Number(node.getAttribute("data-b"))];
        var base = v(m.base), tot = v(b.total), r = v(b.ratio);
        var items = [
          { label: Fig.label("df-parquet", { short: true }), value: base.text + " " + m.unit },
          { label: Fig.label(b.id, { short: true }), value: tot.text + " " + m.unit, claim: true },
          { label: "Speedup", value: r.text, claim: true }
        ];
        if (b.gets) items.push({ note: "GETs: " + v(m.gets).text + " against " + v(b.gets).text + ". TPC-H " + S.name + ", 22 queries, DataFusion 56." });
        else items.push({ note: "TPC-H " + S.name + ", 22 queries, DataFusion 56, local files." });
        Fig.readout(ctx.readout, items);
      };
      function readout() {
        var s3 = v(S.media[0].bars[0].ratio), nv = v(S.media[1].bars[0].ratio);
        Fig.readout(ctx.readout, [
          { label: "Same Parquet files, simulated S3", value: s3.text, claim: true },
          { label: "Same Parquet files, local NVMe", value: nv.text },
          { note: "TPC-H " + S.name + ", sum of 22 queries; only the scan differs." }
        ]);
      }
      readout();
    }
    return draw;
  });

  // ---- helpers for F0.1 (shared with figs/why.js by copy)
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

  // ================================================================== F0.1 M x N vs M + N
  // Formats and engines come from data.js with their status.
  Fig.mount("fig-mxn", function (ctx) {
    var D = ctx.data, F = D.formats || [], E = D.hosts || [];
    var OPS = ["projection and filter", "limit and top-K", "aggregates from statistics", "runtime join filters", "key probes", "merges", "deletes"];
    var STATUS = { live: "live", "opt-in": "opt-in", "test-only": "test-only", model: "partial: a table layer over host-built entries", synthetic: "test-only: a synthetic container", "not-built": "not built" };

    function fillFor(el, status) {
      if (status === "live") return { cls: "is-keep" };
      if (status === "not-built") return { fill: Fig.pattern(el, "hatch") };
      return { fill: Fig.pattern(el, "dots") };
    }
    Fig.legend(ctx.root, [
      { label: "an integration per format and engine", cls: "is-muted" },
      { label: "ScanDAL core", cls: "is-claim" },
      { label: "adapter, live", cls: "is-keep" },
      { label: "adapter, partial or test-only", pattern: "dots" },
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
      Fig.el("text", { x: core.x + core.w / 2, y: core.y + 30, "text-anchor": "middle", "class": "mono", style: "fill: var(--sp-on-accent)", text: "ScanDAL" }, cg);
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
          { note: "What repeats in every cell is the format-internal planning: what to skip, what to fetch together, what to decode first. DataFusion and DuckDB have live adapters; Vortex, Parquet and .duckdb files lower into the core." }
        ]);
      }
      readout();
    };
  });
})();
