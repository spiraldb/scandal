// index.html figures: the DotField hero (decoration) and F0.1 fig-q6-timeline.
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

  // ---- F0.1 fig-q6-timeline: the same Q6, two readers, GETs on one time axis.
  Fig.mount("fig-q6-timeline", function (ctx) {
    var C = ctx.data.canon;
    var base = { id: "df-parquet", label: Fig.label("df-parquet"), gets: C["q6.s3.gets_baseline"].v, ms: C["q6.s3.baseline_ms"].v, derivedMs: true };
    var ours = { id: "scandal-df-pq", label: Fig.label("scandal-df-pq"), gets: C["q6.s3.gets_scandal"].v, ms: C["q6.s3.pq_ms"].v, claim: true };
    function fallback() {
      Fig.readout(ctx.readout, [
        { label: Fig.label("df-parquet", { short: true }), value: base.gets, unit: "GETs" },
        { label: Fig.label("scandal-df-pq", { short: true }), value: ours.gets, unit: "GET", claim: true },
        { label: "Speedup", value: "about " + C["q6.s3.speedup"].text, claim: true }
      ]);
    }
    function onSelect(l) {
      if (!l) { fallback(); return; }
      Fig.readout(ctx.readout, [
        { label: "Reader", value: l.label },
        { label: "Data GETs", value: l.gets, claim: !!l.claim },
        { label: "Wall time", value: Fig.fmt.ms(l.ms) + (l.derivedMs ? " (derived)" : ""), claim: !!l.claim }
      ]);
    }
    return function draw() {
      Fig.getTimeline(ctx.stage, { lanes: [base, ours], axisLabel: "wall time", onSelect: onSelect });
      fallback();
    };
  });
})();
