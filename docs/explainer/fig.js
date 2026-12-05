// Figure helpers for The Vortex Scan Engine explainer. Global: window.Fig.
// Classic script, no network, no colour literals: every colour is a CSS class from styles.css or a
// token read with getComputedStyle (Fig.tokens). Light appearance only; figures redraw on resize.
//
// Pure helpers (no DOM at load or call): Fig.fmt, Fig.scale, Fig.rng, Fig.coalesce, Fig.q6Zones,
// Fig.label, Fig.series, Fig.seriesClass. Everything else needs a document.
(function () {
  "use strict";
  var SVGNS = "http://www.w3.org/2000/svg";
  var Fig = {};
  var hasDOM = typeof document !== "undefined";

  function data() { return (typeof window !== "undefined" && window.SCANDAL_EXPLAINER_DATA) || {}; }
  function sat(a, b) { return a > b ? a - b : 0; }

  // ---------------------------------------------------------------- formatting
  var THIN = " ";
  function group(n) { return String(n).replace(/\B(?=(\d{3})+(?!\d))/g, THIN); }
  Fig.fmt = {
    // 21380 -> "21 380" (thin space)
    int: function (n) { if (n == null || isNaN(n)) return "n/a"; var r = Math.round(n); return (r < 0 ? "-" : "") + group(Math.abs(r)); },
    // fixed decimals with thin-space thousands
    num: function (n, d) { if (n == null || isNaN(n)) return "n/a"; var s = Math.abs(n).toFixed(d == null ? 0 : d).split("."); return (n < 0 ? "-" : "") + group(s[0]) + (s[1] ? "." + s[1] : ""); },
    // bytes -> "1.5 MiB"
    bytes: function (n) {
      if (n == null || isNaN(n)) return "n/a";
      var u = ["B", "KiB", "MiB", "GiB", "TiB"], i = 0;
      while (Math.abs(n) >= 1024 && i < u.length - 1) { n /= 1024; i++; }
      return (i === 0 ? Fig.fmt.int(n) : Fig.fmt.num(n, n < 10 ? 2 : n < 100 ? 1 : 0)) + THIN + u[i];
    },
    // milliseconds -> "302 µs" | "11.72 ms" | "7.45 s"
    ms: function (n) {
      if (n == null || isNaN(n)) return "n/a";
      if (n < 1) return Fig.fmt.num(n * 1000, 0) + THIN + "µs";
      if (n < 1000) return Fig.fmt.num(n, n < 10 ? 2 : n < 100 ? 1 : 0) + THIN + "ms";
      return Fig.fmt.num(n / 1000, 2) + THIN + "s";
    },
    // ratio -> "11.7×"; d overrides decimals
    ratio: function (n, d) { if (n == null || isNaN(n)) return "n/a"; return Fig.fmt.num(n, d != null ? d : n < 10 ? 2 : n < 100 ? 1 : 0) + "×"; },
    // fraction 0..1 -> "19.1%"
    pct: function (f, d) { if (f == null || isNaN(f)) return "n/a"; return Fig.fmt.num(f * 100, d == null ? 1 : d) + "%"; }
  };

  // ---------------------------------------------------------------- scales
  function niceStep(span, n) {
    var raw = span / Math.max(1, n), p = Math.pow(10, Math.floor(Math.log10(raw))), m = raw / p;
    return (m >= 5 ? 10 : m >= 2 ? 5 : m >= 1 ? 2 : 1) * p;
  }
  Fig.scale = {
    linear: function (domain, range) {
      var d0 = domain[0], d1 = domain[1], r0 = range[0], r1 = range[1];
      var f = function (x) { return d1 === d0 ? r0 : r0 + (x - d0) * (r1 - r0) / (d1 - d0); };
      f.invert = function (y) { return r1 === r0 ? d0 : d0 + (y - r0) * (d1 - d0) / (r1 - r0); };
      f.ticks = function (n) {
        var lo = Math.min(d0, d1), hi = Math.max(d0, d1), st = niceStep(hi - lo, n || 5), out = [];
        for (var v = Math.ceil(lo / st) * st; v <= hi + st * 1e-9; v += st) out.push(Number(v.toPrecision(12)));
        return out;
      };
      f.domain = domain; f.range = range;
      return f;
    },
    log: function (domain, range) {
      var l0 = Math.log10(domain[0]), l1 = Math.log10(domain[1]), r0 = range[0], r1 = range[1];
      var f = function (x) { return r0 + (Math.log10(Math.max(x, 1e-300)) - l0) * (r1 - r0) / (l1 - l0); };
      f.invert = function (y) { return Math.pow(10, l0 + (y - r0) * (l1 - l0) / (r1 - r0)); };
      f.ticks = function () { var out = []; for (var e = Math.ceil(Math.min(l0, l1)); e <= Math.floor(Math.max(l0, l1)); e++) out.push(Math.pow(10, e)); return out; };
      f.domain = domain; f.range = range;
      return f;
    }
  };

  // ---------------------------------------------------------------- deterministic PRNG (mulberry32)
  Fig.rng = function (seed) {
    var a = (seed >>> 0) || 1;
    var r = function () {
      a = (a + 0x6D2B79F5) >>> 0;
      var t = a;
      t = Math.imul(t ^ (t >>> 15), t | 1);
      t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
      return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
    };
    r.int = function (lo, hi) { return lo + Math.floor(r() * (hi - lo + 1)); };
    r.pick = function (arr) { return arr[Math.floor(r() * arr.length)]; };
    return r;
  };

  // ---------------------------------------------------------------- labels and series
  Fig.label = function (id, opts) {
    var l = (data().labels || {})[id];
    if (!l) { if (typeof console !== "undefined") console.warn("[Fig.label] unknown benchmark id \"" + id + "\""); return id; }
    return opts && opts.short ? l.short : l.long;
  };
  Fig.series = function (id) { var l = (data().labels || {})[id]; return l ? l.series : null; };
  // seriesClass(3) or seriesClass("vortex-datafusion") -> "is-series-3"
  Fig.seriesClass = function (idOrN) {
    var n = typeof idOrN === "number" ? idOrN : Fig.series(idOrN);
    return n ? "is-series-" + n : "is-keep";
  };

  // ---------------------------------------------------------------- coalescing (port of kernel/coalesce.rs)
  // ranges: [{start, end}] or [{offset, len}]; cfg: {gap, max} in bytes (CoalesceConfig distance, max_size).
  // Seeds are taken in the order given (the scheduler takes demand reads in priority order); each
  // seed grows left and right over the not-yet-issued wanted ranges, skipping oversized neighbours
  // without stopping. Alignment is 1. Returns reads in issue order:
  // [{start, end, members: [input indices, sorted], gapBytes}].
  Fig.coalesce = function (ranges, cfg) {
    var dist = cfg.gap, max = cfg.max;
    var items = ranges.map(function (r, i) {
      var s = r.start != null ? r.start : r.offset;
      var e = r.end != null ? r.end : s + r.len;
      return { offset: s, len: e - s, end: e, i: i };
    });
    var consumed = new Array(items.length).fill(false);
    var out = [];
    for (var si = 0; si < items.length; si++) {
      if (consumed[si]) continue;
      var w = items.filter(function (it) { return !consumed[it.i]; }).sort(function (a, b) { return a.offset - b.offset || a.i - b.i; });
      var seedIdx = 0;
      while (w[seedIdx].i !== si) seedIdx++;
      var seed = w[seedIdx];
      var members = [seedIdx], start = seed.offset, end = seed.end, skipped = [];
      var L = seedIdx, R = seedIdx + 1;
      for (;;) {
        var prev = members.length;
        if (skipped.length) {
          var keep = [];
          for (var k = 0; k < skipped.length; k++) {
            var c = w[skipped[k]];
            if (c.offset < sat(end, max)) continue;
            var gap = c.end < start ? start - c.end : sat(c.offset, end);
            if (gap <= dist) {
              var ns = Math.min(start, c.offset), ne = Math.max(end, c.end);
              if (ne - ns <= max) { start = ns; end = ne; members.push(skipped[k]); }
              continue;
            }
            keep.push(skipped[k]);
          }
          skipped = keep;
        }
        while (L > 0) {
          var li = L - 1, lc = w[li];
          if (lc.offset < sat(end, max)) break;
          L = li;
          if (sat(start, lc.end) > dist) { if (lc.len <= max) skipped.push(li); continue; }
          var ls = Math.min(start, lc.offset), le = Math.max(end, lc.end);
          if (le - ls <= max) { start = ls; end = le; members.push(li); }
        }
        while (R < w.length) {
          var rc = w[R];
          if (sat(rc.offset, end) > dist) break;
          R++;
          var rs = Math.min(start, rc.offset), re = Math.max(end, rc.end);
          if (re - rs <= max) { start = rs; end = re; members.push(R - 1); }
        }
        if (members.length === prev) break;
      }
      var idx = members.map(function (m) { return w[m].i; }).sort(function (a, b) { return a - b; });
      idx.forEach(function (i) { consumed[i] = true; });
      // union of member bytes
      var spans = idx.map(function (i) { return [items[i].offset, items[i].end]; }).sort(function (a, b) { return a[0] - b[0]; });
      var covered = 0, cs = -1, ce = -1;
      spans.forEach(function (sp) { if (sp[0] > ce) { if (ce > cs) covered += ce - cs; cs = sp[0]; ce = sp[1]; } else ce = Math.max(ce, sp[1]); });
      if (ce > cs) covered += ce - cs;
      out.push({ start: start, end: end, members: idx, gapBytes: (end - start) - covered });
    }
    return out;
  };
  // The four presets in kernel/coalesce.rs (gap = distance, max = max_size).
  Fig.coalesce.presets = {
    in_memory: { gap: 0, max: 64 * 1024 },
    point_probe: { gap: 32 * 1024, max: 2 * 1024 * 1024 },
    nvme: { gap: 128 * 1024, max: 2 * 1024 * 1024 },
    object_store: { gap: 1024 * 1024, max: 16 * 1024 * 1024 }
  };

  // ---------------------------------------------------------------- Q6 zone verdicts (generator formula)
  // Reproduces crates/scandal-bench/src/tpch_gen.rs: order o has (o % 7) + 1 line items, order date
  // 8035 + floor(o * 2404 / num_orders) + o % 5, ship date = order date + 1..90.
  // A zone's l_shipdate range is taken as [min order date + 1, max order date + 90] (every zone of
  // 8,192 rows holds the full ship-offset range). verdict: "skip" (falsified), "contained" (every row
  // passes the date conjuncts; NOT proved in by the live engine, see plan.html#future), "fringe" (kept, must evaluate).
  var q6Cache = {};
  Fig.q6Zones = function (opts) {
    opts = opts || {};
    var K = opts.q6 || (data().thread && data().thread.q6) || {};
    var gran = opts.granularity || "zone";
    var zr = opts.zoneRows || (gran === "rg" ? K.rgRows : K.zoneRows);
    var lo = opts.shipLo != null ? opts.shipLo : K.shipLo, hi = opts.shipHi != null ? opts.shipHi : K.shipHi;
    var key = [zr, lo, hi].join(":");
    if (q6Cache[key]) return q6Cache[key];
    var groups = K.orderGroups, opg = K.ordersPerGroup, lpg = K.linesPerGroup, rows = K.rows;
    var nOrders = groups * opg, span = K.daySpan, dmin = K.dayMin, jit = K.jitter;
    var offLo = K.shipOffMin, offHi = K.shipOffMax;
    function orderOfRow(r) {
      var g = Math.floor(r / lpg), rem = r - g * lpg, k = 0;
      while ((k + 1) * (k + 2) / 2 <= rem) k++;
      return g * opg + k;
    }
    function odate(o) { return dmin + Math.floor(o * span / nOrders) + (o % jit); }
    var n = Math.ceil(rows / zr), zones = [];
    var counts = { total: n, skip: 0, contained: 0, fringe: 0, kept: 0, rowsKept: 0 };
    for (var i = 0; i < n; i++) {
      var r0 = i * zr, r1 = Math.min(rows, (i + 1) * zr);
      var o0 = orderOfRow(r0), o1 = orderOfRow(r1 - 1);
      var mn = Infinity, mx = -Infinity, o;
      for (o = o0; o <= Math.min(o1, o0 + jit); o++) mn = Math.min(mn, odate(o));
      for (o = Math.max(o0, o1 - jit); o <= o1; o++) mx = Math.max(mx, odate(o));
      var sMin = mn + offLo, sMax = mx + offHi, v;
      if (sMax < lo || sMin >= hi) v = "skip";
      else if (sMin >= lo && sMax < hi) v = "contained";
      else v = "fringe";
      counts[v]++;
      if (v !== "skip") { counts.kept++; counts.rowsKept += r1 - r0; }
      zones.push({ i: i, row0: r0, row1: r1, orderMin: mn, orderMax: mx, shipMin: sMin, shipMax: sMax, verdict: v });
    }
    zones.counts = counts;
    q6Cache[key] = zones;
    return zones;
  };

  if (typeof window !== "undefined") window.Fig = Fig;
  if (!hasDOM) return;

  // ================================================================ DOM helpers

  // ---------------------------------------------------------------- tokens
  var TOKEN_NAMES = {
    ink: "--sp-ink", inkBody: "--sp-ink-body", inkMuted: "--sp-ink-muted", inkFaint: "--sp-ink-faint",
    line: "--sp-line", edge: "--sp-edge", accent: "--sp-accent", accentSoft: "--sp-accent-soft",
    chartMuted: "--sp-chart-muted", chartTrack: "--sp-chart-track", chartPair: "--sp-chart-1-pair",
    surface: "--sp-surface", shade: "--sp-surface-shade", raised: "--sp-surface-raised", error: "--sp-status-error",
    rampLow: "--sp-ramp-low", rampHigh: "--sp-ramp-high", rampNegative: "--sp-ramp-negative", rampZero: "--sp-ramp-zero", rampPositive: "--sp-ramp-positive"
  };
  var probe = null;
  function resolveColor(v) {
    if (!probe) { probe = document.createElement("span"); probe.style.display = "none"; document.body.appendChild(probe); }
    probe.style.color = "";
    probe.style.color = v;
    return getComputedStyle(probe).color || v;
  }
  // Fig.tokens() -> {ink, inkBody, ..., series: [chart-1..chart-6], fontMono, fontSans, fontDisplay, dotInk, dotPulled, dotCore}
  Fig.tokens = function () {
    var cs = getComputedStyle(document.documentElement);
    var t = {};
    Object.keys(TOKEN_NAMES).forEach(function (k) { t[k] = resolveColor(cs.getPropertyValue(TOKEN_NAMES[k]).trim()); });
    t.series = [1, 2, 3, 4, 5, 6].map(function (n) { return resolveColor(cs.getPropertyValue("--sp-chart-" + n).trim()); });
    t.fontMono = cs.getPropertyValue("--sp-font-mono").trim();
    t.fontSans = cs.getPropertyValue("--sp-font-sans").trim();
    t.fontDisplay = cs.getPropertyValue("--sp-font-display").trim();
    t.dotInk = cs.getPropertyValue("--dot-ink").trim();
    t.dotPulled = cs.getPropertyValue("--dot-pulled").trim();
    t.dotCore = cs.getPropertyValue("--dot-core").trim();
    t.reducedMotion = !!(window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches);
    return t;
  };

  // ---------------------------------------------------------------- SVG
  // Fig.el("rect", {x, y, width, height, class, text}, parent) -> element. `text` sets textContent.
  Fig.el = function (name, attrs, parent) {
    var e = document.createElementNS(SVGNS, name);
    if (attrs) Object.keys(attrs).forEach(function (k) {
      var v = attrs[k];
      if (v === undefined || v === null || v === false) return;
      if (k === "text") e.textContent = v;
      else e.setAttribute(k, v);
    });
    if (parent) parent.appendChild(e);
    return e;
  };
  // Fig.svg(stage, w?, h?) clears the stage and returns el(name, attrs, parent = svg);
  // el.svg, el.w, el.h are the root and its size (defaults: the stage's pixel size).
  Fig.svg = function (stage, w, h) {
    w = w || Math.max(1, stage.clientWidth);
    h = h || Math.max(1, stage.clientHeight);
    while (stage.firstChild) stage.removeChild(stage.firstChild);
    var svg = Fig.el("svg", { viewBox: "0 0 " + w + " " + h, width: "100%", height: "100%", preserveAspectRatio: "xMidYMid meet" }, stage);
    var el = function (name, attrs, parent) { return Fig.el(name, attrs, parent || svg); };
    el.svg = svg; el.w = w; el.h = h;
    return el;
  };

  // Fig.pattern(svg | el, "hatch" | "dots", {cls}) -> "url(#id)". cls recolours the marks, e.g. "is-series-2".
  var patUid = 0;
  Fig.pattern = function (svg, kind, opts) {
    svg = svg && svg.svg ? svg.svg : svg;
    opts = opts || {};
    svg._figPatterns = svg._figPatterns || {};
    var key = kind + ":" + (opts.cls || "");
    if (svg._figPatterns[key]) return svg._figPatterns[key];
    var defs = svg.querySelector("defs");
    if (!defs) { defs = Fig.el("defs"); svg.insertBefore(defs, svg.firstChild); }
    var id = "figpat-" + (++patUid);
    var p = Fig.el("pattern", { id: id, patternUnits: "userSpaceOnUse", width: 6, height: 6, patternTransform: kind === "hatch" ? "rotate(45)" : null }, defs);
    if (opts.bg !== false) Fig.el("rect", { "class": "pat-bg", width: 6, height: 6 }, p);
    if (kind === "dots") Fig.el("circle", { "class": "pat-dot" + (opts.cls ? " " + opts.cls : ""), cx: 3, cy: 3, r: 1.1 }, p);
    else Fig.el("line", { "class": "pat-hatch" + (opts.cls ? " stroke " + opts.cls : ""), x1: 0, y1: 0, x2: 0, y2: 6 }, p);
    svg._figPatterns[key] = "url(#" + id + ")";
    return svg._figPatterns[key];
  };

  // ---------------------------------------------------------------- selection model
  // Fig.select(root, el | null): sets data-active on el and data-has-active on the figure root
  // (CSS dims other [data-sel] elements to 0.35). Dispatches "fig:select" on root with {detail: el}.
  Fig.select = function (root, el) {
    var prev = root.querySelectorAll("[data-active]");
    for (var i = 0; i < prev.length; i++) if (prev[i] !== el) prev[i].removeAttribute("data-active");
    if (el) { el.setAttribute("data-active", ""); root.setAttribute("data-has-active", ""); }
    else root.removeAttribute("data-has-active");
    root.dispatchEvent(new CustomEvent("fig:select", { detail: el || null }));
  };
  // Fig.selectable(root, targets, {onSelect, focusable = true}): marks targets [data-sel] and wires
  // pointer, focus, touch and Escape to Fig.select. targets: selector (within root), NodeList or array.
  Fig.selectable = function (root, targets, opts) {
    opts = opts || {};
    var list = typeof targets === "string" ? root.querySelectorAll(targets) : targets;
    list = Array.prototype.slice.call(list || []);
    list.forEach(function (t) {
      t.setAttribute("data-sel", "");
      if (opts.focusable !== false && !t.hasAttribute("tabindex")) t.setAttribute("tabindex", "0");
      t.addEventListener("pointerenter", function (ev) { if (ev.pointerType !== "touch") Fig.select(root, t); });
      t.addEventListener("pointerleave", function (ev) { if (ev.pointerType !== "touch" && document.activeElement !== t) Fig.select(root, null); });
      t.addEventListener("pointerdown", function (ev) {
        if (ev.pointerType === "touch") Fig.select(root, t.hasAttribute("data-active") ? null : t);
      });
      t.addEventListener("focus", function () { Fig.select(root, t); });
      t.addEventListener("blur", function () { if (t.hasAttribute("data-active")) Fig.select(root, null); });
    });
    if (!root._figEsc) {
      root._figEsc = true;
      root.addEventListener("keydown", function (ev) { if (ev.key === "Escape") { Fig.select(root, null); if (document.activeElement && root.contains(document.activeElement)) document.activeElement.blur(); } });
    }
    if (opts.onSelect) root.addEventListener("fig:select", function (ev) { opts.onSelect(ev.detail); });
    return { targets: list, clear: function () { Fig.select(root, null); } };
  };

  // ---------------------------------------------------------------- controls
  // Fig.seg(segOrContainer, onChange(value, button)) -> {value(), set(value, silent)}
  // Expects buttons with role="radio", aria-checked and data-value (see _template.html).
  Fig.seg = function (host, onChange) {
    var seg = host.classList && host.classList.contains("seg") ? host : host.querySelector(".seg");
    if (!seg) { console.warn("[Fig.seg] no .seg element"); return { value: function () { return null; }, set: function () {} }; }
    if (!seg.getAttribute("role")) seg.setAttribute("role", "radiogroup");
    var btns = Array.prototype.slice.call(seg.querySelectorAll("button"));
    var cur = null;
    function set(v, silent) {
      btns.forEach(function (b) {
        var on = b.getAttribute("data-value") === String(v);
        b.setAttribute("role", "radio");
        b.setAttribute("aria-checked", on ? "true" : "false");
        b.setAttribute("tabindex", on ? "0" : "-1");
      });
      cur = String(v);
      if (!silent && onChange) onChange(cur, btns.filter(function (b) { return b.getAttribute("data-value") === cur; })[0]);
    }
    btns.forEach(function (b, i) {
      b.setAttribute("type", "button");
      b.addEventListener("click", function () { set(b.getAttribute("data-value")); });
      b.addEventListener("keydown", function (ev) {
        var d = ev.key === "ArrowRight" || ev.key === "ArrowDown" ? 1 : ev.key === "ArrowLeft" || ev.key === "ArrowUp" ? -1 : 0;
        if (!d) return;
        ev.preventDefault();
        var nb = btns[(i + d + btns.length) % btns.length];
        set(nb.getAttribute("data-value"));
        nb.focus();
      });
    });
    var initial = btns.filter(function (b) { return b.getAttribute("aria-checked") === "true"; })[0] || btns[0];
    if (initial) set(initial.getAttribute("data-value"), true);
    return { value: function () { return cur; }, set: set };
  };

  // Fig.stepper(root, {steps, initial: "last" | index, onStep(i), interval = 900}) -> {go(i), index(), stop()}
  // Uses buttons [data-step="play" | "step" | "reset"] in .fig-controls, creating them if absent.
  // With prefers-reduced-motion, Play jumps to the last step.
  Fig.stepper = function (root, o) {
    var steps = o.steps, last = steps - 1;
    var initial = o.initial === undefined || o.initial === "last" ? last : o.initial;
    var controls = root.querySelector(".fig-controls");
    function btn(kind, text) {
      var b = root.querySelector('[data-step="' + kind + '"]');
      if (!b && controls) { b = document.createElement("button"); b.type = "button"; b.className = "btn"; b.setAttribute("data-step", kind); b.textContent = text; controls.appendChild(b); }
      return b;
    }
    var play = btn("play", "Play"), step = btn("step", "Step"), reset = btn("reset", "Reset");
    var i = initial, timer = null;
    function stop() { if (timer) { clearInterval(timer); timer = null; } if (play) play.textContent = "Play"; }
    function go(n) { i = Math.max(0, Math.min(last, n)); if (o.onStep) o.onStep(i); }
    if (play) play.addEventListener("click", function () {
      if (timer) { stop(); return; }
      if (window.matchMedia && window.matchMedia("(prefers-reduced-motion: reduce)").matches) { go(last); return; }
      if (i >= last) go(0);
      play.textContent = "Pause";
      timer = setInterval(function () { if (i >= last) { stop(); return; } go(i + 1); if (i >= last) stop(); }, o.interval || 900);
    });
    if (step) step.addEventListener("click", function () { stop(); go(i >= last ? 0 : i + 1); });
    if (reset) reset.addEventListener("click", function () { stop(); go(initial); });
    go(initial);
    return { go: function (n) { stop(); go(n); }, index: function () { return i; }, stop: stop };
  };

  // Fig.readout(el, [{label, value, unit?, claim?}, {note}]) fills the fixed-height .fig-readout.
  Fig.readout = function (el, items) {
    if (!el) return;
    el.innerHTML = "";
    (items || []).forEach(function (it) {
      var s = document.createElement("span");
      if (it.note !== undefined) { s.className = "ro-item ro-note"; s.textContent = it.note; el.appendChild(s); return; }
      s.className = "ro-item" + (it.claim ? " is-claim" : "");
      var l = document.createElement("span"); l.className = "ro-label"; l.textContent = it.label;
      var v = document.createElement("span"); v.className = "ro-value";
      v.textContent = (typeof it.value === "number" ? Fig.fmt.int(it.value) : it.value) + (it.unit ? THIN + it.unit : "");
      s.appendChild(l); s.appendChild(v); el.appendChild(s);
    });
  };

  // Fig.legend(root, [{label, cls, pattern?: "hatch"|"dots"}]) renders .fig-legend after the stage.
  Fig.legend = function (root, items) {
    var lg = root.querySelector(".fig-legend");
    if (!lg) {
      lg = document.createElement("div"); lg.className = "fig-legend";
      var stage = root.querySelector(".fig-stage");
      stage.parentNode.insertBefore(lg, stage.nextSibling);
    }
    lg.innerHTML = "";
    items.forEach(function (it) {
      var k = document.createElement("span"); k.className = "key";
      var sw = document.createElement("span");
      if (it.pattern) {
        sw.className = "swatch";
        var svg = Fig.el("svg", { width: 10, height: 10, viewBox: "0 0 10 10" }, sw);
        var fill = Fig.pattern(svg, it.pattern, { cls: it.cls });
        Fig.el("rect", { width: 10, height: 10, fill: fill }, svg);
      } else sw.className = "swatch bg " + (it.cls || "is-keep");
      k.appendChild(sw);
      k.appendChild(document.createTextNode(it.label));
      lg.appendChild(k);
    });
    return lg;
  };

  // ---------------------------------------------------------------- mount
  // Fig.mount(id, init): on DOMContentLoaded finds #id, sets .fig-stage height from data-h (>= 720px
  // wide) or data-h-sm, then calls init(ctx) with ctx = {root, stage, readout, controls, tokens, data,
  // width(), height()}. init sets up controls and state and returns draw(); Fig calls draw() once and
  // again whenever the stage width changes.
  function stageHeight(root) {
    var wide = window.innerWidth >= 720;
    var hh = Number(root.getAttribute(wide ? "data-h" : "data-h-sm") || root.getAttribute("data-h") || 0);
    return hh || null;
  }
  function checkCaption(root) {
    var cap = root.querySelector("figcaption");
    if (!cap) { console.warn("[fig] #" + root.id + " has no figcaption"); return; }
    if (!cap.querySelector(".fig-num")) console.warn("[fig] #" + root.id + " caption lacks .fig-num");
    if (root.hasAttribute("data-illustrative") && !/Schematic; not a measurement\.\s*$/.test(cap.textContent))
      console.warn("[fig] #" + root.id + " is data-illustrative; its caption must end \"Schematic; not a measurement.\"");
  }
  Fig.mount = function (id, init) {
    function run() {
      var root = document.getElementById(id);
      if (!root) { console.warn("[Fig.mount] no element #" + id); return; }
      var stage = root.querySelector(".fig-stage");
      if (!stage) { console.warn("[Fig.mount] #" + id + " has no .fig-stage"); return; }
      checkCaption(root);
      var hh = stageHeight(root);
      if (hh) stage.style.height = hh + "px";
      var ctx = {
        root: root, stage: stage, readout: root.querySelector(".fig-readout"), controls: root.querySelector(".fig-controls"),
        tokens: Fig.tokens(), data: data(),
        width: function () { return stage.clientWidth; }, height: function () { return stage.clientHeight; }
      };
      var draw = null;
      try { draw = init(ctx); } catch (e) { console.error("[Fig.mount] #" + id + " init failed", e); return; }
      if (typeof draw !== "function") return;
      var lastW = -1;
      function redraw() {
        var w = stage.clientWidth;
        if (w === lastW) return;
        lastW = w;
        var nh = stageHeight(root);
        if (nh) stage.style.height = nh + "px";
        ctx.tokens = Fig.tokens();
        try { draw(); } catch (e) { console.error("[Fig.mount] #" + id + " draw failed", e); }
      }
      redraw();
      var pending = false;
      var schedule = function () { if (pending) return; pending = true; requestAnimationFrame(function () { pending = false; redraw(); }); };
      if (typeof ResizeObserver === "function") new ResizeObserver(schedule).observe(stage);
      else window.addEventListener("resize", schedule);
    }
    if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", run);
    else run();
  };

  // ================================================================ shared Q6 components

  // Fig.zoneStrip(target, {zones, state(i) -> "skip"|"keep"|"claim"|"<css class>", cols?, x, y, w, h,
  //   gap?, onHover(i | null), label?}) -> {g, rects, update(stateFn), focus(i)}
  // target: a .fig-stage element (a new svg is created) or an SVG element to draw into.
  // zones: a count or an array (e.g. from Fig.q6Zones). Cells run left to right, top to bottom, in row
  // order. Hover, touch and arrow keys move a single highlighted cell and call onHover.
  var STATE_CLASS = { skip: "is-skip", keep: "is-keep", claim: "is-claim", contained: "is-keep", satisfy: "is-keep", fringe: "is-claim", pair: "is-pair", track: "is-track", muted: "is-muted", error: "is-error" };
  function stateClass(s) { return STATE_CLASS[s] || s || "is-keep"; }
  Fig.zoneStrip = function (target, o) {
    var parent, x0 = o.x || 0, y0 = o.y || 0, W, H;
    if (target instanceof SVGElement) { parent = target; W = o.w; H = o.h; }
    else { var el = Fig.svg(target); parent = el.svg; W = o.w || el.w; H = o.h || el.h; }
    var n = typeof o.zones === "number" ? o.zones : o.zones.length;
    var cols = o.cols || Math.max(1, Math.ceil(Math.sqrt(n * W / Math.max(1, H))));
    var rowsN = Math.ceil(n / cols);
    var cell = Math.min(W / cols, H / rowsN);
    var gap = o.gap != null ? o.gap : cell >= 5 ? 1 : 0;
    var g = Fig.el("g", { "class": "zone-strip", tabindex: o.focusable === false ? null : 0, role: "img", "aria-label": o.label || (n + " zones") }, parent);
    var rects = [];
    for (var i = 0; i < n; i++) {
      var c = i % cols, r = Math.floor(i / cols);
      rects.push(Fig.el("rect", { x: x0 + c * cell, y: y0 + r * cell, width: Math.max(0.5, cell - gap), height: Math.max(0.5, cell - gap), "class": stateClass(o.state ? o.state(i) : "keep") }, g));
    }
    var hl = Fig.el("rect", { "class": "stroke-ink", "stroke-width": 1.5, fill: "none", visibility: "hidden", "pointer-events": "none" }, g);
    var cur = null;
    function focus(i) {
      cur = i;
      if (i == null) hl.setAttribute("visibility", "hidden");
      else {
        var rr = rects[i];
        hl.setAttribute("x", Number(rr.getAttribute("x")) - 1); hl.setAttribute("y", Number(rr.getAttribute("y")) - 1);
        hl.setAttribute("width", cell - gap + 2); hl.setAttribute("height", cell - gap + 2);
        hl.setAttribute("visibility", "visible");
      }
      if (o.onHover) o.onHover(i);
    }
    function idxAt(ev) {
      var pt = parent.ownerSVGElement ? parent.ownerSVGElement : parent;
      var m = (pt.getScreenCTM && pt.getScreenCTM()) || null;
      if (!m) return null;
      var p = pt.createSVGPoint(); p.x = ev.clientX; p.y = ev.clientY;
      var q = p.matrixTransform(m.inverse());
      var c2 = Math.floor((q.x - x0) / cell), r2 = Math.floor((q.y - y0) / cell);
      if (c2 < 0 || c2 >= cols || r2 < 0) return null;
      var k = r2 * cols + c2;
      return k < n ? k : null;
    }
    g.addEventListener("pointermove", function (ev) { var k = idxAt(ev); if (k !== cur) focus(k); });
    g.addEventListener("pointerdown", function (ev) { var k = idxAt(ev); focus(k === cur && ev.pointerType === "touch" ? null : k); });
    g.addEventListener("pointerleave", function (ev) { if (ev.pointerType !== "touch") focus(null); });
    g.addEventListener("blur", function () { focus(null); });
    g.addEventListener("keydown", function (ev) {
      var d = { ArrowRight: 1, ArrowLeft: -1, ArrowDown: cols, ArrowUp: -cols, Home: -n, End: n }[ev.key];
      if (ev.key === "Escape") { focus(null); return; }
      if (d === undefined) return;
      ev.preventDefault();
      focus(Math.max(0, Math.min(n - 1, (cur == null ? 0 : cur + d))));
    });
    return {
      g: g, rects: rects, cols: cols, cell: cell,
      update: function (state) { for (var j = 0; j < n; j++) rects[j].setAttribute("class", stateClass(state(j))); },
      focus: focus
    };
  };

  // Fig.getTimeline(stage, {lanes: [{label, gets, ms, claim?, cls?, note?}], axisLabel?, onSelect(lane | null)})
  // Draws lanes on one time axis. A lane with gets > 1 is drawn as `gets` ticks spread across its wall
  // time (positions schematic); a lane with one GET is one bar. Lanes are selectable ([data-sel]).
  // ms: null draws the lane full width and marks the time "not recorded". Returns {svg, lanes: [g]}.
  Fig.getTimeline = function (stage, o) {
    var el = Fig.svg(stage), W = el.w, H = el.h;
    var root = stage.closest(".fig") || stage;
    // Labels sit above each lane's track (full benchmark labels are wider than any left column);
    // below 560px the GET/time summary drops to its own line under the label.
    var narrow = W < 560;
    var padL = 0, padR = 12, axisH = 30, top = 4;
    var lanes = o.lanes || [];
    var maxMs = 0;
    lanes.forEach(function (l) { if (l.ms != null) maxMs = Math.max(maxMs, l.ms); });
    var x = Fig.scale.linear([0, maxMs || 1], [padL, W - padR]);
    var laneH = (H - axisH - top) / Math.max(1, lanes.length);
    // axis: the axis caption is right-aligned; tick labels that would collide with it are dropped.
    var ax = el("g", { "class": "axis" });
    var axisY = H - axisH + 4, textY = H - axisH + 22;
    el("line", { x1: padL, x2: W - padR, y1: axisY, y2: axisY }, ax);
    var limit = W - padR;
    if (o.axisLabel) {
      var cap = el("text", { x: W - padR, y: textY, "text-anchor": "end", text: o.axisLabel }, ax);
      limit = W - padR - (cap.getComputedTextLength ? cap.getComputedTextLength() : o.axisLabel.length * 7) - 10;
    }
    if (maxMs) x.ticks(narrow ? 3 : 5).forEach(function (t) {
      var tx = x(t), anchor = t === 0 ? "start" : "middle";
      var lbl = el("text", { x: tx, y: textY, "text-anchor": anchor, "class": "mono", text: t === 0 ? "0" : Fig.fmt.ms(t).replace(/\.00(?=\s)/, "") }, ax);
      var half = (lbl.getComputedTextLength ? lbl.getComputedTextLength() : 30) / (anchor === "start" ? 1 : 2);
      if (tx + half > limit) { lbl.remove(); return; }
      el("line", { x1: tx, x2: tx, y1: axisY, y2: axisY + 4 }, ax);
    });
    var groups = lanes.map(function (l, li) {
      var y = top + li * laneH;
      var g = el("g", { "class": "lane", "aria-label": l.label + ": " + l.gets + (l.gets === 1 ? " GET" : " GETs") + (l.ms != null ? ", " + Fig.fmt.ms(l.ms) : "") });
      el("rect", { x: 0, y: y, width: W, height: laneH, fill: "transparent" }, g);
      var lblY = y + 14;
      var trackY = y + (narrow ? 38 : 22);
      var trackH = Math.max(8, laneH - (trackY - y) - 8);
      var endX = l.ms != null ? x(l.ms) : W - padR;
      el("text", { x: padL, y: lblY, "class": "ink", text: l.label }, g);
      var total = l.gets + (l.gets === 1 ? " GET" : " GETs") + (l.ms != null ? " · " + Fig.fmt.ms(l.ms) : " · time not recorded");
      if (narrow) el("text", { x: padL, y: lblY + 17, "class": "mono", text: total }, g);
      else el("text", { x: W - padR, y: lblY, "text-anchor": "end", "class": "mono", text: total }, g);
      el("rect", { x: padL, y: trackY, width: W - padR - padL, height: trackH, "class": "is-track" }, g);
      var cls = l.cls || (l.claim ? "is-claim" : "is-keep");
      if (l.gets <= 1) {
        el("rect", { x: padL, y: trackY + trackH * 0.2, width: Math.max(3, endX - padL), height: trackH * 0.6, rx: 1, "class": cls }, g);
      } else {
        var span = Math.max(4, endX - padL);
        var perRow = Math.max(1, Math.floor(span / 3));
        var rowsN = Math.ceil(l.gets / perRow);
        var tickH = Math.max(2, Math.min(10, (trackH - 4) / rowsN - 1));
        var stepX = span / Math.ceil(l.gets / rowsN);
        for (var k = 0; k < l.gets; k++) {
          var row = k % rowsN, colk = Math.floor(k / rowsN);
          el("rect", { x: padL + colk * stepX, y: trackY + 2 + row * (tickH + 1), width: Math.max(1, Math.min(2, stepX - 0.5)), height: tickH, "class": cls }, g);
        }
      }
      g._lane = l;
      return g;
    });
    Fig.selectable(root, groups, { onSelect: function (g) { if (o.onSelect) o.onSelect(g ? g._lane : null); } });
    return { svg: el.svg, lanes: groups };
  };

  // Fig.byteStrip(target, {total, ranges: [{start, end, cls?}], merged?: [{start, end, members}],
  //   gaps = true, x, y, w, h, onHover(mergedIndex | null)}) -> {g, brackets}
  // Draws a file as a horizontal byte axis: wanted ranges as cells (is-keep unless cls), merged reads
  // as brackets above (is-claim), and the read-through gap bytes inside each merged read hatched.
  Fig.byteStrip = function (target, o) {
    var parent, x0 = o.x || 0, y0 = o.y || 0, W, H;
    if (target instanceof SVGElement) { parent = target; W = o.w; H = o.h; }
    else { var el = Fig.svg(target); parent = el.svg; W = o.w || el.w; H = o.h || el.h; }
    var total = o.total || (o.ranges || []).reduce(function (m, r) { return Math.max(m, r.end); }, 1);
    var sx = Fig.scale.linear([0, total], [x0, x0 + W]);
    var g = Fig.el("g", { "class": "byte-strip" }, parent);
    var bandY = y0 + H * 0.45, bandH = H * 0.4;
    Fig.el("rect", { x: x0, y: bandY, width: W, height: bandH, "class": "is-track" }, g);
    var hatch = Fig.pattern(parent.ownerSVGElement || parent, "hatch");
    var brackets = [];
    (o.merged || []).forEach(function (m, mi) {
      var bg = Fig.el("g", { "class": "read" }, g);
      if (o.gaps !== false) Fig.el("rect", { x: sx(m.start), y: bandY, width: Math.max(1, sx(m.end) - sx(m.start)), height: bandH, fill: hatch }, bg);
      var by = y0 + H * 0.12, bx0 = sx(m.start), bx1 = Math.max(bx0 + 2, sx(m.end));
      Fig.el("path", { d: "M" + bx0 + "," + (bandY - 3) + "V" + by + "H" + bx1 + "V" + (bandY - 3), "class": "line is-claim", "stroke-width": 1.5 }, bg);
      bg._read = m; bg._index = mi;
      brackets.push(bg);
    });
    (o.ranges || []).forEach(function (r) {
      Fig.el("rect", { x: sx(r.start), y: bandY, width: Math.max(1, sx(r.end) - sx(r.start)), height: bandH, "class": r.cls || "is-keep" }, g);
    });
    if (brackets.length) {
      var root = (target.closest ? target.closest(".fig") : null) || (parent.closest ? parent.closest(".fig") : null);
      if (root) Fig.selectable(root, brackets, { onSelect: function (b) { if (o.onHover) o.onHover(b ? b._index : null); } });
    }
    return { g: g, brackets: brackets, scale: sx };
  };

  window.Fig = Fig;
})();
