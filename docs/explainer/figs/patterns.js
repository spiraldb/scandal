// patterns.html figures: F7.1 fig-pattern-map, F7.2 fig-gallop, F7.3 fig-merge-passthrough.
// Ports of kernel/gallop.rs (ZoneGallop::partition_point_from, probe_key) and of the passthrough and
// cluster rules in merge/cluster.rs (try_pop_passthrough, pop_connected_overlap_cluster), so the
// counts drawn here come from the rule the engine applies, not from a hand-set number.
(function () {
  "use strict";

  // ------------------------------------------------------------------ pure ports (testable in node)

  // kernel/gallop.rs:54. First index in [start, len) where pred is false; exponential steps, then binary
  // search. `seen` (optional) receives every index whose predicate was evaluated.
  function partitionPointFrom(start, len, pred, seen) {
    function p(i) { if (seen) seen.push(i); return pred(i); }
    if (start >= len || !p(start)) return Math.min(start, len);
    var lo = start, step = 1, hi = lo + step;
    while (hi < len && p(hi)) { lo = hi; step *= 2; hi = lo + step; }
    hi = Math.min(hi, len);
    var left = lo + 1, right = hi;
    while (left < right) {
      var mid = left + Math.floor((right - left) / 2);
      if (p(mid)) left = mid + 1; else right = mid;
    }
    return left;
  }

  // kernel/gallop.rs:95 with non-null bounded zones. zones: [{min, max}] sorted. Returns the zone range
  // [lo, hi) whose [min, max] contains key, and advances the forward-only cursor.
  function probeKey(state, zones, key, seen) {
    var n = zones.length;
    if (state.cursor >= n) return [n, n];
    var first = partitionPointFrom(state.cursor, n, function (i) { return zones[i].max < key; }, seen);
    state.cursor = first;
    if (first >= n) return [n, n];
    var end = partitionPointFrom(first, n, function (i) { return zones[i].min <= key; }, seen);
    return [first, end];
  }

  // Replays the first `consumed` keys of a sorted key stream over `zones`.
  function replayGallop(zones, keys, consumed) {
    var state = { cursor: 0 }, opened = {}, checks = 0, last = { probes: [], range: null, key: null };
    for (var i = 0; i < consumed; i++) {
      var seen = [];
      var r = probeKey(state, zones, keys[i], seen);
      checks += seen.length;
      for (var z = r[0]; z < r[1]; z++) opened[z] = true;
      last = { probes: seen, range: r, key: keys[i] };
    }
    return { cursor: state.cursor, opened: opened, checks: checks, last: last };
  }

  // merge/cluster.rs:27 and :76 over runs of non-null bounded zones: [[min, max], ...] per run.
  // Returns the ordered events: {kind: "pass", run, zone, runnerUp} or {kind: "cluster", members: [{run, zone}]}.
  function mergeEvents(runs, policy) {
    var cur = runs.map(function () { return 0; }), events = [];
    function live() { var out = []; runs.forEach(function (r, s) { if (cur[s] < r.length) out.push(s); }); return out; }
    for (;;) {
      var L = live();
      if (!L.length) break;
      var winner = L[0];
      L.forEach(function (s) {
        var a = runs[s][cur[s]][0], b = runs[winner][cur[winner]][0];
        // Ties: LastWriteWins prefers the newer run; KeepAll and Combine prefer the older (loser_tree.rs:336).
        if (a < b || (a === b && policy === "lww" && s > winner)) winner = s;
      });
      var wMax = runs[winner][cur[winner]][1], runnerUp = null;
      L.forEach(function (s) {
        if (s === winner) return;
        var m = runs[s][cur[s]][0];
        if (runnerUp === null || m < runnerUp) runnerUp = m;
      });
      if (runnerUp === null || wMax < runnerUp) {
        events.push({ kind: "pass", run: winner, zone: cur[winner], runnerUp: runnerUp });
        cur[winner]++;
        continue;
      }
      // Cluster: seed at the smallest front min, then pull in every front zone whose min <= upper bound.
      var members = [], upper = null;
      function take(s) {
        var z = runs[s][cur[s]];
        members.push({ run: s, zone: cur[s] });
        cur[s]++;
        upper = upper === null ? z[1] : Math.max(upper, z[1]);
      }
      take(winner);
      var changed = true;
      while (changed) {
        changed = false;
        for (var s2 = 0; s2 < runs.length; s2++) {
          while (cur[s2] < runs[s2].length && runs[s2][cur[s2]][0] <= upper) { take(s2); changed = true; }
        }
      }
      events.push({ kind: "cluster", members: members });
    }
    return events;
  }

  if (typeof module !== "undefined" && module.exports) {
    module.exports = { partitionPointFrom: partitionPointFrom, probeKey: probeKey, replayGallop: replayGallop, mergeEvents: mergeEvents };
  }
  if (typeof Fig === "undefined" || typeof document === "undefined") return;

  function int(n) { return Fig.fmt.int(n); }
  // A class sets `fill` in CSS and would beat the attribute, so a hatched rect drops its class.
  function hatchRect(rect, el, cls) { rect.setAttribute("class", ""); rect.setAttribute("fill", Fig.pattern(el, "hatch", { cls: cls })); return rect; }

  // ------------------------------------------------------------------ F7.1 fig-pattern-map
  Fig.mount("fig-pattern-map", function (ctx) {
    var ZN = 24;
    function span(from, to) { var o = {}; for (var i = from; i <= to; i++) o[i] = true; return o; }
    function pick(list) { var o = {}; list.forEach(function (i) { o[i] = true; }); return o; }
    var rows = [
      { name: "Full scan", driver: "Scan", sig: "Scan { projection }: no filter, so every zone is read.", read: span(0, ZN - 1), copied: {}, shared: [1, 1, 0, 1] },
      { name: "Selective scan", driver: "Scan", sig: "Scan { projection, filter, limit, order, aggregates, row selection, runtime filter }: statistics skip the zones that cannot match.", read: span(14, 18), copied: {}, shared: [1, 1, 0, 1] },
      { name: "Point lookup", driver: "Probe", sig: "Probe { row ids or keys }: lookups are queued as waves, one wave at a time, over a segment cache.", read: pick([3, 11, 19]), copied: {}, shared: [1, 1, 1, 1] },
      { name: "Semi- or anti-join", driver: "SortedProbe", sig: "SortedProbe { sorted key stream, MatchMode::Include | Exclude }: a forward-only cursor gallops over zone bounds.", read: pick([4, 13, 14, 20]), copied: {}, shared: [1, 1, 0, 0] },
      { name: "Merge of sorted runs", driver: "Merge", sig: "Merge { sorted runs, MergePolicy }: zones that overlap no other run are copied; overlapping zones are decoded.", read: pick([6, 7, 8, 9, 15, 16, 21, 22]), copied: "rest", shared: [1, 1, 0, 0] }
    ];
    var cols = [{ long: "Zone statistics", short: "Stats" }, { long: "I/O pipeline", short: "I/O" }, { long: "Segment cache", short: "Cache" }, { long: "Delete wrapper", short: "Deletes" }];
    var sel = 1;
    var rowG = [];

    function pickRow(i, focus) {
      sel = Math.max(0, Math.min(rows.length - 1, i));
      draw();
      if (focus && rowG[sel]) rowG[sel].focus();
    }

    function readout() {
      var r = rows[sel], k = 0;
      for (var z = 0; z < ZN; z++) if (r.read[z]) k++;
      Fig.readout(ctx.readout, [
        { label: "Driver", value: r.driver, claim: true },
        { label: r.copied === "rest" ? "Zones decoded" : "Zones read", value: k + " of " + ZN },
        { note: r.sig }
      ]);
    }

    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, narrow = W < 560;
      var padL = narrow ? 8 : 14, padT = 30, rowH = 46;
      var tickW = narrow ? 34 : 56, tickX0 = W - 8 - tickW * cols.length;
      var labW = narrow ? Math.min(92, W * 0.3) : 150;
      var stripX = padL + labW + 8, stripW = Math.max(60, tickX0 - stripX - 14);
      var cell = stripW / ZN, ch = 16;

      cols.forEach(function (c, j) {
        el("text", { x: tickX0 + tickW * j + tickW / 2, y: 18, "text-anchor": "middle", "class": "mono", style: "font-size:10px", text: narrow ? c.short : c.long }, el.svg).appendChild(Fig.el("title", { text: c.long }));
      });
      el("text", { x: stripX, y: 18, "class": "mono", style: "font-size:10px", text: ZN + " zones, schematic" });

      rowG = [];
      rows.forEach(function (r, i) {
        var y = padT + i * rowH, on = i === sel;
        var g = el("g", { "class": "pm-row", role: "radio", "aria-checked": on ? "true" : "false", "aria-label": r.name + ", driver " + r.driver, tabindex: on ? 0 : -1 });
        rowG.push(g);
        el("rect", { x: 2, y: y + 1, width: W - 4, height: rowH - 3, rx: 3, "class": on ? "is-pair" : "is-track", opacity: on ? 0.55 : 0 }, g);
        el("text", { x: padL, y: y + 19, "class": on ? "strong" : "ink", text: r.name }, g);
        el("text", { x: padL, y: y + 34, "class": "mono", style: "font-size:11px", text: r.driver }, g);
        for (var z = 0; z < ZN; z++) {
          var read = !!r.read[z], copied = r.copied === "rest" && !read;
          var cls = read ? (on ? "is-claim" : "is-keep") : copied ? (on ? "is-claim" : "is-keep") : "is-skip";
          var rect = el("rect", { x: stripX + z * cell, y: y + 16, width: Math.max(1, cell - 1.5), height: ch, "class": cls }, g);
          if (copied) hatchRect(rect, el, on ? "is-series-1" : "is-keep");
        }
        r.shared.forEach(function (v, j) {
          var cx = tickX0 + tickW * j + tickW / 2;
          el("rect", { x: cx - 5, y: y + 19, width: 10, height: 10, rx: 1, "class": v ? "is-keep" : "is-track" }, g).appendChild(Fig.el("title", { text: cols[j].long + (v ? ": used" : ": not used") }));
        });
        g.addEventListener("click", function () { pickRow(i, false); });
        g.addEventListener("pointerenter", function (ev) { if (ev.pointerType !== "touch" && i !== sel) pickRow(i, false); });
        g.addEventListener("keydown", function (ev) {
          var d = ev.key === "ArrowDown" || ev.key === "ArrowRight" ? 1 : ev.key === "ArrowUp" || ev.key === "ArrowLeft" ? -1 : 0;
          if (d) { ev.preventDefault(); pickRow(i + d, true); }
          else if (ev.key === "Enter" || ev.key === " ") { ev.preventDefault(); pickRow(i, false); }
        });
      });
      el.svg.setAttribute("role", "radiogroup");
      el.svg.setAttribute("aria-label", "Access pattern");
      readout();
    }

    Fig.legend(ctx.root, [
      { label: "Selected pattern", cls: "is-claim" },
      { label: "Zone read or decoded", cls: "is-keep" },
      { label: "Zone not opened", cls: "is-skip" },
      { label: "Zone copied without decoding", pattern: "hatch", cls: "is-keep" }
    ]);
    return draw;
  });

  // ------------------------------------------------------------------ F7.2 fig-gallop
  Fig.mount("fig-gallop", function (ctx) {
    var ZN = 48;
    // Zone z holds key values [z*1000, z*1000 + 899]; 900 to 999 is a gap with no row.
    var zones = [];
    for (var z = 0; z < ZN; z++) zones.push({ min: z * 1000, max: z * 1000 + 899 });
    // Bursts, like the bench's contiguous order-key bursts, plus one key that falls in a gap.
    var keys = [4010, 4020, 4500, 17100, 17880, 17950, 18005, 33300, 33310, 46800];
    var KEY_MAX = ZN * 1000;
    var mode = Fig.seg(ctx.controls, function () { draw(); });
    var stepper = Fig.stepper(ctx.root, { steps: keys.length + 1, initial: "last", onStep: function () { draw(); } });

    function draw() {
      if (!stepper) return;
      var i = stepper.index(), rp = replayGallop(zones, keys, i);
      var el = Fig.svg(ctx.stage), W = el.w, padL = 10, padR = 10;
      var x = Fig.scale.linear([0, KEY_MAX], [padL, W - padR]);
      var cell = (W - padL - padR) / ZN;
      var stripY = 84, stripH = 28, outY = 152, outH = 20;
      var opened = rp.opened, nOpen = Object.keys(opened).length;
      var incl = mode.value() === "include";

      el("text", { x: padL, y: 14, "class": "mono", style: "font-size:10px", text: "key stream (sorted), consumed keys filled" });
      keys.forEach(function (k, j) {
        var done = j < i, now = j === i - 1;
        el("rect", { x: x(k) - 1.5, y: now ? 20 : 26, width: 3, height: now ? 24 : 18, "class": now ? "is-claim" : done ? "is-keep" : "is-skip" });
      });
      // probes of the current key: skip search (zones with max < key) and end search (zones with min <= key)
      el("text", { x: padL, y: 62, "class": "mono", style: "font-size:10px", text: i ? "zone bounds read for key " + int(rp.last.key) + ": " + rp.last.probes.length : "no key consumed yet" });
      rp.last.probes.forEach(function (p) {
        el("circle", { cx: padL + (p + 0.5) * cell, cy: 74, r: Math.max(2, Math.min(4, cell / 3)), "class": "stroke is-series-1", "stroke-width": 1.5, fill: "none" });
      });
      for (var zz = 0; zz < ZN; zz++) {
        el("rect", { x: padL + zz * cell, y: stripY, width: Math.max(1, cell - 1.5), height: stripH, "class": opened[zz] ? "is-claim" : "is-skip" });
      }
      if (i) {
        var cx = padL + rp.cursor * cell;
        el("path", { d: "M" + (cx + cell / 2) + "," + (stripY + stripH + 3) + " l-4,7 l8,0 z", "class": "is-keep" });
        el("text", { x: Math.min(W - 70, cx + cell / 2 + 7), y: stripY + stripH + 11, "class": "mono", style: "font-size:10px", text: "cursor: zone " + rp.cursor });
      }
      el("text", { x: padL, y: outY - 8, "class": "mono", style: "font-size:10px", text: incl ? "output rows: matches only" : "output rows: everything except the matches" });
      for (var oz = 0; oz < ZN; oz++) {
        var hit = !!opened[oz], cls = incl ? (hit ? "is-claim" : "is-skip") : "is-keep";
        var r = el("rect", { x: padL + oz * cell, y: outY, width: Math.max(1, cell - 1.5), height: outH, "class": cls });
        if (!incl && hit) hatchRect(r, el, "is-keep");
      }
      el("text", { x: padL, y: 205, "class": "mono", style: "font-size:10px", text: "zone 0" });
      el("text", { x: W - padR, y: 205, "text-anchor": "end", "class": "mono", style: "font-size:10px", text: "zone " + (ZN - 1) });

      var measured = ctx.data.canon["sorted_probe.sf1.zones_skipped"];
      Fig.readout(ctx.readout, [
        { label: "Zones opened", value: nOpen + " of " + ZN, claim: true },
        { label: "Keys consumed", value: i + " of " + keys.length },
        { label: "Bound checks", value: rp.checks },
        { note: "Key 17,950 falls in the gap between two zones and opens none. Measured on the SF=1 file with 678 keys: " + (measured ? measured.text : "") + " zones skipped." }
      ]);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F7.3 fig-merge-passthrough
  Fig.mount("fig-merge-passthrough", function (ctx) {
    // Key ranges of the three runs in tests/merge_e2e.rs: zones of 512 consecutive keys.
    var Z = 512;
    function z(base) { return [base, base + Z - 1]; }
    var runs = [
      [z(0), z(1000), z(5000), z(10000)],
      [z(3000), z(5256), z(20000)],
      [z(5000), z(5512), z(30000)]
    ];
    var runName = ["Run 0 (oldest)", "Run 1", "Run 2 (newest)"];
    // Axis slots in output order; a break in the axis separates them. Width units: 1 slot unit = 512 keys.
    var slots = [[0, 512], [1000, 1512], [3000, 3512], [5000, 6024], [10000, 10512], [20000, 20512], [30000, 30512]];
    var units = slots.map(function (s) { return (s[1] - s[0]) / Z; });
    var policy = Fig.seg(ctx.controls, function () { draw(); });
    var state = { events: [], base: null, done: {} };

    function layout(W) {
      var padL = W < 560 ? 52 : 100, padR = 8, gap = 12, nU = units.reduce(function (a, b) { return a + b; }, 0);
      var unit = (W - padL - padR - gap * (slots.length - 1)) / nU, xs = [], cur = padL;
      slots.forEach(function (s, i) { xs.push(cur); cur += units[i] * unit + gap; });
      function kx(k) {
        for (var i = 0; i < slots.length; i++) if (k >= slots[i][0] && k < slots[i][1]) return xs[i] + (k - slots[i][0]) / (slots[i][1] - slots[i][0]) * units[i] * unit;
        return xs[slots.length - 1];
      }
      return { padL: padL, unit: unit, gap: gap, xs: xs, kx: kx };
    }
    function slotOfKey(k) { for (var i = 0; i < slots.length; i++) if (k >= slots[i][0] && k < slots[i][1]) return i; return slots.length - 1; }

    function clusterRows(ev, p) {
      var seen = {}, rows = 0, u = 0;
      ev.members.forEach(function (m) {
        var zr = runs[m.run][m.zone];
        for (var k = zr[0]; k <= zr[1]; k++) { rows++; if (!seen[k]) { seen[k] = true; u++; } }
      });
      return { rowsIn: rows, rowsOut: p === "keepall" ? rows : u };
    }

    function draw() {
      if (!stepper) return;
      Fig.select(ctx.root, null);
      var p = policy.value(), events = mergeEvents(runs, p === "lww" ? "lww" : p), step = stepper.index();
      state.events = events;
      var el = Fig.svg(ctx.stage), W = el.w, L = layout(W), laneH = 26, laneGap = 8, top = 22;
      var done = {};
      events.slice(0, step).forEach(function (e, n) {
        if (e.kind === "pass") { done[e.run + ":" + e.zone] = "pass"; }
        else e.members.forEach(function (m) { done[m.run + ":" + m.zone] = "cluster"; });
      });
      var cur = step ? events[step - 1] : null;
      function isCur(r, zi) { return cur && (cur.kind === "pass" ? cur.run === r && cur.zone === zi : cur.members.some(function (m) { return m.run === r && m.zone === zi; })); }

      el("text", { x: 8, y: 12, "class": "mono", style: "font-size:10px", text: "key axis, broken between groups of zones" });
      slots.forEach(function (s, i) {
        if (i === 0) return;
        el("text", { x: L.xs[i] - L.gap / 2, y: top + 3 * (laneH + laneGap) - 2, "text-anchor": "middle", "class": "mono", style: "font-size:11px", text: "//" });
      });
      var groups = [];
      runs.forEach(function (r, s) {
        var y = top + s * (laneH + laneGap);
        el("text", { x: 8, y: y + laneH / 2 + 4, "class": "ink", style: W < 560 ? "font-size:10px" : "", text: W < 560 ? "Run " + s : runName[s] });
        r.forEach(function (zr, zi) {
          var x0 = L.kx(zr[0]), x1 = L.kx(zr[1] + 1 - 1e-6), st = done[s + ":" + zi];
          var cls = st === "pass" ? "is-claim" : st === "cluster" ? "is-keep" : "is-skip";
          var g = el("g", { "class": "mp-zone", "aria-label": runName[s] + ", zone " + zi + ", keys " + int(zr[0]) + " to " + int(zr[1]) + (st === "pass" ? ", copied without decoding" : st === "cluster" ? ", decoded" : ", not yet merged"), "data-run": s, "data-zone": zi });
          el("rect", { x: x0, y: y, width: Math.max(2, x1 - x0 - 1), height: laneH, "class": cls }, g);
          if (isCur(s, zi)) el("rect", { x: x0 - 1.5, y: y - 1.5, width: Math.max(2, x1 - x0 - 1) + 3, height: laneH + 3, "class": "stroke-ink", "stroke-width": 1.5, fill: "none" }, g);
          groups.push(g);
        });
      });
      var outY = top + 3 * (laneH + laneGap) + 22;
      el("text", { x: 8, y: outY - 6, "class": "ink", style: W < 560 ? "font-size:10px" : "", text: "Output" });
      var nPass = 0, rowsOut = 0, rowsIn = 0;
      events.forEach(function (e, n) {
        var shown = n < step, a, b;
        if (e.kind === "pass") { a = L.kx(runs[e.run][e.zone][0]); b = L.kx(runs[e.run][e.zone][1] + 1 - 1e-6); }
        else {
          var lo = Infinity, hi = -Infinity;
          e.members.forEach(function (m) { lo = Math.min(lo, runs[m.run][m.zone][0]); hi = Math.max(hi, runs[m.run][m.zone][1]); });
          a = L.kx(lo); b = L.kx(hi + 1 - 1e-6);
        }
        if (e.kind === "pass") nPass++;
        else { var cr = clusterRows(e, p); rowsOut = cr.rowsOut; rowsIn = cr.rowsIn; }
        var r = el("rect", { x: a, y: outY, width: Math.max(2, b - a - 1), height: laneH, "class": !shown ? "is-skip" : e.kind === "pass" ? "is-claim" : "is-keep" });
        if (shown && e.kind === "pass") hatchRect(r, el, "is-series-1");
      });

      var verdict = "";
      if (cur && cur.kind === "pass") {
        var zr0 = runs[cur.run][cur.zone];
        verdict = "Step " + step + ": " + runName[cur.run] + " zone " + cur.zone + " ends at " + int(zr0[1]) + (cur.runnerUp === null ? " and no other run has zones left, so it is copied." : ", below the next front zone's start at " + int(cur.runnerUp) + ", so it is copied without decoding.");
      } else if (cur) {
        var starts = cur.members.map(function (m) { return int(runs[m.run][m.zone][0]); }).join(", ");
        verdict = "Step " + step + ": the front zones overlap (starts " + starts + "), so " + cur.members.length + " zones form a cluster. Keys are read first, then payload for the winning rows.";
      } else verdict = "Before the first step: each run offers its first zone's key range.";
      var nCl = events.filter(function (e) { return e.kind === "cluster"; }).reduce(function (a, e) { return a + e.members.length; }, 0);
      state.total = nPass + nCl;
      state.base = [
        { label: "Passthrough zones", value: nPass + " of " + (nPass + nCl), claim: true },
        { label: "Decoded zones", value: nCl },
        { label: "Cluster rows", value: int(rowsIn) + " in, " + int(rowsOut) + " out" },
        { note: verdict }
      ];
      state.done = done;
      Fig.readout(ctx.readout, state.base);
      Fig.selectable(ctx.root, groups);
    }

    var stepper = Fig.stepper(ctx.root, { steps: mergeEvents(runs, "keepall").length + 1, initial: "last", onStep: function () { draw(); } });
    ctx.root.addEventListener("fig:select", function (ev) {
      var node = ev.detail;
      if (!node) { if (state.base) Fig.readout(ctx.readout, state.base); return; }
      var s = Number(node.getAttribute("data-run")), zi = Number(node.getAttribute("data-zone")), zr = runs[s][zi], st = state.done[s + ":" + zi];
      Fig.readout(ctx.readout, [
        { label: runName[s] + ", zone " + zi, value: "keys " + int(zr[0]) + " to " + int(zr[1]) },
        { note: st === "pass" ? "Copied without decoding." : st === "cluster" ? "Decoded as part of the cluster." : "Not merged yet at this step." }
      ]);
    });
    return draw;
  });
})();
