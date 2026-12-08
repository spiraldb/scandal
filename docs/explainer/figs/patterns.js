// patterns.html figures: F7.1 fig-gallop, F7.2 fig-merge-overlap.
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

  // ------------------------------------------------------------------ F7.1 fig-gallop
  Fig.mount("fig-gallop", function (ctx) {
    var ZN = 48;
    // Zone z holds key values [z*1000, z*1000 + 899]; 900 to 999 is a gap with no row.
    var zones = [];
    for (var z = 0; z < ZN; z++) zones.push({ min: z * 1000, max: z * 1000 + 899 });
    var KEY_SETS = {
      // Bursts of nearby keys, plus one key that falls in a gap: the cursor barely moves.
      burst: [4010, 4020, 4500, 17100, 17880, 17950, 18005, 33300, 33310, 46800],
      // One key every few zones: the cursor moves the same distance for every key.
      spread: [2450, 7450, 12450, 17450, 22450, 27450, 32450, 37450, 42450, 46450]
    };
    var KEY_MAX = ZN * 1000;
    var segs = ctx.controls.querySelectorAll(".seg");
    var mode = Fig.seg(segs[0], function () { draw(); });
    var layout = Fig.seg(segs[1], function () { stepper.go(KEY_SETS[layout.value()].length); });
    var stepper = Fig.stepper(ctx.root, { steps: KEY_SETS.burst.length + 1, initial: "last", onStep: function () { draw(); } });

    function draw() {
      if (!stepper || !layout) return;
      var keys = KEY_SETS[layout.value()] || KEY_SETS.burst;
      var i = stepper.index(), rp = replayGallop(zones, keys, i), prev = i ? replayGallop(zones, keys, i - 1) : { cursor: 0 };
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
        var curLabel = "cursor: zone " + rp.cursor, curX = cx + cell / 2 + 7;
        el("text", curX + 92 > W ? { x: cx - 3, y: stripY + stripH + 11, "text-anchor": "end", "class": "mono", style: "font-size:10px", text: curLabel } : { x: curX, y: stripY + stripH + 11, "class": "mono", style: "font-size:10px", text: curLabel });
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
      var fullBisect = Math.ceil(Math.log2(ZN)) * 2;
      Fig.readout(ctx.readout, [
        { label: "Zones opened", value: nOpen + " of " + ZN, claim: true },
        { label: "Cursor moved by this key", value: i ? (rp.cursor - prev.cursor) + " zones" : "none yet" },
        { label: "Bound checks, all keys", value: rp.checks + " over " + i + " keys" },
        { note: "A binary search over all " + ZN + " zones would make about " + fullBisect + " checks for every key; the gallop's checks follow the distance the cursor moves. Key 17,950 in the burst set falls in the gap between two zones and opens none. Measured on the SF=1 file: " + (measured ? measured.text : "") + " zones skipped." }
      ]);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F7.2 fig-merge-overlap
  Fig.mount("fig-merge-overlap", function (ctx) {
    // Three runs over eight key epochs of 200 keys. In an epoch where the runs overlap, every run holds a
    // zone there, shifted by 10 keys per run so the ranges overlap but are not identical. In any other
    // epoch one run alone holds the keys, so its zone overlaps nothing.
    var EP = 8, EW = 200, ZW = 100;
    var OVERLAP = { 0: [], 2: [2, 5], 4: [1, 3, 5, 7], 8: [0, 1, 2, 3, 4, 5, 6, 7] };
    var runName = ["Run 0 (oldest)", "Run 1", "Run 2 (newest)"];
    var seg = Fig.seg(ctx.controls, function () { draw(); });

    function build(k) {
      var set = {}; OVERLAP[k].forEach(function (e) { set[e] = true; });
      var runs = [[], [], []], where = [[], [], []];
      for (var e = 0; e < EP; e++) {
        var base = e * EW;
        if (set[e]) { for (var r = 0; r < 3; r++) { runs[r].push([base + r * 10, base + r * 10 + ZW - 1]); where[r].push(e); } }
        else { var o = e % 3; runs[o].push([base, base + ZW - 1]); where[o].push(e); }
      }
      return { runs: runs, where: where };
    }

    function draw() {
      var k = Number(seg.value());
      var m = build(k), events = mergeEvents(m.runs, "keepall");
      var el = Fig.svg(ctx.stage), W = el.w, padL = W < 560 ? 52 : 100, padR = 8, laneH = 26, laneGap = 8, top = 22;
      var x = Fig.scale.linear([0, EP * EW], [padL, W - padR]);
      var done = {};
      events.forEach(function (e) {
        if (e.kind === "pass") done[e.run + ":" + e.zone] = "pass";
        else e.members.forEach(function (mm) { done[mm.run + ":" + mm.zone] = "cluster"; });
      });
      el("text", { x: 8, y: 12, "class": "mono", style: "font-size:10px", text: "key axis, eight epochs" });
      for (var ep = 1; ep < EP; ep++) el("line", { x1: x(ep * EW) - 2, x2: x(ep * EW) - 2, y1: top - 4, y2: top + 3 * (laneH + laneGap) + 22 + laneH, "class": "stroke-ink", "stroke-width": 0.5, opacity: 0.25 });
      m.runs.forEach(function (r, s) {
        var y = top + s * (laneH + laneGap);
        el("text", { x: 8, y: y + laneH / 2 + 4, "class": "ink", style: W < 560 ? "font-size:10px" : "", text: W < 560 ? "Run " + s : runName[s] });
        r.forEach(function (zr, zi) {
          var st = done[s + ":" + zi];
          el("rect", { x: x(zr[0]), y: y, width: Math.max(2, x(zr[1] + 1) - x(zr[0]) - 1), height: laneH, "class": st === "pass" ? "is-claim" : "is-keep" });
        });
      });
      var outY = top + 3 * (laneH + laneGap) + 22;
      el("text", { x: 8, y: outY - 6, "class": "ink", style: W < 560 ? "font-size:10px" : "", text: "Output" });
      var nPass = 0, nDec = 0;
      events.forEach(function (e) {
        var a, b;
        if (e.kind === "pass") { a = m.runs[e.run][e.zone][0]; b = m.runs[e.run][e.zone][1]; nPass++; }
        else {
          var lo = Infinity, hi = -Infinity;
          e.members.forEach(function (mm) { lo = Math.min(lo, m.runs[mm.run][mm.zone][0]); hi = Math.max(hi, m.runs[mm.run][mm.zone][1]); nDec++; });
          a = lo; b = hi;
        }
        var rect = el("rect", { x: x(a), y: outY, width: Math.max(2, x(b + 1) - x(a) - 1), height: laneH, "class": e.kind === "pass" ? "is-claim" : "is-keep" });
        if (e.kind === "pass") hatchRect(rect, el, "is-series-1");
      });
      Fig.readout(ctx.readout, [
        { label: "Epochs where the runs overlap", value: k + " of " + EP, claim: true },
        { label: "Zones copied without decoding", value: nPass + " of " + (nPass + nDec) },
        { label: "Zones decoded", value: nDec },
        { note: k === 0 ? "No run overlaps another, so every zone is copied and the merge reads no keys." : "Each overlapping epoch costs three zones of decoding and the copied zones cost nothing, so the work follows k and not the size of the runs." }
      ]);
    }
    Fig.legend(ctx.root, [
      { label: "Zone copied without decoding", pattern: "hatch", cls: "is-series-1" },
      { label: "Zone decoded in a cluster", cls: "is-keep" }
    ]);
    return draw;
  });
})();
