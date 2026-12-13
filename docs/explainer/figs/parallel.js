(function () {
  "use strict";

  // ======================================================================= F17.1
  // Port of the engine's claiming order. An idle worker:
  //  1. runs the oldest morsel in its own lookahead deque;
  //  2. else steals a READY morsel (bytes arrived) from a peer's deque, round-robin from its right;
  //     a morsel still waiting for bytes is never stolen;
  //  3. else pops the shared frontier (the pending root subtree, which becomes one run);
  //  4. else claims from its own run: the morsel to run now plus LOOK more, into its deque;
  //  5. else steal_run: an unowned run whole, else bisect the run with the most children left
  //     (owner keeps [claimed, mid), thief gets [mid, end)), else share a run with one child left.
  // A claimed morsel's bytes arrive IO ticks after the claim. Durations are schematic ticks.
  var N_CHILD = 24, N_WORK = 4, SLOW = 3, PER = N_CHILD / N_WORK, LOOK = 1, IO = 2;
  function moved(child, w) { return child < PER && w !== 0; }  // worker 0's static share, run elsewhere
  function childCosts() {
    var rnd = Fig.rng(20261204), out = [];
    for (var i = 0; i < N_CHILD; i++) {
      // Skewed per-morsel cost: some morsels end after one conjunct (all rows false), some decode a lot.
      var base = rnd.pick([1, 1, 2, 2, 3, 3, 4, 6]);
      out.push(i < 8 ? base + 2 : base);
    }
    return out;
  }
  function simFrontier(costs) {
    var segs = [], kids = costs.map(function () { return { claimT: null, doneT: null, stolen: false, w: null }; });
    var frontier = [{ type: "pendingSubtree" }], runs = [], splits = 0, ramSteals = 0, ws = [];
    for (var w = 0; w < N_WORK; w++) ws.push({ id: w, until: 0, pending: null, run: null, dq: [] });
    function slow(w) { return w === 0 ? SLOW : 1; }
    function stealRun() {
      runs = runs.filter(function (r) { return r.end - r.claimed > 0; });
      for (var i = 0; i < runs.length; i++) if (!runs[i].owned) { runs[i].owned = true; return { run: runs[i], split: false }; }
      var best = null;
      runs.forEach(function (r) { var rem = r.end - r.claimed; if (rem >= 2 && (!best || rem > best.end - best.claimed)) best = r; });
      if (best) {
        var mid = best.claimed + Math.floor((best.end - best.claimed) / 2);
        var nr = { claimed: mid, end: best.end, owned: true, split: true };
        best.end = mid; runs.push(nr); splits++;
        return { run: nr, split: true };
      }
      return runs.length ? { run: runs[0], split: false } : null;
    }
    function stealReady(k, t) {
      for (var o = 1; o < N_WORK; o++) {
        var v = ws[(k + o) % N_WORK];
        for (var j = 0; j < v.dq.length; j++) if (v.dq[j].readyT <= t) return v.dq.splice(j, 1)[0];
      }
      return null;
    }
    function runMorsel(k, t, item, d, stolen) {
      var c = kids[item.child], dur = costs[item.child] * d, t0 = Math.max(t, item.readyT);
      segs.push({ w: k, t0: t, t1: t0 + dur, kind: "morsel", child: item.child, stolen: stolen });
      c.doneT = t0 + dur; c.w = k;
      return t0 + dur - t;
    }
    for (var t = 0; t < 2000; t++) {
      for (var k = 0; k < N_WORK; k++) {
        var wk = ws[k];
        if (wk.until > t) continue;
        if (wk.pending) { wk.pending(); wk.pending = null; }
        var d = slow(k), item;
        if (wk.dq.length) d = runMorsel(k, t, wk.dq.shift(), d, false);
        else if ((item = stealReady(k, t))) { ramSteals++; d = runMorsel(k, t, item, d, true); }
        else if (frontier.length) {
          frontier.shift();
          segs.push({ w: k, t0: t, t1: t + d, kind: "expand" });
          wk.pending = function () { runs.push({ claimed: 0, end: N_CHILD, owned: false, split: false }); };
        } else if (wk.run && wk.run.claimed < wk.run.end) {
          var n = Math.min(1 + LOOK, wk.run.end - wk.run.claimed);
          for (var q = 0; q < n; q++) {
            var idx = wk.run.claimed++;
            kids[idx].claimT = t;
            wk.dq.push({ child: idx, readyT: t + d + IO });
          }
          segs.push({ w: k, t0: t, t1: t + d, kind: "claim" });
        } else {
          wk.run = null;
          var s = stealRun();
          if (!s) continue;
          wk.run = s.run;
          segs.push({ w: k, t0: t, t1: t + d, kind: s.split ? "split" : "take" });
        }
        wk.until = t + d;
      }
      var done = kids.every(function (c) { return c.doneT != null; });
      if (done && ws.every(function (x) { return !x.pending && x.until <= t + 1; }) && !frontier.length) break;
    }
    var wall = segs.reduce(function (m, s) { return Math.max(m, s.t1); }, 0);
    return { segs: segs, kids: kids, wall: wall, splits: splits, ramSteals: ramSteals };
  }
  // Static partitions: contiguous, equal child counts per worker fixed at plan time.
  function simStatic(costs) {
    var segs = [], kids = costs.map(function () { return { claimT: null, doneT: null, stolen: false, w: null }; });
    var per = Math.ceil(N_CHILD / N_WORK);
    for (var w = 0; w < N_WORK; w++) {
      var t = 0, d = w === 0 ? SLOW : 1;
      for (var i = w * per; i < Math.min(N_CHILD, (w + 1) * per); i++) {
        var dur = costs[i] * d;
        kids[i].claimT = t; kids[i].w = w;
        segs.push({ w: w, t0: t, t1: t + dur, kind: "morsel", child: i, stolen: false });
        t += dur; kids[i].doneT = t;
      }
    }
    var wall = segs.reduce(function (m, s) { return Math.max(m, s.t1); }, 0);
    return { segs: segs, kids: kids, wall: wall, splits: 0 };
  }

  Fig.mount("fig-morsel-sim", function (ctx) {
    var costs = childCosts();
    var runs = { frontier: simFrontier(costs), "static": simStatic(costs) };
    var FRAMES = 25, frame = FRAMES - 1;
    var mode = Fig.seg(ctx.controls, function () { draw(); });
    Fig.stepper(ctx.root, { steps: FRAMES, initial: "last", interval: 220, onStep: function (i) { frame = i; draw(); } });
    Fig.legend(ctx.root, [
      { label: "worker 0’s static share, run by another worker", cls: "is-claim" },
      { label: "morsel", cls: "is-keep" },
      { label: "claim or split", cls: "is-muted" }
    ]);

    function draw() {
      if (!mode.value) return;
      var m = mode.value() || "frontier", R = runs[m], other = runs[m === "frontier" ? "static" : "frontier"];
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 520;
      var padL = narrow ? 0 : 92, padR = 10, stripY = narrow ? 18 : 6, stripH = 16;
      var lanesTop = stripY + stripH + (narrow ? 26 : 22), axisH = 26;
      var laneH = (H - lanesTop - axisH) / N_WORK;
      var tMax = Math.max(runs.frontier.wall, runs["static"].wall);
      var x = Fig.scale.linear([0, tMax], [padL, W - padR]);
      var now = Math.round(tMax * frame / (FRAMES - 1));
      if (frame === FRAMES - 1) now = tMax;

      // Strip of the 24 morsels, coloured by state.
      var cw = (W - padL - padR) / N_CHILD;
      if (narrow) el("text", { x: 0, y: 12, text: "24 morsels" });
      else el("text", { x: 0, y: stripY + 12, text: "24 morsels" });
      R.kids.forEach(function (c, i) {
        var st = c.doneT != null && c.doneT <= now ? (moved(i, c.w) ? "is-claim" : "is-keep") : c.claimT != null && c.claimT <= now ? "is-muted" : null;
        el("rect", { x: padL + i * cw + 0.5, y: stripY, width: Math.max(1, cw - 1), height: stripH, rx: 1, "class": st, "data-cell": st ? null : "" });
      });

      // Lanes.
      var lanes = [];
      for (var w = 0; w < N_WORK; w++) {
        var y = lanesTop + w * laneH;
        var g = el("g", { "class": "lane", "aria-label": "worker " + w });
        el("rect", { x: 0, y: y, width: W, height: laneH, fill: "transparent" }, g);
        var trackY = y + (narrow ? 16 : 4), trackH = laneH - (narrow ? 20 : 8);
        el("rect", { x: padL, y: trackY, width: W - padL - padR, height: trackH, "data-cell": "" }, g);
        el("text", { x: 0, y: narrow ? y + 12 : y + laneH / 2 + 4, "class": "ink", text: narrow ? ("worker " + w + (w === 0 ? " · 3× slower" : "")) : "worker " + w }, g);
        if (!narrow && w === 0) el("text", { x: 0, y: y + laneH / 2 + 18, text: "3× slower" }, g);
        R.segs.forEach(function (s) {
          if (s.w !== w || s.t0 >= now) return;
          var t1 = Math.min(s.t1, now), full = s.kind === "morsel";
          var cls = full ? (moved(s.child, s.w) ? "is-claim" : "is-keep") : "is-muted";
          var hh = full ? trackH - 4 : (trackH - 4) * 0.45;
          el("rect", { x: x(s.t0) + 0.5, y: trackY + 2 + (trackH - 4 - hh) / 2, width: Math.max(1, x(t1) - x(s.t0) - 1), height: hh, rx: 1, "class": cls }, g);
        });
        g._w = w;
        lanes.push(g);
      }

      // Axis and wall-time markers.
      var ay = H - axisH + 4;
      var ax = el("g", { "class": "axis" });
      el("line", { x1: padL, x2: W - padR, y1: ay, y2: ay }, ax);
      el("text", { x: W - padR, y: ay + 16, "text-anchor": "end", text: "time (steps)" }, ax);
      el("text", { x: padL, y: ay + 16, "class": "mono", text: "0" }, ax);
      [["frontier", runs.frontier.wall], ["static", runs["static"].wall]].forEach(function (p) {
        var cur = p[0] === m, xx = x(p[1]);
        el("line", { x1: xx, x2: xx, y1: lanesTop - 4, y2: ay, "class": "line " + (cur ? "is-claim" : "is-keep") + (cur ? "" : " dashed"), "stroke-width": cur ? 1.5 : 1 });
      });
      if (now < tMax) el("line", { x1: x(now), x2: x(now), y1: stripY, y2: ay, "class": "rule" });

      Fig.selectable(ctx.root, lanes);
      shown = { R: R, other: other, m: m };
      readout(R, other, m, null);
    }
    var shown = null;
    ctx.root.addEventListener("fig:select", function (ev) { if (shown) readout(shown.R, shown.other, shown.m, ev.detail ? ev.detail._w : null); });
    function readout(R, other, m, w) {
      var items = [
        { label: m === "frontier" ? "Shared queue" : "Static partitions", value: R.wall + " steps", claim: m === "frontier" },
        { label: m === "frontier" ? "Static partitions" : "Shared queue", value: other.wall + " steps" }
      ];
      Fig.readout(ctx.readout, items);
    }
    return draw;
  });

})();
