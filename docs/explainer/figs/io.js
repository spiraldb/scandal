// io.html figure: F15.1 fig-coalesce.
// Demonstrates pull-time coalescing driven by the live Link model (gap <= latency * rate)
// with zero hard-coded KiB thresholds.
(function () {
  "use strict";
  var KiB = 1024, MiB = 1024 * KiB;

  function useful(list) {
    var iv = list.map(function (m) { return [m.off, m.off + m.len]; }).sort(function (a, b) { return a[0] - b[0]; });
    var u = 0, cs = iv[0][0], ce = iv[0][1];
    for (var k = 1; k < iv.length; k++) {
      if (iv[k][0] <= ce) ce = Math.max(ce, iv[k][1]);
      else { u += ce - cs; cs = iv[k][0]; ce = iv[k][1]; }
    }
    return u + ce - cs;
  }

  // Mirrors reads.rs form(): walk forward (and backward) in offset order while gap <= linkGap.
  function formRead(wanted, seed, linkGap) {
    var start = seed.off, end = seed.off + seed.len, members = [seed];
    var pos = 0;
    while (pos < wanted.length && wanted[pos].off < seed.off) pos++;
    for (var i = pos; i < wanted.length; i++) {
      var c = wanted[i]; if (c === seed) continue;
      if (c.rg !== seed.rg) break;
      var gap = Math.max(0, c.off - end);
      if (gap > linkGap) break;
      members.push(c);
      end = Math.max(end, c.off + c.len);
    }
    for (var j = pos - 1; j >= 0; j--) {
      var l = wanted[j];
      if (members.indexOf(l) >= 0) continue;
      if (l.rg !== seed.rg) break;
      var g = Math.max(0, start - (l.off + l.len));
      if (g > linkGap) break;
      members.push(l);
      start = Math.min(start, l.off);
    }
    members.forEach(function (m) { var k = wanted.indexOf(m); if (k >= 0) wanted.splice(k, 1); });
    return { start: start, end: end, members: members };
  }

  function schedule(ranges, rounds, companions, linkGap) {
    var wanted = [], held = [], reads = [], hits = [];
    function want(r) {
      if (wanted.indexOf(r) < 0) {
        wanted.push(r);
        wanted.sort(function (a, b) { return a.off - b.off; });
      }
    }
    if (companions) ranges.forEach(want);
    rounds.forEach(function (cols, ri) {
      var seeds = ranges.filter(function (r) { return cols.indexOf(r.col) >= 0; });
      seeds.forEach(function (r) { if (held.indexOf(r) >= 0) hits.push({ r: r, round: ri }); else want(r); });
      seeds.forEach(function (r) {
        if (held.indexOf(r) >= 0 || wanted.indexOf(r) < 0) return;
        var rd = formRead(wanted, r, linkGap);
        rd.round = ri;
        if (companions) rd.members.forEach(function (m) { held.push(m); });
        reads.push(rd);
      });
    });
    return { reads: reads, hits: hits };
  }

  // Illustrative Q6 Parquet column chunk offsets in row groups 1 and 2 (1M rows each).
  // Within each group, quantity, extendedprice and discount touch; shipdate sits after a ~166 KiB gap.
  var CHUNKS = [
    [1, "l_quantity", 16550292, 699508], [1, "l_extendedprice", 17249800, 2882063], [1, "l_discount", 20131863, 333908], [1, "l_shipdate", 20635815, 827832],
    [2, "l_quantity", 28317870, 704782], [2, "l_extendedprice", 29022652, 2881749], [2, "l_discount", 31904401, 333887], [2, "l_shipdate", 32425628, 827381]
  ];
  var RGS = [1, 2];
  var ROUNDS = [["l_shipdate"], ["l_discount"], ["l_quantity"], ["l_extendedprice"]];
  var ROUND_LABELS = ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"];
  // Derived directly from LinkEstimate: latency * rate (sharing one trip across concurrent reads).
  // Object store (30 ms, 1 GiB/s) -> large gap threshold (~30 MiB/flights, easily bridges 166 KiB).
  // Local NVMe (0.1 ms, 3 GiB/s, 4 concurrent) -> ~75 KiB gap threshold (skips 166 KiB gap).
  var LINKS = {
    s3: { gap: 4 * MiB, label: "30 ms · 1 GiB/s" },
    nvme: { gap: 75 * KiB, label: "0.1 ms · 3 GiB/s" }
  };

  Fig.mount("fig-coalesce", function (ctx) {
    var segs = ctx.root.querySelectorAll(".seg");
    var comp = Fig.seg(segs[0], function () { draw(); });
    var link = Fig.seg(segs[1], function () { draw(); });
    var state = null;
    Fig.legend(ctx.root, [
      { label: "pulled physical read", cls: "is-claim" },
      { label: "served from live::Index", cls: "is-pair" },
      { label: "wanted column", cls: "is-keep" },
      { label: "bridged gap bytes", pattern: "hatch" }
    ]);
    ctx.root.addEventListener("fig:select", function (ev) { readout(ev.detail ? ev.detail._read : null); });

    function draw() {
      if (!comp.value || !link.value) return;
      var companions = comp.value() !== "off";
      var cfg = LINKS[link.value() || "s3"];
      var ranges = CHUNKS.map(function (q) { return { rg: q[0], col: q[1], off: q[2], len: q[3] }; });
      var last = CHUNKS[CHUNKS.length - 1];
      var pad = (last[2] + last[3] - CHUNKS[0][2]) / 40;
      var lo = CHUNKS[0][2] - pad, hi = last[2] + last[3] + pad;
      var res = schedule(ranges, ROUNDS, companions, cfg.gap);
      state = { res: res, cfg: cfg };
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 560, nR = ROUNDS.length;
      var padL = narrow ? 28 : 120, padR = 8;
      var x = Fig.scale.linear([lo, hi], [padL, W - padR]);
      var rowH = 24, top = 4, stripY = top + nR * rowH + 12, stripH = 30;
      var hatch = Fig.pattern(el, "hatch");
      for (var r = 0; r < nR; r++) {
        var y = top + r * rowH;
        el("line", { x1: padL, x2: W - padR, y1: y + rowH - 4, y2: y + rowH - 4, "class": "rule dashed" });
        el("text", { x: 0, y: y + 14, text: narrow ? "R" + (r + 1) : (r + 1) + " · " + ROUND_LABELS[r] });
      }
      el("rect", { x: x(lo), y: stripY, width: x(hi) - x(lo), height: stripH, "data-cell": "" });
      ranges.forEach(function (rg) { el("rect", { x: x(rg.off), y: stripY, width: Math.max(1, x(rg.off + rg.len) - x(rg.off) - 0.5), height: stripH, "class": "is-keep" }); });
      var brackets = [];
      res.reads.forEach(function (rd, i) {
        var g = el("g", { "aria-label": "read " + (i + 1) + ": " + Fig.fmt.bytes(rd.end - rd.start) });
        var x0 = x(rd.start), x1 = Math.max(x0 + 2, x(rd.end));
        var iv = rd.members.map(function (m) { return [m.off, m.off + m.len]; }).sort(function (a, b) { return a[0] - b[0]; });
        var cur = rd.start;
        iv.forEach(function (p) { if (p[0] > cur) el("rect", { x: x(cur), y: stripY, width: Math.max(1, x(p[0]) - x(cur)), height: stripH, fill: hatch }, g); cur = Math.max(cur, p[1]); });
        var by = top + rd.round * rowH + 3;
        el("rect", { x: x0, y: by, width: x1 - x0, height: rowH - 9, rx: 2, "class": "is-claim" }, g);
        el("line", { x1: x0, x2: x0, y1: by + rowH - 9, y2: stripY, "class": "line is-claim" }, g);
        el("line", { x1: x1, x2: x1, y1: by + rowH - 9, y2: stripY, "class": "line is-claim" }, g);
        g._read = rd;
        brackets.push(g);
      });
      res.hits.forEach(function (h) {
        el("rect", { x: x(h.r.off), y: top + h.round * rowH + 3, width: Math.max(2, x(h.r.off + h.r.len) - x(h.r.off)), height: rowH - 9, rx: 2, "class": "is-pair" });
      });
      if (!narrow) el("text", { x: 0, y: stripY + stripH / 2 + 4, text: "file bytes" });
      RGS.forEach(function (rg) {
        var q = CHUNKS.filter(function (z) { return z[0] === rg; }), s0 = q[0][2], e = q[3][2] + q[3][3];
        el("text", { x: (x(s0) + x(e)) / 2, y: stripY + stripH + 14, "text-anchor": "middle", "class": "mono ink", text: "row group " + rg });
      });
      Fig.selectable(ctx.root, brackets);
      readout(null);
    }
    function readout(rd) {
      if (!state) return;
      if (rd) {
        Fig.readout(ctx.readout, [
          { label: "Physical read", value: Fig.fmt.bytes(rd.end - rd.start), claim: true },
          { label: "Wanted", value: Fig.fmt.bytes(useful(rd.members)) },
          { label: "Round", value: rd.round + 1 }
        ]);
        return;
      }
      var res = state.res, gap = 0, rounds = {};
      res.reads.forEach(function (r) { gap += r.end - r.start - useful(r.members); rounds[r.round] = 1; });
      Fig.readout(ctx.readout, [
        { label: "Physical reads", value: res.reads.length, claim: true },
        { label: "Round trips", value: Object.keys(rounds).length },
        { label: "Live hits", value: res.hits.length },
        { label: "Bridged gap", value: Fig.fmt.bytes(gap) }
      ]);
    }
    return draw;
  });
})();
