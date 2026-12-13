// io.html figure: F15.1 fig-coalesce.
(function () {
  "use strict";
  var KiB = 1024, MiB = 1024 * KiB;

  // ---------------------------------------------------------------- live coalescing rule
  // Port of the scheduler's coalescing rule, alignment taken as 1 byte. `wanted` is the object's wanted list sorted by offset; it
  // includes the seed and any announced ranges. Right pass from the seed, then left pass:
  //  - stop at the first candidate whose gap from the current edge exceeds cfg.gap (distance);
  //  - skip, without stopping, a candidate that would make the read longer than cfg.max;
  //  - bridge a gap <= cfg.ucond (unconditional_gap_bytes) always; a wider gap only if the merged span is
  //    at most twice the union of member bytes;
  //  - a guard-rejected candidate is remembered (skipped_right / skipped_left) and joins the read if
  //    a later candidate on that side is accepted.
  // A seed of at least cfg.max is read alone. Absorbed members leave `wanted`.
  function useful(list) {
    var iv = list.map(function (m) { return [m.off, m.off + m.len]; }).sort(function (a, b) { return a[0] - b[0]; });
    var u = 0, cs = iv[0][0], ce = iv[0][1];
    for (var k = 1; k < iv.length; k++) { if (iv[k][0] <= ce) ce = Math.max(ce, iv[k][1]); else { u += ce - cs; cs = iv[k][0]; ce = iv[k][1]; } }
    return u + ce - cs;
  }
  function formRead(wanted, seed, cfg) {
    var start = seed.off, end = seed.off + seed.len, members = [seed];
    if (seed.len < cfg.max) {
      var pos = 0;
      while (pos < wanted.length && wanted[pos].off < seed.off) pos++;
      var skR = [], skL = [];
      for (var i = pos; i < wanted.length; i++) {
        var c = wanted[i]; if (c === seed) continue;
        var gap = Math.max(0, c.off - end);
        if (gap > cfg.gap) break;
        var ce = Math.max(end, c.off + c.len);
        skR.forEach(function (s) { ce = Math.max(ce, s.off + s.len); });
        if (ce - start <= cfg.max) {
          if (gap <= cfg.ucond || ce - start <= 2 * useful(members.concat(skR, [c]))) { members = members.concat(skR, [c]); skR = []; end = ce; }
          else skR.push(c);
        }
      }
      for (var j = pos - 1; j >= 0; j--) {
        var l = wanted[j], g = Math.max(0, start - (l.off + l.len));
        if (members.indexOf(l) >= 0) continue;
        if (g > cfg.gap) break;
        var rs = Math.min(start, l.off), re = Math.max(end, l.off + l.len);
        skL.forEach(function (s) { rs = Math.min(rs, s.off); re = Math.max(re, s.off + s.len); });
        if (re - rs <= cfg.max) {
          if (g <= cfg.ucond || re - rs <= 2 * useful(members.concat(skL, [l]))) { members = members.concat(skL, [l]); skL = []; start = rs; end = re; }
          else skL.push(l);
        }
      }
    }
    members.forEach(function (m) { var k = wanted.indexOf(m); if (k >= 0) wanted.splice(k, 1); });
    return { start: start, end: end, members: members };
  }
  // The scheduler's view of one object across a morsel's I/O rounds. rounds: [[column names]];
  // with `announce`, every range is registered up front and absorbed ranges are held until the
  // scan ends, so a later round's fetch of a held range is a hit with no I/O. Gap slabs are not
  // modelled: no range in these layouts is re-read from inside a gap.
  function schedule(ranges, rounds, announce, cfg) {
    var wanted = [], held = [], reads = [], hits = [];
    function want(r) { if (wanted.indexOf(r) < 0) { wanted.push(r); wanted.sort(function (a, b) { return a.off - b.off; }); } }
    if (announce) ranges.forEach(want);
    rounds.forEach(function (cols, ri) {
      var seeds = ranges.filter(function (r) { return cols.indexOf(r.col) >= 0; });
      seeds.forEach(function (r) { if (held.indexOf(r) >= 0) hits.push({ r: r, round: ri }); else want(r); });
      seeds.forEach(function (r) {
        if (held.indexOf(r) >= 0 || wanted.indexOf(r) < 0) return;
        var rd = formRead(wanted, r, cfg);
        rd.round = ri;
        if (announce) rd.members.forEach(function (m) { held.push(m); });
        reads.push(rd);
      });
    });
    return { reads: reads, hits: hits };
  }
  (function selfTest() {
    // The guard: a 50 B gap over a 10 B unconditional gap is bridged only if span <= 2 x useful.
    var mk = function () { return [{ off: 0, len: 100 }, { off: 150, len: 50 }, { off: 400, len: 10 }]; };
    var g = { gap: 1000, max: 1e6, ucond: 10 };
    var w = mk(), a = formRead(w, w[0], g);
    var w2 = mk(), b = formRead(w2, w2[0], { gap: 1000, max: 1e6, ucond: 1000 });
    if (a.end !== 200 || a.members.length !== 2 || b.end !== 410 || b.members.length !== 3)
      console.warn("[fig-coalesce] coalesce port self-test failed", a, b);
  })();

  // ======================================================================= F15.1
  // Byte offsets of the four Q6 column chunks in the benchmark's Parquet lineitem file with
  // 1,000,000-row row groups (the S3 headline file), read with DuckDB's parquet_metadata
  // (dictionary page offset, total compressed size). Q6 keeps row groups 1 and 2 (0-based) of 7.
  // Within a row group, quantity, price and discount are contiguous; ship date follows a ~166 KiB gap.
  var CHUNKS = [
    [1, "l_quantity", 16550292, 699508], [1, "l_extendedprice", 17249800, 2882063], [1, "l_discount", 20131863, 333908], [1, "l_shipdate", 20635815, 827832],
    [2, "l_quantity", 28317870, 704782], [2, "l_extendedprice", 29022652, 2881749], [2, "l_discount", 31904401, 333887], [2, "l_shipdate", 32425628, 827381]
  ];
  var RGS = [1, 2];
  // One morsel round per column, filters first, then the projection.
  var ROUNDS = [["l_shipdate"], ["l_discount"], ["l_quantity"], ["l_extendedprice"]];
  var ROUND_LABELS = ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"];
  // "Bridge": the DataFusion object-storage setting (256 KiB distance, 64 KiB unconditional, 16 MiB
  // max). "Do not bridge": distance 0, so only touching ranges merge.
  var GAPS = {
    bridge: { gap: 256 * KiB, max: 16 * MiB, ucond: 64 * KiB },
    split: { gap: 0, max: 16 * MiB, ucond: 0 }
  };

  Fig.mount("fig-coalesce", function (ctx) {
    var segs = ctx.root.querySelectorAll(".seg");
    var ann = Fig.seg(segs[0], function () { draw(); });
    var bridge = Fig.seg(segs[1], function () { draw(); });
    var state = null;
    Fig.legend(ctx.root, [
      { label: "predicted request", cls: "is-claim" },
      { label: "served from held bytes", cls: "is-pair" },
      { label: "wanted column", cls: "is-keep" },
      { label: "gap read and discarded", pattern: "hatch" }
    ]);
    ctx.root.addEventListener("fig:select", function (ev) { readout(ev.detail ? ev.detail._read : null); });

    function draw() {
      if (!ann.value || !bridge.value) return;
      var announce = ann.value() !== "off", cfg = GAPS[bridge.value() || "bridge"];
      var ranges = CHUNKS.map(function (q) { return { rg: q[0], col: q[1], off: q[2], len: q[3] }; });
      var last = CHUNKS[CHUNKS.length - 1];
      var pad = (last[2] + last[3] - CHUNKS[0][2]) / 40;
      var lo = CHUNKS[0][2] - pad, hi = last[2] + last[3] + pad;
      var res = schedule(ranges, ROUNDS, announce, cfg);
      state = { res: res };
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
        var g = el("g", { "aria-label": "request " + (i + 1) + ": " + Fig.fmt.bytes(rd.end - rd.start) });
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
          { label: "Request", value: Fig.fmt.bytes(rd.end - rd.start), claim: true },
          { label: "Wanted", value: Fig.fmt.bytes(useful(rd.members)) },
          { label: "Round", value: rd.round + 1 }
        ]);
        return;
      }
      var res = state.res, gap = 0, rounds = {};
      res.reads.forEach(function (r) { gap += r.end - r.start - useful(r.members); rounds[r.round] = 1; });
      Fig.readout(ctx.readout, [
        { label: "Predicted GETs", value: res.reads.length, claim: true },
        { label: "Round trips", value: Object.keys(rounds).length },
        { label: "From memory", value: res.hits.length },
        { label: "Gap, total", value: Fig.fmt.bytes(gap) }
      ]);
    }
    return draw;
  });
})();
