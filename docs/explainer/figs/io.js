// io.html figures: F6.1 fig-coalesce, F6.2 fig-pump.
(function () {
  "use strict";
  var KiB = 1024, MiB = 1024 * KiB;

  // ---------------------------------------------------------------- live coalescing rule
  // Port of DemandIndex::plan_coalesced_range (crates/scandal/src/io/scheduler/demand.rs:211) at
  // f5a1577, alignment taken as 1 byte. `wanted` is the object's wanted list sorted by offset; it
  // includes the seed and any announced ranges. Right pass from the seed, then left pass:
  //  - stop at the first candidate whose gap from the current edge exceeds cfg.gap (distance);
  //  - skip, without stopping, a candidate that would make the read longer than cfg.max;
  //  - bridge a gap <= cfg.ucond (unconditional_gap) always; a wider gap only if the merged span is
  //    at most twice the union of member bytes (within_member_waste_budget, demand.rs:335);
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
  // The scheduler's view of one object across a lease's I/O rounds. rounds: [[column names]];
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

  // ======================================================================= F6.1
  // Byte offsets of the four Q6 column chunks in the benchmark's Parquet lineitem files, read with
  // DuckDB's parquet_metadata (dictionary page offset, total compressed size).
  //  - rg1m: target/bench-data/tpch_sf1_rg1m/parquet/lineitem.parquet, 1,000,000-row row groups, the
  //    S3 headline file. Q6 keeps row groups 1 and 2 (0-based) of 7; both are drawn.
  //  - rg122k: target/bench-data/tpch_sf1_v3/parquet/lineitem.parquet, 122,880-row row groups, the
  //    generator's default. Q6 keeps row groups 12-22; three are drawn.
  var FILES = {
    rg1m: { rgs: [1, 2], name: "1,000,000-row row groups", chunks: [
      [1, "l_quantity", 16550292, 699508], [1, "l_extendedprice", 17249800, 2882063], [1, "l_discount", 20131863, 333908], [1, "l_shipdate", 20635815, 827832],
      [2, "l_quantity", 28317870, 704782], [2, "l_extendedprice", 29022652, 2881749], [2, "l_discount", 31904401, 333887], [2, "l_shipdate", 32425628, 827381]
    ] },
    rg122k: { rgs: [12, 13, 14], name: "122,880-row row groups", chunks: [
      [12, "l_quantity", 19353297, 86320], [12, "l_extendedprice", 19439617, 374996], [12, "l_discount", 19814613, 41104], [12, "l_shipdate", 19876550, 93013],
      [13, "l_quantity", 20907382, 85938], [13, "l_extendedprice", 20993320, 375576], [13, "l_discount", 21368896, 41136], [13, "l_shipdate", 21431087, 93411],
      [14, "l_quantity", 22466675, 85600], [14, "l_extendedprice", 22552275, 375095], [14, "l_discount", 22927370, 41085], [14, "l_shipdate", 22989489, 93276]
    ] }
  };
  var SHORT = { l_quantity: "qty", l_extendedprice: "price", l_discount: "disc", l_shipdate: "ship" };
  var LAYOUTS = {
    q6: { cols: ["l_shipdate", "l_discount", "l_quantity", "l_extendedprice"],
      rounds: [["l_shipdate"], ["l_discount"], ["l_quantity"], ["l_extendedprice", "l_discount"]],
      labels: ["filter: l_shipdate", "filter: l_discount", "filter: l_quantity", "project"] },
    two: { cols: ["l_shipdate", "l_quantity"],
      rounds: [["l_shipdate"], ["l_quantity"]],
      labels: ["filter: l_shipdate", "project: l_quantity"] }
  };
  var PRESETS = {
    df: { gap: 256 * KiB, max: 16 * MiB, ucond: 64 * KiB, name: "DataFusion default" },
    os: { gap: 1 * MiB, max: 16 * MiB, ucond: 128 * KiB, name: "object store preset" },
    old: { gap: 1 * MiB, max: 16 * MiB, ucond: 1 * MiB, name: "1 MiB, no guard" },
    nvme: { gap: 128 * KiB, max: 2 * MiB, ucond: 128 * KiB, name: "NVMe" }
  };
  var BW = 100 * MiB;   // simulated S3 bandwidth, bytes per second

  Fig.mount("fig-coalesce", function (ctx) {
    var segs = ctx.root.querySelectorAll(".seg");
    var file = Fig.seg(segs[0], function () { draw(); });
    var preset = Fig.seg(segs[1], function () { draw(); });
    var layout = Fig.seg(segs[2], function () { draw(); });
    var ann = Fig.seg(segs[3], function () { draw(); });
    var slider = ctx.root.querySelector('input[type="range"]'), ttfbOut = ctx.root.querySelector('[data-role="ttfb"]');
    if (slider) slider.addEventListener("input", function () { if (ttfbOut) ttfbOut.textContent = slider.value; readout(null); });
    var state = null;
    Fig.legend(ctx.root, [
      { label: "physical read (one GET)", cls: "is-claim" },
      { label: "served from held bytes, no request", cls: "is-pair" },
      { label: "wanted column chunk", cls: "is-keep" },
      { label: "gap bytes read and discarded", pattern: "hatch" }
    ]);
    ctx.root.addEventListener("fig:select", function (ev) { readout(ev.detail ? ev.detail._read : null); });

    function draw() {
      if (!file.value || !preset.value || !layout.value || !ann.value) return;
      var F = FILES[file.value() || "rg1m"], Q6PQ = F.chunks;
      var cfg = PRESETS[preset.value() || "df"], L = LAYOUTS[layout.value() || "q6"], announce = ann.value() !== "off";
      var ranges = Q6PQ.filter(function (q) { return L.cols.indexOf(q[1]) >= 0; }).map(function (q) { return { rg: q[0], col: q[1], off: q[2], len: q[3] }; });
      var pad = (Q6PQ[Q6PQ.length - 1][2] + Q6PQ[Q6PQ.length - 1][3] - Q6PQ[0][2]) / 40;
      var lo = Q6PQ[0][2] - pad, hi = Q6PQ[Q6PQ.length - 1][2] + Q6PQ[Q6PQ.length - 1][3] + pad;
      var res = schedule(ranges, L.rounds, announce, cfg);
      state = { cfg: cfg, res: res, ranges: ranges, L: L };
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 560, nR = L.rounds.length;
      var padL = narrow ? 28 : 132, padR = 8;
      var x = Fig.scale.linear([lo, hi], [padL, W - padR]);
      var rowH = 22, top = 4, stripY = top + 4 * rowH + 10, stripH = 30;
      var hatch = Fig.pattern(el, "hatch");
      for (var r = 0; r < nR; r++) {
        var y = top + r * rowH;
        el("line", { x1: padL, x2: W - padR, y1: y + rowH - 4, y2: y + rowH - 4, "class": "rule dashed" });
        el("text", { x: 0, y: y + 13, text: narrow ? "R" + (r + 1) : "round " + (r + 1) + " · " + L.labels[r] });
      }
      el("rect", { x: x(lo), y: stripY, width: x(hi) - x(lo), height: stripH, "data-cell": "" });
      ranges.forEach(function (rg) { el("rect", { x: x(rg.off), y: stripY, width: Math.max(1, x(rg.off + rg.len) - x(rg.off) - 0.5), height: stripH, "class": "is-keep" }); });
      var brackets = [];
      res.reads.forEach(function (rd, i) {
        var g = el("g", { "aria-label": "read " + (i + 1) + ": " + Fig.fmt.bytes(rd.end - rd.start) });
        var x0 = x(rd.start), x1 = Math.max(x0 + 2, x(rd.end));
        // hatch the unwanted bytes inside the read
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
      F.rgs.forEach(function (rg) {
        var q = Q6PQ.filter(function (z) { return z[0] === rg; }), s = q[0][2], e = q[3][2] + q[3][3];
        el("text", { x: (x(s) + x(e)) / 2, y: stripY + stripH + 14, "text-anchor": "middle", "class": "mono ink", text: narrow ? "rg " + rg : "row group " + rg });
      });
      var ay = H - 16, ax = el("g", { "class": "axis" });
      el("line", { x1: padL, x2: W - padR, y1: ay, y2: ay }, ax);
      el("text", { x: padL, y: ay + 13, "class": "mono", text: Fig.fmt.bytes(lo).replace(/\s/, " ") + " into the file" }, ax);
      el("text", { x: W - padR, y: ay + 13, "text-anchor": "end", "class": "mono", text: Fig.fmt.bytes(hi - lo) + " shown" }, ax);
      Fig.selectable(ctx.root, brackets);
      readout(null);
    }
    function ttfb() { return slider ? Number(slider.value) : 50; }
    function readout(rd) {
      if (!state) return;
      var res = state.res, cfg = state.cfg;
      if (rd) {
        var u = useful(rd.members);
        Fig.readout(ctx.readout, [
          { label: "Read", value: Fig.fmt.bytes(rd.end - rd.start), claim: true },
          { label: "Wanted bytes", value: Fig.fmt.bytes(u) },
          { label: "Round", value: rd.round + 1 },
          { note: rd.members.length + " chunks: " + rd.members.map(function (m) { return SHORT[m.col] + " " + m.rg; }).join(", ") }
        ]);
        return;
      }
      var bytes = 0, gap = 0, perRound = {};
      res.reads.forEach(function (r) { var b = r.end - r.start; bytes += b; gap += b - useful(r.members); perRound[r.round] = (perRound[r.round] || 0) + b; });
      // Reads of one round run concurrently: a round costs one first byte plus its bytes at 100 MiB/s.
      var ms = 0; Object.keys(perRound).forEach(function (k) { ms += ttfb() + perRound[k] / BW * 1000; });
      var breakEven = ttfb() / 1000 * BW;
      Fig.readout(ctx.readout, [
        { label: "Requests", value: res.reads.length, claim: true },
        { label: "Served from held bytes", value: res.hits.length },
        { label: "Bytes read", value: Fig.fmt.bytes(bytes) },
        { label: "Gap bytes", value: Fig.fmt.bytes(gap) },
        { label: "Rounds × first byte + transfer", value: "≈ " + Fig.fmt.ms(ms) },
        { note: "The estimate runs the rounds one after another and charges every byte; the measured run starts with a few MiB of bandwidth already in the bucket, so it is an upper bound, not a prediction." },
        { note: "At " + ttfb() + " ms a gap below " + Fig.fmt.bytes(breakEven) + " is cheaper to read than a new request; " + cfg.name + " bridges up to " + Fig.fmt.bytes(cfg.gap) + (cfg.ucond < cfg.gap ? ", and gaps over " + Fig.fmt.bytes(cfg.ucond) + " only if the read stays within 2× its wanted bytes." : ", unconditionally.") }
      ]);
    }
    return draw;
  });

  // ======================================================================= F6.2
  Fig.mount("fig-pump", function (ctx) {
    var C = ctx.data.canon;
    var bars = [
      { key: "pump.dedicated_ratio", label: "CPU-saturated queries" },
      { key: "pump.oversub_ratio", label: "with external CPU oversubscription" }
    ];
    ctx.root.addEventListener("fig:select", function (ev) {
      var d = ev.detail;
      if (d && d._bar) { var e = C[d._bar.key]; Fig.readout(ctx.readout, [{ label: d._bar.label, value: e.text, claim: true }, { note: [e.scale, e.storage, e.machine, e.baseline ? "baseline: " + e.baseline : null].filter(Boolean).join("; ") }]); }
      else if (d && d._panel) Fig.readout(ctx.readout, [{ note: d._panel }]);
      else base();
    });
    function base() { Fig.readout(ctx.readout, [{ label: "Dedicated vs shared", value: C["pump.dedicated_ratio"].text, claim: true }, { note: "DataFusion, CPU-saturated queries, local NVMe" }]); }
    function panel(el, g, x0, y0, w, h, dedicated) {
      var small = w < 200;
      el("text", { x: x0, y: y0 + 12, "class": "strong", text: dedicated ? (small ? "Dedicated thread" : "Dedicated I/O thread") : (small ? "Shared runtime" : "Shared runtime (default)") }, g);
      var n = 4, lh = (h - 30 - (dedicated ? 30 : 0)) / n;
      for (var i = 0; i < n; i++) {
        var y = y0 + 22 + i * lh;
        el("rect", { x: x0, y: y, width: w, height: lh - 6, rx: 2, "data-cell": "" }, g);
        el("rect", { x: x0 + 2, y: y + 2, width: w * (dedicated ? 0.9 : 0.62), height: lh - 10, rx: 2, "class": "is-muted" }, g);
        el("text", { x: x0 + 8, y: y + lh / 2 + 1, "class": "ink", text: small ? "operators" : "joins, aggregates" }, g);
        if (!dedicated) {
          el("rect", { x: x0 + w * 0.62 + 6, y: y + 2, width: w * 0.3, height: lh - 10, rx: 2, "class": "is-claim" }, g);
          el("text", { x: x0 + w * 0.62 + 12, y: y + lh / 2 + 1, "data-on": "claim", text: "I/O" }, g);
        }
      }
      if (!dedicated) el("text", { x: x0, y: y0 + h - 2, text: small ? "I/O waits its turn" : "I/O completions wait their turn" }, g);
      else {
        var py = y0 + 22 + n * lh;
        el("rect", { x: x0, y: py, width: w, height: 22, rx: 2, "class": "is-claim" }, g);
        el("text", { x: x0 + 8, y: py + 15, "data-on": "claim", text: small ? "I/O pump" : "pump: take reads, complete them" }, g);
      }
    }
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 640;
      var sel = [];
      var lw = narrow ? W : W * 0.56, ph = narrow ? H * 0.55 : H;
      var pw = (lw - 16) / 2;
      var gA = el("g", { "aria-label": "shared runtime" }), gB = el("g", { "aria-label": "dedicated thread" });
      el("rect", { x: 0, y: 0, width: pw, height: ph, fill: "transparent" }, gA);
      el("rect", { x: pw + 16, y: 0, width: pw, height: ph, fill: "transparent" }, gB);
      panel(el, gA, 0, 0, pw, ph, false);
      panel(el, gB, pw + 16, 0, pw, ph, true);
      gA._panel = "Shared runtime (default): the pump loop is one more task on the Tokio pool that runs joins and aggregates; a completion waits for a free worker thread. For local reads, the polling thread performs them inline.";
      gB._panel = "Dedicated (opt-in): the pump runs current-thread runtimes on its own OS threads, four for local reads and one otherwise, so completions are handled while the pool is saturated.";
      sel.push(gA, gB);
      // measured ratios
      var rx0 = narrow ? 0 : lw + 24, ry0 = narrow ? ph + 14 : 0, rw = W - rx0 - 12, rh = narrow ? H - ph - 14 : H;
      var x = Fig.scale.linear([1, 3.5], [rx0 + 4, rx0 + rw]);
      el("text", { x: rx0, y: ry0 + 12, "class": "strong", text: "Measured speedup, local NVMe" });
      bars.forEach(function (b, i) {
        var v = C[b.key].v, y = ry0 + 34 + i * Math.min(46, (rh - 60) / 2);
        var g = el("g", { "aria-label": b.label + " " + C[b.key].text });
        el("rect", { x: rx0, y: y - 14, width: rw, height: 40, fill: "transparent" }, g);
        el("text", { x: rx0, y: y, text: b.label }, g);
        el("line", { x1: x(v[0]), x2: x(v[1]), y1: y + 14, y2: y + 14, "class": "line is-claim", "stroke-width": 3 }, g);
        el("circle", { cx: x(v[0]), cy: y + 14, r: 4, "class": "is-claim" }, g);
        el("circle", { cx: x(v[1]), cy: y + 14, r: 4, "class": "is-claim" }, g);
        var lx = x(v[1]) + 8, fits = lx + 76 <= rx0 + rw;
        el("text", { x: fits ? lx : x(v[1]), y: fits ? y + 18 : y + 32, "text-anchor": fits ? "start" : "end", "class": "mono ink", text: C[b.key].text }, g);
        g._bar = b;
        sel.push(g);
      });
      var ay = ry0 + rh - 16, ax = el("g", { "class": "axis" });
      el("line", { x1: x(1), x2: x(3.5), y1: ay, y2: ay }, ax);
      [1, 2, 3].forEach(function (t) { el("text", { x: x(t), y: ay + 13, "text-anchor": t === 1 ? "start" : "middle", "class": "mono", text: t + "×" }, ax); });
      Fig.selectable(ctx.root, sel);
      base();
    }
    return draw;
  });
})();
