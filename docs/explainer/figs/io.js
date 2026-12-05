// io.html figures: F4.1 fig-pull-loop, F4.2 fig-coalesce, F4.3 fig-budget, F4.4 fig-pump.
(function () {
  "use strict";
  var MiB = 1024 * 1024;

  function fit(t, maxW) {
    if (!t.getComputedTextLength || maxW <= 0) return t;
    var s = t.textContent;
    if (t.getComputedTextLength() <= maxW) return t;
    while (s.length > 1 && t.getComputedTextLength() > maxW) { s = s.slice(0, -1); t.textContent = s + "…"; }
    return t;
  }

  // ---------------------------------------------------------------- F4.1 fig-pull-loop
  var MSGS = [
    { from: 0, to: 1, label: "step(now_ns)", sym: "Worker::step", what: "Host polls step(now_ns) synchronously; core never calls Instant::now() or touches OS I/O." },
    { from: 1, to: 2, label: "stage reads", sym: "IoSession::submit", what: "Worker submits needed (ObjectId, Range, MemoryPlacement) requests to IoScheduler." },
    { from: 1, to: 0, label: "Blocked(waiter)", sym: "Progress::Blocked", claim: true, what: "Worker returns immediately with a lock-free Waiter token instead of awaiting." },
    { from: 0, to: 2, label: "drive_async + register waker", sym: "SharedIoPump · Waiter::register", what: "Host dispatches coalesced PhysicalReads and attaches the task Waker." },
    { from: 2, to: 2, label: "reads complete", sym: "PhysicalRead -> ReadResult", what: "Storage backend completes pread or S3 range GET; IoScheduler slices buffers and releases flight bytes." },
    { from: 2, to: 0, label: "wake", sym: "Waker::wake", claim: true, what: "Completed DemandEntry wakes the host stream with zero busy-polling." },
    { from: 0, to: 1, label: "step(now_ns)", sym: "Worker::step", what: "Worker resumes at its saved LeasePhase with buffers ready in ReadBatch." },
    { from: 1, to: 0, label: "Batch(array)", sym: "Progress::Batch", what: "Worker emits a Vortex ArrayRef converted at the edge to Arrow or DuckDB vectors." }
  ];
  Fig.mount("fig-pull-loop", function (ctx) {
    var LANES = ["Host stream (engine polls)", "Sans-IO Worker", "IoScheduler + pump"];
    var SHORT = ["Host stream", "Worker", "I/O pump"];
    function show(m) {
      if (!m) {
        Fig.readout(ctx.readout, [
          { label: "Core invariant", value: "step() never blocks", claim: true },
          { note: "Blocked(Waiter) out and Waker::wake back replace async futures inside the execution core." }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: "Message", value: m.label, claim: !!m.claim },
        { label: "Symbol", value: m.sym },
        { note: m.what }
      ]);
    }
    ctx.root.addEventListener("fig:select", function (ev) { show(ev.detail ? ev.detail._d : null); });
    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 520, names = narrow ? SHORT : LANES;
      var xs = [W * (narrow ? 0.13 : 0.14), W * 0.5, W * (narrow ? 0.87 : 0.86)];
      var top = 30, bot = H - 10, step = (bot - top - 8) / MSGS.length;
      xs.forEach(function (x, i) {
        el("text", { x: x, y: 16, "text-anchor": "middle", "class": "strong", text: names[i] });
        el("line", { x1: x, x2: x, y1: top - 6, y2: bot, "class": "rule dashed" });
      });
      var groups = MSGS.map(function (m, i) {
        var y = top + 8 + step * (i + 0.6);
        var g = el("g", { "aria-label": "Step " + (i + 1) + ": " + m.label, role: "img" });
        el("rect", { x: 0, y: y - step * 0.6, width: W, height: step, fill: "transparent", "pointer-events": "all" }, g);
        var cls = "line " + (m.claim ? "is-claim" : "is-keep"), sw = m.claim ? 2 : 1.25;
        var x1 = xs[m.from], x2 = xs[m.to];
        if (m.from === m.to) {
          el("path", { d: "M" + x1 + "," + (y - 6) + "h-22v12h18", "class": cls, "stroke-width": sw }, g);
          el("path", { d: "M" + (x1 - 4) + "," + (y + 2) + "l5,4l-5,4z", "class": m.claim ? "is-claim" : "is-keep" }, g);
          el("text", { x: x1 - 28, y: y + 4, "text-anchor": "end", "class": "ink", text: m.label }, g);
        } else {
          var dir = x2 > x1 ? 1 : -1;
          el("line", { x1: x1, x2: x2 - dir * 6, y1: y, y2: y, "class": cls, "stroke-width": sw }, g);
          el("path", { d: "M" + (x2 - dir * 7) + "," + (y - 4) + "L" + x2 + "," + y + "L" + (x2 - dir * 7) + "," + (y + 4) + "z", "class": m.claim ? "is-claim" : "is-keep" }, g);
          fit(el("text", { x: (x1 + x2) / 2, y: y - 5, "text-anchor": "middle", "class": m.claim ? "strong" : "ink", text: m.label }, g), Math.abs(x2 - x1) - 10);
        }
        el("text", { x: 4, y: y + 4, "class": "mono", text: String(i + 1) }, g);
        g._d = m;
        return g;
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    };
  });

  // ---------------------------------------------------------------- live coalescing rule
  // Port of Demand::form_coalesced_range (crates/scandal/src/io/scheduler.rs). `wanted` is the
  // object's wanted list sorted by (offset, len); it includes the seed and any Announce-only ranges.
  // One pass right from the seed: stop at the first range starting more than `gap` past the current
  // end; skip, without stopping, a range that would make the read longer than `max`. Then one pass
  // left: stop at the first range ending more than `gap` before the current start; skip oversized
  // ones the same way. Neither pass revisits the other side. A seed of at least `max` is read alone.
  // Alignment is taken as 1 byte. Absorbed members leave `wanted`.
  // Returns {start, end, members: [ids]}.
  function formCoalescedRange(wanted, seed, cfg) {
    var start = seed.off, end = seed.off + seed.len, members = [seed.id];
    if (cfg && seed.len < cfg.max) {
      var pos = 0;
      while (pos < wanted.length && (wanted[pos].off < seed.off || (wanted[pos].off === seed.off && wanted[pos].len < 0))) pos++;
      for (var i = pos; i < wanted.length; i++) {
        var c = wanted[i];
        if (c.id === seed.id) continue;
        if (c.off > end + cfg.gap) break;
        var ce = Math.max(end, c.off + c.len);
        if (ce - start <= cfg.max) { end = ce; members.push(c.id); }
      }
      for (var j = pos - 1; j >= 0; j--) {
        var l = wanted[j], right = l.off + l.len;
        if (right + cfg.gap < start) break;
        var ns = Math.min(start, l.off), ne = Math.max(end, right);
        if (ne - ns <= cfg.max) { start = ns; end = ne; members.push(l.id); }
      }
    }
    for (var k = wanted.length - 1; k >= 0; k--) if (members.indexOf(wanted[k].id) >= 0) wanted.splice(k, 1);
    return { start: start, end: end, members: members };
  }
  // The scheduler's view of one object across lease I/O rounds. rounds: [[ids demanded]];
  // announced: ids registered Announce-only before the scan. Demand seeds are taken FIFO; a range
  // already read (and retained by the announce scope) is a hit with no I/O.
  function schedule(ranges, rounds, announced, cfg) {
    var byId = {}; ranges.forEach(function (r) { byId[r.id] = r; });
    var wanted = [], done = {}, reads = [], hits = 0, held_hits = [];
    function want(id) { if (!wanted.some(function (w) { return w.id === id; })) { wanted.push(byId[id]); wanted.sort(function (a, b) { return a.off - b.off || a.len - b.len; }); } }
    announced.forEach(want);
    var held = {}; announced.forEach(function (id) { held[id] = true; });
    rounds.forEach(function (ids, ri) {
      var seeds = [], now = {};
      // A range read earlier is a hit only while a scope retains it (the announce scope holds its
      // ranges until the scan ends); otherwise its entry left the scheduler and the bytes are read again.
      ids.forEach(function (id) { if (done[id] && held[id]) { hits++; held_hits.push({ id: id, round: ri }); } else { want(id); seeds.push(id); } });
      seeds.forEach(function (id) {
        if (now[id]) return;                        // absorbed by an earlier seed this round: stale
        var rd = formCoalescedRange(wanted, byId[id], cfg);
        rd.members.forEach(function (m) { done[m] = true; now[m] = true; });
        rd.round = ri;
        reads.push(rd);
      });
    });
    return { reads: reads, hits: hits, heldHits: held_hits };
  }
  // Discriminating check (logged once): the live rule must not absorb [20.5, 21) here, a fixpoint
  // coalescer would.
  (function selfTest() {
    var w = [{ id: "L", off: 5, len: 15 }, { id: "S", off: 10, len: 1 }, { id: "R", off: 20.5, len: 0.5 }];
    var rd = formCoalescedRange(w, w[1], { gap: 1, max: 100 });
    if (rd.members.sort().join() !== "L,S" || rd.start !== 5 || rd.end !== 20) console.warn("[fig-coalesce] coalesce port self-test failed", rd);
  })();

  // ======================================================================= F6.1
  // One lineitem region on one object: fifteen column chunks in file order (the benchmark schema: lineitem without l_comment) (sizes illustrative).
  var COLS = [
    ["l_orderkey", 1.6], ["l_partkey", 2.0], ["l_suppkey", 1.5], ["l_linenumber", 0.2],
    ["l_quantity", 0.6], ["l_extendedprice", 2.6], ["l_discount", 0.3], ["l_tax", 0.3],
    ["l_returnflag", 0.05], ["l_linestatus", 0.05], ["l_shipdate", 0.8], ["l_commitdate", 0.8],
    ["l_receiptdate", 0.8], ["l_shipinstruct", 0.4], ["l_shipmode", 0.3]
  ];
  var SHORT = { l_quantity: "qty", l_extendedprice: "price", l_discount: "disc", l_shipdate: "ship" };
  var ROUNDS = [["l_shipdate"], ["l_discount"], ["l_quantity"], ["l_extendedprice", "l_discount"]];
  var ROUND_LABEL = ["filter: l_shipdate", "filter: l_discount", "filter: l_quantity", "project"];
  var PRESETS = {
    object_store: { gap: 1 * MiB, max: 16 * MiB, name: "object store", live: true },
    nvme: { gap: 128 * 1024, max: 2 * MiB, name: "NVMe", live: true },
    point_probe: { gap: 32 * 1024, max: 2 * MiB, name: "point probe", live: false },
    in_memory: { gap: 0, max: 64 * 1024, name: "in memory", live: false }
  };

  Fig.mount("fig-coalesce", function (ctx) {
    var ranges = [], off = 0;
    COLS.forEach(function (c) { var len = Math.round(c[1] * MiB); ranges.push({ id: c[0], off: off, len: len }); off += len; });
    var total = off;
    var wantedIds = Object.keys(SHORT);
    var segs = ctx.root.querySelectorAll(".seg");
    var preset = Fig.seg(segs[0], function () { draw(); });
    var ann = Fig.seg(segs[1], function () { draw(); });
    var state = null;
    Fig.legend(ctx.root, [
      { label: "physical read", cls: "is-claim" },
      { label: "served from held bytes, no request", cls: "is-pair" },
      { label: "wanted column chunk", cls: "is-keep" },
      { label: "gap bytes read and discarded", pattern: "hatch" },
      { label: "not wanted", cls: "is-track" }
    ]);
    ctx.root.addEventListener("fig:select", function (ev) { readout(ev.detail ? ev.detail._read : null); });

    function draw() {
      if (!preset.value || !ann.value) return;
      var cfg = PRESETS[preset.value() || "object_store"], announce = ann.value() !== "off";
      var res = schedule(ranges, ROUNDS, announce ? wantedIds : [], cfg);
      state = { cfg: cfg, res: res, announce: announce };
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 560;
      var padL = narrow ? 4 : 132, padR = 8;
      var x = Fig.scale.linear([0, total], [padL, W - padR]);
      var rowH = 24, top = 6, stripY = top + 4 * rowH + 10, stripH = 32;
      var hatch = Fig.pattern(el, "hatch");
      // round rows
      for (var r = 0; r < 4; r++) {
        var y = top + r * rowH;
        el("line", { x1: padL, x2: W - padR, y1: y + rowH - 4, y2: y + rowH - 4, "class": "rule dashed" });
        el("text", { x: narrow ? padL : 0, y: y + 14, text: (narrow ? "" : "round " + (r + 1) + " · ") + (narrow ? "round " + (r + 1) : ROUND_LABEL[r]) });
      }
      // strip
      ranges.forEach(function (rg) {
        var w = SHORT[rg.id] !== undefined;
        el("rect", { x: x(rg.off), y: stripY, width: Math.max(0.5, x(rg.off + rg.len) - x(rg.off) - 1), height: stripH, "class": w ? "is-keep" : null, "data-cell": w ? null : "" });
      });
      // gap hatch + brackets
      var brackets = [];
      res.reads.forEach(function (rd, i) {
        var g = el("g", { "aria-label": "read " + (i + 1) + ": " + Fig.fmt.bytes(rd.end - rd.start) });
        var x0 = x(rd.start), x1 = Math.max(x0 + 2, x(rd.end));
        ranges.forEach(function (rg) {
          if (SHORT[rg.id] !== undefined) return;
          var s = Math.max(rd.start, rg.off), e = Math.min(rd.end, rg.off + rg.len);
          if (e > s) el("rect", { x: x(s), y: stripY, width: Math.max(1, x(e) - x(s)), height: stripH, fill: hatch }, g);
        });
        var by = top + rd.round * rowH + 4;
        el("rect", { x: x0, y: by, width: x1 - x0, height: rowH - 10, rx: 2, "class": "is-claim" }, g);
        el("line", { x1: x0, x2: x0, y1: by + rowH - 10, y2: stripY, "class": "line is-claim" }, g);
        el("line", { x1: x1, x2: x1, y1: by + rowH - 10, y2: stripY, "class": "line is-claim" }, g);
        g._read = rd;
        brackets.push(g);
      });
      // held hits: a later round's range served from bytes the announce scope retained
      res.heldHits.forEach(function (h) {
        var rg = ranges.filter(function (q) { return q.id === h.id; })[0];
        el("rect", { x: x(rg.off), y: top + h.round * rowH + 4, width: Math.max(2, x(rg.off + rg.len) - x(rg.off)), height: rowH - 10, rx: 2, "class": "is-pair" });
      });
      // labels of wanted chunks, staggered so neighbours do not collide
      var li = 0;
      ranges.forEach(function (rg) {
        if (SHORT[rg.id] === undefined) return;
        el("text", { x: (x(rg.off) + x(rg.off + rg.len)) / 2, y: stripY + stripH + 14 + (li++ % 2) * 13, "text-anchor": "middle", "class": "mono ink", text: SHORT[rg.id] });
      });
      el("text", { x: narrow ? padL : 0, y: stripY + stripH / 2 + 4, text: narrow ? "" : "file bytes" });
      var ax = el("g", { "class": "axis" }), ay = H - 18;
      el("line", { x1: padL, x2: W - padR, y1: ay, y2: ay }, ax);
      [0, 5, 10, 15].forEach(function (m) { if (m * MiB <= total) el("text", { x: x(m * MiB), y: ay + 14, "text-anchor": m ? "middle" : "start", "class": "mono", text: m + " MiB" }, ax); });
      Fig.selectable(ctx.root, brackets);
      readout(null);
    }
    function readout(rd) {
      if (!state) return;
      var res = state.res, bytes = 0, gap = 0;
      res.reads.forEach(function (r) {
        bytes += r.end - r.start;
        var cov = r.members.reduce(function (s, id) { var c = ranges.filter(function (q) { return q.id === id; })[0]; return s + c.len; }, 0);
        gap += (r.end - r.start) - cov;
      });
      if (rd) {
        Fig.readout(ctx.readout, [
          { label: "Read", value: Fig.fmt.bytes(rd.end - rd.start), claim: true },
          { label: "Round", value: rd.round + 1 },
          { note: "members: " + rd.members.join(", ") }
        ]);
        return;
      }
      var roundsWithIo = {}; res.reads.forEach(function (r) { roundsWithIo[r.round] = Math.max(roundsWithIo[r.round] || 0, r.end - r.start); });
      var ms = 0; Object.keys(roundsWithIo).forEach(function (k) { ms += 50 + roundsWithIo[k] / MiB * 10; });
      Fig.readout(ctx.readout, [
        { label: "Requests", value: res.reads.length, claim: true },
        { label: "Served from held bytes", value: res.hits },
        { label: "Bytes read", value: Fig.fmt.bytes(bytes) },
        { label: "Gap bytes", value: Fig.fmt.bytes(gap) },
        { label: "On simulated S3", value: state.cfg === PRESETS.object_store ? "≈ " + Fig.fmt.ms(ms) : "n/a" },
        { note: state.cfg.live ? "" : "This preset is not used by any live scan." }
      ]);
    }
    return draw;
  });

  // ======================================================================= F6.2
  // The live byte gate in take_reads: a non-Pioneer seed is admitted when nothing is in flight or when
  // in_flight_bytes + seed_len <= limit; the in-flight counter then grows by the coalesced length.
  Fig.mount("fig-budget", function (ctx) {
    var LIMIT = 64, SEED = 2, READ = 14;   // MiB, illustrative seed and coalesced sizes
    var reads = [], inflight = 0, i = 0;
    while (i < 8) {
      var ok = inflight === 0 || inflight + SEED <= LIMIT;
      reads.push({ i: i, before: inflight, ok: ok });
      if (!ok) break;
      inflight += READ; i++;
    }
    ctx.root.addEventListener("fig:select", function (ev) { readout(ev.detail ? ev.detail._r : null); });
    Fig.legend(ctx.root, [
      { label: "seed: the bytes the gate checks", cls: "is-claim" },
      { label: "added by coalescing, not checked", cls: "is-pair" },
      { label: "seed sent back to the queue", cls: "is-track" }
    ]);
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var padL = 8, padR = 12, x = Fig.scale.linear([0, 84], [padL, W - padR]);
      var laneY = 58, laneH = 40, narrow = W < 480;
      el("text", { x: padL, y: 18, "class": "ink", text: "bytes in flight on one scheduler" });
      var groups = [];
      reads.forEach(function (r) {
        var g = el("g", { "aria-label": "read " + (r.i + 1) + (r.ok ? " admitted" : " requeued") });
        var x0 = x(r.before);
        if (r.ok) {
          el("rect", { x: x0 + 1, y: laneY, width: x(r.before + SEED) - x0 - 1, height: laneH, rx: 2, "class": "is-claim" }, g);
          el("rect", { x: x(r.before + SEED), y: laneY, width: x(r.before + READ) - x(r.before + SEED) - 1, height: laneH, rx: 2, "class": "is-pair" }, g);
          el("text", { x: (x0 + x(r.before + READ)) / 2, y: laneY + laneH + 16, "text-anchor": "middle", "class": "mono", text: (narrow ? "" : "read ") + (r.i + 1) }, g);
        } else {
          el("rect", { x: x0 + 1, y: laneY, width: x(r.before + SEED) - x0 - 1, height: laneH, rx: 2, "class": "is-track dashed stroke-ink" }, g);
          el("text", { x: narrow ? W - padR : x0 + 4, y: laneY + laneH + (narrow ? 32 : 16), "text-anchor": narrow ? "end" : "start", "class": "mono", text: narrow ? "seed 6 requeued" : "requeued" }, g);
        }
        g._r = r;
        groups.push(g);
      });
      var lx = x(LIMIT);
      el("line", { x1: lx, x2: lx, y1: laneY - 14, y2: laneY + laneH + 4, "class": "line is-claim", "stroke-width": 2 });
      el("text", { x: lx, y: laneY - 18, "text-anchor": "middle", "class": "mono ink", text: "limit " + LIMIT + " MiB" });
      var ax = el("g", { "class": "axis" }), ay = H - 22;
      el("line", { x1: padL, x2: W - padR, y1: ay, y2: ay }, ax);
      [0, 16, 32, 48, 64, 80].forEach(function (m) { el("text", { x: x(m), y: ay + 15, "text-anchor": m ? "middle" : "start", "class": "mono", text: m + (m === 80 ? " MiB" : "") }, ax); });
      Fig.selectable(ctx.root, groups);
      readout(null);
    }
    function readout(r) {
      if (!r) {
        Fig.readout(ctx.readout, [
          { label: "Limit", value: LIMIT + " MiB" },
          { label: "Peak in flight", value: inflight + " MiB", claim: true },
          { label: "Overshoot bound", value: "one read" }
        ]);
        return;
      }
      Fig.readout(ctx.readout, r.ok ? [
        { label: "Read " + (r.i + 1), value: "admitted", claim: true },
        { label: "Checked", value: r.before + " + " + SEED + " MiB" },
        { label: "Added", value: READ + " MiB" }
      ] : [
        { label: "Seed", value: "requeued", claim: true },
        { label: "Checked", value: r.before + " + " + SEED + " MiB > " + LIMIT }
      ]);
    }
    return draw;
  });

  // ======================================================================= F6.3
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
      gA._panel = "Shared runtime: the pump loop is one more task on the Tokio pool that runs joins and aggregates; a completion waits for a free worker thread.";
      gB._panel = "Dedicated thread: the pump runs its own current-thread runtime on its own OS thread, so completions are handled while the pool is saturated.";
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
