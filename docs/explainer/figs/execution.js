// execution.html figures: F5.1 fig-morsel-sim, F5.2 fig-lease-phases, F5.3 fig-nested-read.
// Each figure's model follows the live code at a814d0b (see the comments on each simulator);
// rendering uses Fig helpers and styles.css classes only.
(function () {
  "use strict";

  // Shared: a labelled cell (rect + centred text). state: "idle" | "fetched" | "used" | "focus" | "absent".
  // "idle" and "absent" are styled by the page <style> through [data-cell]; the others use is-* classes.
  var CELL_CLASS = { fetched: "is-muted", used: "is-pair", focus: "is-claim" };
  function cell(el, g, x, y, w, h, text, state) {
    var r = el("rect", { x: x, y: y, width: Math.max(1, w), height: h, rx: 2, "data-cell": state === "absent" ? "absent" : CELL_CLASS[state] ? null : "", "class": CELL_CLASS[state] || null }, g);
    if (text != null && w >= 14) el("text", { x: x + w / 2, y: y + h / 2 + 4, "text-anchor": "middle", "class": "mono ink", "data-on": state === "focus" ? "claim" : null, text: String(text) }, g);
    return r;
  }

  // ======================================================================= F5.1
  // Port of the live claiming rules (crates/scandal/src/scan/frontier.rs, worker.rs step_inner):
  //  1. a worker pops the shared deque first (Leases at the front, LIFO; Scouts at the back, FIFO);
  //  2. otherwise it claims the next child index from its own run (Cursor::claim_next) and expands it;
  //     the resulting Lease goes to the FRONT of the shared deque, where any worker may pop it;
  //  3. otherwise it calls steal_run: the first run with work left is taken whole if unowned, else
  //     bisected in one CAS (victim keeps [claimed, mid), thief gets [mid, end)), else shared.
  // One root Scout (a multi-child Concat) becomes one run. Durations are schematic ticks.
  var N_CHILD = 24, N_WORK = 4, SLOW = 3, PER = N_CHILD / N_WORK;
  function moved(child, w) { return child < PER && w !== 0; }  // worker 0's static share, run elsewhere
  function childCosts() {
    var rnd = Fig.rng(20261204), out = [];
    for (var i = 0; i < N_CHILD; i++) {
      // Skewed per-lease cost: some leases end after one conjunct (all rows false), some decode a lot.
      var base = rnd.pick([1, 1, 2, 2, 3, 3, 4, 6]);
      out.push(i < 8 ? base + 2 : base);
    }
    return out;
  }
  function simFrontier(costs) {
    var segs = [], kids = costs.map(function () { return { claimT: null, doneT: null, stolen: false, w: null }; });
    var deque = [{ type: "scout" }], runs = [], splits = 0;
    var ws = [];
    for (var w = 0; w < N_WORK; w++) ws.push({ id: w, until: 0, pending: null, run: null });
    function slow(w) { return w === 0 ? SLOW : 1; }
    function steal() {
      for (var i = 0; i < runs.length; i++) {
        var r = runs[i], rem = r.end - r.claimed;
        if (rem <= 0) continue;
        if (!r.owned) { r.owned = true; return { run: r, split: false }; }
        if (rem >= 2) {
          var mid = r.claimed + Math.floor(rem / 2);
          var nr = { claimed: mid, end: r.end, owned: true, split: true };
          r.end = mid; runs.push(nr); splits++;
          return { run: nr, split: true };
        }
        return { run: r, split: false };
      }
      return null;
    }
    function busy() { return ws.some(function (x) { return x.pending; }); }
    for (var t = 0; t < 2000; t++) {
      for (var k = 0; k < N_WORK; k++) {
        var wk = ws[k];
        if (wk.until > t) continue;
        if (wk.pending) { wk.pending(); wk.pending = null; }
        var d = slow(k);
        if (deque.length) {
          var item = deque.shift();
          if (item.type === "scout") {
            segs.push({ w: k, t0: t, t1: t + d, kind: "expand" });
            wk.pending = function () { runs.push({ claimed: 0, end: N_CHILD, owned: false, split: false }); };
          } else {
            var c = kids[item.child], dur = costs[item.child] * d;
            segs.push({ w: k, t0: t, t1: t + dur, kind: "lease", child: item.child, stolen: c.stolen });
            c.doneT = t + dur; c.w = k;
            d = dur;
          }
        } else if (wk.run && wk.run.claimed < wk.run.end) {
          var idx = wk.run.claimed++;
          kids[idx].claimT = t; kids[idx].stolen = wk.run.split;
          segs.push({ w: k, t0: t, t1: t + d, kind: "claim", child: idx });
          wk.pending = (function (i) { return function () { deque.unshift({ type: "lease", child: i }); }; })(idx);
        } else {
          wk.run = null;
          var s = steal();
          if (!s) continue;
          wk.run = s.run;
          segs.push({ w: k, t0: t, t1: t + d, kind: s.split ? "split" : "take" });
        }
        wk.until = t + d;
      }
      var done = kids.every(function (c) { return c.doneT != null; });
      if (done && !busy() && !deque.length) break;
    }
    var wall = segs.reduce(function (m, s) { return Math.max(m, s.t1); }, 0);
    return { segs: segs, kids: kids, wall: wall, splits: splits };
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
        segs.push({ w: w, t0: t, t1: t + dur, kind: "lease", child: i, stolen: false });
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
      { label: "lease", cls: "is-keep" },
      { label: "claim a child, take or split a run", cls: "is-muted" }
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

      // Child strip: the run's cursor indices.
      var cw = (W - padL - padR) / N_CHILD;
      if (narrow) el("text", { x: 0, y: 12, text: "Concat children (cursor indices 0–23)" });
      else el("text", { x: 0, y: stripY + 12, text: "children" });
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
          var t1 = Math.min(s.t1, now), full = s.kind === "lease";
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
        { label: m === "frontier" ? "Shared frontier" : "Static partitions", value: R.wall + " steps", claim: m === "frontier" },
        { label: m === "frontier" ? "Static partitions" : "Shared frontier", value: other.wall + " steps" },
        { label: "One-CAS splits", value: R.splits }
      ];
      if (w != null) {
        var n = R.segs.filter(function (s) { return s.w === w && s.kind === "lease"; }).length;
        items.push({ label: "Worker " + w + " leases", value: n });
      }
      Fig.readout(ctx.readout, items);
    }
    return draw;
  });

  // ======================================================================= F5.2
  // One Lease of Q6 through the live phases (worker.rs advance_filter_step, advance_dynamic_filter_step,
  // decode_lease). Row counts are the derived Q6 values from data.js, summed over the kept zones.
  Fig.mount("fig-lease-phases", function (ctx) {
    var C = ctx.data.canon;
    var kept = C["q6.rows_kept"].v, afterDate = C["q6.rows_date"].v;
    var afterDisc = Math.round(afterDate * 3 / 11), out = C["q6.rows_out"].v;
    var STEPS = [
      { phase: "Start", what: "Lease over the kept zones", read: "no read yet; satisfied mask is empty", rows: kept, decoded: 0 },
      { phase: "Filter", what: "l_shipdate ≥ 8766 and < 9131", read: "I/O round 1: l_shipdate for " + Fig.fmt.int(kept) + " rows", rows: afterDate, decoded: kept },
      { phase: "Filter", what: "l_discount between 0.05 and 0.07", read: "I/O round 2: l_discount for survivors only", rows: afterDisc, decoded: afterDate },
      { phase: "Filter", what: "l_quantity < 24", read: "I/O round 3: l_quantity for survivors only", rows: out, decoded: afterDisc },
      { phase: "DynamicFilter", what: "no runtime filter: Q6 has no join", read: "skipped", rows: out, decoded: 0 },
      { phase: "Project", what: "l_extendedprice, l_discount", read: "I/O round 4: both columns, survivors only", rows: out, decoded: 2 * out }
    ];
    var baseline = 4 * kept;
    var cur = STEPS.length - 1;
    Fig.stepper(ctx.root, { steps: STEPS.length, initial: "last", onStep: function (i) { cur = i; draw(); } });
    Fig.legend(ctx.root, [
      { label: "current step", cls: "is-claim" },
      { label: "earlier steps", cls: "is-pair" },
      { label: "later steps", cls: "is-muted" }
    ]);
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 600;
      var rowH = (H - 8) / STEPS.length;
      var textW = narrow ? 0 : Math.min(360, W * 0.48);
      var bx0 = narrow ? 0 : textW + 12, bx1 = W - 70;
      var x = Fig.scale.linear([0, kept], [bx0, bx1]);
      var groups = [];
      STEPS.forEach(function (s, i) {
        var y = 4 + i * rowH;
        var g = el("g", { "aria-label": s.phase + ": " + s.what });
        el("rect", { x: 0, y: y, width: W, height: rowH, fill: "transparent" }, g);
        var cls = i === cur ? "is-claim" : i < cur ? "is-pair" : "is-muted";
        el("text", { x: 0, y: y + 14, "class": i === cur ? "strong" : "ink", text: s.phase + " · " + s.what }, g);
        el("text", { x: 0, y: y + 28, text: s.read }, g);
        var barY = narrow ? y + 34 : y + 8, barH = narrow ? Math.max(6, rowH - 40) : rowH - 18;
        el("rect", { x: bx0, y: barY, width: bx1 - bx0, height: barH, "data-cell": "" }, g);
        el("rect", { x: bx0, y: barY, width: Math.max(1, x(s.rows) - bx0), height: barH, rx: 2, "class": cls }, g);
        el("text", { x: Math.min(x(s.rows) + 6, bx1 + 4), y: barY + barH / 2 + 4, "class": "mono ink", text: Fig.fmt.int(s.rows) }, g);
        g._i = i;
        groups.push(g);
      });
      Fig.selectable(ctx.root, groups);
      readout(cur);
    }
    ctx.root.addEventListener("fig:select", function (ev) { readout(ev.detail && ev.detail._i != null ? ev.detail._i : cur); });
    function readout(i) {
      var dec = 0, rounds = 0;
      for (var k = 0; k <= i; k++) { dec += STEPS[k].decoded; if (/I\/O round/.test(STEPS[k].read)) rounds++; }
      Fig.readout(ctx.readout, [
        { label: "Rows alive", value: Fig.fmt.int(STEPS[i].rows), claim: true },
        { label: "Values decoded", value: Fig.fmt.int(dec) },
        { label: "Decode everything", value: Fig.fmt.int(baseline) },
        { label: "I/O rounds", value: rounds }
      ]);
    }
    return draw;
  });

  // ======================================================================= F5.3
  // List<List<Int64>>, four parent rows, a filter keeps {0, 2}.
  // Vortex: the live path is VortexListLeaf (scandal-vortex list_pack.rs): reads() requests offsets for
  //   the bounding row range plus every element chunk in one round; decode() slices elements by the
  //   first and last offset, rebases, builds the list over the bounding range and applies the row mask.
  // Parquet: ShreddedPack (scandal-parquet shredded_pack): the OffsetIndex maps parent rows to pages,
  //   only those pages are read, rep/def levels are walked once, then values are gathered bottom-up.
  Fig.mount("fig-nested-read", function (ctx) {
    var PARENT = ["[[10,20],[]]", "null", "[[30],[40,50,60]]", "[[70]]"];
    var OUT = "[[10,20],[]]  ·  [[30],[40,50,60]]";
    var V = {
      rows: [
        { label: "outer offsets", cells: [0, 2, 2, 4, 5] },
        { label: "outer validity", cells: [1, 0, 1, 1] },
        { label: "inner offsets", cells: [0, 2, 2, 3, 6, 7] },
        { label: "leaf values", cells: [10, 20, 30, 40, 50, 60, 70] }
      ],
      // per step: {fetched: {row: [idx]}, used: {...}, focus: {...}}
      steps: [
        { fetched: { 0: [0, 1, 2, 3], 1: [0, 1, 2], 2: [0, 1, 2, 3, 4, 5], 3: [0, 1, 2, 3, 4, 5, 6] }, focus: { 0: [0, 1, 2, 3], 1: [0, 1, 2], 2: [0, 1, 2, 3, 4, 5], 3: [0, 1, 2, 3, 4, 5, 6] },
          note: "Rows {0, 2} have bounding range [0, 3). One I/O round fetches outer offsets 0–3, validity 0–2 and every element chunk: the requests are fixed before any offset is decoded." },
        { focus: { 0: [0, 1, 2, 3] }, used: {},
          note: "Decode outer offsets 0–3: the first and last entries, 0 and 4, give the inner-list range [0, 4)." },
        { focus: { 2: [0, 1, 2, 3, 4] }, used: { 0: [0, 1, 2, 3] },
          note: "The inner list is a leaf of the same kind: it decodes its offsets 0–4, and 0 and 6 give the value range [0, 6)." },
        { focus: { 3: [0, 1, 2, 3, 4, 5], 1: [0, 1, 2] }, used: { 0: [0, 1, 2, 3], 2: [0, 1, 2, 3, 4] }, out: true,
          note: "Decode values 0–5, rebase the offsets, build the list over rows 0–2, then apply the row mask, which drops row 1. Value 70 was fetched and never decoded." }
      ]
    };
    var P = {
      rows: [
        { label: "pages", cells: ["page 0 · rows 0–2", "page 1 · row 3"], wide: true },
        { label: "rep levels", cells: [0, 2, 1, 0, 0, 1, 2, 2, 0] },
        { label: "def levels", cells: [5, 5, 3, 0, 5, 5, 5, 5, 5] },
        { label: "values", cells: [10, 20, "–", "–", 30, 40, 50, 60, 70] }
      ],
      steps: [
        { fetched: { 0: [0], 1: [0, 1, 2, 3, 4, 5, 6, 7], 2: [0, 1, 2, 3, 4, 5, 6, 7], 3: [0, 1, 2, 3, 4, 5, 6, 7] }, focus: { 0: [0] }, absent: { 0: [1], 1: [8], 2: [8], 3: [8] },
          note: "The OffsetIndex records each page's first parent row. Rows {0, 2} need page 0 only; page 1 is never requested. Levels and values share the page." },
        { focus: { 1: [0, 1, 2, 3, 4, 5, 6, 7], 2: [0, 1, 2, 3, 4, 5, 6, 7] }, used: {},
          note: "Walk the levels once: rep 0 starts a parent row, rep 1 a new inner list, rep 2 the next value; def 0 is a null row, def 3 an empty inner list, def 5 a present value." },
        { focus: { 3: [0, 1, 4, 5, 6, 7] }, used: { 1: [0, 1, 2, 3, 4, 5, 6, 7], 2: [0, 1, 2, 3, 4, 5, 6, 7] },
          note: "Build the offsets and validity shell for rows 0 and 2 and gather only their present values. A struct with several fields shares this shell through the column cache." },
        { focus: {}, used: { 1: [0, 1, 2, 4, 5, 6, 7], 2: [0, 1, 2, 4, 5, 6, 7], 3: [0, 1, 4, 5, 6, 7] }, out: true,
          note: "Assemble bottom-up: values, inner lists, outer lists. Row 1's null entry and page 1 cost nothing." }
      ]
    };
    var cur = 3;
    var mode = Fig.seg(ctx.controls, function () { draw(); });
    Fig.stepper(ctx.root, { steps: 4, initial: "last", onStep: function (i) { cur = i; draw(); } });
    Fig.legend(ctx.root, [
      { label: "this step", cls: "is-claim" },
      { label: "decoded earlier", cls: "is-pair" },
      { label: "fetched", cls: "is-muted" },
      { label: "not fetched", cls: "is-track" }
    ]);
    function has(map, r, i) { return !!(map && map[r] && map[r].indexOf(i) >= 0); }
    function draw() {
      if (!mode.value) return;
      var M = mode.value() === "parquet" ? P : V;
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 560;
      var labW = narrow ? 0 : 112, maxCells = 9;
      var cwid = Math.min(56, (W - labW - 4) / maxCells), ch = 24;
      var rowGap = narrow ? 46 : 38;
      var fetched = M.steps[0].fetched, absent = M.steps[0].absent || {};
      var st = M.steps[cur];
      var y = 6;
      // parent rows
      if (narrow) { el("text", { x: 0, y: y + 10, text: "parent rows (filter keeps 0 and 2)" }); y += 14; }
      else el("text", { x: 0, y: y + 16, text: "parent rows" });
      var pw = (W - labW - 4) / 4;
      PARENT.forEach(function (p, i) {
        var keep = i === 0 || i === 2;
        cell(el, el.svg, labW + i * pw, y, pw - 4, ch, (pw > 170 ? i + ": " : "") + p, keep ? (st.out ? "focus" : "used") : "idle");
      });
      y += rowGap;
      M.rows.forEach(function (row, r) {
        if (narrow) { el("text", { x: 0, y: y + 10, text: row.label }); y += 14; }
        else el("text", { x: 0, y: y + 16, text: row.label });
        var w = row.wide ? (W - labW - 4) / 2 : cwid;
        row.cells.forEach(function (v, i) {
          var s = has(absent, r, i) ? "absent" : has(st.focus, r, i) ? "focus" : has(st.used, r, i) ? "used" : (cur >= 0 && has(fetched, r, i)) ? "fetched" : "absent";
          cell(el, el.svg, labW + i * w, y, w - 3, ch, v, s);
        });
        y += rowGap;
      });
      if (narrow) { el("text", { x: 0, y: y + 10, text: "output" }); y += 14; }
      else el("text", { x: 0, y: y + 16, text: "output" });
      el("text", { x: labW, y: y + 16, "class": st.out ? "mono strong" : "mono", text: st.out ? OUT : "…" });
      var fetchedN = 0;
      Object.keys(fetched).forEach(function (k) { fetchedN += fetched[k].length; });
      Fig.readout(ctx.readout, [
        { label: "Step", value: (cur + 1) + " of 4", claim: true },
        { label: "I/O rounds", value: 1 },
        { label: "Entries fetched", value: fetchedN },
        { note: st.note }
      ]);
    }
    return draw;
  });
})();
