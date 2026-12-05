// plan.html figures: F4.1 fig-zone-strip, F4.2 fig-expand-pipeline, F4.3 fig-runtime-filter,
// F4.4 fig-agg-ladder. All four describe the path that runs at a814d0b; what is design is hatched.
(function () {
  "use strict";

  // Shorten an SVG <text> to maxW pixels with an ellipsis. No-op where text cannot be measured.
  function fit(t, maxW) {
    if (!t.getComputedTextLength || maxW <= 0) return t;
    var s = t.textContent;
    if (t.getComputedTextLength() <= maxW) return t;
    while (s.length > 1 && t.getComputedTextLength() > maxW) { s = s.slice(0, -1); t.textContent = s + "…"; }
    return t;
  }
  function onSelect(root, fn) { root.addEventListener("fig:select", function (ev) { fn(ev.detail ? ev.detail._d : null); }); }
  function num(c) { return Number(String(c.text).replace(/,/g, "")); }
  var DAY = 86400000;
  function iso(d) { return new Date(d * DAY).toISOString().slice(0, 10); }

  // ------------------------------------------------------------------ F4.1 fig-zone-strip
  // Fig.q6Zones gives each zone's l_shipdate range from the generator formula. The slider moves a
  // one-year window; the default is Q6's own (1994). "contained" zones are kept and still evaluated.
  Fig.mount("fig-zone-strip", function (ctx) {
    var C = ctx.data.canon;
    var range = ctx.controls.querySelector('input[type="range"]');
    var win = ctx.controls.querySelector("[data-role=win]");
    var reset = ctx.controls.querySelector("button.btn");
    var DEF = range.getAttribute("value");
    var gran = "zone", zones = null, lo = 0, hi = 0;
    function dayOf(m) { return Date.UTC(1992 + Math.floor(m / 12), m % 12, 1) / DAY; }
    function compute() {
      var m = Number(range.value);
      lo = dayOf(m); hi = dayOf(m + 12);
      zones = Fig.q6Zones({ granularity: gran, shipLo: lo, shipHi: hi });
      if (win) win.textContent = iso(lo).slice(0, 7);
    }
    function st(i) { var v = zones[i].verdict; return v === "skip" ? "skip" : v === "contained" ? "pair" : "claim"; }
    function unit() { return gran === "zone" ? "Zone" : "Row group"; }
    function show(i) {
      var n = zones.counts;
      if (i == null) {
        Fig.readout(ctx.readout, [
          { label: unit() + "s", value: n.total },
          { label: "Proved out at open", value: n.skip, claim: true },
          { label: "Kept", value: n.kept },
          { label: "Kept: inside / straddling", value: Fig.fmt.int(n.contained) + " / " + Fig.fmt.int(n.fringe) },
          { note: Fig.fmt.int(n.rowsKept) + " rows are left to evaluate, " + Fig.fmt.pct(n.rowsKept / num(C["q6.rows"])) + " of the file. Window: " + iso(lo) + " up to " + iso(hi) + "." }
        ]);
        return;
      }
      var z = zones[i], why;
      if (z.verdict === "skip") {
        why = z.shipMax < lo
          ? "Proved out: its maximum is below the window, so l_shipdate >= " + iso(lo) + " cannot hold for any row."
          : "Proved out: its minimum is at or past the end, so l_shipdate < " + iso(hi) + " cannot hold for any row.";
      } else if (z.verdict === "contained") {
        why = "Kept. Both bounds lie inside the window, so every row passes the two date conjuncts. The engine does not use that today and evaluates them row by row.";
      } else {
        why = "Kept. The range straddles a bound of the window, so the date conjuncts must be evaluated row by row.";
      }
      Fig.readout(ctx.readout, [
        { label: unit() + " " + Fig.fmt.int(z.i), value: "rows " + Fig.fmt.int(z.row0) + " to " + Fig.fmt.int(z.row1 - 1) },
        { label: "l_shipdate, min to max", value: iso(z.shipMin) + " to " + iso(z.shipMax), claim: z.verdict !== "skip" },
        { note: why }
      ]);
    }
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var per = gran === "zone" ? C["q6.zone_rows"].text : C["q6.rg_rows"].text;
      fit(el("text", { x: 0, y: 12, text: "One square is one " + unit().toLowerCase() + " of " + per + " rows, in file order from the top left." }), W);
      Fig.zoneStrip(el.svg, {
        zones: zones, state: st, x: 0, y: 22, w: W, h: H - 24, onHover: show,
        label: zones.counts.total + " " + unit().toLowerCase() + "s of lineitem; " + zones.counts.skip + " proved out, " + zones.counts.kept + " kept"
      });
      show(null);
    }
    Fig.seg(ctx.controls, function (v) { gran = v; compute(); draw(); });
    range.addEventListener("input", function () { compute(); draw(); });
    if (reset) reset.addEventListener("click", function () { range.value = DEF; compute(); draw(); });
    Fig.legend(ctx.root, [
      { label: "proved out at open, never read", cls: "is-skip" },
      { label: "kept, straddles a bound", cls: "is-claim" },
      { label: "kept, wholly inside the window (still evaluated)", cls: "is-pair" }
    ]);
    compute();
    return draw;
  });

  // ------------------------------------------------------------------ F4.2 fig-expand-pipeline
  // Where statistics are consulted, in the order a query meets them. reads: which statistics call.
  var LANES = [
    { title: "Host adapter, while it builds the plan", short: "Adapter, building the plan", rows: [
      { id: "file", name: "File statistics", reads: "whole-file statistics in the footer",
        sym: "VortexZonePruner::prune_windows · ParquetStatsExtractor::prune_row_groups",
        what: "Each conjunct's falsify expression is tested against the file's own statistics. One proof drops the file." },
      { id: "zone", name: "Zone statistics", reads: "per-zone tables (Vortex); row group, Bloom filter, page index (Parquet)",
        sym: "prune_windows (tier 2) · ParquetStatsExtractor::prune",
        what: "Rows are cut at every boundary of every filter column. An interval is dropped when any conjunct is falsified on it; adjacent survivors merge." }
    ] },
    { title: "Scan worker, when a scout on a zoned node expands", short: "Worker, scout expands", rows: [
      { id: "s1", name: "Static check", reads: "ZoneSource::zone_stats; eval_stat_expr, polled once",
        sym: "Worker::expand_scout (static check)",
        what: "Every conjunct not already proved is tested against each zone. Only zone sources that hand out per-zone statistics take part." },
      { id: "s2", name: "Runtime-filter check", reads: "ZoneSource::eval_aggregate (Min, Max), polled once",
        sym: "expand_scout (runtime-filter check) · DynamicColumnFilter::falsifies_zone",
        what: "The worker reloads the filter if its generation moved, then drops zones whose range misses the published bounds. A pending answer is dropped and the check skipped." },
      { id: "s2b", name: "Satisfy check", reads: "ZoneSource::zone_stats",
        sym: "expand_scout (satisfy check)",
        what: "A conjunct's bit is set when its satisfy expression holds on every surviving zone of this node. It needs exact constant zones." },
      { id: "s3", name: "Aggregate fold", reads: "ZoneSource::eval_aggregate, polled once",
        sym: "expand_scout (aggregate fold) · ScanAggState::can_pushdown",
        what: "If the blueprint carries aggregates and no filter remains, zone summaries are folded and those zones are not leased. Only tests pass aggregates today." },
      { id: "s4", name: "Hand-off", reads: "nothing",
        sym: "expand_scout (hand-off)",
        what: "Surviving zone ranges become leases over the data child, carrying the satisfy mask." }
    ] },
    { title: "Scan worker, when a lease starts", short: "Worker, lease starts", rows: [
      { id: "start", name: "Evaluate conjuncts", reads: "decoded filter columns",
        sym: "Worker::start_lease · advance_filter_step",
        what: "The runtime filter is reloaded once more. Conjuncts whose bit is clear run row by row, most selective first. Filter columns are fetched per conjunct, so a column named only by proved conjuncts is not fetched." }
    ] },
    { title: "Aggregates answered from statistics", short: "Aggregates from statistics", rows: [
      { id: "dfstats", name: "DataFusion statistics rule", reads: "the exact row count the adapter reports",
        sym: "datafusion AggregateStatistics · ScandalTableProvider::statistics",
        what: "DataFusion replaces COUNT(*) with the reported exact row count before any scan starts. Live for every host." },
      { id: "agg", name: "Adapter aggregate operator", reads: "zone_stats, else eval_aggregate (Min, Max, Count)",
        sym: "evaluate_single_row · zone_satisfies_pred",
        what: "Opt-in; only a test installs it. Falsified zones are skipped, zones whose bounds prove the whole filter fold their summaries, and the rest are scanned with the filter." }
    ] }
  ];
  function pipelineQueries(C) {
    var s3w = C["q6.windows_s3"] ? C["q6.windows_s3"].text : "1";
    return {
      q6: { title: "TPC-H Q6",
        head: C["q6.zones.skipped"].text + " of " + C["q6.zones.total"].text + " zones, while the plan is built",
        note: "Q6 has no runtime filter and no aggregate answered from statistics, and its plan has no zoned node above its struct: " + s3w + " struct on simulated S3, " + C["q6.windows"].text + " on local disk. All of its pruning happens in the adapter.",
        r: {
          file: ["run", "tested; the file is not ruled out"],
          zone: ["fire", C["q6.zones.skipped"].text + " of " + C["q6.zones.total"].text + " zones proved out"],
          s1: ["off", "not reached: no zoned node above the struct"],
          s2: ["off", "no runtime filter"],
          s2b: ["off", "not reached: no bit is set"],
          s3: ["off", "no aggregate in the blueprint"],
          s4: ["off", "not reached: the struct is leased whole"],
          start: ["fire", "5 conjuncts, row by row, on all " + C["q6.zones.kept"].text + " kept zones"],
          dfstats: ["off", "SUM over a product has no statistic"],
          agg: ["off", "not installed; SUM over a product is not eligible"]
        } },
      q5: { title: "TPC-H Q5",
        head: C["q5.s3.vx_zones"].text + " zones, by runtime filters",
        note: "Hash joins publish their key ranges while the scan runs. The same query over Parquet prunes " + C["q5.s3.pq_rgs"].text + " row groups at this stage. Counts for the other stages were not recorded.",
        r: {
          file: ["run", "runs where a table has a static filter"],
          zone: ["run", "runs where a table has a static filter"],
          s1: ["run", "runs; statistics cover runtime-filter columns only"],
          s2: ["fire", C["q5.s3.vx_zones"].text + " zones pruned (Vortex), " + C["q5.s3.pq_rgs"].text + " row groups (Parquet)"],
          s2b: ["run", "runs; needs a constant zone to set a bit"],
          s3: ["off", "no aggregate in the blueprint"],
          s4: ["run", "surviving ranges leased"],
          start: ["run", "filter reloaded; remaining conjuncts evaluated"],
          dfstats: ["off", "the aggregate sits above the joins"],
          agg: ["off", "not installed"]
        } },
      cb: { title: "ClickBench Q0",
        head: "the exact row count answers; " + C["cb.q0.1m.gets"].text + " GETs",
        note: "With no filter there is nothing to falsify. DataFusion's statistics rule replaces COUNT(*) with the row count the adapter reports, and no scan starts.",
        r: {
          file: ["off", "no filter"],
          zone: ["off", "no filter"],
          s1: ["off", "no scan is started"],
          s2: ["off", "no scan is started"],
          s2b: ["off", "no scan is started"],
          s3: ["off", "no scan is started"],
          s4: ["off", "no scan is started"],
          start: ["off", "no scan is started"],
          dfstats: ["fire", "COUNT(*) replaced by the row count; " + C["cb.q0.1m.gets"].text + " GETs"],
          agg: ["off", "not installed"]
        } }
    };
  }
  Fig.mount("fig-expand-pipeline", function (ctx) {
    var Q = pipelineQueries(ctx.data.canon), cur = "q6";
    function show(d) {
      var q = Q[cur];
      if (!d) {
        Fig.readout(ctx.readout, [
          { label: "Query", value: q.title },
          { label: "What prunes", value: q.head, claim: true },
          { note: q.note }
        ]);
        return;
      }
      var res = q.r[d.id];
      Fig.readout(ctx.readout, [
        { label: "Step", value: d.name },
        { label: "For " + q.title, value: res[1], claim: res[0] === "fire" },
        { label: "Reads", value: d.reads },
        { note: d.what + " In the code: " + d.sym + "." }
      ]);
    }
    onSelect(ctx.root, show);
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h, q = Q[cur];
      var narrow = W < 560, hatch = Fig.pattern(el, "hatch");
      var nRows = 0; LANES.forEach(function (l) { nRows += l.rows.length; });
      var headH = 24, rowH = Math.min(narrow ? 40 : 28, (H - 4 - LANES.length * headH) / nRows);
      var y = 2, groups = [], nameW = narrow ? W - 24 : Math.min(190, W * 0.3);
      LANES.forEach(function (lane) {
        fit(el("text", { x: 0, y: y + 16, "class": "strong", text: narrow ? lane.short : lane.title }), W);
        el("line", { x1: 0, x2: W, y1: y + headH - 3, y2: y + headH - 3, "class": "rule" });
        y += headH;
        lane.rows.forEach(function (r) {
          var res = q.r[r.id], state = res[0];
          var g = el("g", { role: "img", "aria-label": r.name + ": " + res[1] });
          el("rect", { x: 0, y: y, width: W, height: rowH, fill: "transparent", "pointer-events": "all" }, g);
          var my = y + (narrow ? 8 : rowH / 2 - 5);
          if (state === "off") {
            el("rect", { x: 2, y: my, width: 10, height: 10, fill: hatch }, g);
            el("rect", { x: 2, y: my, width: 10, height: 10, "class": "stroke is-keep", "stroke-width": 0.75 }, g);
          } else el("rect", { x: 2, y: my, width: 10, height: 10, "class": state === "fire" ? "is-claim" : "is-keep" }, g);
          fit(el("text", { x: 20, y: my + 9, "class": state === "off" ? "" : "ink", text: r.name }, g), nameW);
          var rt = el("text", { x: narrow ? 20 : nameW + 30, y: narrow ? my + 25 : my + 9, "class": state === "fire" ? "strong" : "", text: res[1] }, g);
          fit(rt, narrow ? W - 24 : W - nameW - 34);
          g._d = r;
          groups.push(g);
          y += rowH;
        });
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    }
    Fig.seg(ctx.controls, function (v) { cur = v; draw(); });
    Fig.legend(ctx.root, [
      { label: "prunes or evaluates for this query", cls: "is-claim" },
      { label: "runs, with no recorded effect", cls: "is-keep" },
      { label: "not reached", pattern: "hatch" }
    ]);
    return draw;
  });

  // ------------------------------------------------------------------ F4.3 fig-runtime-filter
  // Schematic. Zones in claim order with their key ranges; the filter publishes twice. A zone is
  // tested against whatever generation is current when a worker reaches it; read zones stay read.
  var RF_ZONES = [[5, 22], [12, 30], [20, 41], [64, 86], [28, 47], [70, 90], [3, 18], [76, 97], [35, 56], [58, 78], [44, 63], [50, 72], [38, 52], [46, 58]];
  // fate: [state, generation current when a worker reached the zone]. Generations never decrease down the list.
  var RF_FATE = [["read0", 0], ["read0", 0], ["read", 1], ["pruned", 1], ["read", 1], ["pruned", 1], ["pruned", 1], ["pruned", 1], ["read", 2], ["pruned", 2], ["read", 2], ["read", 2], ["read", 2], ["read", 2]];
  var RF_STEPS = [
    { gen: 0, bounds: null, note: "Generation 0. The join's build side is still running, so nothing is published. Workers have read the first two zones. Outlined zones have not been reached." },
    { gen: 1, bounds: [40, 60], note: "Generation 1. The build side publishes its key range. Of the next six zones workers reach, four lie wholly outside the range and are dropped unread; two overlap it and are read. The two zones read earlier are not recalled." },
    { gen: 2, bounds: [44, 52], note: "Generation 2. A second publication narrows the range; bounds only tighten. Of the last six zones, one falls outside. Five overlap the range and are read, then filtered row by row." }
  ];
  Fig.mount("fig-runtime-filter", function (ctx) {
    var step = RF_STEPS.length - 1;
    function stateAt(i) {
      var f = RF_FATE[i];
      return f[1] <= step ? f[0] : "pending";
    }
    function counts() {
      var c = { read0: 0, read: 0, pruned: 0, pending: 0 };
      RF_ZONES.forEach(function (_, i) { c[stateAt(i)]++; });
      return c;
    }
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h, s = RF_STEPS[step];
      var left = W < 480 ? 26 : 58, right = 8, top = 22, bot = H - 26;
      var x = Fig.scale.linear([0, 100], [left, W - right]);
      var pitch = (bot - top) / RF_ZONES.length, bh = Math.max(4, Math.min(12, pitch - 4));
      if (s.bounds) {
        el("rect", { x: x(s.bounds[0]), y: top - 4, width: x(s.bounds[1]) - x(s.bounds[0]), height: bot - top + 8, "class": "is-pair", opacity: 0.4 });
        el("text", { x: (x(s.bounds[0]) + x(s.bounds[1])) / 2, y: 12, "text-anchor": "middle", "class": "strong", text: "published range" });
      } else {
        el("text", { x: (left + W - right) / 2, y: 12, "text-anchor": "middle", text: "no filter published yet" });
      }
      RF_ZONES.forEach(function (z, i) {
        var y = top + pitch * i + (pitch - bh) / 2, stt = stateAt(i);
        el("text", { x: left - 6, y: y + bh / 2 + 4, "text-anchor": "end", "class": "mono", text: W < 480 ? String(i) : "zone " + i });
        var a = { x: x(z[0]), y: y, width: x(z[1]) - x(z[0]), height: bh };
        if (stt === "pending") { a["class"] = "stroke is-keep"; a["stroke-width"] = 1; }
        else a["class"] = stt === "read0" ? "is-keep" : stt === "read" ? "is-claim" : "is-skip";
        el("rect", a);
        if (stt === "pruned") el("line", { x1: a.x, x2: a.x + a.width, y1: y + bh / 2, y2: y + bh / 2, "class": "rule dashed" });
      });
      el("line", { x1: left, x2: W - right, y1: bot + 6, y2: bot + 6, "class": "rule" });
      el("text", { x: left, y: H - 4, text: "low keys" });
      el("text", { x: W - right, y: H - 4, "text-anchor": "end", text: "join key, high keys" });
      var c = counts();
      Fig.readout(ctx.readout, [
        { label: "Filter generation", value: String(s.gen) },
        { label: "Zones read", value: (c.read0 + c.read) + " of " + RF_ZONES.length },
        { label: "Zones dropped unread", value: String(c.pruned), claim: true },
        { note: s.note }
      ]);
    }
    Fig.legend(ctx.root, [
      { label: "read before any filter", cls: "is-keep" },
      { label: "read after passing the range test", cls: "is-claim" },
      { label: "dropped unread", cls: "is-skip" },
      { label: "published range", cls: "is-pair" }
    ]);
    var ready = false;
    Fig.stepper(ctx.root, { steps: RF_STEPS.length, initial: "last", interval: 1400, onStep: function (i) { step = i; if (ready) draw(); } });
    ready = true;
    return draw;
  });

  // ------------------------------------------------------------------ F4.4 fig-agg-ladder
  // Schematic. Each rung fills the cells it must fetch, left to right; no byte counts are claimed.
  var CELLS = ["statistics", "small child", "encoded column", "decoded rows"];
  var CELLS_SHORT = ["stats", "child", "encoded", "decoded"];
  var RUNGS = [
    { n: 1, name: "Answer from statistics", ex: "COUNT(*) · MAX(l_shipdate)", built: true, fill: 1,
      status: "built",
      how: "Statistics answer a count, a minimum, a maximum or a sum of a plain column where no filter can exclude a row. Live hosts get counts through DataFusion's statistics rule; per-zone minima, maxima and sums need the opt-in aggregate operator. No data segment is fetched." },
    { n: 2, name: "Answer from a small child", ex: "COUNT(DISTINCT l_returnflag) · SUM(cardinality(tags))", built: false, fill: 2,
      status: "design, not built",
      how: "A dictionary layout holds its distinct values in a child of a few kilobytes; a list layout holds its lengths in an offsets child. An aggregate that needs only that child would fetch only that child." },
    { n: 3, name: "Aggregate on encoded data", ex: "SUM(l_quantity) over frame-of-reference codes", built: false, fill: 3,
      status: "design, not built",
      how: "The column is fetched and summed in its encoded form: codes plus one reference, or run values times run lengths, with no canonical array built. Filters already do this for dictionaries; aggregates do not." },
    { n: 4, name: "Decode, aggregate in the engine", ex: "SUM(l_extendedprice * l_discount)", built: true, fill: 4,
      status: "built (the fallback)",
      how: "The scan returns decoded rows and the query engine's own aggregate operator sums them. Q6 takes this rung." }
  ];
  Fig.mount("fig-agg-ladder", function (ctx) {
    var C = ctx.data.canon;
    function show(r) {
      if (!r) {
        Fig.readout(ctx.readout, [
          { label: "Built", value: "rungs 1 and 4" },
          { label: "ClickBench Q0 on rung 1", value: C["cb.q0.1m.gets"].text + " GETs", claim: true },
          { note: "Each rung fetches everything to its left as well. Q0's count is answered by DataFusion from the exact row count the adapter reports, " + C["cb.q0.1m.speedup_vs_vortex_df"].text + " faster on a 1M-row file on simulated S3 than " + Fig.label("vortex-datafusion") + ", which did not answer it from statistics in that run. Cell widths carry no scale." }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: "Rung " + r.n, value: r.name, claim: r.built },
        { label: "Status", value: r.status },
        { label: "Example", value: r.ex },
        { note: r.how }
      ]);
    }
    onSelect(ctx.root, show);
    Fig.legend(ctx.root, [
      { label: "fetched, from statistics alone (built)", cls: "is-claim" },
      { label: "fetched, the fallback (built)", cls: "is-keep" },
      { label: "would be fetched (design, not built)", pattern: "hatch" },
      { label: "not fetched", cls: "is-skip" }
    ]);
    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 600, hatch = Fig.pattern(el, "hatch");
      var textW = narrow ? W : Math.min(360, W * 0.48), barX = narrow ? 0 : textW + 16, barW = W - barX;
      var head = 20, rowH = (H - head - 4) / RUNGS.length, cw = barW / CELLS.length;
      (narrow ? CELLS_SHORT : CELLS).forEach(function (c, i) {
        el("text", { x: barX + cw * i + cw / 2, y: 13, "text-anchor": "middle", text: c });
      });
      var groups = RUNGS.map(function (r, k) {
        var y = head + rowH * k;
        var g = el("g", { role: "img", "aria-label": "Rung " + r.n + ": " + r.name + ", " + r.status });
        el("rect", { x: 0, y: y, width: W, height: rowH, fill: "transparent", "pointer-events": "all" }, g);
        fit(el("text", { x: 0, y: y + 18, "class": "strong", text: r.n + "  " + r.name }, g), textW - (narrow ? 120 : 0));
        if (narrow) el("text", { x: W, y: y + 18, "text-anchor": "end", text: r.built ? "built" : "design" }, g);
        fit(el("text", { x: 0, y: y + 35, "class": "mono", text: r.ex.split(" · ")[0] }, g), textW);
        if (!narrow) el("text", { x: 0, y: y + 52, text: r.status }, g);
        var by = narrow ? y + 44 : y + 10, bh = narrow ? Math.max(10, rowH - 58) : Math.min(30, rowH - 22);
        for (var i = 0; i < CELLS.length; i++) {
          var on = i < r.fill;
          var a = { x: barX + cw * i + 1, y: by, width: cw - 2, height: bh };
          if (!on) a["class"] = "is-skip";
          else if (r.built) a["class"] = r.n === 1 ? "is-claim" : "is-keep";
          else a.fill = hatch;
          el("rect", a, g);
          if (on && !r.built) el("rect", { x: a.x, y: by, width: a.width, height: bh, "class": "stroke is-keep", "stroke-width": 0.75 }, g);
        }
        g._d = r;
        return g;
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    };
  });
})();
