// plan.html figures: F4.1 fig-zone-strip (out / in / straddle), F4.2 fig-expand-pipeline (three
// queries, where each is decided), F4.3 fig-runtime-filter (generations), F4.4 fig-agg-fold
// (a filtered aggregate folded from statistics). Code facts are cited in plan.html.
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
  function txt(C, k, dflt) { return C[k] && C[k].text != null ? C[k].text : dflt; }
  function num(C, k, dflt) { var t = txt(C, k, null); return t == null ? dflt : Number(String(t).replace(/,/g, "")); }
  var DAY = 86400000;
  function iso(d) { return new Date(d * DAY).toISOString().slice(0, 10); }

  // Three verdicts, three classes. Passed straight to Fig.zoneStrip (unknown states are used as classes).
  var CLS = { out: "is-skip", "in": "is-claim", straddle: "is-series-2" };

  // ------------------------------------------------------------------ F4.1 fig-zone-strip
  // Fig.q6Zones gives each zone's l_shipdate range from the generator formula. "contained" zones have
  // both bounds inside the window: bounds containment proves both date conjuncts on them. That is a
  // derivation from the generator's bounds, not a count the engine reported.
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
    function verdict(i) { var v = zones[i].verdict; return v === "skip" ? "out" : v === "contained" ? "in" : "straddle"; }
    function unit() { return gran === "zone" ? "Zone" : "Row group"; }
    function show(i) {
      var n = zones.counts;
      if (i == null) {
        Fig.readout(ctx.readout, [
          { label: unit() + "s", value: n.total },
          { label: "Out (falsified)", value: n.skip },
          { label: "In (derived)", value: n.contained, claim: true },
          { label: "Straddling", value: n.fringe },
          { note: "In: both date conjuncts provable from the zone's bounds; the other three conjuncts still run. Window " + iso(lo) + " up to " + iso(hi) + ". " + Fig.fmt.int(n.rowsKept) + " rows kept, " + Fig.fmt.pct(n.rowsKept / num(C, "q6.rows", 6000008)) + " of the file." }
        ]);
        return;
      }
      var z = zones[i], v = verdict(i), why;
      if (v === "out") {
        why = z.shipMax < lo
          ? "Out: the maximum is below " + iso(lo) + ", so l_shipdate >= " + iso(lo) + " holds for no row. Never read."
          : "Out: the minimum is at or past " + iso(hi) + ", so l_shipdate < " + iso(hi) + " holds for no row. Never read.";
      } else if (v === "in") {
        why = "In: min >= " + iso(lo) + " and max < " + iso(hi) + ", so both date conjuncts hold on every row. They are skipped here; discount and quantity still run.";
      } else {
        why = z.shipMin < lo
          ? "Straddles the lower bound: l_shipdate >= " + iso(lo) + " must run row by row. The upper-bound conjunct is still proved here."
          : "Straddles the upper bound: l_shipdate < " + iso(hi) + " must run row by row. The lower-bound conjunct is still proved here.";
      }
      Fig.readout(ctx.readout, [
        { label: unit() + " " + Fig.fmt.int(z.i), value: "rows " + Fig.fmt.int(z.row0) + " to " + Fig.fmt.int(z.row1 - 1) },
        { label: "l_shipdate, min to max", value: iso(z.shipMin) + " to " + iso(z.shipMax), claim: v === "in" },
        { note: why }
      ]);
    }
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var per = gran === "zone" ? txt(C, "q6.zone_rows", "8,192") : txt(C, "q6.rg_rows", "1,000,000");
      fit(el("text", { x: 0, y: 12, text: "One square is one " + unit().toLowerCase() + " of " + per + " rows, in file order from the top left." }), W);
      Fig.zoneStrip(el.svg, {
        zones: zones, state: function (i) { return CLS[verdict(i)]; }, x: 0, y: 22, w: W, h: H - 24, onHover: show,
        label: zones.counts.total + " " + unit().toLowerCase() + "s of lineitem: " + zones.counts.skip + " out, " + zones.counts.contained + " in, " + zones.counts.fringe + " straddling"
      });
      show(null);
    }
    Fig.seg(ctx.controls, function (v) { gran = v; compute(); draw(); });
    range.addEventListener("input", function () { compute(); draw(); });
    if (reset) reset.addEventListener("click", function () { range.value = DEF; compute(); draw(); });
    Fig.legend(ctx.root, [
      { label: "out: falsified, never read", cls: CLS.out },
      { label: "in: both date conjuncts proved (derived)", cls: CLS["in"] },
      { label: "straddling: evaluated row by row", cls: CLS.straddle }
    ]);
    compute();
    return draw;
  });

  // ------------------------------------------------------------------ F4.2 fig-expand-pipeline
  // Where statistics are consulted, in the order a query meets them. status: the shared badge vocabulary.
  var LANES = [
    { title: "Opener, while it builds the plan", short: "Opener", rows: [
      { id: "file", name: "Falsify the file", status: "Live", reads: "whole-file statistics",
        sym: "VortexZonePruner · ParquetStatsExtractor",
        what: "Each conjunct's falsify proof is tested against the file's own statistics. One proof drops the file." },
      { id: "zone", name: "Falsify zones", status: "Live", reads: "Vortex zone maps; Parquet row-group statistics, Bloom filters and page index",
        sym: "VortexZonePruner::prune_windows_with_satisfiable_cols",
        what: "Rows are cut at the union of every filter column's zone boundaries, and an interval is dropped when any conjunct is falsified on it. The opener also asks whether any surviving zone could be proved in; if none can, it leaves the zone maps out of the plan." }
    ] },
    { title: "Worker, expanding an indexed node", short: "Worker, scout", rows: [
      { id: "ev", name: "Falsify and satisfy per zone", status: "Live", reads: "EvidenceSource::bind_zone_stat, one array per statistic",
        sym: "Worker::finish_scout_indexed",
        what: "Every conjunct not already proved is tested on every zone in one vectorised pass, runtime-filter conjuncts included. Falsified zones are dropped; proved-in zones become row sets in the conjunct's satisfaction." },
      { id: "fold", name: "Fold aggregates", status: "Opt-in", reads: "EvidenceSource::eval_aggregate",
        sym: "finish_scout_indexed (zero-I/O fold) · ScandalAggExec",
        what: "A zone on which every conjunct is proved answers COUNT, MIN and MAX from its summary and is never leased." }
    ] },
    { title: "Worker, inside a struct lease", short: "Worker, lease", rows: [
      { id: "wave", name: "Per-column evidence wave", status: "Live", reads: "each filter column's own zone map",
        sym: "Worker::start_prefilter_evidence_wave",
        what: "With two or more conjuncts, each single-column conjunct is tested against its column's zone grid before any data is read. Resident maps are evaluated at once; the rest are fetched in one parallel wave." },
      { id: "rows", name: "Evaluate unproved rows", status: "Live", reads: "decoded filter columns",
        sym: "Worker::advance_filter_step",
        what: "Each conjunct runs only on rows it has not been proved on, and a column read only for that conjunct is read only for those rows." },
      { id: "regen", name: "Re-prune on a new generation", status: "Live", reads: "retained zone evidence",
        sym: "prune_live_rows_with_retained_evidence",
        what: "When a runtime filter publishes a new generation, queued scouts and leases are re-tested against the zone evidence they carry, and a lease in flight re-runs its filter." }
    ] }
  ];
  function pipelineQueries(C) {
    return {
      q6: { title: "TPC-H Q6",
        head: txt(C, "q6.zones.skipped", "593") + " of " + txt(C, "q6.zones.total", "733") + " zones out, at open",
        note: "Five static conjuncts, no join and no pushed aggregate. The two date conjuncts do the pruning when the file is opened; the per-column wave runs inside the lease, and its proved-in rows were not counted.",
        r: {
          file: ["run", "tested; the file is kept"],
          zone: ["fire", txt(C, "q6.zones.skipped", "593") + " of " + txt(C, "q6.zones.total", "733") + " Vortex zones; " + txt(C, "q6.rg.kept", "2") + " of " + txt(C, "q6.rg.total", "7") + " Parquet row groups kept (derived)"],
          ev: ["off", "not reached: the plan's root is a struct"],
          fold: ["off", "a sum of a product has no summary"],
          wave: ["run", "runs on the Vortex file; outcome not counted"],
          rows: ["fire", "all five conjuncts, on rows not proved"],
          regen: ["off", "no runtime filter"]
        } },
      q5: { title: "TPC-H Q5",
        head: "runtime filters, re-tested mid-scan",
        note: "Hash joins publish their build-side keys while the probe-side scans run, and workers re-test queued zones against each new generation. The benchmark tables report the runtime-filter counter per query only for Q21 (" + txt(C, "q21.s3.vx_zones", "1,131") + " on the Vortex files); it sums zones workers drop with the opener's estimates, so it is not an exact zone count. On simulated S3, ScanDAL's faster file ran Q5 " + txt(C, "q5.s3.speedup_best", "5.72\u00d7") + " faster than DataFusion Parquet.",
        r: {
          file: ["run", "runs where a table has a static filter"],
          zone: ["run", "static filters, and runtime filters already published when a file opens"],
          ev: ["fire", "runtime-filter conjuncts drop zones; counted with the opener's estimates"],
          fold: ["off", "the aggregate sits above the joins"],
          wave: ["run", "runs on column zone maps"],
          rows: ["run", "runtime-filter conjuncts evaluated with the rest"],
          regen: ["fire", "queued work re-tested at each generation"]
        } },
      agg: { title: "Filtered aggregate",
        head: txt(C, "rules.agg.s3_mib_ratio", "66×") + " fewer MiB from simulated S3",
        note: "COUNT, MIN and MAX over lineitem WHERE l_orderkey >= 1000000, with the opt-in aggregate rule. l_orderkey is sorted, so zones are out, in, or the one that straddles the constant.",
        r: {
          file: ["run", "tested; the file is kept"],
          zone: ["run", "zones below the constant are out"],
          ev: ["run", "out and in, per zone"],
          fold: ["fire", "every proved-in zone answered from its summary"],
          wave: ["off", "only the straddling zone is scanned"],
          rows: ["run", "the straddling zone, row by row"],
          regen: ["off", "no runtime filter"]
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
          { label: "Decided by", value: q.head, claim: true },
          { note: q.note }
        ]);
        return;
      }
      var res = q.r[d.id];
      Fig.readout(ctx.readout, [
        { label: "Step", value: d.name + " (" + d.status + ")" },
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
      var headH = 24, rowH = Math.min(narrow ? 40 : 30, (H - 4 - LANES.length * headH) / nRows);
      var y = 2, groups = [], nameW = narrow ? W - 24 : Math.min(210, W * 0.33);
      LANES.forEach(function (lane) {
        fit(el("text", { x: 0, y: y + 16, "class": "strong", text: narrow ? lane.short : lane.title }), W);
        el("line", { x1: 0, x2: W, y1: y + headH - 3, y2: y + headH - 3, "class": "rule" });
        y += headH;
        lane.rows.forEach(function (r) {
          var res = q.r[r.id], state = res[0];
          var g = el("g", { role: "img", "aria-label": r.name + " (" + r.status + "): " + res[1] });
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
      { label: "decides this query", cls: "is-claim" },
      { label: "runs, no recorded effect", cls: "is-keep" },
      { label: "not reached", pattern: "hatch" }
    ]);
    return draw;
  });

  // ------------------------------------------------------------------ F4.3 fig-runtime-filter
  // Schematic. Zones in claim order with their key ranges; the filter publishes twice. A queued zone is
  // re-tested against the newest generation before it is read; a zone already read is not recalled.
  var RF_ZONES = [[5, 22], [12, 30], [20, 41], [64, 86], [28, 47], [70, 90], [3, 18], [76, 97], [35, 56], [58, 78], [44, 63], [50, 72], [38, 52], [46, 58]];
  // fate: [state, generation current when a worker reached the zone]. Generations never decrease down the list.
  var RF_FATE = [["read0", 0], ["read0", 0], ["read", 1], ["pruned", 1], ["read", 1], ["pruned", 1], ["pruned", 1], ["pruned", 1], ["read", 2], ["pruned", 2], ["read", 2], ["read", 2], ["read", 2], ["read", 2]];
  var RF_STEPS = [
    { gen: 0, bounds: null, note: "Generation 0. The join's build side is still running, so the filter is the placeholder true. Workers have read the first two zones. Outlined zones are queued." },
    { gen: 1, bounds: [40, 60], note: "Generation 1. The build side publishes its key range. Queued zones are re-tested against it before they are read: four of the next six lie outside and are dropped unread. The two zones read earlier are not recalled." },
    { gen: 2, bounds: [44, 52], note: "Generation 2. A second publication narrows the range, and queued work is re-tested again. One of the last six zones falls outside; five overlap and are read, then filtered row by row." }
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
        el("text", { x: (x(s.bounds[0]) + x(s.bounds[1])) / 2, y: 12, "text-anchor": "middle", "class": "strong", text: "published range, generation " + s.gen });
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

  // ------------------------------------------------------------------ F4.4 fig-agg-fold
  // Schematic. 24 zones of one key column; WHERE key >= t. Clustered: zone z holds keys
  // [100z, 100z + 99]. Scattered: every zone spans most of the key range (seeded). A zone is out when
  // max < t, in when min >= t (folded from its summary), and straddling otherwise (scanned).
  var NZ = 24;
  var SCATTER = (function () {
    var r = Fig.rng(7), out = [];
    for (var i = 0; i < NZ; i++) { var a = r.int(0, 300), b = r.int(2100, 2399); out.push([a, b]); }
    return out;
  })();
  Fig.mount("fig-agg-fold", function (ctx) {
    var range = ctx.controls.querySelector('input[type="range"]');
    var lab = ctx.controls.querySelector("[data-role=t]");
    var mode = "clustered";
    function zr(i) { return mode === "clustered" ? [100 * i, 100 * i + 99] : SCATTER[i]; }
    function verdict(i, t) { var z = zr(i); return z[1] < t ? "out" : z[0] >= t ? "in" : "straddle"; }
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h, t = Number(range.value);
      if (lab) lab.textContent = String(t);
      var left = 4, right = 4, top = 26, bot = H - 22;
      var x = Fig.scale.linear([0, 2400], [left, W - right]);
      var pitch = (bot - top) / NZ, bh = Math.max(3, Math.min(9, pitch - 2));
      var c = { out: 0, "in": 0, straddle: 0 };
      for (var i = 0; i < NZ; i++) {
        var z = zr(i), v = verdict(i, t), y = top + pitch * i + (pitch - bh) / 2;
        c[v]++;
        el("rect", { x: x(z[0]), y: y, width: Math.max(2, x(z[1] + 1) - x(z[0])), height: bh, "class": CLS[v] });
      }
      el("line", { x1: x(t), x2: x(t), y1: top - 6, y2: bot + 4, "class": "line is-keep", "stroke-width": 1.5 });
      var anchor = x(t) > W * 0.7 ? "end" : "start";
      el("text", { x: x(t) + (anchor === "end" ? -4 : 4), y: top - 10, "text-anchor": anchor, "class": "strong", text: "key >= " + t });
      el("text", { x: left, y: H - 4, text: W < 480 ? "key range per zone, in file order" : "key range of each zone (one row per zone, in file order)" });
      Fig.readout(ctx.readout, [
        { label: "Answered from summaries", value: c["in"] + " zones", claim: true },
        { label: "Scanned with the filter", value: c.straddle + " zones" },
        { label: "Out, never read", value: c.out + " zones" },
        { note: mode === "clustered"
          ? "Sorted keys: at most one zone straddles the constant, whatever its value. The scan costs one zone at any selectivity."
          : c.straddle === NZ
            ? "Scattered keys: every zone straddles the constant, so nothing is proved in or out and every zone is scanned."
            : "Scattered keys: only a constant beyond the edge of the key range decides zones, and then it decides all of them. Anywhere in between, every zone is scanned." }
      ]);
    }
    Fig.seg(ctx.controls, function (v) { mode = v; draw(); });
    range.addEventListener("input", draw);
    Fig.legend(ctx.root, [
      { label: "in: folded from the zone's summary", cls: CLS["in"] },
      { label: "straddling: scanned with the filter", cls: CLS.straddle },
      { label: "out: never read", cls: CLS.out }
    ]);
    return draw;
  });
})();
