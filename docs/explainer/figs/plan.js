// plan.html figures: F2.1 fig-plan-tree, F2.2 fig-zone-strip, F2.3 fig-expand-pipeline,
// F2.4 fig-runtime-filter, F2.5 fig-agg-ladder. All five describe the live code at a98c05b.
(function () {
  "use strict";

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

  // ------------------------------------------------------------------ F2.1 fig-plan-tree
  var KINDS = {
    Concat: { group: "structure", trait: "none (enum variant)", impl: "any lowerer splitting rows into consecutive windows",
      does: "Children cover consecutive row ranges. Workers claim children via wait-free Cursor or bisect via work stealing." },
    Struct: { group: "structure", trait: "FieldTable", impl: "VortexFieldTable, ParquetRowGroupFieldTable",
      does: "Queries FieldTable strictly for paths present in FieldMask, keeping wide-table metadata work O(K)." },
    Indexed: { group: "wrapper", trait: "EvidenceSource", impl: "VortexEvidenceSource, VortexFileEvidenceSource, ParquetEvidenceSource",
      does: "Evaluates falsify, satisfy, Bloom/bitmap eval_index and zero-I/O aggregates before touching leaf bytes." },
    Deleted: { group: "wrapper", trait: "DeleteSource", impl: "PosDeleteSource (positional deletes, Roaring deletion vectors)",
      does: "Awaits DeleteSource asynchronously via PendingNode::DeleteResolve, subtracting deleted rows and propagating errors." },
    Dict: { group: "encoding", trait: "none (codes + values)", impl: "DictLowerer, 100%-dict Parquet column chunks",
      does: "Evaluates predicates on distinct dictionary values first and skips code reads when zero values match." },
    Lazy: { group: "deferred", trait: "LazyNode", impl: "VortexLazyFileNode, ParquetLazyFileNode, IcebergSnapshotNode",
      does: "Defers footer and manifest reads through IoScheduler until file-level pruning fails to rule the node out." },
    Leaf: { group: "data", trait: "LeafNode", impl: "VortexFlatLeaf, ParquetColumnChunk",
      does: "Emits byte-range IoRequests for a surviving RowSet and decodes completed buffers into a Vortex ArrayRef." },
    Nested: { group: "data", trait: "NestedNode", impl: "ShreddedPack (Parquet Dremel), VortexListLeaf",
      does: "Assembles lists and nested structs over parent row coordinates [0, N_parent), sharing decoded shells via ColumnCache." }
  };

  function field(name, enc, state) {
    return ["Indexed", name + " · EvidenceSource zone stats", state, [enc]];
  }
  var TREES = {
    vortex: {
      note: "Q6 on the Vortex file on simulated S3: one Struct over 1,146,880 surviving rows (on NVMe, Concat of 70 16,384-row morsels).",
      root: ["Struct", "surviving window · 4 of 15 fields lowered via FieldMask", "q6", [
        field("l_shipdate", ["Leaf", "flat segment", "q6"], "q6"),
        field("l_discount", ["Dict", "codes + values", "q6", [["Leaf", "codes", "q6"], ["Leaf", "values (shared across windows)", "q6"]]], "q6"),
        field("l_quantity", ["Leaf", "flat segment", "q6"], "q6"),
        field("l_extendedprice", ["Leaf", "flat segment", "q6"], "q6"),
        ["Struct", "11 unreferenced fields: never lowered", "out", null, "none"]
      ]]
    },
    parquet: {
      note: "Q6 on the Parquet file: surviving row groups wrapped in Plan::Indexed over page-level elementary intervals and Bloom filters.",
      root: ["Concat", "11 of 49 row groups surviving footer min/max", "q6", [
        ["Indexed", "row group · EvidenceSource over ColumnIndex + Bloom", "q6", [
          ["Struct", "row group · 4 of 15 column chunks lowered", "q6", [
            ["Leaf", "l_shipdate page ranges", "q6"],
            ["Dict", "l_discount · dictionary page + code pages", "q6", [["Leaf", "codes (data pages)", "q6"], ["Leaf", "values (dictionary page)", "q6"]]],
            ["Leaf", "l_quantity page ranges", "q6"],
            ["Leaf", "l_extendedprice page ranges", "q6"],
            ["Struct", "11 other column chunks: never lowered", "out", null, "none"]
          ]]
        ]],
        ["Indexed", "remaining 10 surviving row groups, same shape", "in"]
      ]]
    },
    iceberg: {
      note: "Iceberg snapshot: manifest min/max prunes whole files before Plan::Deleted fetches any positional delete or deletion vector.",
      root: ["Lazy", "snapshot · expanded via IoScheduler", "in", [
        ["Concat", "data files surviving manifest bounds", "in", [
          ["Deleted", "data file with positional deletes / Roaring DV", "in", [
            ["Struct", "data file plan (Vortex or Parquet)", "in", [["Nested", "shredded struct / list leaf", "in"]]]
          ]],
          ["Struct", "data file with zero deletes", "in"],
          ["Struct", "9 pruned files: 0 data GETs, 0 delete GETs", "out", null, "none"]
        ]]
      ]]
    }
  };

  Fig.mount("fig-plan-tree", function (ctx) {
    var cur = "vortex";
    var seg = Fig.seg(ctx.controls, function (v) { cur = v; draw(); });
    cur = seg.value() || cur;
    var C = ctx.data.canon;
    Fig.legend(ctx.root, [
      { label: "on Q6's path (4 of 15 fields)", cls: "is-claim" },
      { label: "in the plan", cls: "is-keep" },
      { label: "not lowered, or pruned at open", pattern: "hatch" }
    ]);
    function show(d) {
      if (!d) {
        var t = TREES[cur];
        var items = [{ label: "Plan variants", value: "8 concrete variants" }, { label: "Extension traits", value: "6 Rust traits" }];
        if (cur !== "iceberg") items.push({ label: "Q6 fields lowered", value: C["q6.columns_touched"].text + " of " + C["lineitem.columns"].text, claim: true });
        items.push({ note: t.note });
        Fig.readout(ctx.readout, items);
        return;
      }
      var k = KINDS[d.kind];
      Fig.readout(ctx.readout, [
        { label: "Node", value: d.kind + " (" + k.group + ")", claim: d.state === "q6" },
        { label: "Backed by", value: d.noTrait ? "none: pruned before lowering" : k.trait },
        { note: d.noTrait ? d.label + "." : k.does + " Impl: " + k.impl + "." }
      ]);
    }
    onSelect(ctx.root, show);
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w;
      var rows = [];
      (function walk(n, depth, parent) {
        var r = { kind: n[0], label: n[1], state: n[2], depth: depth, parent: parent, noTrait: n[4] === "none" };
        rows.push(r);
        (n[3] || []).forEach(function (c) { walk(c, depth + 1, r); });
      })(TREES[cur].root, 0, null);
      var pad = 10, rh = Math.min(28, (el.h - 2 * pad) / rows.length), ind = W < 480 ? 12 : 20;
      var traitW = W >= 620 ? 126 : 0;
      var hatch = Fig.pattern(el, "hatch");
      var groups = [];
      rows.forEach(function (r, i) {
        r.y = pad + i * rh; r.x = pad + r.depth * ind;
        if (r.parent) {
          var px = r.parent.x + 7, py = r.parent.y + rh - 5, cy = r.y + rh / 2 - 1;
          el("path", { d: "M" + px + "," + py + "V" + cy + "H" + (r.x - 2), "class": "rule" });
        }
        var g = el("g", { "aria-label": r.kind + ": " + r.label, role: "img" });
        var bw = W - r.x - pad - traitW;
        el("rect", { x: r.x, y: r.y + 2, width: bw, height: rh - 5, rx: 2, "class": "stroke " + (r.state === "out" ? "is-muted dashed" : "is-keep"), "pointer-events": "all" }, g);
        if (r.state === "out") el("rect", { x: r.x + 5, y: r.y + rh / 2 - 5, width: 8, height: 8, fill: hatch }, g);
        else el("rect", { x: r.x + 5, y: r.y + rh / 2 - 5, width: 8, height: 8, rx: 1, "class": r.state === "q6" ? "is-claim" : "is-keep" }, g);
        var name = r.noTrait ? "" : r.kind;
        var kt = el("text", { x: r.x + 19, y: r.y + rh / 2 + 3.5, "class": "strong", text: name }, g);
        var kw = name ? (kt.getComputedTextLength ? kt.getComputedTextLength() : name.length * 7) + 8 : 0;
        fit(el("text", { x: r.x + 19 + kw, y: r.y + rh / 2 + 3.5, text: r.label }, g), bw - 24 - kw);
        if (traitW && !r.noTrait) el("text", { x: W - pad, y: r.y + rh / 2 + 3.5, "text-anchor": "end", "class": "mono", text: KINDS[r.kind].trait.replace(/ \(.*/, "") }, g);
        g._d = r;
        groups.push(g);
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F2.2 fig-zone-strip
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
          { label: "Falsified (skipped)", value: n.skip, claim: true },
          { label: "Kept", value: n.kept },
          { label: "Satisfied / fringe", value: Fig.fmt.int(n.contained) + " / " + Fig.fmt.int(n.fringe) },
          { note: Fig.fmt.int(n.rowsKept) + " rows survive (" + Fig.fmt.pct(n.rowsKept / num(C["q6.rows"])) + "). Window: " + iso(lo) + " to " + iso(hi) + "." }
        ]);
        return;
      }
      var z = zones[i], why;
      if (z.verdict === "skip") {
        why = z.shipMax < lo
          ? "Falsified: max < " + iso(lo) + ", so zero rows match."
          : "Falsified: min >= " + iso(hi) + ", so zero rows match.";
      } else if (z.verdict === "contained") {
        why = "Wholly inside window: StatsRewriteRule::satisfy proves ConjunctSatisfaction::All when exact bounds and zero nulls hold (gated by Tier-1 ROI).";
      } else {
        why = "Boundary fringe: straddles a window bound, so workers evaluate the date conjuncts row by row.";
      }
      Fig.readout(ctx.readout, [
        { label: unit() + " " + Fig.fmt.int(z.i), value: "rows " + Fig.fmt.int(z.row0) + "–" + Fig.fmt.int(z.row1 - 1) },
        { label: "l_shipdate min..max", value: iso(z.shipMin) + " .. " + iso(z.shipMax), claim: z.verdict !== "skip" },
        { note: why }
      ]);
    }
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var per = gran === "zone" ? C["q6.zone_rows"].text : C["q6.rg_rows"].text;
      fit(el("text", { x: 0, y: 12, text: "One cell is one " + unit().toLowerCase() + " of " + per + " rows, in file order from the top left." }), W);
      Fig.zoneStrip(el.svg, {
        zones: zones, state: st, x: 0, y: 22, w: W, h: H - 24, onHover: show,
        label: zones.counts.total + " " + unit().toLowerCase() + "s of lineitem; " + zones.counts.skip + " falsified, " + zones.counts.kept + " kept"
      });
      show(null);
    }
    Fig.seg(ctx.controls, function (v) { gran = v; compute(); draw(); });
    range.addEventListener("input", function () { compute(); draw(); });
    if (reset) reset.addEventListener("click", function () { range.value = DEF; compute(); draw(); });
    Fig.legend(ctx.root, [
      { label: "falsified at open, never read", cls: "is-skip" },
      { label: "fringe, evaluated row by row", cls: "is-claim" },
      { label: "interior, eligible for ConjunctSatisfaction::All", cls: "is-pair" }
    ]);
    compute();
    return draw;
  });

  // ------------------------------------------------------------------ F2.3 fig-expand-pipeline
  var LANES = [
    { title: "Host adapter + Tier-1 ROI gate, while building Plan", short: "Adapter + ROI gate", rows: [
      { id: "file", name: "File & manifest stats", reads: "cached footer or Iceberg manifest min/max",
        sym: "VortexZonePruner::prune_windows · ParquetStatsExtractor::prune_row_groups",
        what: "Tests each conjunct's falsify expression against whole-file bounds; one proof skips the entire file." },
      { id: "zone", name: "Zone stats & ROI gate", reads: "Vortex zone map (if ROI gate passes) · Parquet ColumnIndex + Bloom",
        sym: "EvidenceEvaluator · eval_index · Tier-1 ROI gate",
        what: "Skips cold Tier-1 index reads if idx_bytes > 20% of leaf bytes or S3 savings < 1 MiB; otherwise prunes elementary intervals." }
    ] },
    { title: "Scan worker, when a Scout on Plan::Indexed expands", short: "Worker, Scout expands", rows: [
      { id: "s1", name: "Static falsify + index", reads: "EvidenceSource::bind_zone_stat · eval_index",
        sym: "Worker::expand_scout (falsify)",
        what: "Evaluates compiled falsify expressions and Bloom/bitmap membership across surviving zones." },
      { id: "s2", name: "Runtime-filter check", reads: "EvidenceSource::eval_aggregate (Min, Max)",
        sym: "expand_scout · DynamicColumnFilter::falsifies_zone",
        what: "Reloads DynamicFilter when its generation advances and drops zones outside published join/TopK bounds." },
      { id: "s2b", name: "Satisfy check", reads: "EvidenceSource::bind_zone_stat (exact bounds, null_count == 0)",
        sym: "StatsRewriteRule::satisfy -> ConjunctSatisfaction",
        what: "Marks conjuncts All or Partial(RowSet) where exact zone bounds lie strictly inside the predicate." },
      { id: "s3", name: "Zero-I/O aggregate fold", reads: "EvidenceSource::eval_aggregate · AggregateFnRef::can_satisfy",
        sym: "expand_scout (Emit::Aggregate)",
        what: "Folds exact zone summaries directly into AccumulatorRef without reading leaf segments when unmasked." },
      { id: "s4", name: "Lease hand-off", reads: "nothing",
        sym: "expand_scout -> Lease",
        what: "Pushes surviving RowSets as Leases carrying ConjunctSatisfaction verdicts." }
    ] },
    { title: "Scan worker, when a Lease executes", short: "Worker, Lease executes", rows: [
      { id: "start", name: "Adaptive filter + project", reads: "unproved filter columns, then projected columns",
        sym: "Worker::advance_filter_step · ConjunctEwmaTable",
        what: "Skips ConjunctSatisfaction::All conjuncts unless the column is projected; evaluates remaining filters in EWMA order." }
    ] },
    { title: "Host statistics & aggregate pushdown", short: "Host stats & pushdown", rows: [
      { id: "dfstats", name: "DataFusion exact count", reads: "Precision::Exact row count from cached footer",
        sym: "ScandalTableProvider::statistics",
        what: "Answers unfiltered COUNT(*) in zero GETs before any Scan driver starts." },
      { id: "agg", name: "ScandalAggregateExec", reads: "EvidenceSource::eval_aggregate + fallback leaf scan",
        sym: "AggregatePushdownRule · ScandalAggregateExec",
        what: "Folds satisfied zones in zero I/O and scans only boundary fringe zones." }
    ] }
  ];

  function pipelineQueries(C) {
    var s3w = C["q6.windows_s3"] ? C["q6.windows_s3"].text : "1";
    return {
      q6: { title: "TPC-H Q6",
        head: C["q6.zones.skipped"].text + " of " + C["q6.zones.total"].text + " zones falsified at open",
        note: "Adapter prunes 593 zones from cached zone stats, coalescing surviving ranges into " + s3w + " window on S3 (" + C["q6.windows"].text + " morsels on NVMe).",
        r: {
          file: ["run", "tested; file overlaps 1994"],
          zone: ["fire", C["q6.zones.skipped"].text + " of " + C["q6.zones.total"].text + " zones falsified"],
          s1: ["run", "per-field Indexed nodes carry exact counts"],
          s2: ["off", "no runtime filter on Q6"],
          s2b: ["run", C["q6.zones.contained"].text + " interior zones inside 1994"],
          s3: ["off", "SUM(a * b) uses Emit::Project"],
          s4: ["run", "surviving rows leased"],
          start: ["fire", "EWMA filter order + Dict pushdown on " + C["q6.zones.kept"].text + " zones"],
          dfstats: ["off", "filtered SUM(a * b) requires scan"],
          agg: ["off", "product expression stays in host"]
        } },
      q5: { title: "TPC-H Q5",
        head: C["q5.s3.vx_zones"].text + " Vortex zones pruned mid-flight",
        note: "Hash joins publish narrowing key bounds into DynamicFilter while workers step, pruning " + C["q5.s3.vx_zones"].text + " Vortex zones and " + C["q5.s3.pq_rgs"].text + " Parquet row groups.",
        r: {
          file: ["run", "runs on tables with static predicates"],
          zone: ["run", "static date bounds prune upfront"],
          s1: ["run", "static checks run per Scout"],
          s2: ["fire", C["q5.s3.vx_zones"].text + " VX zones / " + C["q5.s3.pq_rgs"].text + " PQ RGs pruned"],
          s2b: ["run", "checked on surviving zones"],
          s3: ["off", "join feeds upstream aggregate"],
          s4: ["run", "surviving ranges leased"],
          start: ["fire", "reloads DynamicFilter; filters surviving rows"],
          dfstats: ["off", "aggregate sits above 6-way join"],
          agg: ["off", "aggregate sits above join"]
        } },
      cb: { title: "ClickBench Q0",
        head: "exact footer row count answers in " + C["cb.q0.1m.gets"].text + " GETs",
        note: "DataFusion's AggregateStatistics rule consumes Precision::Exact row count from the warm footer; zero data segments are read.",
        r: {
          file: ["off", "no filter"],
          zone: ["off", "no filter"],
          s1: ["off", "no Scan started"],
          s2: ["off", "no Scan started"],
          s2b: ["off", "no Scan started"],
          s3: ["off", "answered before Scan"],
          s4: ["off", "no Scan started"],
          start: ["off", "no Scan started"],
          dfstats: ["fire", "COUNT(*) answered in " + C["cb.q0.1m.gets"].text + " GETs"],
          agg: ["off", "already folded by statistics rule"]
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
          { label: "Primary win", value: q.head, claim: true },
          { note: q.note }
        ]);
        return;
      }
      var res = q.r[d.id];
      Fig.readout(ctx.readout, [
        { label: "Stage", value: d.name },
        { label: "On " + q.title, value: res[1], claim: res[0] === "fire" },
        { label: "Consults", value: d.reads },
        { note: d.what + " Code: " + d.sym + "." }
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
      { label: "prunes or answers this query", cls: "is-claim" },
      { label: "active stage", cls: "is-keep" },
      { label: "not reached", pattern: "hatch" }
    ]);
    return draw;
  });

  // ------------------------------------------------------------------ F2.4 fig-runtime-filter
  var RF_ZONES = [[5, 22], [12, 30], [20, 41], [64, 86], [28, 47], [70, 90], [3, 18], [76, 97], [35, 56], [58, 78], [44, 63], [50, 72], [38, 52], [46, 58]];
  var RF_FATE = [["read0", 0], ["read0", 0], ["read", 1], ["pruned", 1], ["read", 1], ["pruned", 1], ["pruned", 1], ["pruned", 1], ["read", 2], ["pruned", 2], ["read", 2], ["read", 2], ["read", 2], ["read", 2]];
  var RF_STEPS = [
    { gen: 0, bounds: null, note: "Generation 0: build side still running; workers read the first two zones." },
    { gen: 1, bounds: [40, 60], note: "Generation 1: hash join publishes [40, 60]; four of the next six zones miss the range and drop unread." },
    { gen: 2, bounds: [44, 52], note: "Generation 2: TopK or second join tightens bounds to [44, 52]; bounds only narrow monotonically." }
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
        { label: "Generation", value: String(s.gen) },
        { label: "Zones read", value: (c.read0 + c.read) + " of " + RF_ZONES.length },
        { label: "Dropped unread", value: String(c.pruned), claim: true },
        { note: s.note }
      ]);
    }
    Fig.legend(ctx.root, [
      { label: "read before publication", cls: "is-keep" },
      { label: "read after overlapping range", cls: "is-claim" },
      { label: "dropped unread", cls: "is-skip" },
      { label: "published range", cls: "is-pair" }
    ]);
    var ready = false;
    Fig.stepper(ctx.root, { steps: RF_STEPS.length, initial: "last", interval: 1400, onStep: function (i) { step = i; if (ready) draw(); } });
    ready = true;
    return draw;
  });

  // ------------------------------------------------------------------ F2.5 fig-agg-ladder
  var CELLS = ["statistics", "small child", "encoded column", "decoded rows"];
  var CELLS_SHORT = ["stats", "child", "encoded", "decoded"];
  var RUNGS = [
    { n: 1, name: "Answer from statistics", ex: "COUNT(*) · MIN/MAX/SUM on satisfied zones", built: true, fill: 1,
      status: "built (Emit::Aggregate + AggregateFnRef)",
      how: "Exact zone statistics fold directly into AccumulatorRef via AggregateFnRef::can_satisfy with zero leaf segment reads." },
    { n: 2, name: "Answer from a small child", ex: "COUNT(DISTINCT dict_col) · SUM(list_lengths)", built: false, fill: 2,
      status: "roadmap",
      how: "Reads only dictionary values or list offsets without touching codes or payload elements." },
    { n: 3, name: "Aggregate on encoded data", ex: "SUM(qty) over FoR / run-end codes", built: false, fill: 3,
      status: "roadmap",
      how: "Sums compressed residuals or run lengths directly without materializing flat arrays." },
    { n: 4, name: "Decode, aggregate in host", ex: "SUM(l_extendedprice * l_discount)", built: true, fill: 4,
      status: "built (Emit::Project fallback)",
      how: "Workers emit pruned, late-materialized batches and the host query engine computes arbitrary aggregate expressions." }
  ];
  Fig.mount("fig-agg-ladder", function (ctx) {
    var C = ctx.data.canon;
    function show(r) {
      if (!r) {
        Fig.readout(ctx.readout, [
          { label: "Built", value: "rungs 1 and 4" },
          { label: "ClickBench Q0 (rung 1)", value: C["cb.q0.1m.gets"].text + " GETs", claim: true },
          { note: "Emit::Aggregate folds satisfied zones at rung 1 and scans boundary fringe zones at rung 4." }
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
      { label: "statistics only (built)", cls: "is-claim" },
      { label: "decoded fallback (built)", cls: "is-keep" },
      { label: "roadmap", pattern: "hatch" },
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
        if (narrow) el("text", { x: W, y: y + 18, "text-anchor": "end", text: r.built ? "built" : "roadmap" }, g);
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
