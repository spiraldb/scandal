// interface.html figures: F3.1 fig-plan-tree, F3.2 fig-pull-loop, F3.3 fig-request-anatomy.
// F3.1 shows the plans three lowerers build for Q6's columns side by side (stacked when narrow);
// the control highlights one node kind across all three trees.
(function () {
  "use strict";

  // Shorten an SVG <text> to maxW pixels with an ellipsis. No-op where text cannot be measured.
  function fit(t, maxW) {
    if (!t.getComputedTextLength) return t;
    var s = t.textContent;
    if (maxW <= 0) { t.textContent = ""; return t; }
    if (t.getComputedTextLength() <= maxW) return t;
    while (s.length > 1 && t.getComputedTextLength() > maxW) { s = s.slice(0, -1); t.textContent = s + "…"; }
    return t;
  }
  function onSelect(root, fn) { root.addEventListener("fig:select", function (ev) { fn(ev.detail ? ev.detail._d : null); }); }

  // ------------------------------------------------------------------ F3.1 fig-plan-tree
  // Per highlightable kind: the core routine that serves it, and each format's implementation.
  var KINDS = {
    Indexed: { core: "Worker::expand_scout binds each conjunct's falsify and satisfy expressions to the zone statistics the source returns, then drops or proves zones.",
      vortex: "VortexZoneSource", parquet: "ParquetZoneSource", duckdb: "DuckDbRowGroupEvidence" },
    Dict: { core: "Worker::queue_dict_values_compute filters the dictionary values first, then skips the codes or reads only what it must.",
      vortex: "dictionary layout (two flat leaves)", parquet: "ParquetDictValuesLeaf + ParquetDictCodesLeaf", duckdb: "none: dictionary segments decode flat" },
    Lazy: { core: "The worker expands it with LazyNode::expand_query, passing the whole request so the format can prune while it expands.",
      vortex: "VortexLazyTableFile, for a table of unopened files", parquet: "ParquetLazyFileNode, when files open lazily", duckdb: "DuckDbLazyRowGroup" },
    Deleted: { core: "The worker subtracts the DeleteSource's rows before anything below is fetched.",
      vortex: "SelectionDeleteSource, for row selections", parquet: "none of its own; Iceberg wraps data files", duckdb: "DuckDbDeleteSource" },
    Leaf: { core: "The worker collects LeafNode::reads from every leaf into one I/O scheduler, then calls decode on the returned buffers.",
      vortex: "VortexFlatLeaf", parquet: "ParquetColumnChunk and the dictionary leaves", duckdb: "DuckDbColumnLeaf" }
  };
  // n: [kind, label, impl, children?, flag?]; flag "out" = never lowered, "more" = condensed siblings.
  function vxField(name, inner) { return ["Indexed", name + " zone map", "VortexZoneSource", [inner]]; }
  var VX_LEAF = ["Leaf", "flat segment", "VortexFlatLeaf"];
  var FORMATS = [
    { id: "vortex", title: "Vortex",
      root: ["Sequence", "row windows, built on demand", "VortexStructSequence", [
        ["Struct", "one window · 4 of 15", "VortexFieldTable", [
          vxField("l_shipdate", VX_LEAF),
          vxField("l_discount", ["Dict", "codes + values", "core", [["Leaf", "codes", "VortexFlatLeaf"], ["Leaf", "values", "VortexFlatLeaf"]]]),
          vxField("l_quantity", VX_LEAF),
          vxField("l_extendedprice", VX_LEAF),
          ["", "11 fields never lowered", "", null, "out"]
        ]],
        ["Struct", "other windows, same shape", "VortexFieldTable", null, "more"]
      ]] },
    { id: "parquet", title: "Parquet",
      root: ["Concat", "surviving row groups", "core", [
        ["Indexed", "row group · page zones", "ParquetZoneSource", [
          ["Struct", "4 of 15 chunks", "ParquetRowGroupFieldTable", [
            ["Leaf", "l_shipdate", "ParquetColumnChunk"],
            ["Dict", "l_discount", "core", [["Leaf", "codes · data pages", "ParquetDictCodesLeaf"], ["Leaf", "values · dict page", "ParquetDictValuesLeaf"]]],
            ["Leaf", "l_quantity", "ParquetColumnChunk"],
            ["Leaf", "l_extendedprice", "ParquetColumnChunk"],
            ["", "11 chunks never lowered", "", null, "out"]
          ]]
        ]],
        ["Indexed", "other row groups, same shape", "ParquetZoneSource", null, "more"]
      ]] },
    { id: "duckdb", title: ".duckdb",
      root: ["Concat", "row groups", "core", [
        ["Deleted", "row group, if rows deleted", "DuckDbDeleteSource", [
          ["Indexed", "row-group statistics", "DuckDbRowGroupEvidence", [
            ["Struct", "4 of 15 columns", "DuckDbFieldTable", [
              ["Leaf", "l_shipdate", "DuckDbColumnLeaf"],
              ["Leaf", "l_discount · decoded flat", "DuckDbColumnLeaf"],
              ["Leaf", "l_quantity", "DuckDbColumnLeaf"],
              ["Leaf", "l_extendedprice", "DuckDbColumnLeaf"],
              ["", "11 columns never lowered", "", null, "out"]
            ]]
          ]]
        ]],
        ["Lazy", "row group not yet read", "DuckDbLazyRowGroup", null, "more"]
      ]] }
  ];

  Fig.mount("fig-plan-tree", function (ctx) {
    var cur = "Indexed";
    var seg = Fig.seg(ctx.controls, function (v) { cur = v; draw(); });
    cur = seg.value() || cur;
    var hatch = null;
    Fig.legend(ctx.root, [
      { label: "the highlighted kind", cls: "is-claim" },
      { label: "other nodes", cls: "is-keep" },
      { label: "never lowered", pattern: "hatch" }
    ]);
    function show(d) {
      var k = KINDS[cur];
      if (!d) {
        Fig.readout(ctx.readout, [
          { label: "Vortex", value: k.vortex, claim: true },
          { label: "Parquet", value: k.parquet, claim: true },
          { label: ".duckdb", value: k.duckdb, claim: true },
          { note: "One routine for all three: " + k.core }
        ]);
        return;
      }
      if (d.flag === "out") {
        Fig.readout(ctx.readout, [{ label: d.fmt, value: d.label }, { note: "A column outside the projection and filter masks never becomes a node: no statistics decoded, no read issued." }]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: "Format", value: d.fmt },
        { label: "Node", value: d.kind, claim: d.kind === cur },
        { label: "Implemented by", value: d.impl === "core" ? "the core (no trait)" : d.impl },
        { note: d.label + (d.flag === "more" ? ". Repeated siblings are condensed into this one node." : ".") }
      ]);
    }
    onSelect(ctx.root, show);
    function rowsOf(f) {
      var rows = [];
      (function walk(n, depth, parent) {
        var r = { kind: n[0], label: n[1], impl: n[2], flag: n[4] || "", depth: depth, parent: parent, fmt: f.title };
        rows.push(r);
        (n[3] || []).forEach(function (c) { walk(c, depth + 1, r); });
      })(f.root, 0, null);
      return rows;
    }
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      hatch = Fig.pattern(el, "hatch");
      var stacked = H > 700, pad = 6, head = 22, gap = 14;
      var all = FORMATS.map(rowsOf);
      var maxRows = Math.max.apply(null, all.map(function (r) { return r.length; }));
      var totalRows = all.reduce(function (a, r) { return a + r.length; }, 0);
      var rh = stacked ? Math.min(28, (H - 3 * (head + gap)) / totalRows) : Math.min(28, (H - head - pad) / maxRows);
      var colW = stacked ? W - 2 * pad : (W - 2 * pad - 2 * gap) / 3;
      var ind = colW < 260 ? 10 : 14;
      var groups = [];
      var yCursor = 0;
      FORMATS.forEach(function (f, fi) {
        var x0 = stacked ? pad : pad + fi * (colW + gap);
        var y0 = stacked ? yCursor : 0;
        el("text", { x: x0, y: y0 + 15, "class": "strong", text: f.title });
        var rows = all[fi];
        rows.forEach(function (r, i) {
          r.x = x0 + r.depth * ind; r.y = y0 + head + i * rh;
          if (r.parent) {
            var px = r.parent.x + 6, py = r.parent.y + rh - 4, cy = r.y + rh / 2 - 1;
            el("path", { d: "M" + px + "," + py + "V" + cy + "H" + (r.x - 1), "class": "rule" });
          }
          var hit = r.kind === cur;
          var g = el("g", { "aria-label": f.title + ": " + (r.kind || "not lowered") + ", " + r.label, role: "img" });
          var bw = x0 + colW - r.x;
          el("rect", { x: r.x, y: r.y + 2, width: bw, height: rh - 5, rx: 2, "pointer-events": "all",
            "class": "stroke " + (r.flag === "out" ? "is-muted dashed" : hit ? "is-claim" : "is-keep"), "stroke-width": hit ? 2 : 1 }, g);
          if (r.flag === "out") el("rect", { x: r.x + 4, y: r.y + rh / 2 - 4.5, width: 8, height: 8, fill: hatch }, g);
          else el("rect", { x: r.x + 4, y: r.y + rh / 2 - 4.5, width: 8, height: 8, rx: 1, "class": hit ? "is-claim" : "is-keep" }, g);
          var tx = r.x + 16, ty = r.y + rh / 2 + 3.5, kw = 0;
          if (r.kind) {
            var kt = el("text", { x: tx, y: ty, "class": "strong", text: r.kind }, g);
            kw = (kt.getComputedTextLength ? kt.getComputedTextLength() : r.kind.length * 7) + 6;
          }
          fit(el("text", { x: tx + kw, y: ty, text: r.label }, g), bw - 20 - kw);
          g._d = r;
          groups.push(g);
        });
        yCursor = y0 + head + rows.length * rh + gap;
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F3.2 fig-pull-loop
  // from/to index the lifelines: 0 host (the engine's thread or task), 1 scan worker, 2 I/O scheduler + host I/O.
  var MSGS = [
    { from: 0, to: 1, label: "drive → poll", sym: "Worker::drive, Worker::poll", what: "The host calls drive on its thread. Drive calls poll, which walks the plan, checks zone evidence and works out which rows each leaf needs." },
    { from: 1, to: 2, label: "queue reads", sym: "LeafNode::reads → IoScheduler", what: "Byte ranges from every leaf the worker will touch go to the scheduler, merged across columns. Nothing has been fetched yet." },
    { from: 1, to: 0, label: "Compute(work)", sym: "Step::Compute(ComputeWork)", claim: true, what: "Poll hands out a unit of pure CPU work that holds its own buffers and does no I/O. The worker decides what to compute; the host decides where." },
    { from: 0, to: 2, label: "kick_io", sym: "WorkerExecutor::kick_io", what: "Before running the work, drive calls the host's kick_io, which starts the queued reads on the engine's runtime. The next wave is in flight during this decode." },
    { from: 0, to: 0, label: "execute", sym: "WorkerExecutor::execute_compute", what: "The host runs the work: inline by default, or on any pool it chooses by overriding one method. Every host today runs it inline." },
    { from: 0, to: 1, label: "complete(result)", sym: "Worker::complete", what: "The result goes back to the worker. It may produce a batch, narrow a filter or unlock the next wave of reads." },
    { from: 1, to: 0, label: "Blocked(waiter)", sym: "DriveStep::Blocked", claim: true, what: "The next unit needs bytes that are still in flight. The worker returns at once with a waiter; it never sleeps, spawns or blocks." },
    { from: 2, to: 0, label: "wake", sym: "Waiter → Waker::wake", what: "When the bytes land, the waker the host registered on the waiter fires, and the engine schedules the task again." },
    { from: 0, to: 1, label: "drive → poll", sym: "Worker::drive", what: "The same worker resumes where it stopped, with its buffers present." },
    { from: 1, to: 0, label: "Batch(array)", sym: "DriveStep::Batch", what: "A Vortex array comes back. The host converts it to the engine's vector format at this edge." }
  ];
  Fig.mount("fig-pull-loop", function (ctx) {
    var LANES = ["Host (engine thread or task)", "Scan worker", "I/O scheduler and host I/O"];
    var SHORT = ["Host", "Worker", "I/O"];
    function show(m) {
      if (!m) {
        Fig.readout(ctx.readout, [
          { label: "The core", value: "owns no thread", claim: true },
          { note: "Two hand-offs keep it that way: CPU work goes out as Compute for the host to run, and waiting goes out as Blocked for the host to schedule around." }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: "Message", value: m.label, claim: !!m.claim },
        { label: "In the code", value: m.sym },
        { note: m.what }
      ]);
    }
    onSelect(ctx.root, show);
    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var narrow = W < 520, names = narrow ? SHORT : LANES;
      var xs = [W * (narrow ? 0.14 : 0.16), W * 0.52, W * (narrow ? 0.88 : 0.86)];
      var top = 30, bot = H - 8, step = (bot - top - 8) / MSGS.length;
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
          // self-loop drawn to the right of the lifeline
          el("path", { d: "M" + x1 + "," + (y - 6) + "h22v12h-18", "class": cls, "stroke-width": sw }, g);
          el("path", { d: "M" + (x1 + 4) + "," + (y + 2) + "l-5,4l5,4z", "class": m.claim ? "is-claim" : "is-keep" }, g);
          el("text", { x: x1 + 28, y: y + 4, "class": "ink", text: m.label }, g);
        } else {
          var dir = x2 > x1 ? 1 : -1;
          el("line", { x1: x1, x2: x2 - dir * 6, y1: y, y2: y, "class": cls, "stroke-width": sw }, g);
          el("path", { d: "M" + (x2 - dir * 7) + "," + (y - 4) + "L" + x2 + "," + y + "L" + (x2 - dir * 7) + "," + (y + 4) + "z", "class": m.claim ? "is-claim" : "is-keep" }, g);
          fit(el("text", { x: (x1 + x2) / 2, y: y - 5, "text-anchor": "middle", "class": m.claim ? "strong" : "ink", text: m.label }, g), Math.abs(x2 - x1) - 10);
        }
        el("text", { x: 2, y: y + 4, "class": "mono", text: String(i + 1) }, g);
        g._d = m;
        return g;
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    };
  });

  // ------------------------------------------------------------------ F3.3 fig-request-anatomy
  // Each clause: where it ends up. side "above" = stays in the query engine, "below" = pushed down.
  var QUERIES = [
    { title: "TPC-H Q6", sub: "aggregate over an expression",
      above: [{ sql: "SUM(l_extendedprice * l_discount)", to: "stays in DataFusion", detail: "DataFusion sums the rows the scan returns. The aggregate rule that could fold it into the scan is opt-in, and the headline runs install no optimizer rules." }],
      below: [
        { sql: "FROM lineitem", to: "Scan driver, unordered", detail: "The table provider opens the file into a plan and starts a Scan with no ordering contract." },
        { sql: "l_extendedprice, l_discount", to: "projection mask, Emit::Project", detail: "Named columns become a projection mask. With the three filter columns, the scan touches 4 of 15." },
        { sql: "l_shipdate >= … AND l_shipdate < …", to: "2 conjuncts", detail: "Each comparison is a conjunct with its own falsify and satisfy expression over zone statistics." },
        { sql: "l_discount BETWEEN 0.05 AND 0.07", to: "2 conjuncts", detail: "BETWEEN lowers to two comparisons on one column." },
        { sql: "l_quantity < 24", to: "1 conjunct", detail: "The fifth conjunct. All five are reported to DataFusion as exact, so it adds no filter of its own." }
      ] },
    { title: "ClickBench Q0", sub: "aggregate with no filter",
      above: [{ sql: "COUNT(*)", to: "answered by DataFusion's statistics rule", claim: true, detail: "DataFusion's own AggregateStatistics rule replaces the count with the exact row count the operator reports. No column is fetched and no scan starts." }],
      below: [
        { sql: "FROM hits", to: "statistics: exact row count, no Scan started", detail: "The row count comes from the footer the provider read and cached when the table was registered, so the query itself issues no data read." }
      ] }
  ];
  Fig.mount("fig-request-anatomy", function (ctx) {
    var C = ctx.data.canon;
    var q0gets = C["cb10m.s3.q0.gets"] ? C["cb10m.s3.q0.gets"].text : "0";
    Fig.legend(ctx.root, [
      { label: "pushed to the scan", cls: "is-claim" },
      { label: "stays in the query engine", cls: "is-keep" }
    ]);
    function show(d) {
      if (!d) {
        Fig.readout(ctx.readout, [
          { label: "Q6 pushed", value: "2 columns, 5 conjuncts" },
          { label: "Q6 kept above", value: "SUM over a product" },
          { label: "Q0 answered by", value: "DataFusion, from the exact row count", claim: true },
          { label: "Q0 data GETs", value: q0gets, claim: true }
        ]);
        return;
      }
      Fig.readout(ctx.readout, [
        { label: "Clause", value: d.sql },
        { label: "Becomes", value: d.to, claim: d.side === "below" },
        { note: d.detail }
      ]);
    }
    onSelect(ctx.root, show);
    return function draw() {
      var el = Fig.svg(ctx.stage), W = el.w;
      var side = W >= 640, gap = 20, pad = 8;
      var pw = side ? (W - gap - 2 * pad) / 2 : W - 2 * pad;
      var rh = 38, head = 44, lineGap = 30;
      var groups = [];
      var y0 = 0;
      QUERIES.forEach(function (q, qi) {
        var x = pad + (side ? qi * (pw + gap) : 0);
        var y = (side ? 0 : y0) + 16;
        el("text", { x: x, y: y, "class": "strong", text: q.title });
        fit(el("text", { x: x + (q.title.length * 7.2) + 10, y: y, text: q.sub }), pw - q.title.length * 7.2 - 12);
        y += head - 16;
        var nAbove = side ? Math.max(QUERIES[0].above.length, QUERIES[1].above.length) : Math.max(1, q.above.length);
        function row(c, yy, where) {
          var g = el("g", { "aria-label": c.sql + ": " + c.to, role: "img" });
          el("rect", { x: x, y: yy, width: pw, height: rh - 6, rx: 2, "class": "stroke is-keep", "pointer-events": "all" }, g);
          el("rect", { x: x + 6, y: yy + (rh - 6) / 2 - 4, width: 8, height: 8, rx: 1, "class": where === "below" ? "is-claim" : "is-keep" }, g);
          fit(el("text", { x: x + 20, y: yy + 13, "class": "mono ink", text: c.sql }, g), pw - 26);
          fit(el("text", { x: x + 20, y: yy + 27, "class": c.claim ? "strong" : null, text: "→ " + c.to }, g), pw - 26);
          g._d = { sql: c.sql, to: c.to, detail: c.detail, side: where };
          groups.push(g);
        }
        q.above.forEach(function (c, i) { row(c, y + i * rh, "above"); });
        y += nAbove * rh + lineGap / 2;
        el("line", { x1: x, x2: x + pw, y1: y, y2: y, "class": "line is-keep dashed", "stroke-width": 1.25 });
        el("text", { x: x + pw, y: y - 4, "text-anchor": "end", text: "query engine" });
        el("text", { x: x + pw, y: y + 13, "text-anchor": "end", text: "ScanDAL" });
        y += lineGap / 2 + 6;
        q.below.forEach(function (c, i) { row(c, y + i * rh, "below"); });
        y0 = y + q.below.length * rh + 14;
      });
      Fig.selectable(ctx.root, groups);
      show(null);
    };
  });
})();
