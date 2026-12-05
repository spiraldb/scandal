// interface.html figures: F3.1 fig-plan-tree, F3.2 fig-pull-loop, F3.3 fig-request-anatomy.
// F3.1 keeps the interaction of the old plan lab (pick a format, inspect a node) and replaces its
// content with the plan shapes the lowerers produce at a814d0b.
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

  // ------------------------------------------------------------------ F3.1 fig-plan-tree
  // Node kinds: what backs each one and what the engine does with it.
  var KINDS = {
    Concat: { group: "structure", trait: "none (enum variant)", impl: "any lowerer that splits rows into consecutive ranges",
      does: "Children cover consecutive row ranges. Workers claim children one at a time and steal from each other." },
    Struct: { group: "structure", trait: "FieldTable", impl: "VortexFieldTable, ParquetRowGroupFieldTable",
      does: "Asks the field table for child plans of the named columns only." },
    Zoned: { group: "wrapper", trait: "ZoneSource", impl: "VortexZoneSource, VortexFileZoneSource, VortexWindowZoneStats, ParquetZoneSource",
      does: "Reads zone bounds, statistics and summaries, drops or folds zones, then descends into the data child." },
    Deleted: { group: "wrapper", trait: "DeleteSource", impl: "PosDeleteSource (positional deletes, deletion vectors)",
      does: "Subtracts the deleted rows before anything below is fetched. A preloaded mask is used directly; a fetch that is still pending or fails on its one poll is dropped, and those deleted rows stay in the output." },
    Dict: { group: "encoding", trait: "none (two child plans)", impl: "DictLowerer, Parquet dictionary pages",
      does: "Can evaluate a filter on the values child first and skip the codes child when no value passes." },
    Lazy: { group: "deferred", trait: "LazyNode", impl: "VortexLazyFileNode, ParquetLazyFileNode, IcebergSnapshotNode",
      does: "Nothing in the scan worker. The host adapter or the splitter calls expand and replaces the node." },
    Leaf: { group: "data", trait: "LeafNode", impl: "VortexFlatLeaf, ParquetColumnChunk",
      does: "Lists the byte ranges for a row set, then decodes the returned buffers into an array." },
    Nested: { group: "data", trait: "NestedNode", impl: "no live lowerer; only an uncalled Parquet helper builds one",
      does: "Would execute a whole nested column for a row set in one call. At this commit Vortex lists and Parquet nested columns lower to leaves." }
  };
  // t: [kind, label, state, children?]; state "q6" = on Q6's path, "in" = in the plan, "out" = not lowered or pruned.
  function field(name, enc, state) {
    return ["Zoned", name + " · zone source reports counts", state, [enc]];
  }
  var TREES = {
    vortex: {
      note: "Q6 on the Vortex file on simulated S3, as the DataFusion adapter hands it to the Scan driver: one struct over the 1,146,880 surviving rows. On local disk the root is a concat of 70 such structs of 16,384 rows.",
      root: ["Struct", "the surviving rows as one window · 4 of 15 fields lowered", "q6", [
          field("l_shipdate", ["Leaf", "flat segment", "q6"], "q6"),
          field("l_discount", ["Dict", "codes + values", "q6", [["Leaf", "codes", "q6"], ["Leaf", "values (shared across windows)", "q6"]]], "q6"),
          field("l_quantity", ["Leaf", "flat segment", "q6"], "q6"),
          field("l_extendedprice", ["Leaf", "flat segment", "q6"], "q6"),
          ["Struct", "11 other fields: never lowered", "out", null, "none"]
      ]]
    },
    parquet: {
      note: "Q6 on the Parquet file. Row groups carry the zone source; zones are page-level intervals.",
      root: ["Concat", "row groups that survive footer statistics", "q6", [
        ["Zoned", "one row group · zones cut at page boundaries", "q6", [
          ["Struct", "row group · 4 of 15 column chunks lowered", "q6", [
            ["Leaf", "l_shipdate column chunk", "q6"],
            ["Dict", "l_discount · dictionary page + data pages", "q6", [["Leaf", "codes (data pages)", "q6"], ["Leaf", "values (dictionary page)", "q6"]]],
            ["Leaf", "l_quantity column chunk", "q6"],
            ["Leaf", "l_extendedprice column chunk", "q6"],
            ["Struct", "11 other column chunks: never lowered", "out", null, "none"]
          ]]
        ]],
        ["Zoned", "the other surviving row groups, same shape", "in"]
      ]]
    },
    iceberg: {
      note: "An Iceberg snapshot in the in-memory model. No Q6 path: the model has no lineitem table.",
      root: ["Lazy", "snapshot · expanded by its caller before the scan", "in", [
        ["Concat", "data files that survive file-level min/max", "in", [
          ["Deleted", "data file with positional deletes", "in", [
            ["Struct", "the data file's own plan (Vortex or Parquet)", "in", [["Leaf", "column data", "in"]]]
          ]],
          ["Struct", "data file with no deletes", "in"],
          ["Struct", "pruned data files: no data read, no delete read", "out", null, "none"]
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
        var items = [{ label: "Node kinds", value: "8, of which 7 are emitted" }, { label: "Traits behind them", value: "6" }];
        if (cur !== "iceberg") items.push({ label: "Q6 fields lowered", value: C["q6.columns_touched"].text + " of " + C["lineitem.columns"].text, claim: true });
        items.push({ note: t.note });
        Fig.readout(ctx.readout, items);
        return;
      }
      var k = KINDS[d.kind];
      Fig.readout(ctx.readout, [
        { label: "Node", value: d.kind + " (" + k.group + ")", claim: d.state === "q6" },
        { label: "Backed by", value: d.noTrait ? "nothing: not in the plan" : k.trait },
        { note: d.noTrait ? d.label + "." : k.does + " Implemented by: " + k.impl + "." }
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
      var traitW = W >= 620 ? 120 : 0;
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

  // ------------------------------------------------------------------ F3.2 fig-pull-loop
  // from/to index the lifelines: 0 host stream (polled by the engine), 1 scan worker, 2 I/O scheduler + pump.
  var MSGS = [
    { from: 0, to: 1, label: "step(now_ns)", sym: "Worker::step", what: "The host stream calls step on each worker in turn. The clock value only feeds timing statistics." },
    { from: 1, to: 2, label: "stage reads", sym: "Worker::submit_io", what: "The worker lists the byte ranges its rows need and hands them to the scheduler. No read has happened yet." },
    { from: 1, to: 0, label: "Blocked(waiter)", sym: "Progress::Blocked", claim: true, what: "The worker returns at once. The waiter is a handle the host can register a waker on." },
    { from: 0, to: 2, label: "drive reads, register waker", sym: "HostIoDriver::drive_async, Waiter::register", what: "The host starts the queued reads on the engine's own runtime, registers the task's waker on the waiter, and returns Pending to the engine." },
    { from: 2, to: 2, label: "reads complete", sym: "PhysicalRead → ReadResult", what: "GETs or preads finish. The scheduler stores the buffers and advances the waiter." },
    { from: 2, to: 0, label: "wake", sym: "Waker::wake", claim: true, what: "The engine's task is woken through the registered waker. Nothing polled in the meantime." },
    { from: 0, to: 1, label: "step(now_ns)", sym: "Worker::step", what: "The same worker resumes where it stopped, with its buffers present." },
    { from: 1, to: 0, label: "Batch(array)", sym: "Progress::Batch", what: "A Vortex array comes back. The host converts it to the engine's batch format at this edge." }
  ];
  Fig.mount("fig-pull-loop", function (ctx) {
    var LANES = ["Host stream (engine polls)", "Scan worker", "I/O scheduler and pump"];
    var SHORT = ["Host stream", "Worker", "I/O pump"];
    function show(m) {
      if (!m) {
        Fig.readout(ctx.readout, [
          { label: "A step", value: "never waits", claim: true },
          { note: "A step returns Batch, Yield, Blocked or Done. Blue marks the pair that replaces a blocking read: Blocked on the way out, a wake on the way back." }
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

  // ------------------------------------------------------------------ F3.3 fig-request-anatomy
  // Each clause: where it ends up. side "above" = stays in the query engine, "below" = pushed down.
  var QUERIES = [
    { title: "TPC-H Q6", sub: "aggregate over an expression",
      above: [{ sql: "SUM(l_extendedprice * l_discount)", to: "stays in DataFusion", detail: "DataFusion sums the rows the scan returns. The opt-in aggregate rule would take SUM only over a plain column, and Q6 sums a product." }],
      below: [
        { sql: "FROM lineitem", to: "Scan driver, unordered", detail: "The table provider opens the file into a plan and starts a Scan with no ordering contract." },
        { sql: "l_extendedprice, l_discount", to: "projection: 2 columns", detail: "Named columns become a projection mask. With the three filter columns, the scan touches 4 of 15." },
        { sql: "l_shipdate >= … AND l_shipdate < …", to: "2 conjuncts", detail: "Each comparison is a conjunct with its own falsify and satisfy expression over zone statistics." },
        { sql: "l_discount BETWEEN 0.05 AND 0.07", to: "2 conjuncts", detail: "BETWEEN lowers to two comparisons on one column." },
        { sql: "l_quantity < 24", to: "1 conjunct", detail: "The fifth conjunct. All five are reported to DataFusion as exact, so it adds no filter of its own." }
      ] },
    { title: "ClickBench Q0", sub: "aggregate with no filter",
      above: [{ sql: "COUNT(*)", to: "answered by DataFusion's statistics rule", claim: true, detail: "DataFusion's own AggregateStatistics rule replaces the count with the exact row count the operator reports. No column is fetched and no scan starts." }],
      below: [
        { sql: "FROM hits", to: "statistics: exact row count, no Scan started", detail: "The row count comes from the footer the provider read and cached when the table was registered, so the query itself issues no read." }
      ] }
  ];
  Fig.mount("fig-request-anatomy", function (ctx) {
    var C = ctx.data.canon;
    Fig.legend(ctx.root, [
      { label: "pushed to the scan engine", cls: "is-claim" },
      { label: "stays in the query engine", cls: "is-keep" }
    ]);
    function show(d) {
      if (!d) {
        Fig.readout(ctx.readout, [
          { label: "Q6 pushed", value: "2 columns, 5 conjuncts" },
          { label: "Q6 kept above", value: "SUM over a product" },
          { label: "Q0 answered by", value: "DataFusion, from the exact row count", claim: true },
          { label: "Q0 data GETs", value: C["cb.q0.1m.gets"].text, claim: true }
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
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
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
        if (!q.above.length) fit(el("text", { x: x + 6, y: y + 20, text: "nothing: the engine receives one finished row" }), pw - 10);
        q.above.forEach(function (c, i) { row(c, y + i * rh, "above"); });
        y += nAbove * rh + lineGap / 2;
        el("line", { x1: x, x2: x + pw, y1: y, y2: y, "class": "line is-keep dashed", "stroke-width": 1.25 });
        el("text", { x: x + pw, y: y - 4, "text-anchor": "end", text: "engine" });
        el("text", { x: x + pw, y: y + 13, "text-anchor": "end", text: "scan engine" });
        y += lineGap / 2 + 6;
        q.below.forEach(function (c, i) { row(c, y + i * rh, "below"); });
        y0 = y + q.below.length * rh + 14;
      });
      void H;
      Fig.selectable(ctx.root, groups);
      show(null);
    };
  });
})();
