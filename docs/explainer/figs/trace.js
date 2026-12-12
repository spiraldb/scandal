// Worked schedules in milliseconds. Events use [start, end, kind, label, detail].
// A zero-duration event is a decision, never a short transfer.
Fig.mount("fig-timeline", function (ctx) {
  var traces = {
    revenue: [
      [0, 0, 2, "Skip H", "Manifest · UK only\nRequired country · US\nNo footer requested"],
      [0, 1, 1, "Fold B", "Positions 2 and 3 · both pass\nExact product sum · 18,750\nPrice reads · none"],
      [0, 4, 0, "Filter input", "P · [0, 17) · 17 bytes\nCodes, quantity, validity\nSubscriber · C and D masks"],
      [4, 5, 1, "Masks", "C · keep 5\nD · no match\nRelease input, retain 20"],
      [5, 9, 0, "Price", "P · [64, 72) · 8 bytes\nTriggered by C’s mask\n500 for position 5"],
      [9, 10, 1, "Finish", "500 × 20 = 10,000\nMerge with 18,750\nOutput · 28,750"]
    ],
    rank: [
      [0, 8, 0, "H payload", "H · [0, 3456)\nAll 96 winners guaranteed\nIDs and descriptions"],
      [0, 4, 0, "P scores", "P · [120, 152) · 32 bytes\nEight scores\nFour places remain"],
      [4, 5, 1, "Rank", "Keep 6, 5, 3, 7\nCutoff · 70\nUnlock two gathers"],
      [5, 9, 0, "P IDs", "P · [100, 120) · 20 bytes\n16 useful + 4 gap\nCustomer IDs"],
      [5, 10, 0, "P text", "P · [256, 416) · 160 bytes\n128 useful + 32 gap\nFour descriptions"],
      [10, 11, 1, "Reorder", "File order · 3, 5, 6, 7\nGather · 2, 1, 0, 3\nDeliver after H"]
    ],
    join: [
      [0, 4, 0, "P keys", "P · [88, 120) · 32 bytes\nHold keys for projection\nBuild side separate"],
      [3, 3, 2, "Skip H", "Complete set · 10, 40\nH contains only 50\nDrop pending H requests"],
      [4, 5, 1, "Probe", "Test membership\nKeep 0, 2, 5, 6\nFour candidates"],
      [5, 9, 0, "Prefix", "P · [0, 88) · 88 bytes\nCodes, quantity, price\nLive during prefix read · 120 bytes"],
      [9, 13, 0, "Score + text", "P · [120, 152), [160, 192)\nP · [224, 256)\n96 bytes + keys · peak 128 bytes"],
      [13, 17, 0, "Last text", "P · [320, 384) · 64 bytes\nPositions 5 and 6\nRelease after gathering"],
      [17, 18, 1, "Join", "Engine attaches customers\n10, 10, 10, 40\nFour joined rows"]
    ],
    wide: [
      [0, 1, 1, "Footer", "orders-0042.parquet\nEvaluate quantity > 10\nInspect groups 17 and 18"],
      [1, 1, 2, "Skip 17", "Footer · max(quantity) = 8\nGroup 17 cannot pass\n4.2 MiB avoided (estimate)"],
      [1, 5, 0, "Group 18", "Read pages of quantity\nGroup 18 straddles 10\nFilter still required"],
      [5, 7, 1, "Filter", "1,284 rows survive\nSix description page ranges\nTrigger projection"],
      [7, 15, 0, "Read 1842", "orders-0042.parquet\nDescription · 8.2–9.4 MiB (rounded)\n6 pages · 84 KiB gap · 5 GETs saved"],
      [15, 17, 1, "Project", "Gather 1,284 descriptions\nReturn projection\nRelease shared input"]
    ]
  };
  var selected = 4;
  var choice = Fig.seg(ctx.controls, function () { selected = 4; draw(); });
  var colors = ["is-series-1", "is-series-2", "is-keep"];
  Fig.legend(ctx.root, [{ label: "Read", cls: colors[0] }, { label: "CPU", cls: colors[1] }, { label: "Decision", cls: colors[2] }]);
  function draw() {
    var rows = traces[choice.value()], end = rows[rows.length - 1][1];
    var el = Fig.svg(ctx.stage), x = Fig.scale.linear([0, end], [96, el.w - 10]);
    var pitch = 212 / rows.length, groups = [];
    function select(i) {
      selected = i;
      groups.forEach(function (g, k) {
        g.setAttribute("aria-pressed", String(i === k));
        g.querySelector("text").setAttribute("class", i === k ? "strong" : "ink");
        g.lastChild.setAttribute("opacity", i === k ? 1 : 0.55);
      });
      var row = rows[i];
      ctx.root.querySelector("[data-detail]").textContent = row[4];
      Fig.readout(ctx.readout, [{ label: "Event", value: row[3], claim: true },
        { label: "Time", value: (row[0] === row[1] ? row[0] : row[0] + "–" + row[1]) + " ms" }]);
    }
    [0, end / 2, end].forEach(function (t, i) {
      el("line", { x1: x(t), x2: x(t), y1: 8, y2: 220, "class": "rule dashed" });
      el("text", { x: x(t), y: 239, "text-anchor": ["start","middle","end"][i], text: t + " ms" });
    });
    rows.forEach(function (r, i) {
      var y = 8 + (i + 0.5) * pitch;
      var g = el("g", { tabindex: 0, role: "button", "aria-label": r[3], "data-sel": "" });
      groups.push(g);
      el("rect", { x: 2, y: y - 14, width: el.w - 4, height: 28, fill: "transparent" }, g);
      el("text", { x: 7, y: y + 4, text: r[3] }, g);
      if (r[0] === r[1]) el("circle", { cx: x(r[0]), cy: y, r: 6, "class": colors[r[2]] }, g);
      else el("rect", { x: x(r[0]), y: y - 8, width: x(r[1]) - x(r[0]), height: 16, rx: 2, "class": colors[r[2]] }, g);
      g.addEventListener("click", function () { select(i); });
      g.addEventListener("keydown", function (e) {
        if (e.key === "Enter" || e.key === " ") { e.preventDefault(); select(i); }
      });
    });
    select(selected);
  }
  return draw;
});
