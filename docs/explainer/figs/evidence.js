// Two controlled timing examples. A segment is a concurrent round or a transfer phase.
(function () {
  "use strict";
  function compare(ctx, labels, legend, model) {
    var input = ctx.controls.querySelector("input");
    var choice = Fig.seg(ctx.controls, draw);
    input.addEventListener("input", draw);
    Fig.legend(ctx.root, legend.map(function (label, i) {
      return { label: label, cls: "is-series-" + (i + 1) };
    }));
    function draw() {
      input.parentNode.querySelector("code").textContent = input.value;
      var rows = model(Number(choice.value()), Number(input.value));
      var el = Fig.svg(ctx.stage);
      var totals = rows.map(function (r) { return r.parts.reduce(function (a, b) { return a + b; }, 0); });
      var scale = (el.w - 24) / Math.max.apply(null, totals);
      rows.forEach(function (r, i) {
        var y = i * 96 + 26, x = 12;
        el("text", { x: x, y: y, text: labels[i], "class": "strong" });
        el("text", { x: el.w - 12, y: y, text: totals[i] + " ms", "class": "mono ink", "text-anchor": "end" });
        el("rect", { x: x, y: y + 10, width: el.w - 24, height: 26, rx: 3, "class": "is-track" });
        r.parts.forEach(function (time, j) {
          if (!time) return;
          var w = scale * time;
          el("rect", { x: x, y: y + 10, width: w - (r.parts.length > 2 ? 1 : 0), height: 26, rx: Math.min(w / 2, 3),
            "class": "is-series-" + (r.colors ? r.colors[j] : 1) });
          x += w;
        });
        el("text", { x: 12, y: y + 55, text: r.caption });
      });
      Fig.readout(ctx.readout, [{label: totals[0] > totals[1] ? "Extra time" : "Time saved", value: Math.abs(totals[1] - totals[0]) + " ms", claim: true},
        {label: "Bytes saved", value: (rows[1].pages - rows[0].pages) * 64 + " KiB"}]);
    }
    return draw;
  }

  Fig.mount("fig-bench-explorer", function (ctx) {
    return compare(ctx, ["Filter first", "Read both columns"], ["Filter first", "Read both columns"], function (slots, matches) {
      function row(rounds, pages, color) {
        return { parts: Array(rounds).fill(12), colors: Array(rounds).fill(color), pages: pages,
          caption: pages + " pages · " + rounds + (rounds === 1 ? " round" : " rounds") };
      }
      return [row(Math.ceil(4 / slots) + Math.ceil(matches / slots), 4 + matches, 1),
        row(Math.ceil(8 / slots), 8, 2)];
    });
  });

  Fig.mount("fig-same-parquet", function (ctx) {
    return compare(ctx, ["Selected pages", "Full column"], ["First-byte wait", "Transfer"], function (delay, count) {
      return [count, 8].map(function (pages) {
        return { parts: [delay, pages * 0.625], colors: [1, 2], pages: pages, caption: pages * 64 + " KiB" };
      });
    });
  });
})();
