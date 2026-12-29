// execution.html figures:
// F7.1 fig-price-time (one price in time for refinement, Bloom filter, and speculative read)
// F7.2 fig-probe-cost (expected exposed time of a Bloom probe vs direct read)
(function () {
  "use strict";

  // ------------------------------------------------------------------ F7.1 fig-price-time
  // Mirrors Price::cost (transfer + shared CPU + latency / open_spans) across two classic decisions:
  //   1) Coarse 1 MiB chunk vs 16 KiB page index + (1 - skip) * 1 MiB fine pages
  //   2) Direct 2 MiB column vs 32 KiB Bloom filter + (1 - skip) * 2 MiB column
  Fig.mount("fig-price-time", function (ctx) {
    var LINKS = {
      nvme: { name: "NVMe", latencyMs: 0.1, mibPerS: 3000 },
      s3: { name: "Object store", latencyMs: 30, mibPerS: 1000 },
      slow: { name: "Slow link", latencyMs: 60, mibPerS: 200 }
    };
    var seg = Fig.seg(ctx.controls, function () { draw(); });
    var inputs = Array.prototype.slice.call(ctx.controls.querySelectorAll('input[type="range"]'));
    inputs.forEach(function (inp) { inp.addEventListener("input", draw); });

    Fig.legend(ctx.root, [
      { label: "transfer + CPU", cls: "is-series-1" },
      { label: "amortized wait (latency / spans)", cls: "is-series-2" }
    ]);

    function stepCost(mib, cpuMs, trips, link, spans) {
      var xfer = (mib / link.mibPerS) * 1000 + cpuMs;
      var wait = trips * (link.latencyMs / spans);
      return { xfer: xfer, wait: wait, total: xfer + wait };
    }

    function draw() {
      var link = LINKS[seg.value() || "s3"];
      var spans = Number(inputs[0].value);
      var skipPct = Number(inputs[1].value);
      var keep = 1 - skipPct / 100;
      ctx.controls.querySelector("[data-spans]").textContent = String(spans);
      ctx.controls.querySelector("[data-skip]").textContent = skipPct + "%";

      // Decision A: Page-index refinement on a 1 MiB chunk (16 KiB index, 0.2 ms parse, 0.8 ms full decode)
      var coarse = stepCost(1.0, 0.8, 1, link, spans);
      var idx = stepCost(16 / 1024, 0.2, 1, link, spans);
      var fine = stepCost(1.0 * keep, 0.8 * keep, keep > 0 ? 1 : 0, link, spans);
      var refine = { xfer: idx.xfer + fine.xfer, wait: idx.wait + fine.wait, total: idx.total + fine.total };

      // Decision B: Bloom filter on a 2 MiB column (32 KiB Bloom, 0.15 ms probe, 1.2 ms decode)
      var direct = stepCost(2.0, 1.2, 1, link, spans);
      var bloomOnly = stepCost(32 / 1024, 0.15, 1, link, spans);
      var afterBloom = stepCost(2.0 * keep, 1.2 * keep, keep, link, spans);
      var bloom = { xfer: bloomOnly.xfer + afterBloom.xfer, wait: bloomOnly.wait + afterBloom.wait, total: bloomOnly.total + afterBloom.total };

      var pairs = [
        { title: "1. Coarse chunk vs. Page-index refine (1 MiB)", aName: "Coarse chunk", a: coarse, bName: "Index + fine", b: refine, winA: coarse.total <= refine.total },
        { title: "2. Direct column vs. Bloom probe (2 MiB)", aName: "Direct read", a: direct, bName: "Bloom first", b: bloom, winA: direct.total <= bloom.total }
      ];

      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var stacked = W < 560;
      var pad = 8, gap = stacked ? 14 : 24;
      var pw = stacked ? W - 2 * pad : (W - 2 * pad - gap) / 2;
      var ph = stacked ? (H - gap) / 2 : H - 8;

      pairs.forEach(function (p, pi) {
        var x0 = stacked ? pad : pad + pi * (pw + gap);
        var y0 = stacked ? pi * (ph + gap) + 4 : 6;
        var maxMs = Math.max(p.a.total, p.b.total, 0.05);
        var barW = pw - 10;
        var sx = Fig.scale.linear([0, maxMs], [0, barW]);

        el("text", { x: x0, y: y0 + 13, "class": "strong", text: p.title });
        var rows = [
          { name: p.aName, c: p.a, win: p.winA },
          { name: p.bName, c: p.b, win: !p.winA }
        ];
        rows.forEach(function (r, ri) {
          var ry = y0 + 34 + ri * (stacked ? 46 : 74);
          el("text", { x: x0, y: ry, "class": r.win ? "strong" : "ink", text: r.name + (r.win ? " · chosen" : "") });
          el("text", { x: x0 + barW, y: ry, "text-anchor": "end", "class": "mono ink", text: Fig.fmt.ms(r.c.total) });
          var by = ry + 8, bh = stacked ? 16 : 24;
          el("rect", { x: x0, y: by, width: barW, height: bh, rx: 3, "class": "is-track" });
          var w1 = Math.max(r.c.xfer > 0 ? 1.5 : 0, sx(r.c.xfer));
          var w2 = Math.max(r.c.wait > 0 ? 1.5 : 0, sx(r.c.wait));
          if (w1 > 0) el("rect", { x: x0, y: by, width: Math.min(w1, barW), height: bh, rx: 2, "class": "is-series-1" });
          if (w2 > 0) el("rect", { x: x0 + w1, y: by, width: Math.min(w2, Math.max(0, barW - w1)), height: bh, rx: 2, "class": "is-series-2" });
          if (!stacked) {
            el("text", { x: x0, y: by + bh + 15, "class": "mono", text: "work " + Fig.fmt.ms(r.c.xfer) + " + wait " + Fig.fmt.ms(r.c.wait) });
          }
        });
      });

      Fig.readout(ctx.readout, [
        { label: "Refine decision", value: pairs[0].winA ? "Keep coarse" : "Fetch page index", claim: !pairs[0].winA },
        { label: "Bloom decision", value: pairs[1].winA ? "Read column directly" : "Probe Bloom first", claim: !pairs[1].winA },
        { label: "Amortized wait", value: Fig.fmt.ms(link.latencyMs / spans) }
      ]);
    }
    return draw;
  });

  // ------------------------------------------------------------------ F7.2 fig-probe-cost
  Fig.mount("fig-probe-cost", function (ctx) {
    var inputs = ctx.controls.querySelectorAll("input");
    Fig.legend(ctx.root, [
      { label: "expected data time", cls: "is-claim" },
      { label: "uncovered probe wait", cls: "is-keep" }
    ]);
    function draw() {
      var cover = Number(inputs[0].value), miss = Number(inputs[1].value);
      var wait = Math.max(0, 12 - cover), data = 15 * (1 - miss / 100);
      ctx.controls.querySelector("[data-cover]").textContent = cover + " ms";
      ctx.controls.querySelector("[data-miss]").textContent = miss + "%";
      var el = Fig.svg(ctx.stage), x = Fig.scale.linear([0, 27], [6, el.w - 6]);
      function bar(y, name, delay, read) {
        el("text", { x: 6, y: y, text: name, "class": "strong" });
        el("text", { x: el.w - 6, y: y, text: Fig.fmt.num(delay + read, 2) + " ms", "text-anchor": "end" });
        el("rect", { x: x(0), y: y + 10, width: x(delay) - x(0), height: 19, "class": "is-keep" });
        el("rect", { x: x(delay), y: y + 10, width: x(delay + read) - x(delay), height: 19, "class": "is-claim" });
      }
      bar(20, "Direct read", 0, 15);
      bar(83, "Probe first", wait, data);
      el("line", { x1: x(15), x2: x(15), y1: 30, y2: 131, "class": "rule dashed" });
      el("text", { x: 6, y: 155, text: "0 ms" });
      el("text", { x: x(15), y: 155, text: "15 ms", "text-anchor": "middle" });
      el("text", { x: el.w - 6, y: 155, text: "27 ms", "text-anchor": "end" });
      var diff = 15 - wait - data;
      Fig.readout(ctx.readout, [
        { label: "Faster", value: diff === 0 ? "Tie" : diff > 0 ? "Probe" : "Direct", claim: true },
        { label: "By", value: Fig.fmt.num(Math.abs(diff), 2) + " ms" }
      ]);
    }
    inputs.forEach(function (input) { input.addEventListener("input", draw); });
    return draw;
  });
})();
