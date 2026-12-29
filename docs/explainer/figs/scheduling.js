// scheduling.html figure: F14.1 fig-pull-reads
// Compares late pull-time read formation (Scan::next_read) against an eager outbox queue
// across four moments: register needs -> dynamic filter cancels one -> live::Index covers one -> host pulls.
(function () {
  "use strict";

  Fig.mount("fig-pull-reads", function (ctx) {
    var SPANS = [
      { id: 0, range: "[0, 64K)", kb: 64, label: "span A · 64 KiB" },
      { id: 1, range: "[64K, 128K)", kb: 64, label: "span B · 64 KiB" },
      { id: 2, range: "[128K, 192K)", kb: 64, label: "span C · 64 KiB" },
      { id: 3, range: "[200K, 264K)", kb: 64, label: "span D · 64 KiB" }
    ];
    var STEPS = [
      { title: "1. Needs registered", note: "Four 64 KiB spans wanted on one file revision." },
      { title: "2. Filter cancels B", note: "Dynamic advice drops span B’s stretch before I/O starts." },
      { title: "3. Earlier read lands covering A", note: "live::Index now holds [0, 64K) in memory." },
      { title: "4. Host calls next_read(now)", note: "Host has a free I/O slot and starts one read." }
    ];
    var modeSeg = Fig.seg(ctx.controls, function () { draw(); });
    var step = STEPS.length - 1;
    var ready = false;
    Fig.stepper(ctx.root, { steps: STEPS.length, initial: "last", interval: 1400, onStep: function (i) { step = i; if (ready) draw(); } });
    ready = true;

    Fig.legend(ctx.root, [
      { label: "weak need (0 B charged)", cls: "is-muted" },
      { label: "charged / formed read", cls: "is-claim" },
      { label: "served from live::Index", cls: "is-series-2" },
      { label: "cancelled (dropped)", cls: "is-track" }
    ]);

    function stateOf(id, s, isPull) {
      if (isPull) {
        if (id === 1 && s >= 1) return { cls: "is-track", tag: "dropped (0 B)", charged: 0, issued: 0 };
        if (id === 0 && s >= 2) return { cls: "is-series-2", tag: s >= 3 ? "live::Index hit" : "covered in RAM", charged: 0, issued: 0 };
        if (s < 3) return { cls: "is-muted", tag: "weak slot · 0 B", charged: 0, issued: 0 };
        // Step 3: C and D coalesce into one 136 KiB read (8 KiB gap bridged)
        return { cls: "is-claim", tag: "pulled & merged", charged: id === 2 ? 136 : 0, issued: id === 2 ? 1 : 0 };
      } else {
        // Eager outbox forms all 4 upfront and charges 256 KiB immediately
        if (s === 0) return { cls: "is-claim", tag: "formed · 64 KiB", charged: 64, issued: 1 };
        if (id === 1) return { cls: "is-track", tag: "stale / refund", charged: 64, issued: 1 };
        if (id === 0 && s >= 2) return { cls: "is-claim", tag: "duplicate read!", charged: 64, issued: 1 };
        return { cls: "is-claim", tag: "formed · 64 KiB", charged: 64, issued: 1 };
      }
    }

    function draw() {
      var isPull = (modeSeg.value() || "pull") === "pull";
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var pad = 8, narrow = W < 540;
      var top = 34;

      // Step timeline header
      el("text", { x: pad, y: 15, "class": "strong", text: STEPS[step].title + " — " + (isPull ? "Late pull" : "Eager outbox") });
      el("text", { x: pad, y: 31, text: STEPS[step].note });

      var cols = narrow ? 2 : 4, rowsN = narrow ? 2 : 1, gap = 10;
      var cw = (W - 2 * pad - (cols - 1) * gap) / cols;
      var ch = (H - top - 44 - (rowsN - 1) * gap) / rowsN;
      var totalCharged = 0, totalIssued = 0;

      SPANS.forEach(function (sp, i) {
        var st = stateOf(sp.id, step, isPull);
        totalCharged += st.charged;
        totalIssued += st.issued;
        var col = i % cols, row = Math.floor(i / cols);
        var x = pad + col * (cw + gap), y = top + 14 + row * (ch + gap);
        el("rect", { x: x, y: y, width: cw, height: ch, rx: 4, "class": "stroke is-keep", fill: "var(--sp-surface-raised)" });
        el("text", { x: x + 8, y: y + 18, "class": "strong", text: sp.label });
        el("text", { x: x + 8, y: y + 34, "class": "mono", text: sp.range });
        var by = y + ch - 34;
        el("rect", { x: x + 8, y: by, width: cw - 16, height: 24, rx: 3, "class": st.cls });
        var t = el("text", { x: x + cw / 2, y: by + 16, "text-anchor": "middle", "class": "mono", text: st.tag });
        if (st.cls === "is-claim") t.setAttribute("style", "fill: var(--sp-on-accent)");
        else if (st.cls === "is-series-2") t.setAttribute("style", "fill: var(--sp-surface)");
      });

      // Coalescing bracket linking C and D on pull at final step
      if (isPull && step === 3 && !narrow) {
        var x2 = pad + 2 * (cw + gap) + cw / 2;
        var x3 = pad + 3 * (cw + gap) + cw / 2;
        var by2 = top + 14 + ch + 14;
        el("path", { d: "M" + x2 + "," + (by2 - 8) + "V" + by2 + "H" + x3 + "V" + (by2 - 8), "class": "line is-claim", "stroke-width": 1.75 });
        el("text", { x: (x2 + x3) / 2, y: by2 + 14, "text-anchor": "middle", "class": "strong", text: "1 Read token · [128K, 264K) · 136 KiB" });
      } else {
        var footY = H - 10;
        var msg = isPull
          ? (step < 3 ? (narrow ? "Queued: 0 KiB charged" : "Memory charged while queued: 0 KiB (nothing pulled yet)")
            : (narrow ? "1 Read: [128K, 264K) · 136 KiB" : "1 Read token formed at pull: [128K, 264K) · 136 KiB"))
          : (narrow ? "Outbox: 256 KiB across 4 reads" : "Outbox reserved 256 KiB up front across 4 separate formed reads");
        el("text", { x: pad, y: footY, "class": "mono ink", text: msg });
      }

      Fig.readout(ctx.readout, [
        { label: "Memory charged", value: totalCharged + " KiB", claim: true },
        { label: "Physical reads", value: isPull && step < 3 ? "0 (not pulled)" : String(totalIssued) },
        { label: "Wasted / duplicate reads", value: isPull ? "0" : (step >= 2 ? "2 (B cancelled, A duplicate)" : step >= 1 ? "1 (B cancelled)" : "0") }
      ]);
    }
    return draw;
  });
})();
