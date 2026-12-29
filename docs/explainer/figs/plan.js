// plan.html figures:
// F6.1 fig-orders (zone sums, nulls, deletes)
// F6.2 fig-lattice (one evidence lattice fed in any order)
// F6.3 fig-zone-strip (out / in / straddle)
// F6.4 fig-agg-fold (filtered aggregate folded from statistics)
// F6.5 fig-runtime-filter (generations re-prune queued zones)
(function () {
  "use strict";

  function fit(t, maxW) {
    if (!t.getComputedTextLength || maxW <= 0) return t;
    var s = t.textContent;
    if (t.getComputedTextLength() <= maxW) return t;
    while (s.length > 1 && t.getComputedTextLength() > maxW) { s = s.slice(0, -1); t.textContent = s + "…"; }
    return t;
  }
  function txt(C, k, dflt) { return C[k] && C[k].text != null ? C[k].text : dflt; }
  function zn(n) { return n + (n === 1 ? " zone" : " zones"); }
  var DAY = 86400000;
  function iso(d) { return new Date(d * DAY).toISOString().slice(0, 10); }

  var CLS = { out: "is-skip", "in": "is-claim", straddle: "is-series-2" };

  // ------------------------------------------------------------------ F6.1 fig-orders
  Fig.mount("fig-orders", function (ctx) {
    var threshold = ctx.controls.querySelector("input");
    var choice = Fig.seg(ctx.controls, function () { draw(); });
    var prices = [200, 300, 350, 450, 100, 500, 700, 200];
    Fig.legend(ctx.root, [
      { label: "Stored sum", cls: "is-series-1" },
      { label: "Gather prices", cls: "is-series-2" },
      { label: "Skipped", cls: "is-muted" }
    ]);
    function draw() {
      var mode = choice.value(), limit = Number(threshold.value);
      var quantities = [1, 8, 15, 30, 5, 20, 15, mode === "valid" ? 15 : null];
      ctx.controls.querySelector("code").textContent = limit;
      var el = Fig.svg(ctx.stage), left = 38, width = el.w - left - 68;
      var total = 0, nPrices = 0, folds = 0;
      for (var z = 0; z < 4; z++) {
        var a = 2 * z, b = a + 1, y = 15 + 54 * z;
        var deleted = mode === "delete" && z === 1;
        var all = quantities[b] !== null && Math.min(quantities[a], quantities[b]) > limit;
        var hits = [a, b].filter(function (row) {
          return !(deleted && row === 3) && quantities[row] !== null && quantities[row] > limit;
        });
        var fold = all && !deleted && mode !== "missing";
        var value = hits.reduce(function (sum, row) { return sum + prices[row]; }, 0);
        total += value;
        if (fold) folds++; else nPrices += hits.length;
        var label = !hits.length ? "Skip" : fold ? "Use sum" : "Read " + hits.length + (hits.length === 1 ? " price" : " prices");
        el("text", { x: 10, y: y + 21, "class": "strong", text: "ABCD"[z] });
        el("text", { x: left, y: y + 8, text: label });
        el("rect", { x: left, y: y + 16, width: width, height: 13, "class": "is-muted" });
        if (value) el("rect", { x: left, y: y + 16, width: width * value / 900, height: 13, "class": fold ? "is-series-1" : "is-series-2" });
        el("text", { x: el.w - 10, y: y + 27, "text-anchor": "end", "class": "mono ink", text: value || "–" });
      }
      Fig.readout(ctx.readout, [
        { label: "Sum", value: total ? Fig.fmt.int(total) : "NULL", claim: true },
        { label: "Folds", value: folds },
        { label: "Prices read", value: nPrices }
      ]);
    }
    threshold.addEventListener("input", draw);
    return draw;
  });

  // ------------------------------------------------------------------ F6.2 fig-lattice
  // Interactive evidence lattice on file P (zones A, B, C, D) for:
  //   WHERE country = 'US' AND quantity > 10 AND customer_id = 30
  // Users can toggle 5 evidence sources in ANY order; the meet produces the same domains & verdicts.
  Fig.mount("fig-lattice", function (ctx) {
    var ZONES = [
      { id: "A", rows: "0–1", qMin: 1, qMax: 8, qNulls: 0, cSet: "{UK, US}", custMin: 10, custMax: 20, bloomExcl30: true },
      { id: "B", rows: "2–3", qMin: 15, qMax: 30, qNulls: 0, cSet: "{US}", custMin: 10, custMax: 30, bloomExcl30: false },
      { id: "C", rows: "4–5", qMin: 5, qMax: 20, qNulls: 0, cSet: "{UK, US}", custMin: 10, custMax: 20, bloomExcl30: true },
      { id: "D", rows: "6–7", qMin: 15, qMax: 15, qNulls: 1, cSet: "{UK, US}", custMin: 30, custMax: 40, bloomExcl30: false }
    ];
    // Start with zones + nulls + bloom enabled so the initial view shows a rich mixed lattice state.
    var order = ["zones", "nulls", "bloom"];
    var btns = Array.prototype.slice.call(ctx.controls.querySelectorAll("button[data-ev]"));
    function has(k) { return order.indexOf(k) >= 0; }
    function syncButtons() {
      btns.forEach(function (b) {
        var k = b.getAttribute("data-ev");
        if (k === "reset") return;
        var idx = order.indexOf(k);
        var on = idx >= 0;
        b.classList.toggle("is-on", on);
        b.setAttribute("aria-pressed", on ? "true" : "false");
        var base = b.getAttribute("data-base") || b.textContent;
        if (!b.getAttribute("data-base")) b.setAttribute("data-base", base);
        b.textContent = on ? (idx + 1) + ". " + base : base;
      });
    }
    btns.forEach(function (b) {
      b.addEventListener("click", function () {
        var k = b.getAttribute("data-ev");
        if (k === "reset") { order = []; }
        else {
          var i = order.indexOf(k);
          if (i >= 0) order.splice(i, 1);
          else order.push(k);
        }
        syncButtons();
        draw();
      });
    });

    Fig.legend(ctx.root, [
      { label: "rejected (skip zone)", cls: "is-skip" },
      { label: "test reduced by proof", cls: "is-claim" },
      { label: "unresolved (exact tests left)", cls: "is-series-2" }
    ]);

    function evalZone(z) {
      var qLo = has("zones") ? z.qMin : null;
      var qHi = has("zones") ? z.qMax : null;
      var qMayNull = has("nulls") ? (z.qNulls > 0) : true;
      var qAccept = qLo !== null && qLo > 10 && !qMayNull;
      var qReject = qHi !== null && qHi <= 10;

      var cAccept = has("dict") && z.cSet === "{US}";
      var custRejectBloom = has("bloom") && z.bloomExcl30;
      // Join advice: customer_id >= 25 (from build side publishing {30, 40} -> range [30, 40])
      var custRejectAdvice = has("advice") && z.custMax < 25;

      var rejected = qReject || custRejectBloom || custRejectAdvice;
      var reasons = [];
      if (qReject) reasons.push("qty max " + z.qMax + " ≤ 10");
      if (custRejectBloom) reasons.push("Bloom excludes 30");
      if (custRejectAdvice) reasons.push("advice cust ≥ 25");

      var remaining = [];
      if (!rejected) {
        if (!cAccept) remaining.push("country");
        if (!qAccept) remaining.push(qLo !== null && qLo > 10 ? "qty.valid" : "quantity");
        remaining.push("customer_id");
      }
      var proved = [];
      if (!rejected) {
        if (cAccept) proved.push("country ✓");
        if (qAccept) proved.push("qty ✓");
      }

      var domQty = (qLo !== null ? "[" + qLo + ", " + qHi + "]" : "(-∞, +∞)") + (qMayNull ? " ∪ NULL" : " ≠ NULL");
      var domCountry = has("dict") ? z.cSet : "any string";
      var domCust = custRejectBloom ? "∅ (Bloom)" : has("advice") ? "[" + z.custMin + ", " + z.custMax + "] ∩ [25, ∞)" : "any i32";
      return {
        rejected: rejected,
        reasons: reasons,
        remaining: remaining,
        proved: proved,
        domQty: domQty,
        domCountry: domCountry,
        domCust: domCust,
        state: rejected ? "out" : proved.length ? "reduced" : "test"
      };
    }

    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var stacked = W < 560;
      var pad = 6, gap = 10;
      var cols = stacked ? 2 : 4, rowsN = stacked ? 2 : 1;
      var cw = (W - 2 * pad - (cols - 1) * gap) / cols;
      var ch = (H - 2 * pad - (rowsN - 1) * gap) / rowsN;
      var skipped = 0, testsLeft = 0;

      ZONES.forEach(function (z, i) {
        var r = evalZone(z);
        if (r.rejected) skipped++;
        testsLeft += r.remaining.length;
        var col = i % cols, row = Math.floor(i / cols);
        var x = pad + col * (cw + gap), y = pad + row * (ch + gap);
        var borderCls = r.state === "out" ? "is-muted" : r.state === "reduced" ? "is-claim" : "is-series-2";
        var fillCls = r.state === "out" ? "is-track" : "is-surface";
        var g = el("g", { role: "img", "aria-label": "Zone " + z.id + ": " + (r.rejected ? "rejected" : r.remaining.join(", ") + " left") });
        el("rect", { x: x, y: y, width: cw, height: ch, rx: 4, "class": "stroke " + borderCls, fill: r.state === "out" ? "var(--sp-surface-shade)" : "var(--sp-surface-raised)", "stroke-width": r.state === "out" ? 1 : 1.5 }, g);
        el("text", { x: x + 8, y: y + 18, "class": "strong", text: "Zone " + z.id }, g);
        el("text", { x: x + cw - 8, y: y + 18, "text-anchor": "end", "class": "mono", text: "rows " + z.rows }, g);
        el("line", { x1: x + 8, x2: x + cw - 8, y1: y + 25, y2: y + 25, "class": "rule" }, g);

        var ty = y + 42, lh = stacked ? 17 : 22;
        fit(el("text", { x: x + 8, y: ty, "class": "mono", text: "qty: " + r.domQty }, g), cw - 16);
        fit(el("text", { x: x + 8, y: ty + lh, "class": "mono", text: "ctry: " + r.domCountry }, g), cw - 16);
        fit(el("text", { x: x + 8, y: ty + 2 * lh, "class": "mono", text: "cust: " + r.domCust }, g), cw - 16);

        // Verdict pill at bottom
        var py = y + ch - (stacked ? 38 : 54);
        var badgeCls = r.state === "out" ? "is-skip" : r.state === "reduced" ? "is-claim" : "is-series-2";
        el("rect", { x: x + 8, y: py, width: cw - 16, height: 22, rx: 3, "class": badgeCls }, g);
        var remList = stacked ? r.remaining.map(function (s) { return s === "customer_id" ? "cust" : s === "country" ? "ctry" : s; }) : r.remaining;
        var verdictTxt = r.rejected ? "REJECT · skip" : r.proved.length ? "TEST " + remList.join(", ") : "TEST all 3";
        var vt = fit(el("text", { x: x + cw / 2, y: py + 15, "text-anchor": "middle", "class": "strong", text: verdictTxt }, g), cw - 22);
        if (r.state === "reduced") vt.setAttribute("style", "fill: var(--sp-on-accent)");
        else if (r.state === "test") vt.setAttribute("style", "fill: var(--sp-surface)");

        if (!stacked) {
          var sub = r.rejected ? r.reasons[0] : r.proved.length ? "proved: " + r.proved.join(", ") : "no proofs yet";
          fit(el("text", { x: x + 8, y: py + 38, text: sub }, g), cw - 16);
        }
      });

      Fig.readout(ctx.readout, [
        { label: "Active evidence", value: order.length ? order.length + " of 5" : "none" },
        { label: "Zones rejected", value: skipped + " of 4", claim: skipped > 0 },
        { label: "Exact tests left", value: testsLeft + " of 12" }
      ]);
    }
    syncButtons();
    return draw;
  });

  // ------------------------------------------------------------------ F6.3 fig-zone-strip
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
          { label: "Out", value: n.skip },
          { label: "In", value: n.contained, claim: true },
          { label: "Straddling", value: n.fringe }
        ]);
        return;
      }
      var z = zones[i], v = verdict(i);
      Fig.readout(ctx.readout, [
        { label: unit() + " " + Fig.fmt.int(z.i), value: v === "out" ? "out" : v === "in" ? "in" : "straddling", claim: v === "in" },
        { label: "Ship dates", value: iso(z.shipMin) + " to " + iso(z.shipMax) }
      ]);
    }
    function draw() {
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h;
      var per = gran === "zone" ? txt(C, "q6.zone_rows", "8,192") : txt(C, "q6.rg_rows", "1,000,000");
      fit(el("text", { x: 0, y: 12, text: "Up to " + per + " rows per square" }), W);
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
      { label: "out: never read", cls: CLS.out },
      { label: "in: date conjuncts proved", cls: CLS["in"] },
      { label: "straddling: filtered row by row", cls: CLS.straddle }
    ]);
    compute();
    return draw;
  });

  // ------------------------------------------------------------------ F6.4 fig-agg-fold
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
      el("text", { x: left, y: H - 4, text: "key range of each zone" });
      Fig.readout(ctx.readout, [
        { label: "From summaries", value: zn(c["in"]), claim: true },
        { label: "Scanned", value: zn(c.straddle) },
        { label: "Out", value: zn(c.out) }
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

  // ------------------------------------------------------------------ F6.5 fig-runtime-filter
  var RF_ZONES = [[5, 22], [12, 30], [20, 41], [64, 86], [28, 47], [70, 90], [3, 18], [76, 97], [35, 56], [58, 78], [44, 63], [50, 72], [38, 52], [46, 58]];
  var RF_FATE = [["read0", 0], ["read0", 0], ["read", 1], ["pruned", 1], ["read", 1], ["pruned", 1], ["pruned", 1], ["pruned", 1], ["read", 2], ["pruned", 2], ["read", 2], ["read", 2], ["read", 2], ["read", 2]];
  var RF_STEPS = [
    { gen: 0, bounds: null },
    { gen: 1, bounds: [40, 60] },
    { gen: 2, bounds: [44, 52] }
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
      var el = Fig.svg(ctx.stage), W = el.w, H = el.h, s = RF_STEPS[step], hatch = Fig.pattern(el, "hatch");
      var left = 8, right = 8, top = 22, bot = H - 26;
      var x = Fig.scale.linear([0, 100], [left, W - right]);
      var pitch = (bot - top) / RF_ZONES.length, bh = Math.max(4, Math.min(12, pitch - 4));
      if (s.bounds) {
        el("rect", { x: x(s.bounds[0]), y: top - 4, width: x(s.bounds[1]) - x(s.bounds[0]), height: bot - top + 8, "class": "is-pair", opacity: 0.4 });
        el("text", { x: (x(s.bounds[0]) + x(s.bounds[1])) / 2, y: 12, "text-anchor": "middle", "class": "strong", text: "published range" });
      } else {
        el("text", { x: (left + W - right) / 2, y: 12, "text-anchor": "middle", text: "no advice published yet" });
      }
      el("text", { x: left, y: 12, text: W < 320 ? "reads ↓" : "read order ↓" });
      RF_ZONES.forEach(function (z, i) {
        var y = top + pitch * i + (pitch - bh) / 2, stt = stateAt(i);
        var a = { x: x(z[0]), y: y, width: x(z[1]) - x(z[0]), height: bh };
        if (stt === "pending") { a["class"] = "stroke is-keep"; a["stroke-width"] = 1; }
        else if (stt === "pruned") { a.fill = hatch; a["class"] = "stroke is-keep"; a["stroke-width"] = 1; }
        else a["class"] = stt === "read0" ? "is-keep" : "is-claim";
        el("rect", a);
        if (stt === "pruned") el("line", { x1: a.x, x2: a.x + a.width, y1: y + bh / 2, y2: y + bh / 2, "class": "rule dashed" });
      });
      el("line", { x1: left, x2: W - right, y1: bot + 6, y2: bot + 6, "class": "rule" });
      el("text", { x: left, y: H - 4, text: "low" });
      el("text", { x: (left + W - right) / 2, y: H - 4, "text-anchor": "middle", text: "join key" });
      el("text", { x: W - right, y: H - 4, "text-anchor": "end", text: "high" });
      var c = counts();
      Fig.readout(ctx.readout, [
        { label: "Generation", value: String(s.gen) },
        { label: "Zones read", value: (c.read0 + c.read) + " of " + RF_ZONES.length },
        { label: "Dropped unread", value: String(c.pruned), claim: true }
      ]);
    }
    Fig.legend(ctx.root, [
      { label: "read before advice", cls: "is-keep" },
      { label: "read: passed its test", cls: "is-claim" },
      { label: "dropped unread", pattern: "hatch" },
      { label: "published range", cls: "is-pair" }
    ]);
    var ready = false;
    Fig.stepper(ctx.root, { steps: RF_STEPS.length, initial: "last", interval: 1400, onStep: function (i) { step = i; if (ready) draw(); } });
    ready = true;
    return draw;
  });
})();
