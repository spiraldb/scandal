// Chapter 4 Interactive Labs:
//   Lab A: Pioneer Scout, Lock-Free AtomicU64 Bisect-on-Steal & OrderBuffer Simulator
//   Lab B: Nested & Unnest Fanout, Parent-First Pruning & ShreddedPack Shell Sharing
// Pure vanilla JS, zero external dependencies, 100% offline / file:// / GitHub Pages safe.

(function () {
  "use strict";

  function el(id) {
    return document.getElementById(id);
  }

  function esc(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  // =========================================================================
  // LAB A: Frontiers, Pioneer Scouts & Bisect-on-Steal Simulator
  // =========================================================================
  function initMorselSimulator() {
    const TOTAL_MORSELS = 16;
    const PRUNED_SET = new Set([3, 9, 13]);

    const sim = {
      numWorkers: 4,
      straggler: true,
      rowOrdered: true,
      playing: false,
      timer: null,
      tick: 0,
      scoutDone: false,
      steals: 0,
      prunedSkipped: 0,
      peakBuffered: 0,
      nextEmitSeq: 0,
      lastEvent: "Ready: Plan::Lazy footer unexpanded. Tick 1 dispatches Pioneer scout on Worker 0.",
      morsels: [],
      workers: [],
      flashSteal: null
    };

    function stopPlay() {
      sim.playing = false;
      if (sim.timer) {
        clearInterval(sim.timer);
        sim.timer = null;
      }
      el("sim-play").textContent = "▶ Play";
    }

    function resetSim() {
      stopPlay();
      sim.tick = 0;
      sim.scoutDone = false;
      sim.steals = 0;
      sim.prunedSkipped = 0;
      sim.peakBuffered = 0;
      sim.nextEmitSeq = 0;
      sim.flashSteal = null;
      sim.morsels = Array.from({ length: TOTAL_MORSELS }, (_, i) => ({
        idx: i,
        isPrunedZone: PRUNED_SET.has(i),
        state: "unclaimed",
        worker: -1
      }));
      sim.workers = Array.from({ length: sim.numWorkers }, (_, id) => ({
        id,
        curStart: 0,
        curEnd: 0,
        activeMorsel: null,
        progress: 0,
        needed: id === 0 && sim.straggler ? 4 : 1
      }));
      sim.lastEvent = "Ready: Plan::Lazy footer unexpanded on Frontier. Press Step or Play.";
      renderSim();
    }

    function isAllComplete() {
      return sim.morsels.every((m) => m.state === "emitted" || m.state === "pruned");
    }

    function drainOrderBuffer() {
      if (!sim.rowOrdered) return;
      while (sim.nextEmitSeq < TOTAL_MORSELS) {
        const m = sim.morsels[sim.nextEmitSeq];
        if (m.state === "pruned") {
          sim.nextEmitSeq++;
        } else if (m.state === "buffered") {
          m.state = "emitted";
          sim.nextEmitSeq++;
        } else {
          break;
        }
      }
      const curBuf = sim.morsels.filter((m) => m.state === "buffered").length;
      if (curBuf > sim.peakBuffered) sim.peakBuffered = curBuf;
    }

    function claimOrSteal(w, events) {
      while (w.curStart < w.curEnd) {
        const idx = w.curStart;
        w.curStart++;
        const m = sim.morsels[idx];
        if (m.isPrunedZone) {
          m.state = "pruned";
          m.worker = w.id;
          sim.prunedSkipped++;
          events.push(`W${w.id} zone-pruned M${idx} (SpanGuard dropped)`);
          continue;
        }
        w.activeMorsel = idx;
        w.progress = 0;
        w.needed = w.id === 0 && sim.straggler ? 4 : 1;
        m.state = "active";
        m.worker = w.id;
        return;
      }

      let bestDonor = null;
      let bestRem = 0;
      for (const peer of sim.workers) {
        const rem = peer.curEnd - peer.curStart;
        if (rem > bestRem) {
          bestRem = rem;
          bestDonor = peer;
        }
      }

      if (bestDonor && bestRem >= 1) {
        const splitCount = Math.max(1, Math.floor(bestRem / 2));
        const splitStart = bestDonor.curEnd - splitCount;
        const oldEnd = bestDonor.curEnd;
        bestDonor.curEnd = splitStart;
        w.curStart = splitStart;
        w.curEnd = oldEnd;
        sim.steals++;
        sim.flashSteal = { from: bestDonor.id, to: w.id, range: `[${splitStart}..${oldEnd})` };
        events.push(`W${w.id} CAS try_split() stole [${splitStart}..${oldEnd}) from W${bestDonor.id}`);
        claimOrSteal(w, events);
      }
    }

    function stepSim() {
      if (isAllComplete()) {
        stopPlay();
        sim.lastEvent = "Scan complete: 16/16 morsels resolved with 0 mutex acquisitions.";
        renderSim();
        return;
      }

      sim.tick++;
      sim.flashSteal = null;
      const events = [];

      if (!sim.scoutDone) {
        sim.scoutDone = true;
        sim.workers[0].curStart = 0;
        sim.workers[0].curEnd = TOTAL_MORSELS;
        events.push("W0 Pioneer scout resolved Plan::Lazy footer → seeded AtomicU64 Cursor [0..16)");
        claimOrSteal(sim.workers[0], events);
        drainOrderBuffer();
        sim.lastEvent = `Tick ${sim.tick}: ` + events.join(" · ");
        renderSim();
        return;
      }

      for (const w of sim.workers) {
        w.needed = w.id === 0 && sim.straggler ? 4 : 1;
        if (w.activeMorsel !== null) {
          w.progress++;
          if (w.progress >= w.needed) {
            const doneIdx = w.activeMorsel;
            w.activeMorsel = null;
            w.progress = 0;
            sim.morsels[doneIdx].state = sim.rowOrdered ? "buffered" : "emitted";
            events.push(`W${w.id} finished M${doneIdx}`);
          }
        }
      }

      for (const w of sim.workers) {
        if (w.activeMorsel === null) {
          claimOrSteal(w, events);
        }
      }

      drainOrderBuffer();

      if (isAllComplete()) {
        stopPlay();
        events.push("All 16 morsels drained!");
      }

      sim.lastEvent =
        `Tick ${sim.tick}: ` + (events.length ? events.join(" · ") : "Workers decoding active morsels…");
      renderSim();
    }

    function renderSim() {
      el("sim-w-count").textContent = String(sim.numWorkers);
      const stragBtn = el("sim-straggler");
      stragBtn.classList.toggle("warn-active", sim.straggler);
      stragBtn.textContent = `🐢 Worker 0 Straggler (4× slower): ${sim.straggler ? "ON" : "OFF"}`;

      el("sim-ord-unord").classList.toggle("primary", !sim.rowOrdered);
      el("sim-ord-row").classList.toggle("primary", sim.rowOrdered);

      const workerColors = [
        "#2563eb",
        "#0d9488",
        "#d97706",
        "#7c3aed",
        "#dc2626",
        "#0284c7",
        "#65a30d",
        "#db2777"
      ];

      const W = 960;
      const workerRowH = 28;
      const H = 152 + sim.numWorkers * workerRowH;

      let svg = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Bisect-on-steal simulator">`;
      svg += `<text x="18" y="22" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">CONCAT_RUN MORSELS [0..16) ${sim.rowOrdered ? "· ORDER_BUFFER NEXT SEQ = " + sim.nextEmitSeq : "· UNORDERED SINK"}</text>`;

      const cellW = 55;
      const startX = 18;
      sim.morsels.forEach((m, i) => {
        const x = startX + i * (cellW + 2.5);
        const y = 32;
        let fill = "var(--bg-subtle)";
        let stroke = "var(--border-strong)";
        let label = "idle";

        if (m.state === "active") {
          fill = workerColors[m.worker % workerColors.length];
          stroke = fill;
          label = `W${m.worker}`;
        } else if (m.state === "buffered") {
          fill = "var(--amber-soft)";
          stroke = "var(--amber)";
          label = "hold";
        } else if (m.state === "emitted") {
          fill = "var(--teal-soft)";
          stroke = "var(--teal)";
          label = "out ✓";
        } else if (m.state === "pruned") {
          fill = "var(--bg)";
          stroke = "var(--ink-faint)";
          label = "skip";
        } else if (m.isPrunedZone) {
          label = "zone✗";
        }

        const textCol = m.state === "active" ? "#ffffff" : "var(--ink)";
        svg += `
          <rect x="${x}" y="${y}" width="${cellW}" height="44" rx="6" fill="${fill}" stroke="${stroke}"
            stroke-width="${sim.rowOrdered && i === sim.nextEmitSeq ? 2.4 : 1.2}"
            stroke-dasharray="${m.state === "pruned" ? "3 2" : "none"}"/>
          <text x="${x + cellW / 2}" y="${y + 17}" text-anchor="middle" fill="${textCol}" font-size="11" font-weight="700" font-family="var(--font-mono)">M${i}</text>
          <text x="${x + cellW / 2}" y="${y + 34}" text-anchor="middle" fill="${textCol}" font-size="9.8" font-family="var(--font-mono)">${label}</text>
        `;
      });

      svg += `<text x="18" y="102" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">WORKER LOCAL CURSORS — AtomicU64::pack(claimed_idx: u32, end_idx: u32)</text>`;

      sim.workers.forEach((w, wi) => {
        const y = 114 + wi * workerRowH;
        const col = workerColors[wi % workerColors.length];
        const rem = w.curEnd - w.curStart;
        const cursorText = rem > 0 ? `[${w.curStart}..${w.curEnd}) (${rem} left)` : `[empty]`;
        const activeText =
          w.activeMorsel !== null
            ? `decoding M${w.activeMorsel} (${w.progress}/${w.needed})`
            : rem > 0
            ? "ready"
            : "idle";

        svg += `
          <circle cx="26" cy="${y + 10}" r="5.5" fill="${col}"/>
          <text x="38" y="${y + 14}" fill="var(--ink)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">W${w.id}${w.id === 0 && sim.straggler ? "🐢" : ""}</text>
          <text x="92" y="${y + 14}" fill="var(--ink-muted)" font-size="11" font-family="var(--font-mono)">${cursorText}</text>
        `;

        const barBaseX = 250;
        const slotW = 42;
        for (let m = 0; m < TOTAL_MORSELS; m++) {
          const bx = barBaseX + m * (slotW + 1.5);
          const inQueue = m >= w.curStart && m < w.curEnd;
          const isAct = w.activeMorsel === m;
          svg += `<rect x="${bx}" y="${y + 2}" width="${slotW}" height="16" rx="3"
            fill="${isAct ? col : inQueue ? "var(--accent-soft)" : "var(--bg-subtle)"}"
            stroke="${isAct || inQueue ? col : "var(--border)"}" stroke-width="${isAct ? 1.6 : 0.8}"/>`;
        }
        svg += `<text x="952" y="${y + 14}" text-anchor="end" fill="var(--ink-muted)" font-size="10" font-family="var(--font-mono)">${activeText}</text>`;
      });

      if (sim.flashSteal) {
        svg += `
          <rect x="230" y="${H - 26}" width="500" height="22" rx="5" fill="var(--teal-soft)" stroke="var(--teal)"/>
          <text x="480" y="${H - 11}" text-anchor="middle" fill="var(--teal)" font-size="11" font-weight="700" font-family="var(--font-mono)">⚡ Bisect-on-Steal: W${sim.flashSteal.to} split ${sim.flashSteal.range} from W${sim.flashSteal.from} via 1 AtomicU64 CAS!</text>
        `;
      }

      svg += `</svg>`;
      el("morsel-svg-wrap").innerHTML = svg;

      const emittedCount = sim.morsels.filter((m) => m.state === "emitted").length;
      const bufferedCount = sim.morsels.filter((m) => m.state === "buffered").length;

      el("morsel-metrics").innerHTML = `
        <div class="metric-box">
          <span class="k">Simulation Ticks</span>
          <span class="v">${sim.tick}</span>
          <span class="sub">${sim.scoutDone ? "Scout complete" : "Awaiting Pioneer scout"}</span>
        </div>
        <div class="metric-box">
          <span class="k">Bisect Steals (CAS)</span>
          <span class="v">${sim.steals}</span>
          <span class="sub">Central queue locks: 0</span>
        </div>
        <div class="metric-box">
          <span class="k">Morsels Emitted</span>
          <span class="v">${emittedCount} / ${TOTAL_MORSELS - PRUNED_SET.size}</span>
          <span class="sub">${sim.prunedSkipped} zone-pruned (0 I/O)</span>
        </div>
        <div class="metric-box">
          <span class="k">OrderBuffer Held</span>
          <span class="v">${bufferedCount} <small style="font-weight:400">(peak ${sim.peakBuffered})</small></span>
          <span class="sub">${sim.rowOrdered ? "Head-of-line seq #" + sim.nextEmitSeq : "Bypassed in Unordered mode"}</span>
        </div>
      `;

      el("morsel-log").innerHTML = `<span>${esc(sim.lastEvent)}</span>`;
    }

    el("sim-step").addEventListener("click", () => {
      stopPlay();
      stepSim();
    });
    el("sim-play").addEventListener("click", () => {
      if (sim.playing) {
        stopPlay();
        return;
      }
      if (isAllComplete()) resetSim();
      sim.playing = true;
      el("sim-play").textContent = "⏸ Pause";
      sim.timer = setInterval(stepSim, 480);
    });
    el("sim-reset").addEventListener("click", resetSim);
    el("sim-w-dec").addEventListener("click", () => {
      if (sim.numWorkers > 1) {
        sim.numWorkers--;
        resetSim();
      }
    });
    el("sim-w-inc").addEventListener("click", () => {
      if (sim.numWorkers < 8) {
        sim.numWorkers++;
        resetSim();
      }
    });
    el("sim-straggler").addEventListener("click", () => {
      sim.straggler = !sim.straggler;
      renderSim();
    });
    el("sim-ord-unord").addEventListener("click", () => {
      sim.rowOrdered = false;
      sim.morsels.forEach((m) => {
        if (m.state === "buffered") m.state = "emitted";
      });
      renderSim();
    });
    el("sim-ord-row").addEventListener("click", () => {
      sim.rowOrdered = true;
      resetSim();
    });

    resetSim();
  }

  // =========================================================================
  // LAB B: Nested & Unnest Fanout + Dremel Shell-Sharing Lab
  // =========================================================================
  function initNestedUnnestLab() {
    const PRESETS = {
      polarsignals: { fanSlider: 488, selSlider: 567, leaves: 16, isFsl: false },
      statpopgen: { fanSlider: 1000, selSlider: 430, leaves: 4, isFsl: false },
      vectors: { fanSlider: 862, selSlider: 333, leaves: 1, isFsl: true }
    };

    const state = {
      preset: "polarsignals",
      fanSlider: 488,
      selSlider: 567,
      leaves: 16,
      isFsl: false
    };

    function sliderToFanout(v) {
      if (v <= 0) return 1;
      const maxLog = Math.log10(5000);
      return Math.max(1, Math.min(5000, Math.round(Math.pow(10, (v / 1000) * maxLog))));
    }

    function sliderToSelectivity(v) {
      const minLog = Math.log10(0.001); // 0.1%
      return Math.max(0.001, Math.min(1.0, Math.pow(10, minLog + (v / 1000) * (0 - minLog))));
    }

    function formatMB(mb) {
      if (mb >= 1024) return (mb / 1024).toFixed(2) + " GiB";
      if (mb >= 1) return mb.toFixed(1) + " MiB";
      return Math.max(1, Math.round(mb * 1024)) + " KiB";
    }

    document.querySelectorAll("#lab-nested-unnest [data-preset]").forEach((btn) => {
      btn.addEventListener("click", () => {
        const key = btn.getAttribute("data-preset");
        const p = PRESETS[key];
        if (!p) return;
        state.preset = key;
        state.fanSlider = p.fanSlider;
        state.selSlider = p.selSlider;
        state.leaves = p.leaves;
        state.isFsl = p.isFsl;
        el("nu-fanout-slider").value = String(state.fanSlider);
        el("nu-sel-slider").value = String(state.selSlider);
        el("nu-leaves-slider").value = String(state.leaves);
        render();
      });
    });

    el("nu-fanout-slider").addEventListener("input", (e) => {
      state.fanSlider = Number(e.target.value);
      state.preset = "custom";
      state.isFsl = false;
      render();
    });
    el("nu-sel-slider").addEventListener("input", (e) => {
      state.selSlider = Number(e.target.value);
      state.preset = "custom";
      render();
    });
    el("nu-leaves-slider").addEventListener("input", (e) => {
      state.leaves = Number(e.target.value);
      state.preset = "custom";
      if (state.leaves > 1) state.isFsl = false;
      render();
    });

    function render() {
      document.querySelectorAll("#lab-nested-unnest [data-preset]").forEach((btn) => {
        btn.classList.toggle("active", btn.getAttribute("data-preset") === state.preset);
      });

      const fanout = state.isFsl ? 1536 : sliderToFanout(state.fanSlider);
      const sel = sliderToSelectivity(state.selSlider);
      const leaves = state.leaves;
      const bytesPerElem = state.isFsl ? 4 : 8;

      el("nu-fanout-lbl").textContent = state.isFsl
        ? "1,536 floats/row (FSL)"
        : `${fanout.toLocaleString()} elems/row`;
      el("nu-sel-lbl").textContent =
        sel < 0.01 ? (sel * 100).toFixed(2) + "%" : (sel * 100).toFixed(1) + "%";
      el("nu-leaves-lbl").textContent =
        leaves === 1 ? (state.isFsl ? "1 vector leaf" : "1 leaf") : `${leaves} leaves`;

      // 1. Morsel sizing: Naive fixed 65,536 parent rows vs Scandal ListRegime::{Small, Large, Giant}
      const baseMorselRows = 65536;
      const scandalMorselRows =
        fanout <= 8
          ? baseMorselRows
          : Math.max(100, Math.min(baseMorselRows, Math.floor(524288 / fanout)));
      const regime = fanout <= 8 ? "ListRegime::Small" : "ListRegime::Large";

      const naiveBatchMB = (baseMorselRows * fanout * leaves * bytesPerElem) / (1024 * 1024);
      const scandalBatchMB = (scandalMorselRows * sel * fanout * leaves * bytesPerElem) / (1024 * 1024);
      const clampedScandalBatchMB = Math.max(0.05, scandalBatchMB);

      // 2. Total Child I/O across 100,000 parent rows
      const totalParentRows = 100000;
      const eagerChildMB = (totalParentRows * fanout * leaves * bytesPerElem) / (1024 * 1024);
      // Page granularity means tiny selectivities still touch page slices (~1.6x over pure row selectivity, capped at 1.0)
      const pageTouchFrac = Math.min(1, Math.max(sel * 1.45, Math.min(1, sel * 6 + 0.004)));
      const scandalChildMB = eagerChildMB * pageTouchFrac;
      const ioSavings = eagerChildMB / Math.max(0.05, scandalChildMB);

      // 3. ShreddedPack Dremel shell decodes per morsel
      const dremelHits = Math.max(0, leaves - 1);

      // Build clean Pipeline + Comparison SVG (strictly <tspan>, zero HTML inside <text>!)
      const W = 960;
      const H = 252;
      let svg = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Nested and Unnest Execution Pipeline">`;

      svg += `<text x="18" y="21" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">PARENT-SPACE (0..N_PARENT) FILTERING → OFFSET PROJECTION → BOUNDED UNNEST (${esc(regime)})</text>`;

      // 4 Pipeline Boxes across top (y = 34..108)
      const boxes = [
        {
          x: 18,
          w: 215,
          stroke: "var(--accent)",
          fill: "var(--accent-soft)",
          title: "1. Parent Morsel (0..N_p)",
          l1: `${scandalMorselRows.toLocaleString()} parent rows`,
          l2: `Filter → ${Math.max(1, Math.round(scandalMorselRows * sel)).toLocaleString()} live (${(sel * 100).toFixed(1)}%)`
        },
        {
          x: 253,
          w: 225,
          stroke: "var(--violet)",
          fill: "var(--violet-soft)",
          title: state.isFsl ? "2. FSL Arithmetic (row × D)" : "2. ShreddedPack Shell",
          l1: state.isFsl ? "0 offset-buffer I/O" : `1 Dremel decode · ${dremelHits} cache hits`,
          l2: "Shared in ColumnCache"
        },
        {
          x: 498,
          w: 220,
          stroke: "var(--teal)",
          fill: "var(--teal-soft)",
          title: "3. Child Pages (0..N_c)",
          l1: `Skip ${((1 - pageTouchFrac) * 100).toFixed(0)}% dead child pages`,
          l2: `Fetch ${leaves} leaf stream${leaves > 1 ? "s" : ""} only for live`
        },
        {
          x: 738,
          w: 204,
          stroke: "var(--emerald)",
          fill: "var(--bg-subtle)",
          title: "4. Unnest / Reassemble",
          l1: `Peak batch: ${formatMB(clampedScandalBatchMB)}`,
          l2: "Fits L2 / SegmentBudget"
        }
      ];

      boxes.forEach((b, idx) => {
        svg += `
          <rect x="${b.x}" y="34" width="${b.w}" height="74" rx="8" fill="${b.fill}" stroke="${b.stroke}" stroke-width="1.6"/>
          <text x="${b.x + 11}" y="53" fill="var(--ink)" font-size="11.2" font-weight="700" font-family="var(--font-mono)">${esc(b.title)}</text>
          <text x="${b.x + 11}" y="74" fill="var(--ink)" font-size="11" font-family="var(--font-sans)">${esc(b.l1)}</text>
          <text x="${b.x + 11}" y="93" fill="var(--ink-muted)" font-size="10.2" font-family="var(--font-mono)">${esc(b.l2)}</text>
        `;
        if (idx < boxes.length - 1) {
          const ax = b.x + b.w + 3;
          svg += `<text x="${ax + 7}" y="75" text-anchor="middle" fill="var(--ink-muted)" font-size="14" font-family="var(--font-mono)">→</text>`;
        }
      });

      // Bottom comparison bars: Peak Batch RAM & Child Bytes Read
      svg += `<line x1="18" y1="124" x2="942" y2="124" stroke="var(--border)"/>`;
      svg += `<text x="18" y="145" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">PEAK SINGLE-MORSEL BATCH MEMORY (NAIVE 65,536-ROW BATCH VS SCANDAL FANOUT-BOUNDED MORSEL)</text>`;

      const barMax = 470;
      const logMax = Math.max(Math.log10(Math.max(1, naiveBatchMB)), 2);
      const naiveRamW = Math.min(barMax, Math.max(24, (Math.log10(Math.max(0.2, naiveBatchMB) * 10) / (logMax + 1)) * barMax));
      const scRamW = Math.max(8, (Math.min(clampedScandalBatchMB, naiveBatchMB) / Math.max(0.2, naiveBatchMB)) * naiveRamW);

      svg += `
        <text x="18" y="172" fill="var(--ink)" font-size="11.5" font-weight="600">Naive 65K Batch</text>
        <rect x="155" y="158" width="${naiveRamW}" height="18" rx="4" fill="${naiveBatchMB > 256 ? "var(--rose)" : "var(--ink-faint)"}" opacity="0.8"/>
        <text x="${165 + naiveRamW}" y="172" fill="${naiveBatchMB > 256 ? "var(--rose)" : "var(--ink-muted)"}" font-size="11.5" font-family="var(--font-mono)">
          <tspan font-weight="700">${esc(formatMB(naiveBatchMB))}</tspan>${naiveBatchMB > 512 ? " (OOM risk before UNNEST!)" : ""}
        </text>

        <text x="18" y="199" fill="var(--teal)" font-size="11.5" font-weight="700">Scandal ListPack</text>
        <rect x="155" y="185" width="${scRamW}" height="18" rx="4" fill="var(--teal)"/>
        <text x="${165 + scRamW}" y="199" fill="var(--teal)" font-size="11.5" font-family="var(--font-mono)">
          <tspan font-weight="700">${esc(formatMB(clampedScandalBatchMB))}</tspan> (${scandalMorselRows.toLocaleString()} parent rows/morsel)
        </text>

        <text x="18" y="234" fill="var(--ink-muted)" font-size="11" font-family="var(--font-mono)">
          100K-Row Child Scan I/O: Eager = <tspan font-weight="700" fill="var(--ink)">${esc(formatMB(eagerChildMB))}</tspan> → Parent-First NestedNode = <tspan font-weight="700" fill="var(--accent)">${esc(formatMB(scandalChildMB))}</tspan> (<tspan font-weight="700" fill="var(--teal)">${ioSavings.toFixed(1)}× less child I/O</tspan>)
        </text>
      `;

      svg += `</svg>`;
      el("nu-svg-wrap").innerHTML = svg;

      el("nu-metrics").innerHTML = `
        <div class="metric-box">
          <span class="k">Adaptive Morsel Size</span>
          <span class="v">${scandalMorselRows.toLocaleString()} rows</span>
          <span class="sub">${esc(regime.split("::")[1])}</span>
        </div>
        <div class="metric-box">
          <span class="k">Peak Morsel RAM</span>
          <span class="v">${esc(formatMB(clampedScandalBatchMB))}</span>
          <span class="sub">vs ${esc(formatMB(naiveBatchMB))} naive 65K</span>
        </div>
        <div class="metric-box">
          <span class="k">Child / Vector I/O</span>
          <span class="v">${ioSavings.toFixed(1)}× smaller</span>
          <span class="sub">${((1 - pageTouchFrac) * 100).toFixed(0)}% child pages skipped</span>
        </div>
        <div class="metric-box">
          <span class="k">Dremel ColumnCache</span>
          <span class="v">${state.isFsl ? "0 offset I/O" : `1 miss / ${dremelHits} hits`}</span>
          <span class="sub">${state.isFsl ? "row * 1536 arithmetic" : `Shared across ${leaves} leaves`}</span>
        </div>
      `;

      const banner = el("nu-banner");
      if (naiveBatchMB > 512) {
        banner.className = "status-banner reject";
        banner.innerHTML =
          `<strong>High-Fanout Blowup Prevented:</strong> At <code>${fanout.toLocaleString()}</code> elements/row across <code>${leaves}</code> leaf column${leaves > 1 ? "s" : ""}, a naive 65,536-row morsel allocates <strong>${esc(formatMB(naiveBatchMB))}</strong> in a single batch! <code>ListPack</code> clamps morsels to <code>${scandalMorselRows.toLocaleString()}</code> parent rows and filters parent predicates <em>before</em> child decode, holding peak batch memory to <strong>${esc(formatMB(clampedScandalBatchMB))}</strong>.`;
      } else if (state.isFsl) {
        banner.className = "status-banner ok";
        banner.innerHTML =
          `<strong>FixedSizeList&lt;f32, 1536&gt; Fast Path (Gate S5):</strong> Filtering parent metadata in <code>0..N_parent</code> first skips <code>${((1 - pageTouchFrac) * 100).toFixed(0)}%</code> of vector pages and uses <code>row * 1536</code> offset arithmetic—delivering a verified <strong>5.24× speedup</strong> over eager vector scans.`;
      } else {
        banner.className = "status-banner ok";
        banner.innerHTML =
          `<strong>ShreddedPack + Parent-First Unnest Active:</strong> Dremel repetition/definition levels are decoded <strong>once</strong> into <code>ColumnCache</code> (saving <code>${dremelHits}</code> redundant level passes per morsel across <code>${leaves}</code> struct leaves) while parent filtering cuts child page reads by <strong>${ioSavings.toFixed(1)}×</strong>.`;
      }
    }

    render();
  }

  function initAll() {
    initMorselSimulator();
    initNestedUnnestLab();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initAll);
  } else {
    initAll();
  }
})();
