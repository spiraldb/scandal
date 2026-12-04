// Scandal Interactive Visual Architecture Explainer — Simulators & SVG Renderers
// Pure vanilla JS, zero external libraries, 100% offline / file:// / GitHub Pages compatible.

(function () {
  "use strict";

  const DATA = window.SCANDAL_EXPLAINER_DATA;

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
  // Theme Toggle (Light / Dark with system default)
  // =========================================================================
  function initTheme() {
    const prefersDark =
      window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches;
    const saved = safeGetStorage("scandal-theme");
    const initial = saved || (prefersDark ? "dark" : "light");
    document.documentElement.setAttribute("data-theme", initial);

    el("theme-toggle").addEventListener("click", () => {
      const cur = document.documentElement.getAttribute("data-theme") === "dark" ? "light" : "dark";
      document.documentElement.setAttribute("data-theme", cur);
      safeSetStorage("scandal-theme", cur);
    });
  }

  function safeGetStorage(k) {
    try {
      return window.localStorage.getItem(k);
    } catch (_) {
      return null;
    }
  }

  function safeSetStorage(k, v) {
    try {
      window.localStorage.setItem(k, v);
    } catch (_) {}
  }

  // =========================================================================
  // SECTION 1: M x N -> M + N Architecture Matrix
  // =========================================================================
  function initMxnLab() {
    const state = {
      mode: "scandal", // "scandal" | "naive"
      fmtId: "parquet",
      hostId: "datafusion"
    };

    const fmtWrap = el("mxn-format-chips");
    const hostWrap = el("mxn-host-chips");

    DATA.formats.forEach((f) => {
      const b = document.createElement("button");
      b.type = "button";
      b.className = "chip" + (f.id === state.fmtId ? " active" : "");
      b.textContent = f.name;
      b.dataset.id = f.id;
      b.addEventListener("click", () => {
        state.fmtId = f.id;
        render();
      });
      fmtWrap.appendChild(b);
    });

    DATA.hosts.forEach((h) => {
      const b = document.createElement("button");
      b.type = "button";
      b.className = "chip" + (h.id === state.hostId ? " active" : "");
      b.textContent = h.name;
      b.dataset.id = h.id;
      b.addEventListener("click", () => {
        state.hostId = h.id;
        render();
      });
      hostWrap.appendChild(b);
    });

    el("mxn-mode-scandal").addEventListener("click", () => {
      state.mode = "scandal";
      render();
    });
    el("mxn-mode-naive").addEventListener("click", () => {
      state.mode = "naive";
      render();
    });

    function render() {
      el("mxn-mode-scandal").classList.toggle("primary", state.mode === "scandal");
      el("mxn-mode-naive").classList.toggle("primary", state.mode === "naive");

      fmtWrap.querySelectorAll(".chip").forEach((c) => {
        c.classList.toggle("active", c.dataset.id === state.fmtId);
      });
      hostWrap.querySelectorAll(".chip").forEach((c) => {
        c.classList.toggle("active", c.dataset.id === state.hostId);
      });

      const fmt = DATA.formats.find((f) => f.id === state.fmtId);
      const host = DATA.hosts.find((h) => h.id === state.hostId);

      const W = 960;
      const H = 290;
      let svg = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Architecture topology diagram">`;

      // Left column: 5 Formats
      const fmtYs = [36, 88, 140, 192, 244];
      // Right column: 3 Hosts
      const hostYs = [62, 142, 222];

      if (state.mode === "naive") {
        // Draw tangled M x N = 15 edges
        DATA.formats.forEach((f, fi) => {
          DATA.hosts.forEach((h, hi) => {
            const active = f.id === state.fmtId && h.id === state.hostId;
            const stroke = active ? "var(--rose)" : "var(--border-strong)";
            const width = active ? 3.2 : 1.2;
            const op = active ? 1 : 0.45;
            svg += `<path d="M 215 ${fmtYs[fi]} C 430 ${fmtYs[fi]}, 530 ${hostYs[hi]}, 735 ${hostYs[hi]}"
              fill="none" stroke="${stroke}" stroke-width="${width}" opacity="${op}" stroke-dasharray="${active ? "none" : "4 3"}" />`;
          });
        });

        // Center warning box
        svg += `
          <rect x="345" y="88" width="270" height="112" rx="10" fill="var(--bg-elevated)" stroke="var(--rose)" stroke-width="2"/>
          <text x="480" y="118" text-anchor="middle" fill="var(--rose)" font-size="13" font-weight="700" font-family="var(--font-mono)">15 BESPOKE READERS (M × N)</text>
          <text x="480" y="142" text-anchor="middle" fill="var(--ink)" font-size="12">Duplicated range coalescers</text>
          <text x="480" y="162" text-anchor="middle" fill="var(--ink)" font-size="12">Inconsistent S3 retry &amp; OOM caps</text>
          <text x="480" y="182" text-anchor="middle" fill="var(--ink-muted)" font-size="11">Missing DVs / Variant / Bloom pushdown</text>
        `;
      } else {
        // Scandal M + N funnel through Unified Core
        DATA.formats.forEach((f, fi) => {
          const active = f.id === state.fmtId;
          svg += `<path d="M 215 ${fmtYs[fi]} C 275 ${fmtYs[fi]}, 285 142, 335 142"
            fill="none" stroke="${active ? f.color : "var(--border-strong)"}" stroke-width="${active ? 3.2 : 1.4}" opacity="${active ? 1 : 0.55}"/>`;
        });

        DATA.hosts.forEach((h, hi) => {
          const active = h.id === state.hostId;
          svg += `<path d="M 625 142 C 675 142, 685 ${hostYs[hi]}, 735 ${hostYs[hi]}"
            fill="none" stroke="${active ? "var(--accent)" : "var(--border-strong)"}" stroke-width="${active ? 3.2 : 1.4}" opacity="${active ? 1 : 0.55}"/>`;
        });

        // Central Scandal Sans-IO Core Box
        svg += `
          <rect x="335" y="34" width="290" height="218" rx="12" fill="var(--bg-subtle)" stroke="var(--accent)" stroke-width="2.2"/>
          <text x="480" y="59" text-anchor="middle" fill="var(--accent)" font-size="12" font-weight="700" font-family="var(--font-mono)">SCANDAL SANS-IO CORE (M + N = 8)</text>
          <rect x="353" y="72" width="254" height="36" rx="6" fill="var(--bg-elevated)" stroke="var(--border-strong)"/>
          <text x="480" y="94" text-anchor="middle" fill="var(--ink)" font-size="11.5" font-family="var(--font-mono)" font-weight="600">enum Plan + 6 Clean Traits</text>

          <rect x="353" y="116" width="254" height="36" rx="6" fill="var(--bg-elevated)" stroke="var(--border-strong)"/>
          <text x="480" y="138" text-anchor="middle" fill="var(--ink)" font-size="11.5" font-family="var(--font-mono)" font-weight="600">MorselRunner · RowSet · Kernel</text>

          <rect x="353" y="160" width="254" height="36" rx="6" fill="var(--bg-elevated)" stroke="var(--border-strong)"/>
          <text x="480" y="182" text-anchor="middle" fill="var(--ink)" font-size="11" font-family="var(--font-mono)" font-weight="600">IoScheduler · SegmentBudget · S3-FIFO</text>

          <text x="480" y="218" text-anchor="middle" fill="var(--teal)" font-size="10.8" font-weight="700">Patterns: Scan · Probe (Sorted/Random) · Merge</text>
          <text x="480" y="236" text-anchor="middle" fill="var(--ink-muted)" font-size="10.5" font-family="var(--font-mono)">0 syscalls · explicit now_ns: u64</text>
        `;
      }

      // Render Format Nodes
      DATA.formats.forEach((f, fi) => {
        const active = f.id === state.fmtId;
        const y = fmtYs[fi] - 19;
        svg += `
          <g style="cursor:pointer" data-fmt="${f.id}">
            <rect x="18" y="${y}" width="197" height="38" rx="8"
              fill="${active ? "var(--accent-soft)" : "var(--bg-elevated)"}"
              stroke="${active ? f.color : "var(--border-strong)"}" stroke-width="${active ? 2.2 : 1.2}"/>
            <circle cx="34" cy="${y + 19}" r="5" fill="${f.color}"/>
            <text x="47" y="${y + 23}" fill="var(--ink)" font-size="12" font-weight="${active ? 700 : 500}">${esc(f.name)}</text>
          </g>
        `;
      });

      // Render Host Nodes
      DATA.hosts.forEach((h, hi) => {
        const active = h.id === state.hostId;
        const y = hostYs[hi] - 24;
        svg += `
          <g style="cursor:pointer" data-host="${h.id}">
            <rect x="735" y="${y}" width="207" height="48" rx="8"
              fill="${active ? "var(--accent-soft)" : "var(--bg-elevated)"}"
              stroke="${active ? "var(--accent)" : "var(--border-strong)"}" stroke-width="${active ? 2.2 : 1.2}"/>
            <text x="749" y="${y + 20}" fill="var(--ink)" font-size="12" font-weight="${active ? 700 : 600}">${esc(h.name)}</text>
            <text x="749" y="${y + 36}" fill="var(--ink-muted)" font-size="10.2" font-family="var(--font-mono)">${esc(h.badge)}</text>
          </g>
        `;
      });

      svg += `</svg>`;
      const wrap = el("mxn-svg-wrap");
      wrap.innerHTML = svg;

      wrap.querySelectorAll("[data-fmt]").forEach((g) => {
        g.addEventListener("click", () => {
          state.fmtId = g.getAttribute("data-fmt");
          render();
        });
      });
      wrap.querySelectorAll("[data-host]").forEach((g) => {
        g.addEventListener("click", () => {
          state.hostId = g.getAttribute("data-host");
          render();
        });
      });

      // Trait pills highlighting which of the 6 traits this format implements
      const traitHtml = DATA.traits
        .map((t) => {
          const on = fmt.traits.includes(t.name);
          return `<span class="trait-pill ${on ? "on" : ""}" title="${esc(t.role)}">${esc(t.name)}</span>`;
        })
        .join("");

      el("mxn-details").innerHTML = `
        <div class="detail-panel">
          <h4>
            <span>Format Lowering: <strong>${esc(fmt.name)}</strong></span>
            <code style="font-size:0.72rem;">${esc(fmt.rowSpace)}</code>
          </h4>
          <div style="font-size:0.78rem;color:var(--ink-muted);margin-bottom:0.35rem;">
            <strong>Plan IR:</strong> <code>${esc(fmt.planShape)}</code>
          </div>
          <div class="trait-pills">${traitHtml}</div>
          <p style="margin:0.45rem 0;font-size:0.82rem;">${esc(fmt.superpower)}</p>
          <div style="font-family:var(--font-mono);font-size:0.75rem;color:var(--teal);font-weight:600;">
            ✓ ${esc(fmt.headlineStat)}
          </div>
        </div>
        <div class="detail-panel">
          <h4>
            <span>Host Adapter: <strong>${esc(host.name)}</strong></span>
          </h4>
          <div style="font-size:0.78rem;color:var(--ink-muted);margin-bottom:0.45rem;">
            <strong>Binding:</strong> <code>${esc(host.adapter)}</code>
          </div>
          <p style="margin:0.35rem 0;font-size:0.82rem;">${esc(host.ioModel)}</p>
          <p style="margin:0.35rem 0 0;font-size:0.8rem;color:var(--ink-muted);">
            <strong>Pushdown Contract:</strong> ${esc(host.pushdown)}
          </p>
        </div>
      `;
    }

    render();
  }

  // =========================================================================
  // SECTION 2: Frontiers, Scouts, & Bisect-on-Steal Simulator
  // =========================================================================
  function initMorselSimulator() {
    const TOTAL_MORSELS = 16;
    // Deterministic pruned morsels (e.g. ZoneSource eliminated morsels 3, 9, 13)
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
      lastEvent: "Press Step or Play: Worker 0 will scout Plan::Lazy footer & seed Cursor [0..16).",
      morsels: [], // { state: 'unclaimed'|'active'|'pruned'|'buffered'|'emitted', worker: -1 }
      workers: [], // { id, curStart, curEnd, activeMorsel, progress, needed }
      flashSteal: null // { from, to, splitAt }
    };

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
      sim.lastEvent = "Ready: Plan::Lazy footer unexpanded. Tick 1 dispatches Pioneer scout on Worker 0.";
      renderSim();
    }

    function stopPlay() {
      sim.playing = false;
      if (sim.timer) {
        clearInterval(sim.timer);
        sim.timer = null;
      }
      el("sim-play").textContent = "▶ Play";
    }

    function isAllComplete() {
      return sim.morsels.every((m) => m.state === "emitted" || m.state === "pruned");
    }

    function drainOrderBuffer() {
      if (!sim.rowOrdered) return;
      while (sim.nextEmitSeq < TOTAL_MORSELS) {
        const m = sim.morsels[sim.nextEmitSeq];
        if (m.state === "pruned") {
          // SpanGuard released immediately on prune! Never blocks head-of-line.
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
      // 1. Claim sequentially from own AtomicU64 Cursor [curStart, curEnd)
      while (w.curStart < w.curEnd) {
        const idx = w.curStart;
        w.curStart++;
        const m = sim.morsels[idx];
        if (m.isPrunedZone) {
          m.state = "pruned";
          m.worker = w.id;
          sim.prunedSkipped++;
          events.push(`W${w.id} pruned M${idx} (SpanGuard dropped immediately)`);
          continue;
        }
        w.activeMorsel = idx;
        w.progress = 0;
        w.needed = w.id === 0 && sim.straggler ? 4 : 1;
        m.state = "active";
        m.worker = w.id;
        return;
      }

      // 2. Own cursor exhausted -> Bisect-on-steal (try_split) from busiest peer!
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
        // Immediately claim first morsel of stolen half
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

      // Tick 1: Pioneer Scout expands Plan::Lazy -> ConcatRun [0..16) on Worker 0
      if (!sim.scoutDone) {
        sim.scoutDone = true;
        sim.workers[0].curStart = 0;
        sim.workers[0].curEnd = TOTAL_MORSELS;
        events.push("W0 Pioneer scout resolved footer → seeded AtomicU64 Cursor [0..16)");
        // Worker 0 claims chunk 0 first (`owned` fast path)
        claimOrSteal(sim.workers[0], events);
        drainOrderBuffer();
        sim.lastEvent = `Tick ${sim.tick}: ` + events.join(" · ");
        renderSim();
        return;
      }

      // Advance active morsels on each worker, then claim/steal if idle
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

      // Top strip: 16 Morsels in ConcatRun + OrderBuffer state
      svg += `<text x="18" y="22" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
        CONCAT_RUN MORSELS [0..16) ${sim.rowOrdered ? "· ORDER_BUFFER NEXT SEQ = " + sim.nextEmitSeq : "· UNORDERED SINK"}
      </text>`;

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

      // Worker AtomicU64 Cursor rows
      svg += `<text x="18" y="102" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
        WORKER LOCAL CURSORS — AtomicU64::pack(claimed_idx: u32, end_idx: u32)
      </text>`;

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
          <text x="38" y="${y + 14}" fill="var(--ink)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
            W${w.id}${w.id === 0 && sim.straggler ? "🐢" : ""}
          </text>
          <text x="92" y="${y + 14}" fill="var(--ink-muted)" font-size="11" font-family="var(--font-mono)">${cursorText}</text>
        `;

        // Mini bar spanning morsels 0..16 showing owned unclaimed range + active morsel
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
          <rect x="250" y="${H - 26}" width="460" height="22" rx="5" fill="var(--teal-soft)" stroke="var(--teal)"/>
          <text x="480" y="${H - 11}" text-anchor="middle" fill="var(--teal)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            ⚡ Bisect-on-Steal: W${sim.flashSteal.to} split ${sim.flashSteal.range} from W${sim.flashSteal.from} via 1 AtomicU64 CAS!
          </text>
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
  // SECTION 3: RowSpace, Adaptive RowSet & 3-Stage Late Materialization
  // =========================================================================
  function initRowSetExplorer() {
    const state = {
      sparse: false,
      sliderVal: 180, // 0..1000 -> log scale selectivity
      dvPercent: 0
    };

    const stripEl = el("rs-cell-strip");
    for (let i = 0; i < 64; i++) {
      const d = document.createElement("div");
      d.className = "cell-bit";
      stripEl.appendChild(d);
    }

    function sliderToSelectivity(v) {
      if (v <= 0) return 0;
      if (v >= 1000) return 1.0;
      // Map 1..999 exponentially from 0.0001 (0.01%) to 1.0 (100%)
      const minLog = Math.log10(0.0001);
      const maxLog = 0;
      const pct = Math.pow(10, minLog + (v / 1000) * (maxLog - minLog));
      return Math.min(1, Math.max(0.0001, pct));
    }

    function chooseRowSetVariant(sel, dvPct) {
      const effectiveSel = sel * (1 - dvPct / 100);
      if (effectiveSel <= 0.00001) {
        return {
          name: "RowSet::Empty",
          bytes: "24 B (inline enum)",
          complexity: "O(1) short-circuit — Stage-2 & Stage-3 skipped completely"
        };
      }
      if (dvPct > 0) {
        return {
          name: "RowSet::Roaring(Arc<RoaringTreemap>)",
          bytes: `${Math.max(2, Math.round(18 * (1 - Math.abs(dvPct - 50) / 70)))} KiB run-compressed`,
          complexity: "O(runs) next_range() — skips entire deleted runs without per-bit branching"
        };
      }
      if (sel >= 0.999) {
        return {
          name: "RowSet::Range(0..65_536)",
          bytes: "24 B (start..end)",
          complexity: "O(1) zero-mask passthrough slice"
        };
      }
      if (sel <= 0.015) {
        const count = Math.max(1, Math.round(65536 * sel));
        return {
          name: `RowSet::Indices(Arc<[u64; ${count}]>)`,
          bytes: `${((count * 8) / 1024).toFixed(1)} KiB`,
          complexity: "Direct gather over sparse hits; avoids scanning 8 KiB zero bitmap words"
        };
      }
      if (sel >= 0.82) {
        return {
          name: "RowSet::Runs(Arc<[Range<u64>]>)",
          bytes: "0.6 KiB coalesced intervals",
          complexity: "O(log R) slice_to_mask() binary search over contiguous surviving runs"
        };
      }
      return {
        name: "RowSet::Bitmap { base, mask }",
        bytes: "8.0 KiB (65,536 bits)",
        complexity: "64-bit word popcnt / tzcnt SIMD intersection across dense predicates"
      };
    }

    function render() {
      el("rs-dense").classList.toggle("primary", !state.sparse);
      el("rs-sparse").classList.toggle("primary", state.sparse);

      const sel = sliderToSelectivity(state.sliderVal);
      const selPctText =
        sel === 0 ? "0.00%" : sel < 0.01 ? (sel * 100).toFixed(2) + "%" : (sel * 100).toFixed(1) + "%";
      el("rs-sel-label").textContent = selPctText;
      el("rs-dv-label").textContent = state.dvPercent + "%";

      const effectiveLive = sel * (1 - state.dvPercent / 100);
      const variant = chooseRowSetVariant(sel, state.dvPercent);
      el("rs-variant-pill").textContent = variant.name;

      // Update 64-cell visual block strip deterministically
      const cells = stripEl.children;
      let liveCells = 0;
      for (let i = 0; i < 64; i++) {
        // Deterministic pseudo-hash so slider feels smooth and repeatable
        const hPred = (((i * 37 + 11) % 64) + 0.5) / 64;
        const hDv = (((i * 53 + 7) % 100) + 0.5);
        const passPred = sel > 0 && (sel >= 0.999 || hPred <= sel || (sel > 0 && i === 12));
        const isDeleted = hDv < state.dvPercent;

        if (!passPred) {
          cells[i].className = "cell-bit pruned";
        } else if (isDeleted) {
          cells[i].className = "cell-bit deleted";
        } else {
          cells[i].className = "cell-bit live";
          liveCells++;
        }
      }

      // Compute 3-Stage Late Materialization Byte Waterfall for a 6M-row wide table
      // Col A: i64 filter key (48 MB), Col B: Dict URL string (190 MB), Col C: 128-f32 payload (3,072 MB)
      const totalEagerMB = 48 + 190 + 3072; // 3,310 MB
      const zoneKeepRatio = sel === 0 ? 0 : Math.min(1, Math.pow(sel, 0.38) * 1.15);
      const stage1FilterMB = 48 * Math.max(0.02, zoneKeepRatio); // ZoneSource + Bloom prunes filter column too
      const dvFetchMB =
        state.dvPercent === 0 ? 0 : Math.max(0.05, 1.8 * zoneKeepRatio); // R7: DV fetched ONLY for non-pruned files!
      const stage2DictMB = effectiveLive === 0 ? 0 : 190 * Math.min(1, Math.pow(effectiveLive, 0.55) + 0.01);
      const stage3ProjMB =
        effectiveLive === 0 ? 0 : 3072 * Math.min(1, Math.max(effectiveLive * 1.35, effectiveLive > 0 ? 0.004 : 0));
      const scandalTotalMB = stage1FilterMB + dvFetchMB + stage2DictMB + stage3ProjMB;
      const savingsRatio = scandalTotalMB > 0 ? totalEagerMB / scandalTotalMB : 999;

      // EWMA Conjunct Reordering demo
      const c1Rank = (1.2 / Math.max(0.01, 1 - sel)).toFixed(2); // cheap i64 range check
      const c2Rank = (14.5 / 0.65).toFixed(2); // expensive LIKE '%vortex%'

      const W = 960;
      const H = 175;
      const barMaxW = 540;
      const eagerW = barMaxW;
      const scandalW = Math.max(6, (scandalTotalMB / totalEagerMB) * barMaxW);

      const s1W = (stage1FilterMB / Math.max(0.01, scandalTotalMB)) * scandalW;
      const dvW = (dvFetchMB / Math.max(0.01, scandalTotalMB)) * scandalW;
      const s2W = (stage2DictMB / Math.max(0.01, scandalTotalMB)) * scandalW;
      const s3W = Math.max(0, scandalW - s1W - dvW - s2W);

      const svg = `
        <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="3-Stage Late Materialization Byte Waterfall">
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            BYTES FETCHED &amp; DECODED ON 6M-ROW WIDE TABLE (FILTER KEY + DICT STRING + EMBEDDING PAYLOAD)
          </text>

          <!-- Eager Reader Bar -->
          <text x="18" y="62" fill="var(--ink)" font-size="12" font-weight="600">Eager Reader</text>
          <rect x="175" y="46" width="${eagerW}" height="24" rx="5" fill="var(--ink-faint)" opacity="0.55"/>
          <text x="${185 + eagerW}" y="63" fill="var(--ink-muted)" font-size="12" font-family="var(--font-mono)">
            3,310.0 MB (decodes all columns before filtering)
          </text>

          <!-- Scandal 3-Stage Bar -->
          <text x="18" y="106" fill="var(--accent)" font-size="12" font-weight="700">Scandal 3-Stage</text>
          <rect x="175" y="90" width="${s1W}" height="24" fill="var(--accent)"/>
          <rect x="${175 + s1W}" y="90" width="${dvW}" height="24" fill="var(--rose)"/>
          <rect x="${175 + s1W + dvW}" y="90" width="${s2W}" height="24" fill="var(--violet)"/>
          <rect x="${175 + s1W + dvW + s2W}" y="90" width="${s3W}" height="24" fill="var(--teal)"/>
          <text x="${185 + scandalW}" y="107" fill="var(--teal)" font-size="12" font-weight="700" font-family="var(--font-mono)">
            ${scandalTotalMB.toFixed(1)} MB (${savingsRatio >= 999 ? "0-I/O Zone Pruned" : savingsRatio.toFixed(1) + "× fewer bytes"})
          </text>

          <!-- Legend + EWMA Conjunct Rank -->
          <text x="18" y="146" fill="var(--ink-muted)" font-size="11" font-family="var(--font-mono)">
            ■ Stage 1 Filter (${stage1FilterMB.toFixed(1)} MB) · ■ R7 Lazy Puffin DV (${dvFetchMB.toFixed(1)} MB) · ■ Stage 2 Dict (${stage2DictMB.toFixed(1)} MB) · ■ Stage 3 Project (${stage3ProjMB.toFixed(1)} MB)
          </text>
          <text x="18" y="165" fill="var(--ink-muted)" font-size="10.5" font-family="var(--font-mono)">
            EWMA Conjunct Order score = cost_ns / (1 − sel): [1] l_shipdate_range (${c1Rank}) runs BEFORE [2] url_like_vortex (${c2Rank})
          </text>
        </svg>
      `;
      el("rs-svg-wrap").innerHTML = svg;

      el("rs-metrics").innerHTML = `
        <div class="metric-box">
          <span class="k">Active RowSet Variant</span>
          <span class="v" style="font-size:0.86rem;">${esc(variant.name.split("(")[0])}</span>
          <span class="sub">${esc(variant.bytes)}</span>
        </div>
        <div class="metric-box">
          <span class="k">Surviving Live Rows</span>
          <span class="v">${(effectiveLive * 100).toFixed(2)}%</span>
          <span class="sub">${liveCells}/64 morsel subblocks active</span>
        </div>
        <div class="metric-box">
          <span class="k">Puffin DV I/O (R7)</span>
          <span class="v">${state.dvPercent === 0 ? "0 GETs" : zoneKeepRatio < 0.25 ? "Pruned First!" : "1 Lazy GET"}</span>
          <span class="sub">DVs never fetched for zone-pruned files</span>
        </div>
        <div class="metric-box">
          <span class="k">Kernel Complexity</span>
          <span class="v" style="font-size:0.86rem;">O(runs) / O(log R)</span>
          <span class="sub">${esc(variant.complexity.split("—")[0])}</span>
        </div>
      `;

      const banner = el("rs-soundness-banner");
      if (state.sparse) {
        banner.className = "status-banner reject";
        banner.innerHTML =
          `<strong>Invariant R8 Triggered (<code>RowSpace::Sparse { stride: 225 }</code>):</strong> ` +
          `0-I/O metadata <code>COUNT(*)</code> pushdown is <strong>STATICALLY REJECTED</strong> even if <code>VisibilityMap::all_visible == true</code>! ` +
          `In a Postgres heap page, TIDs <code>block * 225 + offset</code> contain unused line-pointer gaps — ` +
          `multiplying <code>num_blocks * 225</code> would fabricate phantom rows. Scandal forces tuple-header bitset evaluation while preserving exact TIDs.`;
      } else if (state.dvPercent > 0) {
        banner.className = "status-banner reject";
        banner.innerHTML =
          `<strong>Delete-Aware Aggregate Gate (<code>deletes: Some(PuffinDv)</code>):</strong> ` +
          `<code>RowSpace::Dense</code> holds, so unpredicated <code>COUNT(*)</code> subtracts <code>RoaringTreemap::len()</code> cleanly, ` +
          `while 0-I/O zone <code>MIN/MAX</code> is gated on zones disjoint from the Puffin delete vector (` +
          `50% DV scan runs in <code>0.98 ms</code> — faster than <code>1.18 ms</code> 0%-delete scan!).`;
      } else {
        banner.className = "status-banner ok";
        banner.innerHTML =
          `<strong>0-I/O Metadata Aggregate Eligible (<code>RowSpace::Dense</code> &amp; <code>deletes: None</code>):</strong> ` +
          `<code>COUNT(*)</code> and non-null <code>MIN/MAX</code> resolve in <strong><code>0.04 ms</code> (<code>141.5 Billion rows/s</code>)</strong> ` +
          `directly from verified <code>ZoneSource</code> metadata without touching Stage-3 column pages.`;
      }
    }

    el("rs-sel-slider").addEventListener("input", (e) => {
      state.sliderVal = Number(e.target.value);
      render();
    });
    el("rs-dv-slider").addEventListener("input", (e) => {
      state.dvPercent = Number(e.target.value);
      render();
    });
    el("rs-dense").addEventListener("click", () => {
      state.sparse = false;
      render();
    });
    el("rs-sparse").addEventListener("click", () => {
      state.sparse = true;
      render();
    });

    render();
  }

  // =========================================================================
  // SECTION 4: Sans-IO IoScheduler, SegmentBudget & SharedIoPump
  // =========================================================================
  function initIoSchedulerLab() {
    const state = {
      scenario: "coalesce", // "coalesce" | "pioneer" | "detach"
      store: "s3", // "s3" | "nvme"
      dedicatedPump: true
    };

    document.querySelectorAll("#io-scenario-btns [data-scn]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.scenario = btn.getAttribute("data-scn");
        render();
      });
    });

    el("io-store-s3").addEventListener("click", () => {
      state.store = "s3";
      render();
    });
    el("io-store-nvme").addEventListener("click", () => {
      state.store = "nvme";
      render();
    });
    el("io-pump-ded").addEventListener("click", () => {
      state.dedicatedPump = true;
      render();
    });
    el("io-pump-shared").addEventListener("click", () => {
      state.dedicatedPump = false;
      render();
    });

    function render() {
      document.querySelectorAll("#io-scenario-btns [data-scn]").forEach((btn) => {
        btn.classList.toggle("primary", btn.getAttribute("data-scn") === state.scenario);
      });
      el("io-store-s3").classList.toggle("primary", state.store === "s3");
      el("io-store-nvme").classList.toggle("primary", state.store === "nvme");
      el("io-pump-ded").classList.toggle("primary", state.dedicatedPump);
      el("io-pump-shared").classList.toggle("primary", !state.dedicatedPump);

      const isS3 = state.store === "s3";
      const wakeLagMs = state.dedicatedPump ? 0.04 : isS3 ? 38.4 : 4.2;

      const W = 960;
      const H = 240;
      let svg = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Sans-IO IoScheduler visualization">`;

      if (state.scenario === "coalesce") {
        const gets = isS3 ? 2 : 9;
        const maxGapLabel = isS3 ? "CoalesceConfig { distance: 1 MiB, max_size: 16 MiB }" : "CoalesceConfig { distance: 16 KiB, max_size: 256 KiB }";

        svg += `
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            BIDIRECTIONAL ALIGNED COALESCER — ${maxGapLabel}
          </text>
          <text x="18" y="48" fill="var(--ink)" font-size="12">
            Physical File Byte Layout (64 Announced Projected Column Slices + 1 Unprojected 12 MiB Blob in Middle):
          </text>
        `;

        // Draw 32 small slices on left, oversized 12 MiB skipped gap in middle, 32 small slices on right
        for (let i = 0; i < 16; i++) {
          svg += `<rect x="${22 + i * 19}" y="62" width="14" height="26" rx="2" fill="var(--accent)"/>`;
        }
        // Oversized unprojected neighbor (12 MiB) — skipped WITHOUT stopping scan!
        svg += `
          <rect x="332" y="62" width="276" height="26" rx="4" fill="var(--bg-subtle)" stroke="var(--rose)" stroke-dasharray="4 3"/>
          <text x="470" y="79" text-anchor="middle" fill="var(--rose)" font-size="11" font-family="var(--font-mono)" font-weight="600">
            Unprojected 12 MiB Blob (Skipped &gt; distance!)
          </text>
        `;
        for (let i = 0; i < 16; i++) {
          svg += `<rect x="${618 + i * 19}" y="62" width="14" height="26" rx="2" fill="var(--accent)"/>`;
        }

        if (isS3) {
          svg += `
            <rect x="20" y="104" width="302" height="34" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
            <text x="171" y="125" text-anchor="middle" fill="var(--teal)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
              Coalesced GET #1 (Cols 0..31 → 740 KiB)
            </text>
            <rect x="616" y="104" width="302" height="34" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
            <text x="767" y="125" text-anchor="middle" fill="var(--teal)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
              Coalesced GET #2 (Cols 32..63 → 710 KiB)
            </text>
          `;
        } else {
          for (let g = 0; g < 8; g++) {
            const gx = 20 + (g < 4 ? g * 76 : 596 + (g - 4) * 76);
            svg += `<rect x="${gx}" y="104" width="70" height="34" rx="5" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.6"/>
              <text x="${gx + 35}" y="125" text-anchor="middle" fill="var(--teal)" font-size="10" font-family="var(--font-mono)" font-weight="700">pread #${g + 1}</text>`;
          }
        }

        // SharedIoPump wake-to-dispatch bar
        const pumpBarW = state.dedicatedPump ? 14 : 380;
        const pumpColor = state.dedicatedPump ? "var(--teal)" : "var(--rose)";
        svg += `
          <text x="18" y="172" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            SIMULATED SHARED_IO_PUMP MODEL — wake_to_dispatch_ns (${state.dedicatedPump ? "DedicatedThread 'scandal-io-pump'" : "SharedRuntime under 16T HashJoin CPU load"})
          </text>
          <rect x="18" y="184" width="520" height="24" rx="5" fill="var(--bg-subtle)" stroke="var(--border)"/>
          <rect x="18" y="184" width="${pumpBarW}" height="24" rx="5" fill="${pumpColor}"/>
          <text x="550" y="201" fill="${pumpColor}" font-size="12" font-weight="700" font-family="var(--font-mono)">
            Simulated ${wakeLagMs.toFixed(2)} ms wake lag · Modeled Scan = ${(isS3 ? 54.3 + wakeLagMs * gets : 0.48 + wakeLagMs * 0.2).toFixed(2)} ms
          </text>
        `;

        el("io-metrics").innerHTML = `
          <div class="metric-box"><span class="k">Physical Reads Issued</span><span class="v">${gets} vs 64 naive</span><span class="sub">IoIntent::Announce held &amp; merged</span></div>
          <div class="metric-box"><span class="k">Fault Blast Radius</span><span class="v">${(64 / gets).toFixed(1)}× smaller</span><span class="sub">Fewer sockets exposed to TCP resets</span></div>
          <div class="metric-box"><span class="k">Wake-to-Dispatch Lag</span><span class="v">${wakeLagMs.toFixed(2)} ms</span><span class="sub">${state.dedicatedPump ? "Dedicated OS pump thread" : "Starved behind Tokio CPU polls"}</span></div>
          <div class="metric-box"><span class="k">Wasted Gap Read</span><span class="v">&lt; 128 KiB</span><span class="sub">12 MiB unprojected neighbor skipped</span></div>
        `;
      } else if (state.scenario === "pioneer") {
        // Scenario 2: 2 MiB SegmentBudget under 16 Workers (Invariant R3)
        svg += `
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            INVARIANT R3: GLOBAL PIONEER RESERVE UNDER 2.0 MiB SEGMENT_BUDGET (16 CONCURRENT WORKERS)
          </text>

          <!-- Budget Utilization Meter -->
          <rect x="18" y="42" width="920" height="34" rx="7" fill="var(--bg-subtle)" stroke="var(--border-strong)"/>
          <rect x="18" y="42" width="690" height="34" rx="7" fill="var(--accent)" opacity="0.85"/>
          <rect x="708" y="42" width="230" height="34" rx="0" fill="var(--teal)"/>
          <line x1="708" y1="36" x2="708" y2="84" stroke="var(--amber)" stroke-width="2.5"/>
          <text x="355" y="64" text-anchor="middle" fill="#fff" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
            1.50 MiB Active Follower Permits (75% Prefetch Cutoff Reached!)
          </text>
          <text x="823" y="64" text-anchor="middle" fill="#fff" font-size="11" font-weight="700" font-family="var(--font-mono)">
            Pioneer Uncapped Slot
          </text>

          <!-- 3 Ring Queues -->
          <rect x="18" y="102" width="290" height="112" rx="9" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
          <text x="32" y="126" fill="var(--teal)" font-size="12" font-weight="700" font-family="var(--font-mono)">[0] PIONEER QUEUE (PROCEEDS ✓)</text>
          <text x="32" y="150" fill="var(--ink)" font-size="11.5">Worker 0 (oldest active morsel M4)</text>
          <text x="32" y="170" fill="var(--ink-muted)" font-size="11">Needs 640 KiB Stage-3 slice to finish M4</text>
          <text x="32" y="194" fill="var(--teal)" font-size="11" font-weight="700">→ Granted immediately! Completes M4 &amp; frees 1.5 MiB.</text>

          <rect x="332" y="102" width="290" height="112" rx="9" fill="var(--bg-subtle)" stroke="var(--amber)" stroke-width="1.6"/>
          <text x="346" y="126" fill="var(--amber)" font-size="12" font-weight="700" font-family="var(--font-mono)">[1] DEMAND QUEUE (PARKED)</text>
          <text x="346" y="150" fill="var(--ink)" font-size="11.5">Workers 1..15 (15 follower morsels)</text>
          <text x="346" y="170" fill="var(--ink-muted)" font-size="11">Parked cleanly on Waiter (0 spin, 0 deadlock)</text>
          <text x="346" y="194" fill="var(--amber)" font-size="11" font-weight="600">→ Woken FIFO as Pioneer drops permits</text>

          <rect x="646" y="102" width="292" height="112" rx="9" fill="var(--rose-soft)" stroke="var(--rose)" stroke-width="1.6"/>
          <text x="660" y="126" fill="var(--rose)" font-size="12" font-weight="700" font-family="var(--font-mono)">[2] PREFETCH QUEUE (GATED &gt;75%)</text>
          <text x="660" y="150" fill="var(--ink)" font-size="11.5">Speculative RowGroup N+1 lookahead</text>
          <text x="660" y="170" fill="var(--ink-muted)" font-size="11">in_use (1.5 MiB) ≥ 0.75 × cap (2.0 MiB)</text>
          <text x="660" y="194" fill="var(--rose)" font-size="11" font-weight="700">→ Suppressed so Demand never starves</text>
        `;

        el("io-metrics").innerHTML = `
          <div class="metric-box"><span class="k">SegmentBudget Cap</span><span class="v">2.0 MiB</span><span class="sub">16 concurrent workers torture test</span></div>
          <div class="metric-box"><span class="k">Deadlocks Possible</span><span class="v">0 (Proven R3)</span><span class="sub">Single global Pioneer always advances</span></div>
          <div class="metric-box"><span class="k">Prefetch Gate</span><span class="v">75% Cap</span><span class="sub">Auto-throttled under memory pressure</span></div>
          <div class="metric-box"><span class="k">Wakeup Primitive</span><span class="v">Lock-Free Waiter</span><span class="sub">Loom-verified Dekker ordering</span></div>
        `;
      } else {
        // Scenario 3: Detach-on-Retain (Invariant R4 / S9)
        svg += `
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            INVARIANT R4 / S9: DETACH-ON-RETAIN (slice_len * 4 &lt; parent_len) PREVENTS COALESCED BUFFER PINNING
          </text>

          <!-- Step A: Coalesced 16 MiB Parent Buffer -->
          <text x="18" y="56" fill="var(--ink)" font-size="12" font-weight="600">1. Coalesced Read Buffer Arrives (16.0 MiB Budget Permit Held):</text>
          <rect x="18" y="66" width="900" height="36" rx="6" fill="var(--bg-subtle)" stroke="var(--rose)" stroke-width="1.8"/>
          <rect x="52" y="66" width="62" height="36" fill="var(--accent)"/>
          <text x="83" y="88" text-anchor="middle" fill="#fff" font-size="10.5" font-weight="700" font-family="var(--font-mono)">1 MiB Dict</text>
          <text x="515" y="88" text-anchor="middle" fill="var(--rose)" font-size="11.5" font-family="var(--font-mono)">
            15.0 MiB Transient Column Pages (Already Decoded — Would Pin Whole 16 MiB Arc if Zero-Copy Sliced!)
          </text>

          <!-- Step B: DetachPolicy Check & Release -->
          <text x="18" y="138" fill="var(--ink)" font-size="12" font-weight="600">2. DetachPolicy Fires (1 MiB × 4 = 4 MiB &lt; 16 MiB Parent) → Compact &amp; Free 16 MiB Permit:</text>
          <rect x="18" y="148" width="110" height="40" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
          <text x="73" y="172" text-anchor="middle" fill="var(--teal)" font-size="11" font-weight="700" font-family="var(--font-mono)">Detached 1 MiB</text>

          <rect x="148" y="148" width="770" height="40" rx="6" fill="var(--bg)" stroke="var(--teal)" stroke-dasharray="5 3"/>
          <text x="533" y="172" text-anchor="middle" fill="var(--teal)" font-size="12" font-weight="700" font-family="var(--font-mono)">
            ✓ 16.0 MiB Parent Buffer Dropped &amp; Returned to SegmentBudget Immediately!
          </text>
        `;

        el("io-metrics").innerHTML = `
          <div class="metric-box"><span class="k">Detach Rule (R4)</span><span class="v">4× Ratio</span><span class="sub">slice_len * 4 &lt; parent_len</span></div>
          <div class="metric-box"><span class="k">Retained Footprint</span><span class="v">1.0 MiB</span><span class="sub">vs 16.0 MiB naive zero-copy pin</span></div>
          <div class="metric-box"><span class="k">Budget Freed</span><span class="v">15.0 MiB (93.7%)</span><span class="sub">Prevents S9 dictionary OOM</span></div>
          <div class="metric-box"><span class="k">Large Slice (&gt;25%)</span><span class="v">Zero-Copy</span><span class="sub">Keeps zero-copy when slice is dense</span></div>
        `;
      }

      svg += `</svg>`;
      el("io-svg-wrap").innerHTML = svg;
    }

    render();
  }

  // =========================================================================
  // SECTION 5A: 3-Pattern Walkthrough (Probe::Sorted, Probe::Random & Merge)
  // =========================================================================
  function initDriversWalkthrough() {
    let tab = "semijoin"; // "semijoin" | "probe_random" | "merge"
    let sortedMode = "include"; // "include" | "exclude"
    let randomView = "s3fifo"; // "s3fifo" | "router"

    el("drv-tab-semijoin").addEventListener("click", () => {
      tab = "semijoin";
      render();
    });
    el("drv-tab-probe-random").addEventListener("click", () => {
      tab = "probe_random";
      render();
    });
    el("drv-tab-merge").addEventListener("click", () => {
      tab = "merge";
      render();
    });

    function renderSubcontrols() {
      const wrap = el("drv-subcontrols");
      if (tab === "semijoin") {
        wrap.style.display = "flex";
        wrap.innerHTML = `
          <div class="control-group">
            <span class="control-label">MatchMode:</span>
            <button id="drv-sorted-inc" type="button" class="chip ${sortedMode === "include" ? "active" : ""}">MatchMode::Include (Semi-Join)</button>
            <button id="drv-sorted-exc" type="button" class="chip ${sortedMode === "exclude" ? "active" : ""}">MatchMode::Exclude (Anti-Join Complement)</button>
          </div>
        `;
        el("drv-sorted-inc").addEventListener("click", () => {
          sortedMode = "include";
          render();
        });
        el("drv-sorted-exc").addEventListener("click", () => {
          sortedMode = "exclude";
          render();
        });
      } else if (tab === "probe_random") {
        wrap.style.display = "flex";
        wrap.innerHTML = `
          <div class="control-group">
            <span class="control-label">Probe::Random Subsystem:</span>
            <button id="drv-rnd-s3fifo" type="button" class="chip ${randomView === "s3fifo" ? "active" : ""}">S3-FIFO + Pinned Dict/Index Tier (Zipf 1.1 + Scan Burst)</button>
            <button id="drv-rnd-router" type="button" class="chip ${randomView === "router" ? "active" : ""}">ProbeRouter Cluster Affinity (Bounded-Load Spillover)</button>
          </div>
        `;
        el("drv-rnd-s3fifo").addEventListener("click", () => {
          randomView = "s3fifo";
          render();
        });
        el("drv-rnd-router").addEventListener("click", () => {
          randomView = "router";
          render();
        });
      } else {
        wrap.style.display = "none";
        wrap.innerHTML = "";
      }
    }

    function render() {
      el("drv-tab-semijoin").classList.toggle("primary", tab === "semijoin");
      el("drv-tab-probe-random").classList.toggle("primary", tab === "probe_random");
      el("drv-tab-merge").classList.toggle("primary", tab === "merge");
      renderSubcontrols();

      const W = 960;
      const H = 215;
      let svg = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="3-pattern storage driver execution diagram">`;

      if (tab === "semijoin") {
        const isExclude = sortedMode === "exclude";
        svg += `
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            PROBE::SORTED (${isExclude ? "MatchMode::Exclude — Anti-Join" : "MatchMode::Include — Semi-Join"}): KeyRunEncoder [k=104, k=890] → ZoneGallop → Compressed Probe
          </text>
        `;

        const zx0 = 24;
        const zw = 54;
        for (let z = 0; z < 16; z++) {
          const x = zx0 + z * (zw + 3);
          const isHit = z === 2 || z === 13;
          const isChecked = z === 0 || z === 1 || z === 2 || z === 4 || z === 8 || z === 13;
          let fill = "var(--bg-subtle)";
          let stroke = "var(--border)";
          let statusTxt = "skip";
          let statusCol = "var(--ink-muted)";

          if (isHit) {
            fill = isExclude ? "var(--amber-soft)" : "var(--teal-soft)";
            stroke = isExclude ? "var(--amber)" : "var(--teal)";
            statusTxt = isExclude ? "SUB!" : "PROBE!";
            statusCol = isExclude ? "var(--amber)" : "var(--teal)";
          } else if (isExclude) {
            fill = "var(--teal-soft)";
            stroke = "var(--teal)";
            statusTxt = "KEEP ✓";
            statusCol = "var(--teal)";
          } else if (isChecked) {
            fill = "var(--accent-soft)";
            stroke = "var(--accent)";
            statusTxt = "bound";
          }

          svg += `
            <rect x="${x}" y="68" width="${zw}" height="48" rx="6" fill="${fill}" stroke="${stroke}" stroke-width="${isHit ? 2.2 : 1.2}"/>
            <text x="${x + zw / 2}" y="88" text-anchor="middle" fill="var(--ink)" font-size="10.5" font-weight="700" font-family="var(--font-mono)">Z${z}</text>
            <text x="${x + zw / 2}" y="105" text-anchor="middle" fill="${statusCol}" font-size="9.5" font-weight="600" font-family="var(--font-mono)">
              ${statusTxt}
            </text>
          `;
        }

        const jumps = [
          [2, 4],
          [4, 8],
          [8, 13]
        ];
        jumps.forEach(([a, b]) => {
          const x1 = zx0 + a * 57 + 27;
          const x2 = zx0 + b * 57 + 27;
          const mid = (x1 + x2) / 2;
          svg += `<path d="M ${x1} 66 Q ${mid} 28 ${x2} 66" fill="none" stroke="var(--accent)" stroke-width="2" stroke-dasharray="4 2"/>`;
        });

        svg += `
          <rect x="24" y="136" width="910" height="60" rx="8" fill="var(--bg-subtle)" stroke="var(--border-strong)"/>
          <text x="40" y="158" fill="${isExclude ? "var(--amber)" : "var(--teal)"}" font-size="12" font-weight="700" font-family="var(--font-mono)">
            ${
              isExclude
                ? "MatchMode::Exclude: 14 Disjoint Zones Emitted Untouched as RowSet::Range (0 Key Decode); Subtract Matches in Z2 &amp; Z13!"
                : "MatchMode::Include: CompressedProbe Inside Hit Zones Z2 &amp; Z13 Only (14/16 Disjoint Zones Never Fetched or Decoded):"
            }
          </text>
          <text x="40" y="179" fill="var(--ink-muted)" font-size="11.5" font-family="var(--font-mono)">
            • FoR: clamps key ≥ base before subtraction (0 underflow) · ALP: binary-searches encoded ints + ±0.0 patch table · FSST: compresses needle once!
          </text>
        `;

        el("drv-caption").innerHTML =
          `Verified on 6M-row TPC-H <code>lineitem_sf1</code>: skips <strong>99.2% of zones</strong>, achieving ` +
          `<strong><code>19.0×</code> 8T NVMe speedup</strong> (<code>39.4×</code> 1T) and <strong><code>65.0×</code> fewer S3 bytes</strong> vs full-scan + hash semi-join.`;
      } else if (tab === "probe_random") {
        if (randomView === "s3fifo") {
          svg += `
            <text x="18" y="22" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
              PROBE::RANDOM: Unsorted ProbeWave (_row_id / CompositeKey) → point_probe(32 KiB, 0 Prefetch) → S3FifoCache → Caller Order Scatter
            </text>

            <!-- Incoming Unsorted Wave + Coalescer -->
            <rect x="20" y="38" width="248" height="160" rx="9" fill="var(--bg-subtle)" stroke="var(--accent)" stroke-width="1.8"/>
            <text x="34" y="60" fill="var(--accent)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">1. UNSORTED STREAMING WAVE</text>
            <text x="34" y="82" fill="var(--ink)" font-size="11">• RowIds: Iceberg v3 <tspan font-family="var(--font-mono)">_row_id</tspan> / ANN hits</text>
            <text x="34" y="101" fill="var(--ink)" font-size="11">• Keys: <tspan font-family="var(--font-mono)">(tenant_id, sub_id)</tspan> zones</text>
            <rect x="34" y="114" width="220" height="34" rx="6" fill="var(--accent-soft)" stroke="var(--accent)"/>
            <text x="144" y="135" text-anchor="middle" fill="var(--accent)" font-size="10.5" font-weight="700" font-family="var(--font-mono)">point_probe(32 KiB, 0 Prefetch)</text>
            <text x="34" y="170" fill="var(--ink-muted)" font-size="10.5" font-family="var(--font-mono)">Groups by (file, chunk) →</text>
            <text x="34" y="186" fill="var(--teal)" font-size="10.5" font-weight="700" font-family="var(--font-mono)">Scatters back to request_idx!</text>

            <!-- S3-FIFO + Pinned Tier Center -->
            <rect x="288" y="38" width="406" height="160" rx="9" fill="var(--bg-subtle)" stroke="var(--teal)" stroke-width="2"/>
            <text x="304" y="60" fill="var(--teal)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">2. S3-FIFO + PROTECTED PINNED TIER</text>

            <rect x="304" y="72" width="374" height="34" rx="6" fill="var(--violet-soft)" stroke="var(--violet)" stroke-width="1.6"/>
            <text x="491" y="93" text-anchor="middle" fill="var(--violet)" font-size="10.8" font-weight="700" font-family="var(--font-mono)">
              Pinned(Footer | ZoneMap | Bloom | DictValues) — 100% Retained
            </text>

            <rect x="304" y="114" width="114" height="44" rx="6" fill="var(--amber-soft)" stroke="var(--amber)"/>
            <text x="361" y="133" text-anchor="middle" fill="var(--amber)" font-size="10.5" font-weight="700" font-family="var(--font-mono)">Small 10%</text>
            <text x="361" y="149" text-anchor="middle" fill="var(--ink-muted)" font-size="9.5" font-family="var(--font-mono)">Drops 1-hit burst</text>

            <rect x="426" y="114" width="154" height="44" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.6"/>
            <text x="503" y="133" text-anchor="middle" fill="var(--teal)" font-size="10.5" font-weight="700" font-family="var(--font-mono)">Main 90% (2-bit)</text>
            <text x="503" y="149" text-anchor="middle" fill="var(--ink)" font-size="9.5" font-family="var(--font-mono)">Keeps Zipf hot pages</text>

            <rect x="588" y="114" width="90" height="44" rx="6" fill="var(--bg-elevated)" stroke="var(--border-strong)" stroke-dasharray="4 2"/>
            <text x="633" y="133" text-anchor="middle" fill="var(--ink)" font-size="10.5" font-weight="700" font-family="var(--font-mono)">Ghost</text>
            <text x="633" y="149" text-anchor="middle" fill="var(--ink-muted)" font-size="9.5" font-family="var(--font-mono)">Fast promote</text>

            <text x="304" y="182" fill="var(--teal)" font-size="10.8" font-weight="700" font-family="var(--font-mono)">
              ✓ Waves 2..6: ≥ 90% warm cache hit rate &amp; 0 physical S3 GETs!
            </text>

            <!-- Comparison vs Plain LRU -->
            <rect x="714" y="38" width="226" height="160" rx="9" fill="var(--bg-subtle)" stroke="var(--border-strong)"/>
            <text x="728" y="60" fill="var(--ink)" font-size="11.2" font-weight="700" font-family="var(--font-mono)">ZIPF(1.1) + 120-PG BURST</text>
            <text x="728" y="86" fill="var(--teal)" font-size="11" font-weight="700" font-family="var(--font-mono)">S3-FIFO Hit Rate: 67.9%</text>
            <rect x="728" y="94" width="136" height="14" rx="4" fill="var(--teal)"/>
            <text x="728" y="132" fill="var(--rose)" font-size="11" font-weight="700" font-family="var(--font-mono)">Plain LRU (Scan-Flushed)</text>
            <rect x="728" y="140" width="22" height="14" rx="4" fill="var(--rose)"/>
            <text x="728" y="176" fill="var(--ink-muted)" font-size="10.2">Cold scan burst evicts LRU</text>
            <text x="728" y="191" fill="var(--ink-muted)" font-size="10.2">hot set &amp; dictionaries!</text>
          `;

          el("drv-caption").innerHTML =
            `Verified in <code>probe_e2e</code> over real Vortex &amp; Parquet files: resolves <code>Plan::Deleted</code> masks before payload I/O, ` +
            `prunes <code>≥ 10/16</code> zones on composite keys, protects <code>100%</code> of pinned index/dictionary pages, and sustains <strong><code>≥ 90%</code> warm hit rate with <code>0</code> GETs</strong> across multi-wave bursts.`;
        } else {
          svg += `
            <text x="18" y="22" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
              PROBE_ROUTER (CLUSTER-AFFINITY DUAL OF Scan::splitter): Jump Consistent Hash + Google Bounded-Load Spillover
            </text>

            <!-- Incoming Wave Box -->
            <rect x="20" y="50" width="210" height="134" rx="9" fill="var(--bg-subtle)" stroke="var(--accent)" stroke-width="1.8"/>
            <text x="34" y="74" fill="var(--accent)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">ProbeRouter::route_wave</text>
            <text x="34" y="98" fill="var(--ink)" font-size="11">• <tspan font-family="var(--font-mono)">ConsistentHash</tspan> O(ln N)</text>
            <text x="34" y="118" fill="var(--ink)" font-size="11">• <tspan font-family="var(--font-mono)">RowIdRanges / KeyRanges</tspan></text>
            <text x="34" y="138" fill="var(--amber)" font-size="11" font-weight="700">• max_load_factor = 1.25</text>
            <text x="34" y="164" fill="var(--ink-muted)" font-size="10.2" font-family="var(--font-mono)">Preserves orig_request_indices</text>

            <!-- Routing Arrows -->
            <path d="M 230 85 C 295 85, 310 58, 370 58" fill="none" stroke="var(--teal)" stroke-width="2"/>
            <path d="M 230 105 C 295 105, 310 100, 370 100" fill="none" stroke="var(--rose)" stroke-width="2.6"/>
            <path d="M 230 125 C 295 125, 310 142, 370 142" fill="none" stroke="var(--amber)" stroke-width="2.2" stroke-dasharray="5 3"/>
            <path d="M 230 145 C 295 145, 310 184, 370 184" fill="none" stroke="var(--teal)" stroke-width="2"/>

            <!-- 4 Cluster Reader Nodes -->
            <rect x="370" y="40" width="315" height="34" rx="6" fill="var(--bg-elevated)" stroke="var(--teal)" stroke-width="1.6"/>
            <text x="384" y="61" fill="var(--ink)" font-size="11" font-family="var(--font-mono)"><tspan font-weight="700">Node 0</tspan> · Warm S3-FIFO [Blocks A, E] (24% load)</text>

            <rect x="370" y="82" width="315" height="34" rx="6" fill="var(--rose-soft)" stroke="var(--rose)" stroke-width="2"/>
            <text x="384" y="103" fill="var(--rose)" font-size="11" font-family="var(--font-mono)"><tspan font-weight="700">Node 1 (HOT KEY!)</tspan> · Capped @ ceil(W/4 × 1.25)</text>

            <rect x="370" y="124" width="315" height="34" rx="6" fill="var(--amber-soft)" stroke="var(--amber)" stroke-width="1.8"/>
            <text x="384" y="145" fill="var(--amber)" font-size="11" font-family="var(--font-mono)"><tspan font-weight="700">Node 2 (Spillover)</tspan> · Absorbs Node 1 excess!</text>

            <rect x="370" y="166" width="315" height="34" rx="6" fill="var(--bg-elevated)" stroke="var(--teal)" stroke-width="1.6"/>
            <text x="384" y="187" fill="var(--ink)" font-size="11" font-family="var(--font-mono)"><tspan font-weight="700">Node 3</tspan> · Warm S3-FIFO [Blocks D, H] (21% load)</text>

            <!-- Coordinator Reassembly -->
            <rect x="712" y="50" width="228" height="134" rx="9" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.8"/>
            <text x="726" y="74" fill="var(--teal)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">EXACT REASSEMBLY</text>
            <text x="726" y="100" fill="var(--ink)" font-size="11">Sub-waves execute in parallel</text>
            <text x="726" y="118" fill="var(--ink)" font-size="11">on warm node caches, then</text>
            <text x="726" y="136" fill="var(--ink)" font-size="11">scatter via <tspan font-family="var(--font-mono)">orig_request_indices</tspan></text>
            <text x="726" y="164" fill="var(--teal)" font-size="10.8" font-weight="700" font-family="var(--font-mono)">→ 0 node overload · 100% parity</text>
          `;

          el("drv-caption").innerHTML =
            `Where <code>Scan::splitter</code> partitions sequential byte ranges across stateless workers, <code>ProbeRouter</code> routes point-lookup waves ` +
            `deterministically to <strong>preserve per-node <code>S3FifoCache</code> hit rates</strong> while bounding tail latency on skewed hot keys.`;
        }
      } else {
        // 8-Way Merge Walkthrough: ZoneClusterPlanner + 68% 0-decode PassthroughZone + LWW Stage-2 skip
        svg += `
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            MERGE (8-WAY SORTED SST COMPACTION): ZoneClusterPlanner → 68% 0-Decode PassthroughZone + SliceMerger (4B Recipe) + LWW Skip
          </text>

          <!-- Cold Disjoint SST Runs -> PassthroughZone -->
          <rect x="24" y="46" width="430" height="148" rx="9" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
          <text x="40" y="70" fill="var(--teal)" font-size="12" font-weight="700" font-family="var(--font-mono)">
            DISJOINT COLD ZONES (87 / 128 ZONES = 68.0%)
          </text>
          <rect x="40" y="84" width="118" height="26" rx="5" fill="var(--bg-elevated)" stroke="var(--teal)"/>
          <text x="99" y="101" text-anchor="middle" fill="var(--ink)" font-size="10.5" font-family="var(--font-mono)">SST #0 [0..999]</text>
          <rect x="172" y="84" width="126" height="26" rx="5" fill="var(--bg-elevated)" stroke="var(--teal)"/>
          <text x="235" y="101" text-anchor="middle" fill="var(--ink)" font-size="10.5" font-family="var(--font-mono)">SST #1 [1000..1999]</text>
          <text x="314" y="101" fill="var(--teal)" font-size="12" font-weight="700" font-family="var(--font-mono)">→ 0 Key Comparisons!</text>
          <text x="40" y="136" fill="var(--ink)" font-size="11.5">
            Emitted directly as compressed Vortex <tspan font-family="var(--font-mono)" font-weight="700">PassthroughZone</tspan> slices
          </text>
          <text x="40" y="156" fill="var(--ink-muted)" font-size="11">
            Zero key decode · Zero value decode · Zero re-encoding CPU
          </text>

          <!-- Hot Overlapping SST Runs -> SliceMerger + Stage-2 LWW -->
          <rect x="478" y="46" width="458" height="148" rx="9" fill="var(--accent-soft)" stroke="var(--accent)" stroke-width="2"/>
          <text x="494" y="70" fill="var(--accent)" font-size="12" font-weight="700" font-family="var(--font-mono)">
            OVERLAPPING HOT CLUSTER (41 / 128 ZONES = 32.0%)
          </text>
          <text x="494" y="96" fill="var(--ink)" font-size="11.5">
            1. Stage 1 fetches ONLY key + seq columns into 8-way <tspan font-family="var(--font-mono)" font-weight="700">SliceMerger</tspan>
          </text>
          <text x="494" y="118" fill="var(--ink)" font-size="11.5">
            2. Emits compact 4B <tspan font-family="var(--font-mono)" font-weight="700">MergeRecipePlan (stream_idx, run_len)</tspan>
          </text>
          <text x="494" y="140" fill="var(--ink)" font-size="11.5">
            3. <tspan font-family="var(--font-mono)" font-weight="700">LastWriteWins</tspan> skips Stage-2 payload I/O on superseded keys!
          </text>
          <text x="494" y="168" fill="var(--accent)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            → 3.26 ms vs 17.36 ms 20T naive (5.33× faster · 3.09 MB vs 44.55 MB read!)
          </text>
        `;

        el("drv-caption").innerHTML =
          `Verified across 8 sorted Vortex SSTs (<code>1.05M</code> rows): <code>VarBinViewArray::new_handle</code> rewires 16-byte string views across buffers with ` +
          `<strong>zero string byte copies</strong>, beating a 20-thread eager Arrow merge by <strong><code>5.33×</code> on NVMe</strong> and <strong><code>2.22×</code> on S3 (LWW) / <code>2.04×</code> (KeepAll)</strong>.`;
      }

      svg += `</svg>`;
      el("drv-svg-wrap").innerHTML = svg;
    }

    render();
  }

  // =========================================================================
  // SECTION 5B: Verified Apple M5 Max Benchmark Explorer
  // =========================================================================
  function initBenchmarkExplorer() {
    const suites = DATA.benchmarks;
    const preferredOrder = [
      "datafusion_sql",
      "clickbench_10m",
      "parquet_zero_arrow",
      "vortex_standalone",
      "drivers_and_dv",
      "host_embedding"
    ];
    const suiteKeys = [
      ...preferredOrder.filter((k) => suites[k]),
      ...Object.keys(suites).filter((k) => !preferredOrder.includes(k))
    ];
    const state = {
      suiteKey: "datafusion_sql",
      env: "s3" // "nvme" | "s3"
    };

    const tabsWrap = el("bm-suite-tabs");
    const shortLabels = {
      datafusion_sql: "DataFusion SQL (17/17 S3 Sweep)",
      clickbench_10m: "10M ClickBench SQL (5/5 S3)",
      parquet_zero_arrow: "Zero-Arrow Parquet (14/14)",
      vortex_standalone: "Vortex Scan (5.49B/s)",
      drivers_and_dv: "Probe · Merge · Puffin DV",
      host_embedding: "Host · DynFilter · LIMIT"
    };

    suiteKeys.forEach((k) => {
      const b = document.createElement("button");
      b.type = "button";
      b.className = "chip" + (k === state.suiteKey ? " active" : "");
      b.textContent = shortLabels[k] || suites[k].title;
      b.dataset.key = k;
      b.addEventListener("click", () => {
        state.suiteKey = k;
        render();
      });
      tabsWrap.appendChild(b);
    });

    el("bm-env-nvme").addEventListener("click", () => {
      state.env = "nvme";
      render();
    });
    el("bm-env-s3").addEventListener("click", () => {
      state.env = "s3";
      render();
    });

    function render() {
      el("bm-env-nvme").classList.toggle("primary", state.env === "nvme");
      el("bm-env-s3").classList.toggle("primary", state.env === "s3");

      tabsWrap.querySelectorAll(".chip").forEach((c) => {
        c.classList.toggle("active", c.dataset.key === state.suiteKey);
      });

      const suite = suites[state.suiteKey];
      el("bm-subtitle").innerHTML = `<strong>${esc(suite.title)}</strong> — ${esc(suite.subtitle)}`;

      const rowsHtml = suite.cases
        .map((c) => {
          const isNvme = state.env === "nvme";
          if (!isNvme && (c.s3ScandalMs === null || c.s3BaselineMs === null)) {
            return `
              <div class="bench-row">
                <div class="bench-row-head">
                  <div>
                    <div class="bench-label">${esc(c.label)}</div>
                    <div class="bench-detail">${esc(c.detail)}</div>
                  </div>
                  <span class="speedup-badge">${esc(c.badge)}</span>
                </div>
                <div style="font-size:0.78rem;color:var(--ink-muted);padding:0.25rem 0;">
                  ℹ️ ${esc(c.s3Note || "Measured on NVMe suite only.")}
                </div>
              </div>
            `;
          }

          const scMs = isNvme ? c.nvmeScandalMs : c.s3ScandalMs;
          const baseMs = isNvme ? c.nvmeBaselineMs : c.s3BaselineMs;
          const maxMs = Math.max(scMs, baseMs, 0.01);
          const scPct = Math.max(2.2, (scMs / maxMs) * 100);
          const basePct = Math.max(2.2, (baseMs / maxMs) * 100);

          const scRight = isNvme
            ? `${scMs.toFixed(2)} ms`
            : `${scMs.toFixed(2)} ms (${c.s3ScandalGets} GET${c.s3ScandalGets === 1 ? "" : "s"})`;
          const baseRight = isNvme
            ? `${baseMs.toFixed(2)} ms`
            : `${baseMs.toFixed(2)} ms (${c.s3BaselineGets} GETs)`;

          return `
            <div class="bench-row">
              <div class="bench-row-head">
                <div>
                  <div class="bench-label">${esc(c.label)}</div>
                  <div class="bench-detail">${esc(c.detail)}</div>
                </div>
                <span class="speedup-badge">${esc(c.badge)}</span>
              </div>
              <div class="bar-pair">
                <strong style="color:var(--accent)">Scandal</strong>
                <div class="bar-track"><div class="bar-fill scandal" style="width:${scPct.toFixed(1)}%"></div></div>
                <span class="bar-val"><strong>${esc(scRight)}</strong></span>
              </div>
              <div class="bar-pair">
                <span style="color:var(--ink-muted);white-space:nowrap;overflow:hidden;text-overflow:ellipsis;" title="${esc(c.baselineName)}">${esc(c.baselineName.split(" ")[0])}</span>
                <div class="bar-track"><div class="bar-fill baseline" style="width:${basePct.toFixed(1)}%"></div></div>
                <span class="bar-val" style="color:var(--ink-muted)">${esc(baseRight)}</span>
              </div>
            </div>
          `;
        })
        .join("");

      el("bm-chart-rows").innerHTML = rowsHtml;
    }

    render();
  }

  // Boot all interactive modules
  initTheme();
  initMxnLab();
  initMorselSimulator();
  initRowSetExplorer();
  initIoSchedulerLab();
  initDriversWalkthrough();
  initBenchmarkExplorer();
})();
