// Chapter 5 Interactive Labs — Sans-IO IoScheduler, SegmentBudget & SharedIoPump Contention
// Pure vanilla JS, zero external dependencies, 0 HTML tags inside SVG <text>.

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
  // LAB 1: Sans-IO IoScheduler & SegmentBudget Explorer
  // =========================================================================
  function initSchedulerLab() {
    const state = {
      scenario: "coalesce", // "coalesce" | "pioneer" | "detach"
      profile: "s3", // "s3" | "nvme"
      projCols: 32,
      hugeBlobGap: true,
      activeFollowers: 15,
      retainedSliceMiB: 1.0
    };

    document.querySelectorAll("#io-scenario-tabs [data-scn]").forEach((btn) => {
      btn.addEventListener("click", () => {
        state.scenario = btn.getAttribute("data-scn");
        renderDynamicControls();
        render();
      });
    });

    el("io-prof-s3").addEventListener("click", () => {
      state.profile = "s3";
      render();
    });
    el("io-prof-nvme").addEventListener("click", () => {
      state.profile = "nvme";
      render();
    });

    function renderDynamicControls() {
      const wrap = el("io-dynamic-ctrl");
      if (state.scenario === "coalesce") {
        wrap.innerHTML = `
          <span class="control-label">Projected Cols:</span>
          <input id="io-cols-slider" type="range" min="4" max="64" step="4" value="${state.projCols}" style="max-width:150px;" />
          <strong id="io-cols-val" style="font-family:var(--font-mono);min-width:2.2rem;">${state.projCols}</strong>
          <button id="io-blob-btn" type="button" class="chip ${state.hugeBlobGap ? "active" : ""}">
            12 MiB Unprojected Middle Blob: ${state.hugeBlobGap ? "ON" : "OFF"}
          </button>
        `;
        el("io-cols-slider").addEventListener("input", (e) => {
          state.projCols = Number(e.target.value);
          el("io-cols-val").textContent = String(state.projCols);
          render();
        });
        el("io-blob-btn").addEventListener("click", () => {
          state.hugeBlobGap = !state.hugeBlobGap;
          renderDynamicControls();
          render();
        });
      } else if (state.scenario === "pioneer") {
        wrap.innerHTML = `
          <span class="control-label">Follower Workers Competing for 2.0 MiB Cap:</span>
          <input id="io-fol-slider" type="range" min="1" max="15" step="1" value="${state.activeFollowers}" style="max-width:170px;" />
          <strong id="io-fol-val" style="font-family:var(--font-mono);min-width:2.5rem;">${state.activeFollowers}T</strong>
        `;
        el("io-fol-slider").addEventListener("input", (e) => {
          state.activeFollowers = Number(e.target.value);
          el("io-fol-val").textContent = state.activeFollowers + "T";
          render();
        });
      } else {
        wrap.innerHTML = `
          <span class="control-label">Retained Slice Inside 16.0 MiB Coalesced Buffer:</span>
          <input id="io-det-slider" type="range" min="25" max="800" step="25" value="${Math.round(state.retainedSliceMiB * 100)}" style="max-width:170px;" />
          <strong id="io-det-val" style="font-family:var(--font-mono);min-width:4.8rem;">${state.retainedSliceMiB.toFixed(2)} MiB</strong>
        `;
        el("io-det-slider").addEventListener("input", (e) => {
          state.retainedSliceMiB = Number(e.target.value) / 100;
          el("io-det-val").textContent = state.retainedSliceMiB.toFixed(2) + " MiB";
          render();
        });
      }
    }

    function render() {
      document.querySelectorAll("#io-scenario-tabs [data-scn]").forEach((btn) => {
        btn.classList.toggle("primary", btn.getAttribute("data-scn") === state.scenario);
      });
      el("io-prof-s3").classList.toggle("primary", state.profile === "s3");
      el("io-prof-nvme").classList.toggle("primary", state.profile === "nvme");

      const isS3 = state.profile === "s3";
      const W = 960;
      const H = 228;
      let svg = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Sans-IO IoScheduler diagram">`;

      if (state.scenario === "coalesce") {
        const cols = state.projCols;
        const leftCols = Math.floor(cols / 2);
        const rightCols = cols - leftCols;
        const s3Gets = state.hugeBlobGap ? 2 : 1;
        const nvmeGets = Math.max(2, Math.ceil(cols / 6) + (state.hugeBlobGap ? 1 : 0));
        const gets = isS3 ? s3Gets : nvmeGets;
        const cfgText = isS3
          ? "CoalesceConfig::object_storage() { distance: 1 MiB, max_size: 16 MiB }"
          : "CoalesceConfig::nvme() { distance: 128 KiB, max_size: 2 MiB }";

        svg += `
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            PASSIVE IoIntent::Announce + BIDIRECTIONAL COALESCER — ${cfgText}
          </text>
          <text x="18" y="47" fill="var(--ink)" font-size="12">
            RowGroup Byte Layout (${cols} Announced Projected Columns${state.hugeBlobGap ? " + 12 MiB Unprojected Blob in Middle" : ", Contiguous Layout"}):
          </text>
        `;

        if (state.hugeBlobGap) {
          const lw = Math.max(4, Math.min(16, Math.floor(290 / Math.max(1, leftCols)) - 3));
          for (let i = 0; i < leftCols; i++) {
            const x = 22 + (i * 296) / Math.max(1, leftCols);
            svg += `<rect x="${x.toFixed(1)}" y="60" width="${lw}" height="26" rx="2" fill="var(--accent)"/>`;
          }
          svg += `
            <rect x="330" y="60" width="290" height="26" rx="4" fill="var(--bg-subtle)" stroke="var(--rose)" stroke-dasharray="4 3"/>
            <text x="475" y="77" text-anchor="middle" fill="var(--rose)" font-size="11" font-family="var(--font-mono)" font-weight="700">
              Unprojected 12 MiB Blob (&gt; distance — Skipped!)
            </text>
          `;
          const rw = Math.max(4, Math.min(16, Math.floor(290 / Math.max(1, rightCols)) - 3));
          for (let i = 0; i < rightCols; i++) {
            const x = 634 + (i * 296) / Math.max(1, rightCols);
            svg += `<rect x="${x.toFixed(1)}" y="60" width="${rw}" height="26" rx="2" fill="var(--accent)"/>`;
          }
        } else {
          const cw = Math.max(4, Math.min(18, Math.floor(900 / cols) - 3));
          for (let i = 0; i < cols; i++) {
            const x = 22 + (i * 908) / cols;
            svg += `<rect x="${x.toFixed(1)}" y="60" width="${cw}" height="26" rx="2" fill="var(--accent)"/>`;
          }
        }

        // Coalesced Physical Reads
        if (isS3) {
          if (state.hugeBlobGap) {
            svg += `
              <rect x="20" y="102" width="300" height="36" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
              <text x="170" y="124" text-anchor="middle" fill="var(--teal)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
                Physical GET #1 (Cols 0..${leftCols - 1} Coalesced)
              </text>
              <rect x="632" y="102" width="300" height="36" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
              <text x="782" y="124" text-anchor="middle" fill="var(--teal)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
                Physical GET #2 (Cols ${leftCols}..${cols - 1} Coalesced)
              </text>
            `;
          } else {
            svg += `
              <rect x="20" y="102" width="912" height="36" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
              <text x="476" y="124" text-anchor="middle" fill="var(--teal)" font-size="12" font-weight="700" font-family="var(--font-mono)">
                Single Aligned Physical GET #1 (All ${cols} Columns Merged Into 1 S3 Round-Trip!)
              </text>
            `;
          }
        } else {
          const boxes = Math.min(8, gets);
          for (let g = 0; g < boxes; g++) {
            const gx = state.hugeBlobGap
              ? g < boxes / 2
                ? 20 + g * (296 / (boxes / 2))
                : 632 + (g - boxes / 2) * (296 / (boxes / 2))
              : 20 + g * (912 / boxes);
            const gw = state.hugeBlobGap ? 280 / (boxes / 2) : 896 / boxes;
            svg += `
              <rect x="${gx.toFixed(1)}" y="102" width="${gw.toFixed(1)}" height="36" rx="5" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.6"/>
              <text x="${(gx + gw / 2).toFixed(1)}" y="124" text-anchor="middle" fill="var(--teal)" font-size="10" font-weight="700" font-family="var(--font-mono)">pread #${g + 1}</text>
            `;
          }
        }

        // Comparison vs naive per-column GETs
        const naiveMs = isS3 ? cols * 50 * 0.25 + 65 : cols * 0.08;
        const scandalMs = isS3 ? 52 * gets + cols * 0.35 : gets * 0.06;
        svg += `
          <rect x="20" y="156" width="912" height="54" rx="8" fill="var(--bg-subtle)" stroke="var(--border-strong)"/>
          <text x="36" y="178" fill="var(--ink)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
            Why Continue-Past-Gap Matters:
          </text>
          <text x="36" y="197" fill="var(--ink-muted)" font-size="11" font-family="var(--font-mono)">
            When Col ${leftCols - 1} demands bytes, right-sweep sees the 12 MiB gap &gt; 1 MiB, skips over it without pulling 12 MiB of dead bytes, and Col ${leftCols} forms GET #2!
          </text>
        `;

        el("io-sched-metrics").innerHTML = `
          <div class="metric-box"><span class="k">Physical Reads</span><span class="v">${gets} vs ${cols} naive</span><span class="sub">${(cols / gets).toFixed(1)}× fewer I/O ops</span></div>
          <div class="metric-box"><span class="k">Dead Blob Bytes Read</span><span class="v">0 B</span><span class="sub">${state.hugeBlobGap ? "12 MiB unprojected blob skipped" : "All columns contiguous"}</span></div>
          <div class="metric-box"><span class="k">Modeled Latency</span><span class="v">${scandalMs.toFixed(1)} ms</span><span class="sub">vs ~${naiveMs.toFixed(1)} ms uncoalesced</span></div>
          <div class="metric-box"><span class="k">Completion Wake</span><span class="v">O(1) ReadBatch</span><span class="sub">Single alloc wakes all ${cols} leaves</span></div>
        `;

        const banner = el("io-sched-banner");
        banner.className = "status-banner ok";
        banner.innerHTML =
          `<strong>Real Benchmark Anchor (TPC-H Q6 &amp; Q9 on 50 ms S3):</strong> ` +
          `On Q6, <code>scandal-parquet</code> collapses <code>df-parquet</code>'s <strong><code>405</code> GETs into <code>1</code> GET</strong> (<code>108.6 ms</code> vs <code>1,313.4 ms</code> = <code>12.10×</code> faster). ` +
          `On 6-table Q9, passive <code>Announce</code> collapses <strong><code>4,103</code> GETs into <code>12</code> Vortex / <code>13</code> Parquet GETs</strong>.`;
      } else if (state.scenario === "pioneer") {
        const followers = state.activeFollowers;
        const usedMiB = Math.min(1.92, 0.25 + followers * 0.12);
        const utilPct = Math.round((usedMiB / 2.0) * 100);
        const prefetchAllowed = utilPct < 75;
        const barW = Math.round((usedMiB / 2.0) * 680);

        svg += `
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            INVARIANT R3: GLOBAL PIONEER RESERVE UNDER 2.0 MiB SEGMENT_BUDGET (${followers + 1} TOTAL WORKERS)
          </text>

          <rect x="20" y="42" width="680" height="32" rx="6" fill="var(--bg-subtle)" stroke="var(--border-strong)"/>
          <rect x="20" y="42" width="${barW}" height="32" rx="6" fill="${prefetchAllowed ? "var(--accent)" : "var(--amber)"}"/>
          <line x1="530" y1="36" x2="530" y2="80" stroke="var(--rose)" stroke-width="2.2"/>
          <text x="530" y="92" text-anchor="middle" fill="var(--rose)" font-size="10" font-weight="700" font-family="var(--font-mono)">75% Prefetch Gate (1.50 MiB)</text>

          <rect x="716" y="42" width="218" height="32" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
          <text x="825" y="62" text-anchor="middle" fill="var(--teal)" font-size="11" font-weight="700" font-family="var(--font-mono)">Pioneer Uncapped Permit ✓</text>

          <!-- Three Priority Rings -->
          <rect x="20" y="108" width="292" height="104" rx="8" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
          <text x="34" y="130" fill="var(--teal)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">[0] PIONEER (LOWEST row_start)</text>
          <text x="34" y="152" fill="var(--ink)" font-size="11">Worker 0 finishing oldest morsel M0</text>
          <text x="34" y="171" fill="var(--ink-muted)" font-size="10.5">Evicts cached segments &amp; may overshoot</text>
          <text x="34" y="193" fill="var(--teal)" font-size="10.8" font-weight="700" font-family="var(--font-mono)">→ Completes M0 &amp; frees permits!</text>

          <rect x="330" y="108" width="292" height="104" rx="8" fill="var(--bg-subtle)" stroke="var(--amber)" stroke-width="1.6"/>
          <text x="344" y="130" fill="var(--amber)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">[1] DEMAND (${followers} FOLLOWERS)</text>
          <text x="344" y="152" fill="var(--ink)" font-size="11">${utilPct >= 90 ? "Parked cleanly on epoch Waiter" : "Acquiring permits within 2.0 MiB"}</text>
          <text x="344" y="171" fill="var(--ink-muted)" font-size="10.5">Zero spin loops · Zero 10ms poll timers</text>
          <text x="344" y="193" fill="var(--amber)" font-size="10.8" font-weight="700" font-family="var(--font-mono)">→ Woken FIFO as Pioneer finishes</text>

          <rect x="640" y="108" width="294" height="104" rx="8" fill="${prefetchAllowed ? "var(--bg-subtle)" : "var(--rose-soft)"}" stroke="${prefetchAllowed ? "var(--teal)" : "var(--rose)"}" stroke-width="1.6"/>
          <text x="654" y="130" fill="${prefetchAllowed ? "var(--teal)" : "var(--rose)"}" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
            [2] PREFETCH (${prefetchAllowed ? "ACTIVE &lt;75%" : "GATED OFF ≥75%"})
          </text>
          <text x="654" y="152" fill="var(--ink)" font-size="11">Speculative morsel N+1 read-ahead</text>
          <text x="654" y="171" fill="var(--ink-muted)" font-size="10.5">Budget util = ${utilPct}% (${usedMiB.toFixed(2)} / 2.00 MiB)</text>
          <text x="654" y="193" fill="${prefetchAllowed ? "var(--teal)" : "var(--rose)"}" font-size="10.8" font-weight="700" font-family="var(--font-mono)">
            ${prefetchAllowed ? "→ Overlapping S3 TTFB cleanly" : "→ Declined so Demand never starves"}
          </text>
        `;

        el("io-sched-metrics").innerHTML = `
          <div class="metric-box"><span class="k">Budget Utilization</span><span class="v">${usedMiB.toFixed(2)} / 2.0 MiB</span><span class="sub">${utilPct}% (${prefetchAllowed ? "Prefetch ON" : "Prefetch GATED"})</span></div>
          <div class="metric-box"><span class="k">Global Pioneer</span><span class="v">1 Unblocked</span><span class="sub">Ordered by (row_start, depth)</span></div>
          <div class="metric-box"><span class="k">Deadlock Risk</span><span class="v">0 (Chaos Tested)</span><span class="sub">16-worker 2 MiB S0 torture gate</span></div>
          <div class="metric-box"><span class="k">Wakeup Primitive</span><span class="v">Epoch Waiter</span><span class="sub">3/3 Loom concurrency verified</span></div>
        `;

        const banner = el("io-sched-banner");
        banner.className = "status-banner ok";
        banner.innerHTML =
          `<strong>Why Naive Semaphores Deadlock Multi-Stage Scans:</strong> ` +
          `If 16 workers each hold <code>128 KiB</code> of Stage-1 filter buffers (filling <code>2.0 MiB</code>) and block waiting for Stage-3 payload permits, ` +
          `a flat semaphore deadlocks forever. Exempting the single oldest morsel (<strong>Pioneer</strong>) guarantees monotonic completion.`;
      } else {
        const slice = state.retainedSliceMiB;
        const parent = 16.0;
        const detached = slice * 4 < parent;
        const retainedFootprint = detached ? slice : parent;
        const freedMiB = detached ? parent - slice : 0;
        const slicePx = Math.max(28, Math.round((slice / parent) * 890));

        svg += `
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            INVARIANT R4 / S9: DETACH-ON-RETAIN RULE (slice_len * 4 &lt; parent_len) ON 16.0 MiB COALESCED BUFFER
          </text>

          <text x="20" y="52" fill="var(--ink)" font-size="12" font-weight="600">
            1. Coalesced 16.0 MiB Buffer Arrives — Retaining ${slice.toFixed(2)} MiB Dictionary / Index Slice (${((slice / parent) * 100).toFixed(1)}%):
          </text>
          <rect x="20" y="62" width="890" height="34" rx="6" fill="var(--bg-subtle)" stroke="var(--border-strong)" stroke-width="1.6"/>
          <rect x="20" y="62" width="${slicePx}" height="34" rx="6" fill="var(--accent)"/>
          <text x="${20 + slicePx / 2}" y="83" text-anchor="middle" fill="#fff" font-size="10.5" font-weight="700" font-family="var(--font-mono)">
            ${slice.toFixed(2)}M
          </text>
          <text x="${Math.min(820, 40 + slicePx + (890 - slicePx) / 2)}" y="83" text-anchor="middle" fill="var(--ink-muted)" font-size="11" font-family="var(--font-mono)">
            ${(parent - slice).toFixed(2)} MiB Transient Sibling Pages (Already Decoded)
          </text>

          <text x="20" y="128" fill="var(--ink)" font-size="12" font-weight="600">
            2. Policy Check: ${slice.toFixed(2)} × 4 = ${(slice * 4).toFixed(2)} MiB ${detached ? "&lt; 16.00 MiB → DETACH &amp; FREE PARENT!" : "≥ 16.00 MiB → KEEP ZERO-COPY SLICE!"}
          </text>
        `;

        if (detached) {
          svg += `
            <rect x="20" y="140" width="${Math.max(115, slicePx)}" height="42" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
            <text x="${20 + Math.max(115, slicePx) / 2}" y="165" text-anchor="middle" fill="var(--teal)" font-size="11" font-weight="700" font-family="var(--font-mono)">
              Copied ${slice.toFixed(2)} MiB
            </text>
            <rect x="${32 + Math.max(115, slicePx)}" y="140" width="${878 - Math.max(115, slicePx)}" height="42" rx="6" fill="var(--bg)" stroke="var(--teal)" stroke-dasharray="5 3"/>
            <text x="${32 + Math.max(115, slicePx) + (878 - Math.max(115, slicePx)) / 2}" y="165" text-anchor="middle" fill="var(--teal)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
              ✓ 16.0 MiB Coalesced Buffer Dropped — ${freedMiB.toFixed(2)} MiB Returned to SegmentBudget!
            </text>
          `;
        } else {
          svg += `
            <rect x="20" y="140" width="890" height="42" rx="6" fill="var(--accent-soft)" stroke="var(--accent)" stroke-width="2"/>
            <text x="465" y="165" text-anchor="middle" fill="var(--accent)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
              Dense Slice (≥ 25% of Parent) → Zero-Copy Arc Slice Kept Without memcpy!
            </text>
          `;
        }

        el("io-sched-metrics").innerHTML = `
          <div class="metric-box"><span class="k">4× Threshold</span><span class="v">&lt; 4.00 MiB</span><span class="sub">${slice.toFixed(2)} × 4 = ${(slice * 4).toFixed(2)} MiB</span></div>
          <div class="metric-box"><span class="k">Action Taken</span><span class="v">${detached ? "Compact Copy" : "Zero-Copy Slice"}</span><span class="sub">${detached ? "Prevents 4000× pin blowup" : "Avoids large memcpy"}</span></div>
          <div class="metric-box"><span class="k">Cached RAM Held</span><span class="v">${retainedFootprint.toFixed(2)} MiB</span><span class="sub">${detached ? "vs 16.00 MiB naive slice" : "High useful byte density"}</span></div>
          <div class="metric-box"><span class="k">Budget Freed</span><span class="v">${freedMiB.toFixed(2)} MiB</span><span class="sub">${((freedMiB / parent) * 100).toFixed(1)}% reclaimed immediately</span></div>
        `;

        const banner = el("io-sched-banner");
        banner.className = "status-banner ok";
        banner.innerHTML =
          `<strong>S9 Anti-Pinning Guarantee:</strong> ` +
          `In our <code>4,000×</code> slice-pinning chaos gate, retaining a tiny <code>4 KiB</code> dictionary from each <code>16 MiB</code> coalesced read ` +
          `would pin <code>64 GiB</code> via naive zero-copy refcounts; <code>DetachPolicy</code> keeps retained memory strictly at <code>16 MiB</code>.`;
      }

      svg += `</svg>`;
      el("io-sched-svg").innerHTML = svg;
    }

    renderDynamicControls();
    render();
  }

  // =========================================================================
  // LAB 2: SharedIoPump — SharedRuntime vs DedicatedThread Empirical Explorer
  // =========================================================================
  function initHostPumpLab() {
    const WORKLOADS = {
      cb_q23_10m: {
        title: "10M-Row ClickBench CB-Q23 (NVMe · URL LIKE '%google%' + Zstd + GROUP BY)",
        sharedVxMs: 17.30,
        dedicVxMs: 14.12,
        sharedPqMs: 30.38,
        dedicPqMs: 25.56,
        basePqMs: 26.43,
        cpuPct: "85% – 89%",
        gets: "100 PQ / 620 VX",
        speedupBadge: "1.23× VX · 1.19× PQ DedicatedThread Win",
        takeaway:
          "<strong>Heavy Multi-Column Decode + String Filter + Aggregation (NVMe):</strong> " +
          "All 16 Tokio worker threads spend 85–89% of their time decompressing Zstd string pages, scanning <code>LIKE '%google%'</code>, and updating hash groups. " +
          "Moving <code>SharedIoPump</code> onto <code>DedicatedThread</code> (<code>'scandal-io-pump'</code>) cuts Vortex latency from <code>17.30 → 14.12 ms</code> (<strong><code>1.23×</code></strong>) " +
          "and Parquet from <code>30.38 → 25.56 ms</code> (<strong><code>1.19×</code></strong>, overtaking <code>df-parquet</code>'s <code>26.43 ms</code>!)."
      },
      tpch_q7_q10: {
        title: "TPC-H SF=1.0 Q7 (6-Table Join) & Q10 (4-Way Join + 7-Col GROUP BY) on NVMe",
        sharedVxMs: 10.40,
        dedicVxMs: 10.54,
        sharedPqMs: 21.41,
        dedicPqMs: 17.93,
        basePqMs: 25.08,
        cpuPct: "73% – 86%",
        gets: "56 PQ / 34 VX (Q10)",
        speedupBadge: "1.19× PQ DedicatedThread Win on Both Q7 & Q10",
        takeaway:
          "<strong>Multi-Table HashJoin Pipelines (NVMe):</strong> " +
          "While DataFusion probes 4–6 concurrent hash tables and dynamic Bloom filters prune <code>703</code> Vortex zones / <code>49–120</code> Parquet RowGroups, " +
          "<code>DedicatedThread</code> accelerates <code>scandal-parquet</code> by <strong><code>1.19×</code></strong> on both Q10 (<code>21.41 → 17.93 ms</code> vs <code>df-parquet</code> <code>25.08 ms</code>) " +
          "and Q7 (<code>34.03 → 28.54 ms</code>), while <code>scandal-vortex</code> takes #1 overall on Q10 at <strong><code>10.40 ms</code></strong>."
      },
      cb_q29_10m: {
        title: "10M-Row ClickBench CB-Q29 (NVMe · 1 Int64 Column + 1.67M-Group Hash Shuffle)",
        sharedVxMs: 16.92,
        dedicVxMs: 17.23,
        sharedPqMs: 19.59,
        dedicPqMs: 19.91,
        basePqMs: 21.76,
        cpuPct: "92% – 97%",
        gets: "100 PQ / 78 VX (24 MiB)",
        speedupBadge: "#1 NVMe on Both Formats (0.98× Parity)",
        takeaway:
          "<strong>Pure Downstream Operator CPU (92–97% HashAggregate):</strong> " +
          "<code>CB-Q29</code> reads only a single 8-byte <code>user_id</code> column (<code>24–25 MiB</code>) and spends ~95% of query time inside DataFusion's " +
          "<code>GroupedHashAggregateStream</code> partitioning <code>~1.67M</code> distinct users. Synchronous <code>pread</code> on <code>SharedRuntime</code> has <code>0 µs</code> cross-thread hop, " +
          "tying <code>DedicatedThread</code> (<code>0.98×</code>) and beating both <code>vortex-df</code> (<code>16.92 vs 17.94 ms</code>) and <code>df-parquet</code> (<code>19.59 vs 21.76 ms</code>)!"
      },
      tpch_q9_s3: {
        title: "TPC-H SF=1.0 Q9 on Cloud s3_50ms (6-Table Join · 4,103 → 12/13 Coalesced GETs)",
        sharedVxMs: 718.37,
        dedicVxMs: 720.39,
        sharedPqMs: 806.80,
        dedicPqMs: 784.30,
        basePqMs: 2393.89,
        cpuPct: "4% CPU · 96% S3 RTT",
        gets: "12 VX / 13 PQ vs 4,103 DF-PQ",
        speedupBadge: "1.03× Pump Parity · 3.33× Faster Than DF-PQ!",
        takeaway:
          "<strong>Why S3 Joins Didn't Starve Even on SharedRuntime:</strong> " +
          "At <code>50 ms</code> TTFB, <code>IoIntent::Announce</code> collapsed <code>4,103</code> fragmented column reads into just <strong><code>12</code> Vortex / <code>13</code> Parquet GET waves</strong> " +
          "(and <code>14</code> GETs on Q18 = <code>7.96×</code> faster). Because the pump only wakes a dozen times across the entire 720 ms query, Tokio poll-queue jitter is negligible compared to coalescing!"
      }
    };

    let activeKey = "cb_q23_10m";

    document.querySelectorAll("#pump-workload-tabs [data-wk]").forEach((btn) => {
      btn.addEventListener("click", () => {
        activeKey = btn.getAttribute("data-wk");
        render();
      });
    });

    function render() {
      document.querySelectorAll("#pump-workload-tabs [data-wk]").forEach((btn) => {
        btn.classList.toggle("primary", btn.getAttribute("data-wk") === activeKey);
      });

      const w = WORKLOADS[activeKey];
      const maxMs = Math.max(w.sharedVxMs, w.dedicVxMs, w.sharedPqMs, w.dedicPqMs, w.basePqMs);
      const scale = (ms) => Math.max(18, Math.round((ms / maxMs) * 520));

      const W = 960;
      const H = 225;
      const rows = [
        { label: "df-parquet (baseline)", ms: w.basePqMs, col: "var(--ink-faint)" },
        { label: "scandal-df-pq (SharedRuntime)", ms: w.sharedPqMs, col: "var(--amber)" },
        { label: "scandal-df-pq (DedicatedThread)", ms: w.dedicPqMs, col: "var(--teal)" },
        { label: "scandal-df-vx (SharedRuntime)", ms: w.sharedVxMs, col: "var(--violet)" },
        { label: "scandal-df-vx (DedicatedThread)", ms: w.dedicVxMs, col: "var(--accent)" }
      ];

      let svg = `
        <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="SharedRuntime vs DedicatedThread benchmark chart">
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            ${esc(w.title)}
          </text>
      `;

      rows.forEach((r, idx) => {
        const y = 42 + idx * 34;
        const bw = scale(r.ms);
        svg += `
          <text x="20" y="${y + 16}" fill="var(--ink)" font-size="11.5" font-weight="${idx === 2 || idx === 4 ? "700" : "500"}" font-family="var(--font-mono)">
            ${esc(r.label)}
          </text>
          <rect x="295" y="${y + 2}" width="530" height="20" rx="5" fill="var(--bg-subtle)"/>
          <rect x="295" y="${y + 2}" width="${bw}" height="20" rx="5" fill="${r.col}"/>
          <text x="838" y="${y + 17}" fill="var(--ink)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">
            ${r.ms.toFixed(2)} ms
          </text>
        `;
      });

      svg += `</svg>`;
      el("pump-svg-wrap").innerHTML = svg;

      const vxRatio = (w.sharedVxMs / w.dedicVxMs).toFixed(2) + "×";
      const pqRatio = (w.sharedPqMs / w.dedicPqMs).toFixed(2) + "×";

      el("pump-metrics").innerHTML = `
        <div class="metric-box"><span class="k">DedicatedPump (VX)</span><span class="v">${vxRatio}</span><span class="sub">${w.sharedVxMs.toFixed(2)} → ${w.dedicVxMs.toFixed(2)} ms</span></div>
        <div class="metric-box"><span class="k">DedicatedPump (PQ)</span><span class="v">${pqRatio}</span><span class="sub">${w.sharedPqMs.toFixed(2)} → ${w.dedicPqMs.toFixed(2)} ms</span></div>
        <div class="metric-box"><span class="k">Scan Worker Profile</span><span class="v">${esc(w.cpuPct)}</span><span class="sub">16 DataFusion partitions</span></div>
        <div class="metric-box"><span class="k">Physical Reads</span><span class="v">${esc(w.gets)}</span><span class="sub">${esc(w.speedupBadge)}</span></div>
      `;

      el("pump-insight").innerHTML = w.takeaway;
    }

    render();
  }

  initSchedulerLab();
  initHostPumpLab();
})();
