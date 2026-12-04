// Chapter 3 Interactive Lab: 6-Layer Evidence Waterfall, Two-Sided Proof & Late Materialization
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

  const WORKLOADS = [
    {
      id: "tpch_q6",
      name: "TPC-H Q6 (Range + Satisfy)",
      defaultSlider: 300,
      totalRowsM: 6.0,
      eagerMB: 96.0,
      filterMB: 22.0,
      dictMB: 0.0,
      payloadMB: 74.0,
      conjuncts: [
        {
          expr: "l_shipdate >= '1994-01-01' AND < '1995-01-01'",
          costNs: 1.1,
          kind: "zoned_range",
          note: "ZoneMap falsifies 78% of zones & satisfies interior 1994 zones"
        },
        {
          expr: "l_discount BETWEEN 0.05 AND 0.07",
          costNs: 1.4,
          kind: "residual_num",
          note: "EWMA #1 on uncertain zones (1.4 ns/row)"
        },
        {
          expr: "l_quantity < 24",
          costNs: 1.5,
          kind: "residual_num",
          note: "EWMA #2 evaluated only on rows passing l_discount"
        }
      ]
    },
    {
      id: "tpch_q5_dyn",
      name: "TPC-H Q5/Q9 + HashJoin DynamicFilter",
      defaultSlider: 360,
      totalRowsM: 6.0,
      eagerMB: 176.0,
      filterMB: 28.0,
      dictMB: 14.0,
      payloadMB: 134.0,
      conjuncts: [
        {
          expr: "DynamicFilter: l_orderkey IN [min..max] + Bloom",
          costNs: 1.8,
          kind: "dynamic_bloom",
          note: "Published lock-free by HashJoin build side mid-scan"
        },
        {
          expr: "n_name = 'INDONESIA' (Plan::Dict)",
          costNs: 0.6,
          kind: "dict_eq",
          note: "Evaluated once on 25 dict values before RLE codes"
        },
        {
          expr: "o_orderdate >= '1994-01-01'",
          costNs: 1.2,
          kind: "zoned_range",
          note: "Prunes 620 zones; interior zones marked Satisfied"
        }
      ]
    },
    {
      id: "cb_like",
      name: "ClickBench URL LIKE '%google%'",
      defaultSlider: 260,
      totalRowsM: 10.0,
      eagerMB: 314.7,
      filterMB: 18.5,
      dictMB: 24.2,
      payloadMB: 272.0,
      conjuncts: [
        {
          expr: "EventDate BETWEEN '2013-07-15' AND '2013-07-16'",
          costNs: 1.0,
          kind: "zoned_range",
          note: "Coarse ZoneMap + PageIndex narrows candidate pages"
        },
        {
          expr: "URL LIKE '%google%' (Plan::Dict / FSST)",
          costNs: 11.4,
          kind: "dict_like",
          note: "Values-first dict probe turns substring match into u32 bitset"
        },
        {
          expr: "IsRefresh = 0",
          costNs: 0.9,
          kind: "residual_num",
          note: "Cheap scalar bit test ordered ahead of residual string checks"
        }
      ]
    }
  ];

  function sliderToSelectivity(v) {
    if (v <= 0) return 0.0001;
    if (v >= 1000) return 1.0;
    const minLog = Math.log10(0.0001);
    const pct = Math.pow(10, minLog + (v / 1000) * (0 - minLog));
    return Math.min(1, Math.max(0.0001, pct));
  }

  function pickRowSet(sel) {
    if (sel <= 0.00015) return { name: "RowSet::Empty", detail: "24 B inline — 0 payload pages read" };
    if (sel <= 0.015) {
      const n = Math.max(1, Math.round(65536 * sel));
      return { name: `RowSet::Indices([u64; ${n}])`, detail: "Sparse index gather (no 8 KiB bitmap scan)" };
    }
    if (sel >= 0.995) return { name: "RowSet::Range(0..65_536)", detail: "24 B zero-mask full-slice passthrough" };
    if (sel >= 0.80) return { name: "RowSet::Runs([Range<u64>])", detail: "Coalesced contiguous runs for page slicing" };
    return { name: "RowSet::Bitmap (8 KiB)", detail: "64-bit word SIMD popcnt/tzcnt intersection" };
  }

  function initEvidenceLab() {
    const zoneStrip = el("ev-zone-strip");
    for (let i = 0; i < 64; i++) {
      const bit = document.createElement("div");
      bit.className = "cell-bit";
      zoneStrip.appendChild(bit);
    }

    const state = {
      workloadId: "tpch_q6",
      sliderVal: 300,
      satisfyOn: true,
      dynOn: true
    };

    const chipWrap = el("ev-query-chips");
    WORKLOADS.forEach((w) => {
      const btn = document.createElement("button");
      btn.type = "button";
      btn.className = "chip" + (w.id === state.workloadId ? " active" : "");
      btn.textContent = w.name;
      btn.dataset.id = w.id;
      btn.addEventListener("click", () => {
        state.workloadId = w.id;
        state.sliderVal = w.defaultSlider;
        el("ev-sel-slider").value = String(state.sliderVal);
        render();
      });
      chipWrap.appendChild(btn);
    });

    el("ev-sel-slider").addEventListener("input", (e) => {
      state.sliderVal = Number(e.target.value);
      render();
    });

    el("ev-satisfy-btn").addEventListener("click", () => {
      state.satisfyOn = !state.satisfyOn;
      render();
    });

    el("ev-dyn-btn").addEventListener("click", () => {
      state.dynOn = !state.dynOn;
      render();
    });

    function render() {
      const wl = WORKLOADS.find((w) => w.id === state.workloadId);
      const sel = sliderToSelectivity(state.sliderVal);
      const selPct =
        sel < 0.01 ? (sel * 100).toFixed(2) + "%" : (sel * 100).toFixed(1) + "%";
      el("ev-sel-label").textContent = selPct;

      chipWrap.querySelectorAll(".chip").forEach((c) => {
        c.classList.toggle("active", c.dataset.id === state.workloadId);
      });

      const satBtn = el("ev-satisfy-btn");
      satBtn.classList.toggle("primary", state.satisfyOn);
      satBtn.textContent = `✓ Two-Sided Satisfy: ${state.satisfyOn ? "ON" : "OFF"}`;

      const dynBtn = el("ev-dyn-btn");
      dynBtn.classList.toggle("subtle-active", state.dynOn);
      dynBtn.textContent = `⚡ Runtime DynamicFilter: ${state.dynOn ? "ON" : "OFF"}`;

      const rs = pickRowSet(sel);
      el("ev-rowset-badge").textContent = rs.name;

      // Classify 64 zones deterministically into Falsified, Satisfied, or Uncertain
      const zoneKeepFrac = Math.min(1, Math.pow(sel, 0.42) * (state.dynOn ? 0.95 : 1.35));
      const satisfyFrac = state.satisfyOn ? Math.max(0, Math.min(zoneKeepFrac * 0.72, sel * 0.92)) : 0;

      let falsifiedZones = 0;
      let satisfiedZones = 0;
      let uncertainZones = 0;
      const cells = zoneStrip.children;
      for (let i = 0; i < 64; i++) {
        const pos = (i + 0.5) / 64;
        if (pos > zoneKeepFrac) {
          cells[i].className = "cell-bit pruned";
          falsifiedZones++;
        } else if (pos <= satisfyFrac) {
          cells[i].className = "cell-bit satisfied";
          satisfiedZones++;
        } else {
          cells[i].className = "cell-bit live";
          uncertainZones++;
        }
      }

      // Compute stage-by-stage row waterfall (in Millions of rows)
      const r0 = wl.totalRowsM;
      const r1Zone = r0 * (1 - falsifiedZones / 64);
      const r2Bloom = r1Zone * (wl.id === "cb_like" ? 0.72 : 0.86);
      const r3Dyn = state.dynOn && wl.id === "tpch_q5_dyn" ? r2Bloom * 0.18 : r2Bloom * (state.dynOn ? 0.78 : 1.0);
      const r4Dict = wl.dictMB > 0 ? Math.max(r0 * sel, r3Dyn * 0.42) : r3Dyn;
      const r5Final = r0 * sel;

      // Rank conjuncts by EWMA score = costNs / (1 - perConjSel)
      const perConjDrop = Math.max(0.08, 1 - Math.pow(sel, 0.35));
      const ranked = wl.conjuncts
        .map((c, idx) => {
          const drop = c.kind === "dict_like" ? perConjDrop * 0.85 : perConjDrop;
          const score = c.costNs / Math.max(0.05, drop);
          let badgeClass = "residual";
          let badgeText = "";
          if (falsifiedZones === 64) {
            badgeClass = "falsified";
            badgeText = "Falsified (0 I/O)";
          } else if (c.kind === "zoned_range" && satisfiedZones > 0 && state.satisfyOn) {
            badgeClass = "satisfied";
            badgeText = `Satisfied on ${satisfiedZones}z`;
          } else if (c.kind === "dict_eq" || c.kind === "dict_like") {
            badgeClass = "dict";
            badgeText = "Dict Values-First";
          } else if (c.kind === "dynamic_bloom") {
            badgeClass = state.dynOn ? "satisfied" : "falsified";
            badgeText = state.dynOn ? "L1 DynamicBloom" : "Disabled";
          } else {
            badgeClass = "residual";
            badgeText = `EWMA (${score.toFixed(1)})`;
          }
          return { ...c, origIdx: idx, score, badgeClass, badgeText };
        })
        .sort((a, b) => a.score - b.score);

      el("ev-conjunct-cards").innerHTML = ranked
        .map(
          (c, rankIdx) => `
          <div class="conjunct-card">
            <div class="cj-head">
              <span>#${rankIdx + 1} · ${esc(c.costNs.toFixed(1))} ns/row</span>
              <span class="cj-badge ${c.badgeClass}">${esc(c.badgeText)}</span>
            </div>
            <div style="font-family:var(--font-mono);font-size:0.75rem;color:var(--ink);margin-bottom:0.28rem;">
              ${esc(c.expr)}
            </div>
            <div style="color:var(--ink-muted);font-size:0.74rem;">${esc(c.note)}</div>
          </div>
        `
        )
        .join("");

      // Compute bytes read: Eager vs Scandal Late Materialization
      const filterScanFrac = Math.max(0.02, (uncertainZones + (state.satisfyOn ? 0 : satisfiedZones)) / 64);
      const filterBytes = wl.filterMB * filterScanFrac;
      const dictBytes =
        wl.dictMB === 0
          ? 0
          : wl.dictMB * (0.06 + 0.94 * Math.min(1, (r3Dyn / r0) * 0.85));
      const payloadPageFrac = sel <= 0.0002 ? 0.004 : Math.min(1, Math.pow(sel, 0.62) * (state.dynOn ? 0.85 : 1.15));
      const payloadBytes = wl.payloadMB * payloadPageFrac;
      const scandalMB = Math.min(wl.eagerMB, filterBytes + dictBytes + payloadBytes);
      const speedup = wl.eagerMB / Math.max(0.2, scandalMB);

      // Build crisp 6-Stage Waterfall SVG (strictly <tspan>, zero HTML inside <text>!)
      const stages = [
        { label: "0. Table Input", rows: r0, color: "var(--ink-faint)", sub: "All Row Groups" },
        { label: "1. ZoneMap Proof", rows: r1Zone, color: "var(--accent)", sub: `${falsifiedZones} falsified / ${satisfiedZones} sat` },
        { label: "2. Sbbf + PageIdx", rows: r2Bloom, color: "var(--teal)", sub: "1-RTT Bloom + pages" },
        { label: "3. DynamicFilter", rows: r3Dyn, color: "var(--amber)", sub: state.dynOn ? "HashJoin bounds+Bloom" : "Off" },
        { label: "4. Plan::Dict Vals", rows: r4Dict, color: "var(--violet)", sub: wl.dictMB > 0 ? "Dict bitset probe" : "Passthrough" },
        { label: "5. Payload Decode", rows: r5Final, color: "var(--emerald)", sub: `${scandalMB.toFixed(1)} MB read` }
      ];

      const W = 960;
      const H = 250;
      const maxBarW = 500;
      let svg = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="6-Layer Evidence Waterfall">`;
      svg += `<text x="18" y="21" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">CANDIDATE ROWS SURVIVING EACH EVIDENCE LAYER (OUT OF ${wl.totalRowsM.toFixed(1)}M ROWS) &amp; LATE PAYLOAD I/O</text>`;

      stages.forEach((st, idx) => {
        const y = 36 + idx * 30;
        const w = Math.max(5, (st.rows / r0) * maxBarW);
        const rowsStr =
          st.rows >= 1
            ? st.rows.toFixed(2) + "M rows"
            : st.rows >= 0.001
            ? (st.rows * 1000).toFixed(1) + "K rows"
            : Math.max(1, Math.round(st.rows * 1000000)) + " rows";
        svg += `
          <text x="18" y="${y + 15}" fill="var(--ink)" font-size="11.5" font-weight="600" font-family="var(--font-mono)">${esc(st.label)}</text>
          <rect x="185" y="${y + 2}" width="${maxBarW}" height="18" rx="4" fill="var(--bg-subtle)"/>
          <rect x="185" y="${y + 2}" width="${w}" height="18" rx="4" fill="${st.color}"/>
          <text x="${195 + maxBarW}" y="${y + 15}" fill="var(--ink)" font-size="11" font-family="var(--font-mono)">
            <tspan font-weight="700">${esc(rowsStr)}</tspan> · <tspan fill="var(--ink-muted)">${esc(st.sub)}</tspan>
          </text>
        `;
      });

      // Bottom comparison strip: Eager Reader vs Scandal Late Materialization
      const eagerBarW = 300;
      const scBarW = Math.max(6, (scandalMB / wl.eagerMB) * eagerBarW);
      svg += `
        <line x1="18" y1="220" x2="942" y2="220" stroke="var(--border)"/>
        <text x="18" y="241" fill="var(--ink-muted)" font-size="11" font-family="var(--font-mono)">
          I/O Footprint: Eager = <tspan font-weight="700" fill="var(--ink)">${wl.eagerMB.toFixed(1)} MB</tspan> vs Scandal = <tspan font-weight="700" fill="var(--teal)">${scandalMB.toFixed(1)} MB</tspan> (<tspan font-weight="700" fill="var(--accent)">${speedup.toFixed(1)}× fewer bytes</tspan>)
        </text>
        <rect x="620" y="229" width="${eagerBarW}" height="12" rx="6" fill="var(--bg-subtle)" stroke="var(--border)"/>
        <rect x="620" y="229" width="${scBarW}" height="12" rx="6" fill="var(--teal)"/>
      `;
      svg += `</svg>`;
      el("ev-svg-wrap").innerHTML = svg;

      const filterSavedMB = state.satisfyOn
        ? ((satisfiedZones / 64) * wl.filterMB).toFixed(1)
        : "0.0";

      el("ev-metrics").innerHTML = `
        <div class="metric-box">
          <span class="k">Zones Falsified (0 I/O)</span>
          <span class="v">${falsifiedZones} / 64</span>
          <span class="sub">Skipped before page fetch</span>
        </div>
        <div class="metric-box">
          <span class="k">Zones Satisfied</span>
          <span class="v">${satisfiedZones} / 64</span>
          <span class="sub">${filterSavedMB} MB filter-col I/O saved</span>
        </div>
        <div class="metric-box">
          <span class="k">Bytes Read</span>
          <span class="v">${scandalMB.toFixed(1)} MB</span>
          <span class="sub">vs ${wl.eagerMB.toFixed(1)} MB eager (${speedup.toFixed(1)}× less)</span>
        </div>
        <div class="metric-box">
          <span class="k">RowSet Mode</span>
          <span class="v" style="font-size:0.86rem;">${esc(rs.name.split("(")[0])}</span>
          <span class="sub">${esc(rs.detail)}</span>
        </div>
      `;

      const banner = el("ev-insight-banner");
      if (!state.satisfyOn && sel > 0.35) {
        banner.className = "status-banner reject";
        banner.innerHTML =
          `<strong>Two-Sided Satisfy Disabled:</strong> Even though most zones fall completely inside the filter range, the worker still fetches, decompresses, and evaluates the filter column on every interior zone. Re-enable <strong>Two-Sided Satisfy</strong> to drop satisfied conjuncts in 0 filter-column I/O.`;
      } else if (wl.id === "tpch_q5_dyn" && state.dynOn) {
        banner.className = "status-banner ok";
        banner.innerHTML =
          `<strong>Mid-Scan HashJoin Pushdown Active:</strong> DataFusion’s <code>HashJoinExec</code> publishes runtime <code>[min, max]</code> bounds + an L1-resident <code>DynamicBloom</code> filter into <code>scandal</code>’s lock-free <code>ArcSwap</code> snapshot—pruning zones in 0 I/O and filtering probe keys <em>before</em> payload columns are materialized (cutting TPC-H Q9 S3 GETs from <code>4,103 → 12</code> and beating <code>df-parquet</code> on NVMe).`;
      } else {
        banner.className = "status-banner ok";
        banner.innerHTML =
          `<strong>Two-Sided Evidence Active:</strong> ${falsifiedZones} zones were proven empty in 0 I/O, ${satisfiedZones} interior zones permanently dropped their range conjunct without reading the filter column, and payload columns were decoded strictly for the surviving ${selPct} of rows.`;
      }
    }

    render();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", initEvidenceLab);
  } else {
    initEvidenceLab();
  }
})();
