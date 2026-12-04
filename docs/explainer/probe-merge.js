// Chapter 6 Interactive Labs — Probe (Sorted & Random), Merge & Live Benchmark Explorer
// Pure vanilla JS, zero external dependencies, 0 HTML tags inside SVG <text>.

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
  // LAB 1: Interactive 3-Pattern Deep Dive (Probe::Sorted, Probe::Random, Merge)
  // =========================================================================
  function initThreePatternsLab() {
    const state = {
      tab: "sorted", // "sorted" | "random" | "merge"
      sortedMode: "include", // "include" | "exclude"
      randomSub: "s3fifo", // "s3fifo" | "router"
      mergePolicy: "lww" // "lww" | "keepall"
    };

    el("pm-tab-sorted").addEventListener("click", () => {
      state.tab = "sorted";
      render();
    });
    el("pm-tab-random").addEventListener("click", () => {
      state.tab = "random";
      render();
    });
    el("pm-tab-merge").addEventListener("click", () => {
      state.tab = "merge";
      render();
    });

    function renderSubcontrols() {
      const wrap = el("pm-subcontrols");
      if (state.tab === "sorted") {
        wrap.innerHTML = `
          <div class="control-group">
            <span class="control-label">MatchMode:</span>
            <button id="pm-srt-inc" type="button" class="chip ${state.sortedMode === "include" ? "active" : ""}">
              MatchMode::Include (Semi-Join)
            </button>
            <button id="pm-srt-exc" type="button" class="chip ${state.sortedMode === "exclude" ? "active" : ""}">
              MatchMode::Exclude (Anti-Join Complement)
            </button>
          </div>
        `;
        el("pm-srt-inc").addEventListener("click", () => {
          state.sortedMode = "include";
          render();
        });
        el("pm-srt-exc").addEventListener("click", () => {
          state.sortedMode = "exclude";
          render();
        });
      } else if (state.tab === "random") {
        wrap.innerHTML = `
          <div class="control-group">
            <span class="control-label">Subsystem Focus:</span>
            <button id="pm-rnd-cache" type="button" class="chip ${state.randomSub === "s3fifo" ? "active" : ""}">
              S3-FIFO + Pinned Dict/Index Tier (Zipf 1.1 + Cold Scan Burst)
            </button>
            <button id="pm-rnd-router" type="button" class="chip ${state.randomSub === "router" ? "active" : ""}">
              ProbeRouter Cluster Affinity (Dual of Scan::splitter)
            </button>
          </div>
        `;
        el("pm-rnd-cache").addEventListener("click", () => {
          state.randomSub = "s3fifo";
          render();
        });
        el("pm-rnd-router").addEventListener("click", () => {
          state.randomSub = "router";
          render();
        });
      } else {
        wrap.innerHTML = `
          <div class="control-group">
            <span class="control-label">Merge Policy:</span>
            <button id="pm-mrg-lww" type="button" class="chip ${state.mergePolicy === "lww" ? "active" : ""}">
              MergePolicy::LastWriteWins (Skips Superseded Stage-2 Payloads)
            </button>
            <button id="pm-mrg-keep" type="button" class="chip ${state.mergePolicy === "keepall" ? "active" : ""}">
              MergePolicy::KeepAll (Zero-Copy String View Rewiring)
            </button>
          </div>
        `;
        el("pm-mrg-lww").addEventListener("click", () => {
          state.mergePolicy = "lww";
          render();
        });
        el("pm-mrg-keep").addEventListener("click", () => {
          state.mergePolicy = "keepall";
          render();
        });
      }
    }

    function render() {
      el("pm-tab-sorted").classList.toggle("primary", state.tab === "sorted");
      el("pm-tab-random").classList.toggle("primary", state.tab === "random");
      el("pm-tab-merge").classList.toggle("primary", state.tab === "merge");
      renderSubcontrols();

      const W = 960;
      const H = 216;
      let svg = `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="3-pattern execution diagram">`;

      if (state.tab === "sorted") {
        const isExclude = state.sortedMode === "exclude";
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
            <text x="${x + zw / 2}" y="105" text-anchor="middle" fill="${statusCol}" font-size="9.5" font-weight="600" font-family="var(--font-mono)">${statusTxt}</text>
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
          <rect x="24" y="136" width="910" height="62" rx="8" fill="var(--bg-subtle)" stroke="var(--border-strong)"/>
          <text x="40" y="158" fill="${isExclude ? "var(--amber)" : "var(--teal)"}" font-size="11.8" font-weight="700" font-family="var(--font-mono)">
            ${
              isExclude
                ? "MatchMode::Exclude: 14 Disjoint Zones Emitted Untouched as RowSet::Range (0 Key-Probe I/O); Subtract Matches in Z2 &amp; Z13!"
                : "MatchMode::Include: CompressedProbe Fetches &amp; Searches ONLY Hit Zones Z2 &amp; Z13 (14/16 Zones Skipped Completely):"
            }
          </text>
          <text x="40" y="180" fill="var(--ink-muted)" font-size="11.2" font-family="var(--font-mono)">
            • FoR: clamps key ≥ base before subtraction (0 underflow) · ALP: binary-searches encoded ints + ±0.0 patch table · FSST: compresses needle once!
          </text>
        `;

        el("pm-metrics").innerHTML = `
          <div class="metric-box"><span class="k">Zone Complexity</span><span class="v">O(|K| log(|R|/|K|))</span><span class="sub">Asymmetric exponential gallop</span></div>
          <div class="metric-box"><span class="k">6M Lineitem Skip</span><span class="v">727 / 733 (99.2%)</span><span class="sub">774 / 780 pages on Parquet</span></div>
          <div class="metric-box"><span class="k">8T NVMe Speedup</span><span class="v">19.0× VX · 8.12× PQ</span><span class="sub">0.63 ms vs 11.97 ms full scan</span></div>
          <div class="metric-box"><span class="k">S3 Byte Reduction</span><span class="v">65.0× Fewer B</span><span class="sub">659.8 KB vs 42.91 MB read</span></div>
        `;

        el("pm-caption").innerHTML =
          `<strong>Why Asymmetric Gallop Beats Merge When <code>|K| ≪ |R|</code>:</strong> ` +
          `A two-pointer merge touches every zone header sequentially, whereas <code>ZoneGallop</code> leaps over hundreds of cold zones in logarithmic steps — ` +
          `and under <code>MatchMode::Exclude</code>, sealed disjoint zones stream straight to payload projection with <strong>zero key-column I/O</strong>.`;
      } else if (state.tab === "random") {
        if (state.randomSub === "s3fifo") {
          svg += `
            <text x="18" y="22" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
              PROBE::RANDOM: Unsorted ProbeWave (_row_id / CompositeKey) → point_probe(32 KiB, 0 Prefetch) → S3FifoCache → Caller Scatter
            </text>

            <rect x="20" y="38" width="248" height="162" rx="9" fill="var(--bg-subtle)" stroke="var(--accent)" stroke-width="1.8"/>
            <text x="34" y="60" fill="var(--accent)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">1. UNSORTED STREAMING WAVE</text>
            <text x="34" y="82" fill="var(--ink)" font-size="11">• RowIds: Iceberg v3 <tspan font-family="var(--font-mono)">_row_id</tspan> / ANN</text>
            <text x="34" y="101" fill="var(--ink)" font-size="11">• Keys: <tspan font-family="var(--font-mono)">(tenant_id, sub_id)</tspan></text>
            <rect x="34" y="114" width="220" height="34" rx="6" fill="var(--accent-soft)" stroke="var(--accent)"/>
            <text x="144" y="135" text-anchor="middle" fill="var(--accent)" font-size="10.5" font-weight="700" font-family="var(--font-mono)">point_probe(32 KiB, 0 Prefetch)</text>
            <text x="34" y="170" fill="var(--ink-muted)" font-size="10.5" font-family="var(--font-mono)">Resolves Plan::Deleted first →</text>
            <text x="34" y="187" fill="var(--teal)" font-size="10.5" font-weight="700" font-family="var(--font-mono)">Scatters back to request_idx!</text>

            <rect x="288" y="38" width="406" height="162" rx="9" fill="var(--bg-subtle)" stroke="var(--teal)" stroke-width="2"/>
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

            <text x="304" y="184" fill="var(--teal)" font-size="10.8" font-weight="700" font-family="var(--font-mono)">
              ✓ Waves 2..6: ≥ 90% warm cache hit rate &amp; 0 physical S3 GETs!
            </text>

            <rect x="714" y="38" width="226" height="162" rx="9" fill="var(--bg-subtle)" stroke="var(--border-strong)"/>
            <text x="728" y="60" fill="var(--ink)" font-size="11.2" font-weight="700" font-family="var(--font-mono)">ZIPF(1.1) + 120-PG BURST</text>
            <text x="728" y="86" fill="var(--teal)" font-size="11" font-weight="700" font-family="var(--font-mono)">S3-FIFO Hit Rate: 67.9%</text>
            <rect x="728" y="94" width="136" height="14" rx="4" fill="var(--teal)"/>
            <text x="728" y="132" fill="var(--rose)" font-size="11" font-weight="700" font-family="var(--font-mono)">Plain LRU (Scan-Flushed)</text>
            <rect x="728" y="140" width="22" height="14" rx="4" fill="var(--rose)"/>
            <text x="728" y="176" fill="var(--ink-muted)" font-size="10.2">Cold burst evicts LRU</text>
            <text x="728" y="191" fill="var(--ink-muted)" font-size="10.2">hot set &amp; dictionaries!</text>
          `;

          el("pm-metrics").innerHTML = `
            <div class="metric-box"><span class="k">Read-Ahead Policy</span><span class="v">0 Prefetch</span><span class="sub">32 KiB intra-wave point_probe()</span></div>
            <div class="metric-box"><span class="k">Pinned Survival</span><span class="v">100% Retained</span><span class="sub">Footer · ZoneMap · Bloom · Dict</span></div>
            <div class="metric-box"><span class="k">Zipf(1.1) + Burst</span><span class="v">67.9% Hit Rate</span><span class="sub">Survives 120-pg 1-hit scan waves</span></div>
            <div class="metric-box"><span class="k">Warm Multi-Wave</span><span class="v">≥ 90% · 0 GETs</span><span class="sub">Verified on Vortex &amp; Parquet</span></div>
          `;

          el("pm-caption").innerHTML =
            `<strong>Why Point Lookups Need Scan-Resistant Caching:</strong> ` +
            `One batch of cold ANN vector hits exceeding cache capacity flushes a plain LRU cache completely — including dictionary and index segments! ` +
            `<code>S3FifoCache</code> filters one-hit wonders through the <code>10%</code> Small queue while keeping metadata/dictionaries in a dedicated <code>Pinned</code> reserve.`;
        } else {
          svg += `
            <text x="18" y="22" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
              PROBE_ROUTER (CLUSTER-AFFINITY DUAL OF Scan::splitter): Jump Consistent Hash + Google Bounded-Load Spillover
            </text>

            <rect x="20" y="50" width="210" height="136" rx="9" fill="var(--bg-subtle)" stroke="var(--accent)" stroke-width="1.8"/>
            <text x="34" y="74" fill="var(--accent)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">ProbeRouter::route_wave</text>
            <text x="34" y="98" fill="var(--ink)" font-size="11">• <tspan font-family="var(--font-mono)">ConsistentHash</tspan> O(ln N)</text>
            <text x="34" y="118" fill="var(--ink)" font-size="11">• <tspan font-family="var(--font-mono)">RowIdRanges / KeyRanges</tspan></text>
            <text x="34" y="138" fill="var(--amber)" font-size="11" font-weight="700">• max_load_factor = 1.25</text>
            <text x="34" y="164" fill="var(--ink-muted)" font-size="10.2" font-family="var(--font-mono)">Tracks orig_request_indices</text>

            <path d="M 230 85 C 295 85, 310 58, 370 58" fill="none" stroke="var(--teal)" stroke-width="2"/>
            <path d="M 230 105 C 295 105, 310 100, 370 100" fill="none" stroke="var(--rose)" stroke-width="2.6"/>
            <path d="M 230 125 C 295 125, 310 142, 370 142" fill="none" stroke="var(--amber)" stroke-width="2.2" stroke-dasharray="5 3"/>
            <path d="M 230 145 C 295 145, 310 184, 370 184" fill="none" stroke="var(--teal)" stroke-width="2"/>

            <rect x="370" y="40" width="315" height="34" rx="6" fill="var(--bg-elevated)" stroke="var(--teal)" stroke-width="1.6"/>
            <text x="384" y="61" fill="var(--ink)" font-size="11" font-family="var(--font-mono)"><tspan font-weight="700">Node 0</tspan> · Warm S3-FIFO [Blocks A, E] (24% load)</text>

            <rect x="370" y="82" width="315" height="34" rx="6" fill="var(--rose-soft)" stroke="var(--rose)" stroke-width="2"/>
            <text x="384" y="103" fill="var(--rose)" font-size="11" font-family="var(--font-mono)"><tspan font-weight="700">Node 1 (HOT KEY!)</tspan> · Capped @ ceil(W/4 × 1.25)</text>

            <rect x="370" y="124" width="315" height="34" rx="6" fill="var(--amber-soft)" stroke="var(--amber)" stroke-width="1.8"/>
            <text x="384" y="145" fill="var(--amber)" font-size="11" font-family="var(--font-mono)"><tspan font-weight="700">Node 2 (Spillover)</tspan> · Absorbs Node 1 excess!</text>

            <rect x="370" y="166" width="315" height="34" rx="6" fill="var(--bg-elevated)" stroke="var(--teal)" stroke-width="1.6"/>
            <text x="384" y="187" fill="var(--ink)" font-size="11" font-family="var(--font-mono)"><tspan font-weight="700">Node 3</tspan> · Warm S3-FIFO [Blocks D, H] (21% load)</text>

            <rect x="712" y="50" width="228" height="136" rx="9" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.8"/>
            <text x="726" y="74" fill="var(--teal)" font-size="11.5" font-weight="700" font-family="var(--font-mono)">EXACT REASSEMBLY</text>
            <text x="726" y="100" fill="var(--ink)" font-size="11">Sub-waves execute in parallel</text>
            <text x="726" y="118" fill="var(--ink)" font-size="11">on warm node caches, then</text>
            <text x="726" y="136" fill="var(--ink)" font-size="11">scatter via <tspan font-family="var(--font-mono)">orig_request_indices</tspan></text>
            <text x="726" y="164" fill="var(--teal)" font-size="10.8" font-weight="700" font-family="var(--font-mono)">→ 0 node overload · 100% parity</text>
          `;

          el("pm-metrics").innerHTML = `
            <div class="metric-box"><span class="k">Routing Cost</span><span class="v">O(ln N)</span><span class="sub">Jump Consistent Hash</span></div>
            <div class="metric-box"><span class="k">Cache Affinity</span><span class="v">Per-Node Warm</span><span class="sub">No N-way cache duplication</span></div>
            <div class="metric-box"><span class="k">Skew Cap</span><span class="v">1.25× Max Load</span><span class="sub">Deterministic spillover ring</span></div>
            <div class="metric-box"><span class="k">Caller Order</span><span class="v">100% Preserved</span><span class="sub">orig_request_indices scatter</span></div>
          `;

          el("pm-caption").innerHTML =
            `<strong>The Exact Cluster Dual of <code>Scan::splitter</code>:</strong> ` +
            `Stateless sequential scans split byte ranges evenly across workers; stateful point lookups route blocks consistently to the same node so ` +
            `each node's <code>S3FifoCache</code> caches <code>1/N</code>th of the working set while bounded-load spillover prevents hot-key tail spikes.`;
        }
      } else {
        const isLww = state.mergePolicy === "lww";
        svg += `
          <text x="18" y="24" fill="var(--ink-muted)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            MERGE (8-WAY SORTED SST COMPACTION · ${isLww ? "LastWriteWins" : "KeepAll"}): ZoneClusterPlanner → 68% 0-Decode PassthroughZone
          </text>

          <rect x="24" y="44" width="430" height="152" rx="9" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="2"/>
          <text x="40" y="68" fill="var(--teal)" font-size="12" font-weight="700" font-family="var(--font-mono)">
            DISJOINT COLD ZONES (87 / 128 ZONES = 68.0%)
          </text>
          <rect x="40" y="82" width="118" height="26" rx="5" fill="var(--bg-elevated)" stroke="var(--teal)"/>
          <text x="99" y="99" text-anchor="middle" fill="var(--ink)" font-size="10.5" font-family="var(--font-mono)">SST #0 [0..999]</text>
          <rect x="172" y="82" width="126" height="26" rx="5" fill="var(--bg-elevated)" stroke="var(--teal)"/>
          <text x="235" y="99" text-anchor="middle" fill="var(--ink)" font-size="10.5" font-family="var(--font-mono)">SST #1 [1000..1999]</text>
          <text x="314" y="99" fill="var(--teal)" font-size="12" font-weight="700" font-family="var(--font-mono)">→ 0 Key Comparisons!</text>
          <text x="40" y="134" fill="var(--ink)" font-size="11.5">
            Emitted directly as compressed Vortex <tspan font-family="var(--font-mono)" font-weight="700">PassthroughZone</tspan> slices
          </text>
          <text x="40" y="154" fill="var(--ink-muted)" font-size="11">
            Zero key decode · Zero value decode · Zero re-encoding CPU
          </text>
          <text x="40" y="176" fill="var(--teal)" font-size="10.8" font-weight="700" font-family="var(--font-mono)">
            ✓ Identical savings under both LastWriteWins &amp; KeepAll!
          </text>

          <rect x="478" y="44" width="458" height="152" rx="9" fill="var(--accent-soft)" stroke="var(--accent)" stroke-width="2"/>
          <text x="494" y="68" fill="var(--accent)" font-size="12" font-weight="700" font-family="var(--font-mono)">
            OVERLAPPING HOT CLUSTER (41 / 128 ZONES = 32.0%)
          </text>
          <text x="494" y="94" fill="var(--ink)" font-size="11.5">
            1. Stage 1 fetches ONLY key + seq columns into 8-way <tspan font-family="var(--font-mono)" font-weight="700">SliceMerger</tspan>
          </text>
          <text x="494" y="116" fill="var(--ink)" font-size="11.5">
            2. Emits compact 4B <tspan font-family="var(--font-mono)" font-weight="700">MergeRecipePlan (stream_idx, run_len)</tspan>
          </text>
          <text x="494" y="138" fill="var(--ink)" font-size="11.5">
            3. ${
              isLww
                ? '<tspan font-family="var(--font-mono)" font-weight="700">LastWriteWins</tspan> skips Stage-2 payload I/O on superseded keys!'
                : '<tspan font-family="var(--font-mono)" font-weight="700">KeepAll</tspan> rewires 16B VarBinView handles with 0 string byte copies!'
            }
          </text>
          <text x="494" y="168" fill="var(--accent)" font-size="11" font-weight="700" font-family="var(--font-mono)">
            ${
              isLww
                ? "→ 3.26 ms vs 17.36 ms 20T naive (5.33× NVMe · 3.09 vs 44.55 MB S3!)"
                : "→ 2.04× faster S3 compaction + zero-copy string view gather!"
            }
          </text>
        `;

        el("pm-metrics").innerHTML = `
          <div class="metric-box"><span class="k">0-Decode Zones</span><span class="v">87 / 128 (68%)</span><span class="sub">PassthroughZone slices</span></div>
          <div class="metric-box"><span class="k">Recipe Overhead</span><span class="v">4 Bytes / Run</span><span class="sub">(stream_idx, run_len)</span></div>
          <div class="metric-box"><span class="k">NVMe Speedup</span><span class="v">5.33× vs 20T</span><span class="sub">3.26 ms vs 17.36 ms naive</span></div>
          <div class="metric-box"><span class="k">S3 Bytes Read</span><span class="v">${isLww ? "3.09 vs 44.55 MB" : "2.04× S3 Speedup"}</span><span class="sub">${isLww ? "14.4× fewer bytes (LWW)" : "Zero string byte copies"}</span></div>
        `;

        el("pm-caption").innerHTML =
          `<strong>Why Symmetric Compaction Needs Its Own Driver:</strong> ` +
          `Most LSM compactions touch predominantly non-overlapping key ranges plus narrow hot overlap bands. ` +
          `<code>ZoneClusterPlanner</code> avoids decoding <code>68%</code> of zones altogether while 2-stage recipe execution never fetches dead overwritten values.`;
      }

      svg += `</svg>`;
      el("pm-svg-wrap").innerHTML = svg;
    }

    render();
  }

  // =========================================================================
  // LAB 2: Verified Apple M5 Max & DataFusion 56 Benchmark Explorer
  // =========================================================================
  function initBenchmarkExplorer() {
    if (!DATA || !DATA.benchmarks) return;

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
      env: "s3" // "s3" | "nvme"
    };

    const shortLabels = {
      datafusion_sql: "DataFusion SQL (22/22 TPC-H S3)",
      clickbench_10m: "10M ClickBench SQL (5/5 S3)",
      parquet_zero_arrow: "Zero-Arrow Parquet (14/14)",
      vortex_standalone: "Vortex Scan (5.49B/s)",
      drivers_and_dv: "Probe · Merge · Puffin DV",
      host_embedding: "Host · DynFilter · LIMIT"
    };

    const tabsWrap = el("bm-suite-tabs");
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
            : `${baseMs.toFixed(2)} ms (${c.s3BaselineGets} GET${c.s3BaselineGets === 1 ? "" : "s"})`;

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

  initThreePatternsLab();
  initBenchmarkExplorer();
})();
