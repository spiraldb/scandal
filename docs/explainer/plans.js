// Chapters 1 & 2 Interactive Simulators (`index.html` & `plans.html`)
// Pure vanilla JS + SVG, zero external dependencies, works on file:// and GitHub Pages.

(function () {
  "use strict";

  function esc(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  // =========================================================================
  // CHAPTER 1 — Lab 1: M x N vs M + N Interactive Architecture Explorer
  // =========================================================================
  function initCh1MxnLab() {
    const root = document.getElementById("ch1-mxn-lab");
    if (!root) return;

    const data = window.SCANDAL_EXPLAINER_DATA || { storages: [], formats: [], hosts: [], traits: [] };
    const storages = data.storages || [];
    const formats = data.formats || [];
    const hosts = data.hosts || [];
    const allTraits = (data.traits || []).map((t) => t.name);

    let topo = "mpn"; // "mxn" | "mpn"
    let selectedStorage = storages[0] ? storages[0].id : "s3";
    let selectedFmt = formats[0] ? formats[0].id : "vortex";
    let selectedHost = hosts[0] ? hosts[0].id : "datafusion";

    const storageChipsEl = document.getElementById("ch1-storage-chips");
    const fmtChipsEl = document.getElementById("ch1-format-chips");
    const hostChipsEl = document.getElementById("ch1-host-chips");
    const svgEl = document.getElementById("ch1-mxn-svg");
    const metricsEl = document.getElementById("ch1-mxn-metrics");
    const fmtDetailEl = document.getElementById("ch1-format-detail");
    const hostDetailEl = document.getElementById("ch1-host-detail");

    function renderChips() {
      if (storageChipsEl) {
        storageChipsEl.innerHTML = `<span class="control-label">Storage:</span>` +
          storages.map((s) => (
            `<button type="button" class="chip${s.id === selectedStorage ? " active" : ""}" data-storage="${esc(s.id)}">${esc(s.name)}</button>`
          )).join("");
        storageChipsEl.querySelectorAll("[data-storage]").forEach((btn) => {
          btn.addEventListener("click", () => {
            selectedStorage = btn.getAttribute("data-storage");
            renderAll();
          });
        });
      }

      fmtChipsEl.innerHTML = `<span class="control-label">Format Crate:</span>` +
        formats.map((f) => (
          `<button type="button" class="chip${f.id === selectedFmt ? " active" : ""}" data-fmt="${esc(f.id)}">${esc(f.name)}</button>`
        )).join("");

      hostChipsEl.innerHTML = `<span class="control-label">Host Engine:</span>` +
        hosts.map((h) => (
          `<button type="button" class="chip${h.id === selectedHost ? " active" : ""}" data-host="${esc(h.id)}">${esc(h.name)}</button>`
        )).join("");

      fmtChipsEl.querySelectorAll("[data-fmt]").forEach((btn) => {
        btn.addEventListener("click", () => {
          selectedFmt = btn.getAttribute("data-fmt");
          renderAll();
        });
      });
      hostChipsEl.querySelectorAll("[data-host]").forEach((btn) => {
        btn.addEventListener("click", () => {
          selectedHost = btn.getAttribute("data-host");
          renderAll();
        });
      });
    }

    document.querySelectorAll("#ch1-topo-toggle [data-topo]").forEach((btn) => {
      btn.addEventListener("click", () => {
        topo = btn.getAttribute("data-topo");
        document.querySelectorAll("#ch1-topo-toggle [data-topo]").forEach((b) => {
          b.classList.toggle("primary", b.getAttribute("data-topo") === topo);
        });
        renderAll();
      });
    });

    function renderSvg() {
      const W = 980;
      const H = 310;
      const storY = (k) => 48 + k * 66;
      const fmtY = (i) => 48 + i * 66;
      const hostY = (j) => 68 + j * 86;

      let lines = "";
      let centerNode = "";

      if (topo === "mxn") {
        storages.forEach((s, k) => {
          formats.forEach((f, i) => {
            const active = s.id === selectedStorage && f.id === selectedFmt;
            const y0 = storY(k);
            const y1 = fmtY(i);
            const stroke = active ? "var(--rose)" : "var(--border-strong)";
            const width = active ? 2.6 : 1.1;
            const dash = active ? "" : `stroke-dasharray="4 4"`;
            const opacity = active ? "0.98" : "0.38";
            lines += `<path d="M 190 ${y0} C 206 ${y0}, 206 ${y1}, 222 ${y1}" fill="none" stroke="${stroke}" stroke-width="${width}" ${dash} opacity="${opacity}" />`;
          });
        });
        formats.forEach((f, i) => {
          hosts.forEach((h, j) => {
            const active = f.id === selectedFmt && h.id === selectedHost;
            const y1 = fmtY(i);
            const y2 = hostY(j);
            const stroke = active ? "var(--rose)" : "var(--border-strong)";
            const width = active ? 2.8 : 1.1;
            const dash = active ? "" : `stroke-dasharray="4 4"`;
            const opacity = active ? "0.98" : "0.38";
            lines += `<path d="M 402 ${y1} C 510 ${y1}, 620 ${y2}, 752 ${y2}" fill="none" stroke="${stroke}" stroke-width="${width}" ${dash} opacity="${opacity}" />`;
          });
        });
        centerNode = `
          <rect x="448" y="102" width="256" height="106" rx="12" fill="var(--bg-elevated)" stroke="var(--rose)" stroke-width="1.8" />
          <text x="576" y="132" text-anchor="middle" font-size="12.5" fill="var(--rose)" font-family="var(--font-mono)">
            <tspan font-weight="700">4 × 3 = 12 Duplicated Stacks</tspan>
          </text>
          <text x="576" y="154" text-anchor="middle" font-size="11.5" fill="var(--ink-muted)" font-family="var(--font-sans)">
            Every (format, engine) pair repeats
          </text>
          <text x="576" y="172" text-anchor="middle" font-size="11.5" fill="var(--ink-muted)" font-family="var(--font-sans)">
            coalescing, pruning, unnesting &amp;
          </text>
          <text x="576" y="190" text-anchor="middle" font-size="11.5" fill="var(--ink-muted)" font-family="var(--font-sans)">
            work-stealing over generic get_range().
          </text>
        `;
      } else {
        storages.forEach((s, k) => {
          const active = s.id === selectedStorage;
          const y0 = storY(k);
          const stroke = active ? s.color : "var(--border-strong)";
          const width = active ? 2.8 : 1.4;
          lines += `<path d="M 190 ${y0} C 310 ${y0}, 410 155, 448 155" fill="none" stroke="${stroke}" stroke-width="${width}" opacity="${active ? "1" : "0.45"}" />`;
        });
        formats.forEach((f, i) => {
          const active = f.id === selectedFmt;
          const y1 = fmtY(i);
          const stroke = active ? f.color : "var(--border-strong)";
          const width = active ? 3.0 : 1.5;
          lines += `<path d="M 402 ${y1} C 425 ${y1}, 430 155, 448 155" fill="none" stroke="${stroke}" stroke-width="${width}" />`;
        });
        hosts.forEach((h, j) => {
          const active = h.id === selectedHost;
          const y2 = hostY(j);
          const stroke = active ? h.color : "var(--border-strong)";
          const width = active ? 3.0 : 1.5;
          lines += `<path d="M 704 155 C 728 155, 732 ${y2}, 752 ${y2}" fill="none" stroke="${stroke}" stroke-width="${width}" />`;
        });
        centerNode = `
          <rect x="448" y="64" width="256" height="182" rx="14" fill="var(--bg-elevated)" stroke="var(--accent)" stroke-width="2.2" />
          <rect x="462" y="78" width="228" height="24" rx="6" fill="var(--accent-soft)" />
          <text x="576" y="94" text-anchor="middle" font-size="11.5" fill="var(--accent)" font-family="var(--font-mono)">
            <tspan font-weight="700">scandal (Sans-IO Core · 0.94s)</tspan>
          </text>
          <text x="576" y="121" text-anchor="middle" font-size="11.5" fill="var(--ink)" font-family="var(--font-mono)">
            <tspan font-weight="700">enum Plan + 6 Plain Traits</tspan>
          </text>
          <text x="576" y="143" text-anchor="middle" font-size="11" fill="var(--ink-muted)" font-family="var(--font-sans)">
            IoScheduler · SegmentBudget · S3-FIFO
          </text>
          <text x="576" y="162" text-anchor="middle" font-size="11" fill="var(--ink-muted)" font-family="var(--font-sans)">
            Evidence (falsify / satisfy) · DynamicFilter
          </text>
          <text x="576" y="181" text-anchor="middle" font-size="11" fill="var(--ink-muted)" font-family="var(--font-sans)">
            Frontier Bisect-on-Steal · ListPack
          </text>
          <line x1="466" y1="196" x2="686" y2="196" stroke="var(--border)" />
          <text x="576" y="216" text-anchor="middle" font-size="11" fill="var(--teal)" font-family="var(--font-mono)">
            <tspan font-weight="700">Scan · Probe (Sorted/Random) · Merge</tspan>
          </text>
          <text x="576" y="234" text-anchor="middle" font-size="10.5" fill="var(--ink-faint)" font-family="var(--font-sans)">
            4 formats + 3 hosts + storage-aware I/O
          </text>
        `;
      }

      const storNodes = storages.map((s, k) => {
        const y = storY(k);
        const active = s.id === selectedStorage;
        const stroke = active ? s.color : "var(--border-strong)";
        const sw = active ? 2.4 : 1.2;
        return `
          <g class="svg-storage-node" data-storage="${esc(s.id)}" style="cursor:pointer;">
            <rect x="14" y="${y - 24}" width="176" height="48" rx="9" fill="var(--bg-elevated)" stroke="${stroke}" stroke-width="${sw}" />
            <circle cx="30" cy="${y}" r="5" fill="${s.color}" />
            <text x="42" y="${y - 4}" font-size="11" fill="var(--ink)" font-family="var(--font-sans)">
              <tspan font-weight="700">${esc(s.name)}</tspan>
            </text>
            <text x="42" y="${y + 13}" font-size="9.5" fill="var(--ink-muted)" font-family="var(--font-mono)">
              ${esc(s.badge)}
            </text>
          </g>
        `;
      }).join("");

      const fmtNodes = formats.map((f, i) => {
        const y = fmtY(i);
        const active = f.id === selectedFmt;
        const stroke = active ? f.color : "var(--border-strong)";
        const sw = active ? 2.4 : 1.2;
        const crateName = `scandal-${f.id}`;
        return `
          <g class="svg-fmt-node" data-fmt="${esc(f.id)}" style="cursor:pointer;">
            <rect x="222" y="${y - 24}" width="180" height="48" rx="9" fill="var(--bg-elevated)" stroke="${stroke}" stroke-width="${sw}" />
            <circle cx="238" cy="${y}" r="5" fill="${f.color}" />
            <text x="250" y="${y - 4}" font-size="11.5" fill="var(--ink)" font-family="var(--font-sans)">
              <tspan font-weight="700">${esc(f.name)}</tspan>
            </text>
            <text x="250" y="${y + 13}" font-size="9.5" fill="var(--ink-muted)" font-family="var(--font-mono)">
              ${esc(crateName)}
            </text>
          </g>
        `;
      }).join("");

      const hostNodes = hosts.map((h, j) => {
        const y = hostY(j);
        const active = h.id === selectedHost;
        const stroke = active ? h.color : "var(--border-strong)";
        const sw = active ? 2.4 : 1.2;
        return `
          <g class="svg-host-node" data-host="${esc(h.id)}" style="cursor:pointer;">
            <rect x="752" y="${y - 27}" width="214" height="54" rx="9" fill="var(--bg-elevated)" stroke="${stroke}" stroke-width="${sw}" />
            <circle cx="770" cy="${y}" r="5.5" fill="${h.color}" />
            <text x="784" y="${y - 5}" font-size="11.5" fill="var(--ink)" font-family="var(--font-sans)">
              <tspan font-weight="700">${esc(h.name)}</tspan>
            </text>
            <text x="724" y="${y + 13}" font-size="10.5" fill="var(--ink-muted)" font-family="var(--font-mono)">
              ${esc(h.badge)}
            </text>
          </g>
        `;
      }).join("");

      svgEl.innerHTML = `
        <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="S times F times E versus S plus F plus E scan engine topology">
          <text x="102" y="16" text-anchor="middle" font-size="10.5" fill="var(--ink-muted)" font-family="var(--font-mono)">
            <tspan font-weight="700">4 STORAGE BACKENDS (S)</tspan>
          </text>
          <text x="312" y="16" text-anchor="middle" font-size="10.5" fill="var(--ink-muted)" font-family="var(--font-mono)">
            <tspan font-weight="700">4 FORMAT CRATES (F)</tspan>
          </text>
          <text x="859" y="16" text-anchor="middle" font-size="10.5" fill="var(--ink-muted)" font-family="var(--font-mono)">
            <tspan font-weight="700">3 HOST ENGINES (E)</tspan>
          </text>
          ${lines}
          ${centerNode}
          ${storNodes}
          ${fmtNodes}
          ${hostNodes}
        </svg>
      `;

      svgEl.querySelectorAll(".svg-storage-node").forEach((el) => {
        el.addEventListener("click", () => {
          selectedStorage = el.getAttribute("data-storage");
          renderAll();
        });
      });

      svgEl.querySelectorAll(".svg-fmt-node").forEach((el) => {
        el.addEventListener("click", () => {
          selectedFmt = el.getAttribute("data-fmt");
          renderAll();
        });
      });
      svgEl.querySelectorAll(".svg-host-node").forEach((el) => {
        el.addEventListener("click", () => {
          selectedHost = el.getAttribute("data-host");
          renderAll();
        });
      });
    }

    function renderMetricsAndDetails() {
      const fmt = formats.find((f) => f.id === selectedFmt) || formats[0];
      const host = hosts.find((h) => h.id === selectedHost) || hosts[0];

      if (topo === "mxn") {
        metricsEl.innerHTML = `
          <div class="metric-box">
            <span class="k">Integration Paths</span>
            <span class="v" style="color: var(--rose);">4 × 3 = 12</span>
            <span class="sub">Separate reader codebases to tune &amp; maintain</span>
          </div>
          <div class="metric-box">
            <span class="k">S3 Coalescing &amp; Budgets</span>
            <span class="v">Fragmented</span>
            <span class="sub">Each reader issues uncoordinated per-partition GETs</span>
          </div>
          <div class="metric-box">
            <span class="k">Dynamic Join Pushdown</span>
            <span class="v">Partial</span>
            <span class="sub">Must be wired separately per (engine, format)</span>
          </div>
          <div class="metric-box">
            <span class="k">Binary Footprint</span>
            <span class="v">Monolithic</span>
            <span class="sub">Tightly coupled format + execution dependencies</span>
          </div>
        `;
      } else {
        metricsEl.innerHTML = `
          <div class="metric-box">
            <span class="k">Modular Integrations</span>
            <span class="v" style="color: var(--teal);">4 + 3 (+ 1 Core)</span>
            <span class="sub">Every improvement in core lifts all 12 pairs</span>
          </div>
          <div class="metric-box">
            <span class="k">Slim Core Check Time</span>
            <span class="v">0.94 s</span>
            <span class="sub"><code>scandal --no-default-features</code> (0 format/Arrow deps)</span>
          </div>
          <div class="metric-box">
            <span class="k">Selective Host Build</span>
            <span class="v">Pay-for-Use</span>
            <span class="sub"><code>scandal-datafusion</code> skips Probe/Merge/ORC/Iceberg</span>
          </div>
          <div class="metric-box">
            <span class="k">Shared Core Reuse</span>
            <span class="v">~85%</span>
            <span class="sub">6 plain Rust traits · 0 manual VTables</span>
          </div>
        `;
      }

      if (fmt) {
        const pills = allTraits.map((t) => {
          const on = (fmt.traits || []).includes(t);
          return `<span class="trait-pill${on ? " on" : ""}">${esc(t)}</span>`;
        }).join("");
        fmtDetailEl.innerHTML = `
          <h4>
            <span>Crate: <code>scandal-${esc(fmt.id)}</code> (${esc(fmt.name)})</span>
            <span class="lab-tag">${esc(fmt.badge)}</span>
          </h4>
          <div class="trait-pills">${pills}</div>
          <p style="margin: 0.45rem 0;"><strong>Lowered Plan Shape:</strong> <code>${esc(fmt.planShape)}</code></p>
          <p style="margin: 0.45rem 0;">${esc(fmt.superpower)}</p>
          <p style="margin: 0; font-family: var(--font-mono); font-size: 0.75rem; color: var(--teal);"><strong>Measured:</strong> ${esc(fmt.headlineStat)}</p>
        `;
      }

      if (host) {
        hostDetailEl.innerHTML = `
          <h4>
            <span>Host: ${esc(host.name)}</span>
            <span class="lab-tag" style="background: var(--amber-soft); color: var(--amber);">${esc(host.badge)}</span>
          </h4>
          <p style="margin: 0.45rem 0;"><strong>Embedding Seam:</strong> <code>${esc(host.adapter)}</code></p>
          <p style="margin: 0.45rem 0;">${esc(host.ioModel)}</p>
          <p style="margin: 0; font-size: 0.8rem; color: var(--ink-muted);"><strong>Pushdown Contract:</strong> ${esc(host.pushdown)}</p>
        `;
      }
    }

    function renderAll() {
      renderChips();
      renderSvg();
      renderMetricsAndDetails();
    }

    renderAll();
  }

  // =========================================================================
  // CHAPTER 1 — Lab 2: 3 Physical Access Patterns Explorer
  // =========================================================================
  function initCh1PatternsLab() {
    const root = document.getElementById("ch1-patterns-lab");
    if (!root) return;

    const PATTERNS = {
      scan: {
        title: "1. Scan (scandal::scan::Scan)",
        coalesce: "IoIntent::Announce · 1 MiB gap / 16 MiB max S3 wave (skips oversized unprojected columns)",
        cache: "Streaming SegmentBudget (2 MiB deadlock-free Pioneer floor + Detach-on-Retain)",
        cluster: "Scan::splitter(plan, n) → balanced SplitDescriptors with 0 worker footer GETs",
        win: "17/17 DataFusion 56 S3 SQL wins · 4,103 → 12 GETs on TPC-H Q9 · 5.49B rows/s NVMe",
        summary: "Throughput-oriented analytical table & lakehouse scans: workers steal intra-file morsels from a shared Frontier, prune zones statically & dynamically mid-join, and materialize payload columns strictly for surviving rows.",
        svg() {
          return `
            <svg viewBox="0 0 900 175" role="img" aria-label="Scan access pattern diagram">
              <text x="24" y="24" font-size="11.5" fill="var(--accent)" font-family="var(--font-mono)">
                <tspan font-weight="700">SCAN: Parallel Work-Stealing + IoIntent::Announce Coalesced Waves</tspan>
              </text>
              ${[0, 1, 2, 3, 4, 5, 6, 7].map((z) => {
                const x = 26 + z * 106;
                const pruned = z === 1 || z === 4 || z === 5;
                const fill = pruned ? "var(--bg-subtle)" : "var(--accent-soft)";
                const stroke = pruned ? "var(--border-strong)" : "var(--accent)";
                const dash = pruned ? `stroke-dasharray="4 3"` : "";
                const label = pruned ? "Pruned (0 I/O)" : "Live Morsel";
                return `
                  <rect x="${x}" y="44" width="94" height="52" rx="7" fill="${fill}" stroke="${stroke}" stroke-width="1.6" ${dash} />
                  <text x="${x + 47}" y="66" text-anchor="middle" font-size="11" fill="var(--ink)" font-family="var(--font-mono)">
                    <tspan font-weight="700">Zone ${z}</tspan>
                  </text>
                  <text x="${x + 47}" y="83" text-anchor="middle" font-size="9.8" fill="var(--ink-muted)" font-family="var(--font-sans)">${label}</text>
                `;
              }).join("")}
              <rect x="26" y="114" width="306" height="38" rx="8" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.6" />
              <text x="179" y="137" text-anchor="middle" font-size="11" fill="var(--teal)" font-family="var(--font-mono)">
                <tspan font-weight="700">Coalesced S3 Wave #1 (Zones 0, 2 · skips Z1)</tspan>
              </text>
              <rect x="662" y="114" width="200" height="38" rx="8" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.6" />
              <text x="762" y="137" text-anchor="middle" font-size="11" fill="var(--teal)" font-family="var(--font-mono)">
                <tspan font-weight="700">Wave #2 (Zones 6, 7)</tspan>
              </text>
            </svg>
          `;
        }
      },
      probe_sorted: {
        title: "2a. Probe::Sorted (scandal::probe::sorted::SortedProbe)",
        coalesce: "Selective 2-phase key-then-payload demand reads over hit zones only",
        cache: "Hot key/dict buffer reuse across monotonic key waves + RLE KeyRunEncoder dedup",
        cluster: "Partitioned key-range streams · MatchMode::Include (semi-join) & MatchMode::Exclude (anti-join)",
        win: "81.3%–87.5% zones skipped · 5.50× fewer Parquet GETs · in-place ALP / FoR / FSST binary search",
        summary: "Asymmetric sorted key-stream probing (|K| ≪ |R|): exponential ZoneGallop leaps across sorted zones in O(log Δ). In MatchMode::Exclude (anti-join), disjoint zones emit 0..N intact with zero key-column I/O!",
        svg() {
          return `
            <svg viewBox="0 0 900 175" role="img" aria-label="Sorted probe access pattern diagram">
              <text x="24" y="24" font-size="11.5" fill="var(--accent)" font-family="var(--font-mono)">
                <tspan font-weight="700">PROBE::SORTED: Exponential ZoneGallop + In-Place Compressed Binary Search</tspan>
              </text>
              <rect x="26" y="38" width="245" height="32" rx="6" fill="var(--amber-soft)" stroke="var(--amber)" />
              <text x="148" y="58" text-anchor="middle" font-size="11" fill="var(--amber)" font-family="var(--font-mono)">
                <tspan font-weight="700">Sorted Keys: [1042, 1042, 8810]</tspan>
              </text>
              ${[0, 1, 2, 3, 4, 5, 6, 7].map((z) => {
                const x = 26 + z * 106;
                const hit = z === 1 || z === 6;
                const fill = hit ? "var(--teal-soft)" : "var(--bg-subtle)";
                const stroke = hit ? "var(--teal)" : "var(--border)";
                const tag = hit ? "Gallop HIT" : "Skipped (0 GETs)";
                return `
                  <rect x="${x}" y="96" width="94" height="54" rx="7" fill="${fill}" stroke="${stroke}" stroke-width="${hit ? 2 : 1.2}" />
                  <text x="${x + 47}" y="118" text-anchor="middle" font-size="11" fill="var(--ink)" font-family="var(--font-mono)">
                    <tspan font-weight="700">Z${z} [${z * 1500}..]</tspan>
                  </text>
                  <text x="${x + 47}" y="136" text-anchor="middle" font-size="9.6" fill="var(--ink-muted)" font-family="var(--font-sans)">${tag}</text>
                `;
              }).join("")}
              <path d="M 179 70 Q 179 84 179 94" fill="none" stroke="var(--teal)" stroke-width="2.2" />
              <path d="M 185 92 Q 440 48 709 94" fill="none" stroke="var(--accent)" stroke-width="2.2" stroke-dasharray="5 3" />
              <text x="452" y="76" text-anchor="middle" font-size="10.5" fill="var(--accent)" font-family="var(--font-mono)">
                <tspan font-weight="700">ZoneGallop leaps Z2..Z5 in O(log Δ)</tspan>
              </text>
            </svg>
          `;
        }
      },
      probe_random: {
        title: "2b. Probe::Random (scandal::probe::random::Probe)",
        coalesce: "CoalesceConfig::point_probe() · 0 read-ahead · tight 32 KiB / 256 KiB intra-wave window",
        cache: "Scan-resistant S3FifoCache (10% Small · 90% Main) + CacheTier::Pinned (Footer/Zone/Bloom/Dict)",
        cluster: "ProbeRouter (Jump Consistent Hash O(ln N) + Google bounded-load 1.25× hot-key spillover)",
        win: "≥ 90% warm Zipf(1.1) hits in 0 GETs · 100% Pinned Dict/Index retention under cold scan bursts",
        summary: "Streaming unsorted point-lookup waves (_row_id & composite keys): disables speculative read-ahead so random lookups never amplify bandwidth, while S3-FIFO + ProbeRouter keep working sets cache-resident per node.",
        svg() {
          return `
            <svg viewBox="0 0 900 175" role="img" aria-label="Random point probe access pattern diagram">
              <text x="24" y="24" font-size="11.5" fill="var(--accent)" font-family="var(--font-mono)">
                <tspan font-weight="700">PROBE::RANDOM: ProbeRouter Affinity + Scan-Resistant S3-FIFO Cache</tspan>
              </text>
              <rect x="26" y="48" width="205" height="98" rx="9" fill="var(--bg-elevated)" stroke="var(--accent)" stroke-width="1.8" />
              <text x="128" y="72" text-anchor="middle" font-size="11" fill="var(--ink)" font-family="var(--font-mono)">
                <tspan font-weight="700">Unsorted ProbeWave</tspan>
              </text>
              <text x="128" y="94" text-anchor="middle" font-size="10.5" fill="var(--ink-muted)" font-family="var(--font-mono)">row_id: [84102, 19, 84109]</text>
              <text x="128" y="114" text-anchor="middle" font-size="10.5" fill="var(--ink-muted)" font-family="var(--font-sans)">0 Prefetch · 32 KiB Coalesce</text>
              <text x="128" y="132" text-anchor="middle" font-size="10" fill="var(--teal)" font-family="var(--font-mono)">ProbeRouter (cap ≤ 1.25×)</text>

              <line x1="231" y1="97" x2="298" y2="97" stroke="var(--accent)" stroke-width="2" />

              <rect x="298" y="44" width="275" height="106" rx="10" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.8" />
              <text x="435" y="67" text-anchor="middle" font-size="11.5" fill="var(--teal)" font-family="var(--font-mono)">
                <tspan font-weight="700">S3FifoCache + Pinned Tier</tspan>
              </text>
              <rect x="314" y="78" width="243" height="26" rx="5" fill="var(--bg-elevated)" stroke="var(--teal)" />
              <text x="435" y="95" text-anchor="middle" font-size="10.2" fill="var(--ink)" font-family="var(--font-mono)">Pinned: Footer · ZoneMap · Bloom · Dict</text>
              <rect x="314" y="110" width="76" height="28" rx="5" fill="var(--amber-soft)" stroke="var(--amber)" />
              <text x="352" y="128" text-anchor="middle" font-size="10" fill="var(--amber)" font-family="var(--font-mono)">Small 10%</text>
              <rect x="398" y="110" width="159" height="28" rx="5" fill="var(--accent-soft)" stroke="var(--accent)" />
              <text x="477" y="128" text-anchor="middle" font-size="10" fill="var(--accent)" font-family="var(--font-mono)">Main 90% (Hot Pages)</text>

              <line x1="573" y1="97" x2="636" y2="97" stroke="var(--teal)" stroke-width="2" />

              <rect x="636" y="54" width="236" height="86" rx="9" fill="var(--bg-elevated)" stroke="var(--border-strong)" stroke-width="1.6" />
              <text x="754" y="80" text-anchor="middle" font-size="11.5" fill="var(--ink)" font-family="var(--font-mono)">
                <tspan font-weight="700">ProbeBatch Output</tspan>
              </text>
              <text x="754" y="101" text-anchor="middle" font-size="10.5" fill="var(--ink-muted)" font-family="var(--font-sans)">Exact request-order scatter</text>
              <text x="754" y="120" text-anchor="middle" font-size="10.5" fill="var(--teal)" font-family="var(--font-mono)">≥ 90% Warm Hits = 0 GETs</text>
            </svg>
          `;
        }
      },
      merge: {
        title: "3. Merge (scandal::merge::Merge)",
        coalesce: "Coalesced Pioneer ZonedLayout stats fetch + 2-stage key-before-winning-payload reads",
        cache: "Streaming run-window buffers; superseded LastWriteWins chunks skip payload I/O completely",
        cluster: "Range-partitioned LSM compaction / Merge-on-Read (KeepAll, LastWriteWins, Combine)",
        win: "68% (87/128) 0-decode PassthroughZone slices · 6.56× fewer bytes under LastWriteWins",
        summary: "Symmetric K-way sorted run merge (LSM compaction & MoR): non-overlapping zones bypass key and payload decoding completely as PassthroughZone slices, while overlapping clusters fetch payload columns strictly for LoserTree winners.",
        svg() {
          return `
            <svg viewBox="0 0 900 175" role="img" aria-label="K-way LSM merge access pattern diagram">
              <text x="24" y="24" font-size="11.5" fill="var(--accent)" font-family="var(--font-mono)">
                <tspan font-weight="700">MERGE: K-Way LoserTree + 0-Decode PassthroughZone Slices</tspan>
              </text>
              <rect x="28" y="44" width="180" height="30" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.6" />
              <text x="118" y="63" text-anchor="middle" font-size="10.5" fill="var(--teal)" font-family="var(--font-mono)">Run 0: [0..999] Disjoint</text>

              <rect x="240" y="44" width="190" height="30" rx="6" fill="var(--amber-soft)" stroke="var(--amber)" stroke-width="1.6" />
              <text x="335" y="63" text-anchor="middle" font-size="10.5" fill="var(--amber)" font-family="var(--font-mono)">Run 0: [1000..1999] Old</text>

              <rect x="240" y="84" width="190" height="30" rx="6" fill="var(--accent-soft)" stroke="var(--accent)" stroke-width="1.6" />
              <text x="335" y="103" text-anchor="middle" font-size="10.5" fill="var(--accent)" font-family="var(--font-mono)">Run 1: [1000..1999] Newer</text>

              <rect x="462" y="84" width="180" height="30" rx="6" fill="var(--teal-soft)" stroke="var(--teal)" stroke-width="1.6" />
              <text x="552" y="103" text-anchor="middle" font-size="10.5" fill="var(--teal)" font-family="var(--font-mono)">Run 1: [2000..2999] Disjoint</text>

              <rect x="680" y="46" width="194" height="94" rx="10" fill="var(--bg-elevated)" stroke="var(--teal)" stroke-width="2" />
              <text x="777" y="71" text-anchor="middle" font-size="11.2" fill="var(--teal)" font-family="var(--font-mono)">
                <tspan font-weight="700">Merged Output</tspan>
              </text>
              <text x="777" y="92" text-anchor="middle" font-size="10.2" fill="var(--ink)" font-family="var(--font-sans)">68% Passthrough (0 Decode)</text>
              <text x="777" y="110" text-anchor="middle" font-size="10.2" fill="var(--ink-muted)" font-family="var(--font-sans)">Overlaps → Stage-1 Keys,</text>
              <text x="777" y="126" text-anchor="middle" font-size="10.2" fill="var(--ink-muted)" font-family="var(--font-sans)">Stage-2 Winner Payloads Only</text>
            </svg>
          `;
        }
      }
    };

    let activePat = "scan";
    const svgEl = document.getElementById("ch1-pattern-svg");
    const specsEl = document.getElementById("ch1-pattern-specs");
    const summaryEl = document.getElementById("ch1-pattern-summary");

    function renderPattern() {
      const p = PATTERNS[activePat];
      svgEl.innerHTML = p.svg();
      specsEl.innerHTML = `
        <div class="pattern-spec-box">
          <span class="spec-k">I/O &amp; Coalescing</span>
          <span>${esc(p.coalesce)}</span>
        </div>
        <div class="pattern-spec-box">
          <span class="spec-k">Cache &amp; Memory Policy</span>
          <span>${esc(p.cache)}</span>
        </div>
        <div class="pattern-spec-box">
          <span class="spec-k">Cluster Primitive</span>
          <span>${esc(p.cluster)}</span>
        </div>
        <div class="pattern-spec-box">
          <span class="spec-k">Verified M5 Max Result</span>
          <span><strong>${esc(p.win)}</strong></span>
        </div>
      `;
      summaryEl.innerHTML = `<strong>${esc(p.title)}:</strong> ${esc(p.summary)}`;
    }

    document.querySelectorAll("#ch1-pattern-tabs [data-pat]").forEach((btn) => {
      btn.addEventListener("click", () => {
        activePat = btn.getAttribute("data-pat");
        document.querySelectorAll("#ch1-pattern-tabs [data-pat]").forEach((b) => {
          b.classList.toggle("primary", b.getAttribute("data-pat") === activePat);
        });
        renderPattern();
      });
    });

    renderPattern();
  }

  // =========================================================================
  // CHAPTER 2 — Interactive Plan Lowering, Runtime Expansion & Splitter Lab
  // =========================================================================
  function initCh2PlanLab() {
    const root = document.getElementById("ch2-plan-lab");
    if (!root) return;

    const SCENARIOS = {
      parquet: {
        name: "Parquet (scandal-parquet)",
        scanSteps: [
          {
            phase: "Step 1 / 5 · Unopened Lazy Root",
            gets: "0 GETs",
            pruned: "—",
            saved: "995 / 1,000 cols untouched",
            traits: "LazyNode",
            narrative: "Query starts with a lightweight Plan::Lazy(ParquetLazyFileNode). Zero bytes have been read yet; the file path/ObjectId and Blueprint (WHERE shipdate >= 10400, projecting 5 of 1,000 columns) are registered.",
            trace: `Plan::Lazy(ParquetLazyFileNode {\n  object_id: ObjectId(0),\n  tail_prefetch: 512 KiB,\n  projected_cols: K = 5 / 1000,\n})`,
            nodes: [
              { id: "root", x: 360, y: 24, w: 220, label: "Plan::Lazy", sub: "ParquetLazyFileNode", state: "active" }
            ],
            edges: []
          },
          {
            phase: "Step 2 / 5 · 1-RTT Footer + Selective Index Load",
            gets: "1 Pioneer GET",
            pruned: "2 / 4 RowGroups pruned",
            saved: "995 schema cols skipped",
            traits: "LazyNode · ZoneSource",
            narrative: "A Pioneer scout issues 1 tail Suffix GET, parses ParquetMetaData in O(K=5) via ParquetSchemaMap, prunes RowGroups 0 & 1 immediately from RowGroup min/max, and reuses the cached tail buffer for surviving ColumnIndex / OffsetIndex slices!",
            trace: `Plan::Concat([ // 4 RowGroups → 2 survive Tier-1 footer stats\n  /* RG 0: PRUNED (max shipdate 9800 < 10400) -> 0 PageIndex GETs */\n  /* RG 1: PRUNED (max shipdate 10120 < 10400) -> 0 PageIndex GETs */\n  Plan::Zoned { zones: ParquetZoneSource(RG 2), data: Plan::Struct(..) },\n  Plan::Zoned { zones: ParquetZoneSource(RG 3), data: Plan::Struct(..) },\n])`,
            nodes: [
              { id: "concat", x: 360, y: 18, w: 220, label: "Plan::Concat", sub: "RowGroups (4 total)", state: "done" },
              { id: "rg0", x: 40, y: 108, w: 185, label: "RG 0 (Pruned)", sub: "0 PageIndex / Leaf I/O", state: "pruned" },
              { id: "rg1", x: 255, y: 108, w: 185, label: "RG 1 (Pruned)", sub: "0 PageIndex / Leaf I/O", state: "pruned" },
              { id: "rg2", x: 485, y: 108, w: 195, label: "Plan::Zoned (RG 2)", sub: "PageIndex + SBBF Bloom", state: "active" },
              { id: "rg3", x: 705, y: 108, w: 195, label: "Plan::Zoned (RG 3)", sub: "PageIndex + SBBF Bloom", state: "active" }
            ],
            edges: [["concat", "rg0"], ["concat", "rg1"], ["concat", "rg2"], ["concat", "rg3"]]
          },
          {
            phase: "Step 3 / 5 · PageIndex + Bloom Waterfall",
            gets: "1 GET (tail hit)",
            pruned: "87% pages skipped",
            saved: "0 unprojected page I/O",
            traits: "ZoneSource · FieldTable",
            narrative: "Inside surviving RowGroups 2 & 3, ParquetZoneSource runs the 3-tier waterfall (SBBF Bloom filter before PageIndex min/max, including IEEE-754 float pruning without NanCount!), narrowing active_rows to exact surviving page ranges.",
            trace: `// RG 2 narrowed to rows [49_152..53_248) before touching any data page!\nPlan::Struct {\n  fields: ParquetRowGroupFieldTable { k_projected: 5, total_cols: 1000 }\n}`,
            nodes: [
              { id: "concat", x: 360, y: 16, w: 220, label: "Plan::Concat", sub: "2 Live RowGroups", state: "done" },
              { id: "z2", x: 220, y: 96, w: 215, label: "Plan::Zoned (RG 2)", sub: "14 / 16 pages pruned!", state: "done" },
              { id: "z3", x: 515, y: 96, w: 215, label: "Plan::Zoned (RG 3)", sub: "12 / 16 pages pruned!", state: "done" },
              { id: "st2", x: 220, y: 182, w: 215, label: "Plan::Struct", sub: "FieldTable O(K = 5)", state: "active" },
              { id: "st3", x: 515, y: 182, w: 215, label: "Plan::Struct", sub: "FieldTable O(K = 5)", state: "active" }
            ],
            edges: [["concat", "z2"], ["concat", "z3"], ["z2", "st2"], ["z3", "st3"]]
          },
          {
            phase: "Step 4 / 5 · O(K) FieldTable Lowering (Dict & Nested)",
            gets: "1 Coalesced Wave",
            pruned: "Dict values first",
            saved: "Lazy UTF-8 on live dict keys",
            traits: "FieldTable · NestedNode · LeafNode",
            narrative: "ParquetRowGroupFieldTable lowers ONLY the 5 projected columns: RLE_DICTIONARY columns become Plan::Dict { values, codes }, nested lists/structs share one Dremel ShreddedPack in Plan::Nested, and flat columns become Plan::Leaf.",
            trace: `fields.fields(&proj_mask) => [\n  (FieldId(4),  Plan::Leaf(ParquetColumnChunk("l_shipdate"))),\n  (FieldId(12), Plan::Dict { values: DictValuesLeaf, codes: DictCodesLeaf }),\n  (FieldId(27), Plan::Nested(ShreddedPack("tags_list"))),\n]`,
            nodes: [
              { id: "st", x: 360, y: 16, w: 220, label: "Plan::Struct (RG 2)", sub: "5 / 1,000 cols lowered", state: "done" },
              { id: "leaf", x: 75, y: 108, w: 225, label: "Plan::Leaf", sub: "ParquetColumnChunk (shipdate)", state: "active" },
              { id: "dict", x: 355, y: 108, w: 230, label: "Plan::Dict", sub: "values → codes two-stage", state: "active" },
              { id: "nest", x: 640, y: 108, w: 225, label: "Plan::Nested", sub: "Dremel ShreddedPack", state: "active" },
              { id: "dval", x: 270, y: 194, w: 180, label: "Plan::Leaf (values)", sub: "Shared per RowGroup", state: "done" },
              { id: "dcod", x: 470, y: 194, w: 180, label: "Plan::Leaf (codes)", sub: "Skipped if values=0!", state: "active" }
            ],
            edges: [["st", "leaf"], ["st", "dict"], ["st", "nest"], ["dict", "dval"], ["dict", "dcod"]]
          },
          {
            phase: "Step 5 / 5 · Zero-Arrow Direct Page Decode",
            gets: "2 GETs Total",
            pruned: "42.4× NVMe speedup",
            saved: "2 vs 43 GETs on S3",
            traits: "LeafNode · NestedNode",
            narrative: "ParquetPageDecoder decodes surviving RowSet slices directly into Vortex PrimitiveArray, VarBinViewArray, and DictArray buffers (zero intermediate Arrow ArrayData!). Only at the host edge does PartitionStream export zero-copy Arrow RecordBatches.",
            trace: `leaf.decode(&surviving_rows, &bufs, &mut eval_cx)\n  -> Vortex VarBinViewArray / DictArray (0 Arrow intermediate copies)\n  -> 42.4× faster NVMe & 2 vs 43 S3 GETs vs parquet-rs!`,
            nodes: [
              { id: "st", x: 360, y: 18, w: 220, label: "Plan::Struct", sub: "Surviving RowSet only", state: "done" },
              { id: "l1", x: 110, y: 112, w: 215, label: "PrimitiveArray", sub: "Skipped DELTA / PLAIN", state: "done" },
              { id: "l2", x: 365, y: 112, w: 215, label: "DictArray / VarBinView", sub: "Live dict UTF-8 only", state: "done" },
              { id: "l3", x: 620, y: 112, w: 215, label: "ListArray (24.7B/s)", sub: "ShreddedPack cache hit", state: "done" }
            ],
            edges: [["st", "l1"], ["st", "l2"], ["st", "l3"]]
          }
        ]
      },
      vortex: {
        name: "Vortex (scandal-vortex + Custom Lowerer)",
        scanSteps: [
          {
            phase: "Step 1 / 5 · 1-RTT Tail Suffix Open",
            gets: "1 Suffix GET (1 MiB)",
            pruned: "—",
            saved: "Sub-MiB segments preloaded!",
            traits: "LazyNode",
            narrative: "VortexPlanBuilder::open_pruned_sans_io issues a single Suffix read through IoScheduler, deserializes the Footer flatbuffer, and detaches any data/stats segments already covered by that tail read into VortexSharedState (0 extra GETs!).",
            trace: `VortexPlanBuilder::new(session, obj_id)\n  .register_lowerer(Arc::new(CustomTenantFlatLowerer))\n  .open_pruned_sans_io(known_size, &conjuncts, &mut io_cx).await`,
            nodes: [
              { id: "root", x: 340, y: 36, w: 260, label: "Footer + Tail Preload", sub: "1-RTT Suffix (1 MiB S3 / 64 KiB NVMe)", state: "active" }
            ],
            edges: []
          },
          {
            phase: "Step 2 / 5 · Tier-1 Footer & Tier-2 ZonedLayout Pruning",
            gets: "0 Extra GETs",
            pruned: "Dead 8K zones cut",
            saved: "Stats read from tail cache!",
            traits: "ZoneSource",
            narrative: "VortexZonePruner evaluates conjuncts against Footer::statistics() and per-column ZonedLayout stats segments (already sitting in the preloaded tail buffer!), slicing out dead 8,192-row zones before lowering.",
            trace: `// ZonedLayout slot(1) stats decoded from preloaded tail buffer in 0 GETs!\nsurviving_windows = [16_384..32_768, 65_536..81_920];`,
            nodes: [
              { id: "zf", x: 350, y: 20, w: 240, label: "VortexZonePruner", sub: "8,192-row ZonedLayout stats", state: "done" },
              { id: "w0", x: 80, y: 116, w: 210, label: "Rows 0..16,384", sub: "Pruned (0 Leaf GETs)", state: "pruned" },
              { id: "w1", x: 365, y: 116, w: 210, label: "Rows 16,384..32,768", sub: "Surviving Morsel Window", state: "active" },
              { id: "w2", x: 650, y: 116, w: 210, label: "Rows 32,768..65,536", sub: "Pruned (0 Leaf GETs)", state: "pruned" }
            ],
            edges: [["zf", "w0"], ["zf", "w1"], ["zf", "w2"]]
          },
          {
            phase: "Step 3 / 5 · VortexLowererRegistry Dispatch",
            gets: "0 GETs (CPU only)",
            pruned: "Fanout-aligned morsels",
            saved: "O(K) VortexFieldTable",
            traits: "FieldTable",
            narrative: "StructLowerer partitions surviving windows (clamping morsel size automatically when high-fanout ListLayouts are present!) into Plan::Concat of lazy VortexFieldTable structs—inspecting at most 8 slots so 1,000-column files open in O(1).",
            trace: `VortexLowererRegistry::lower(layout) =>\n  "vortex.struct"  -> StructLowerer  -> Plan::Struct(VortexFieldTable)\n  "vortex.chunked" -> ChunkedLowerer -> Plan::Concat (O(C) window slice)`,
            nodes: [
              { id: "cat", x: 355, y: 20, w: 230, label: "Plan::Concat", sub: "Morsel-aligned windows", state: "done" },
              { id: "st0", x: 195, y: 116, w: 235, label: "Plan::Struct (Win 0)", sub: "VortexFieldTable (slot i+1)", state: "active" },
              { id: "st1", x: 510, y: 116, w: 235, label: "Plan::Struct (Win 1)", sub: "VortexFieldTable (slot i+1)", state: "active" }
            ],
            edges: [["cat", "st0"], ["cat", "st1"]]
          },
          {
            phase: "Step 4 / 5 · Plug-In Custom VortexLayoutLowerer",
            gets: "IoIntent::Announce",
            pruned: "Shared Dict ShareId",
            saved: "0 pub(crate) backdoors",
            traits: "FieldTable · NestedNode · LeafNode",
            narrative: "Each projected field lowers recursively through VortexLowererRegistry: DictLayout wires a cross-morsel ShareId, ListLayout lowers to VortexListNode, and a downstream CustomTenantFlatLowerer wraps FlatLowerer cleanly via public traits!",
            trace: `// External crate custom layout lowerer (custom_vortex_layout.rs):\nimpl VortexLayoutLowerer for CustomTenantFlatLowerer {\n  fn id(&self) -> LayoutId { LayoutId::new("vortex.flat") }\n  fn lower(&self, layout, cx) -> VortexResult<Arc<Plan>> { ... }\n}`,
            nodes: [
              { id: "st", x: 355, y: 18, w: 230, label: "Plan::Struct", sub: "Registry Dispatch", state: "done" },
              { id: "cflat", x: 70, y: 116, w: 245, label: "Plan::Leaf (Custom!)", sub: "CustomTenantFlatLowerer", state: "active" },
              { id: "dict", x: 355, y: 116, w: 230, label: "Plan::Dict", sub: "Retained values ShareId", state: "active" },
              { id: "list", x: 625, y: 116, w: 235, label: "Plan::Nested", sub: "VortexListNode (ListPack)", state: "active" }
            ],
            edges: [["st", "cflat"], ["st", "dict"], ["st", "list"]]
          },
          {
            phase: "Step 5 / 5 · Cascading Compressed Execution",
            gets: "1–2 RTT Floor",
            pruned: "5.49B rows/s peak",
            saved: "2.93× fewer S3 bytes",
            traits: "LeafNode",
            narrative: "VortexFlatLeaf decodes ALP, FastLanes BitPacked, FoR, FSST, and RunEnd segments synchronously from ReadBuffers—hitting 1.76B rows/s on 10M ClickBench (~105 GB/s DRAM) and 54.35 ms 1-GET S3 on 1,000-column wide_1k!",
            trace: `VortexFlatLeaf::decode(&rows, &bufs, &mut cx)\n  -> SerializedArray::decode (ALP / FSST / BitPacked)\n  -> 1.76B rows/s on 10M ClickBench · 1-GET S3 on wide_1k!`,
            nodes: [
              { id: "st", x: 355, y: 22, w: 230, label: "Decoded Vortex Batch", sub: "Zero-copy Arrow export", state: "done" },
              { id: "a1", x: 110, y: 116, w: 215, label: "ALP / FoR / BitPacked", sub: "Compressed kernels", state: "done" },
              { id: "a2", x: 365, y: 116, w: 215, label: "FSST / VarBinView", sub: "German-string 4B prefix", state: "done" },
              { id: "a3", x: 620, y: 116, w: 215, label: "DynamicFilter Ready", sub: "Mid-scan zone pushdown", state: "done" }
            ],
            edges: [["st", "a1"], ["st", "a2"], ["st", "a3"]]
          }
        ]
      },
      iceberg: {
        name: "Iceberg v3 + Puffin DV (scandal-iceberg)",
        scanSteps: [
          {
            phase: "Step 1 / 5 · Manifest Snapshot Lowering",
            gets: "0 Data / DV GETs",
            pruned: "—",
            saved: "Deletes deferred (R7)",
            traits: "LazyNode · ZoneSource · DeleteSource",
            narrative: "IcebergSnapshot lowers 10 data files into a Plan::Concat. Crucial structural order (Invariant R7): manifest-level Plan::Zoned wraps OUTSIDE Plan::Deleted, so file pruning runs BEFORE any Puffin deletion vector is fetched!",
            trace: `Plan::Concat([ // 10 Iceberg data files\n  Plan::Zoned {\n    zones: ManifestFileZoneSource(file_0_bounds),\n    data: Plan::Deleted { deletes: PuffinDvSource, data: Plan::Lazy(DataFile_0) }\n  }, ... // × 10 files\n])`,
            nodes: [
              { id: "cat", x: 355, y: 18, w: 230, label: "Plan::Concat", sub: "10 Iceberg Snapshot Files", state: "active" },
              { id: "f0", x: 90, y: 112, w: 230, label: "Plan::Zoned (Files 0..8)", sub: "Manifest column bounds", state: "active" },
              { id: "f9", x: 580, y: 112, w: 230, label: "Plan::Zoned (File 9)", sub: "Manifest column bounds", state: "active" }
            ],
            edges: [["cat", "f0"], ["cat", "f9"]]
          },
          {
            phase: "Step 2 / 5 · Manifest Pruning Before Delete I/O (R7)",
            gets: "0 Delete GETs on 9 files!",
            pruned: "9 / 10 files pruned",
            saved: "9 Puffin DVs never read!",
            traits: "ZoneSource",
            narrative: "Evaluating WHERE event_day = '2026-12-04' against ManifestFileZoneSource falsifies Files 0..8 immediately in 0 I/O. Because Plan::Deleted sits INSIDE Plan::Zoned, their 9 Puffin DV blobs and v2 pos-delete Parquet files issue ZERO GETs!",
            trace: `// Files 0..8 falsified at Plan::Zoned!\n// PuffinDvSource::fetch_deleted() calls on Files 0..8 == 0 (verified in tests!)`,
            nodes: [
              { id: "cat", x: 355, y: 18, w: 230, label: "Plan::Concat", sub: "1 / 10 files surviving", state: "done" },
              { id: "dead", x: 95, y: 112, w: 245, label: "Files 0..8 (Pruned)", sub: "0 Data GETs · 0 Delete DV GETs!", state: "pruned" },
              { id: "live", x: 565, y: 112, w: 245, label: "File 9 Survives!", sub: "Descends into Plan::Deleted", state: "active" }
            ],
            edges: [["cat", "dead"], ["cat", "live"]]
          },
          {
            phase: "Step 3 / 5 · Puffin Roaring64 DV Fetch & CRC32 Check",
            gets: "1 Puffin DV GET",
            pruned: "50%–99% rows deleted",
            saved: "O(runs) Roaring subtraction",
            traits: "DeleteSource",
            narrative: "Only for surviving File 9 does PuffinDvSource fetch the Puffin blob slice via IoScheduler, verify its CRC32 checksum, deserialize the RoaringTreemap, and subtract deleted positions from active_rows in O(runs)!",
            trace: `let deleted: RowSet = puffin_dv.fetch_deleted(0..file_rows, &mut io_cx).await?;\nlive_rows = active_rows.difference(&deleted); // O(runs) Roaring64 algebra`,
            nodes: [
              { id: "del", x: 345, y: 20, w: 250, label: "Plan::Deleted (File 9)", sub: "PuffinDvSource (Roaring64 + CRC)", state: "active" },
              { id: "lazy", x: 345, y: 118, w: 250, label: "Plan::Lazy (Parquet/Vortex)", sub: "Receives pre-subtracted RowSet!", state: "active" }
            ],
            edges: [["del", "lazy"]]
          },
          {
            phase: "Step 4 / 5 · Deleted Pages Skipped Completely",
            gets: "1 Data Wave",
            pruned: "99%-deleted pages = 0 I/O",
            saved: "Faster as deletes grow!",
            traits: "LazyNode · LeafNode",
            narrative: "Because live_rows already has deleted positions removed BEFORE leaf reads are collected, any Parquet page or Vortex chunk whose rows are 100% deleted is never fetched or decompressed—scanning 99%-deleted files 16.9× faster!",
            trace: `// 50% deleted: 0.98 ms (9.86× faster)\n// 99% deleted: 0.37 ms (16.9× faster — skipped pages issue 0 GETs!)`,
            nodes: [
              { id: "st", x: 350, y: 20, w: 240, label: "Data File Plan::Struct", sub: "Parquet or Vortex child", state: "done" },
              { id: "p0", x: 85, y: 118, w: 225, label: "Chunk 0 (All Deleted)", sub: "0 Leaf GETs · 0 Decode", state: "pruned" },
              { id: "p1", x: 355, y: 118, w: 230, label: "Chunk 1 (Sparse Live)", sub: "Decoded at surviving rows", state: "active" },
              { id: "p2", x: 630, y: 118, w: 225, label: "Iceberg v3 Default Col", sub: "Masked inside null structs", state: "active" }
            ],
            edges: [["st", "p0"], ["st", "p1"], ["st", "p2"]]
          },
          {
            phase: "Step 5 / 5 · Clean Live Batch Emitted",
            gets: "2 GETs Total",
            pruned: "9 files + dead pages",
            saved: "Zero post-decode tombstones",
            traits: "DeleteSource · LeafNode",
            narrative: "Downstream operators receive clean, dense Vortex/Arrow batches containing strictly live, schema-evolved rows (with Iceberg v3 initial-default columns properly masked inside null parent structs).",
            trace: `Batch emitted -> 100% live rows, 0 wasted delete GETs on pruned files!`,
            nodes: [
              { id: "out", x: 335, y: 64, w: 270, label: "Clean Live RecordBatch", sub: "9/10 DVs skipped · 16.9× @ 99% DV", state: "done" }
            ],
            edges: []
          }
        ]
      },
      orc: {
        name: "Apache ORC (scandal-orc)",
        scanSteps: [
          {
            phase: "Step 1 / 5 · PostScript + File Footer Tail Read",
            gets: "1 Suffix GET",
            pruned: "—",
            saved: "Single tail read",
            traits: "LazyNode",
            narrative: "OrcLazyFileNode fetches the tail bytes via IoScheduler, parses the ORC PostScript and FileFooter, discovers stripe offsets/lengths, and wraps each stripe in a lazy stripe node.",
            trace: `Plan::Lazy(OrcLazyFileNode) -> Plan::Concat([Stripe_0, Stripe_1, Stripe_2])`,
            nodes: [
              { id: "root", x: 350, y: 42, w: 240, label: "Plan::Lazy (ORC File)", sub: "PostScript + Footer in 1 Suffix GET", state: "active" }
            ],
            edges: []
          },
          {
            phase: "Step 2 / 5 · 1-RTT Coalesced StripeFooter + IndexStreams",
            gets: "1 Coalesced RTT / Stripe",
            pruned: "Unprojected indexes skipped",
            saved: "2.0× fewer S3 GETs",
            traits: "LazyNode · ZoneSource",
            narrative: "Standard ORC readers pay 2 sequential RTTs per stripe (read StripeFooter at tail, then seek back to IndexStreams at head). scandal-orc coalesces StripeFooter + projected IndexStreams into a single sans-IO wave (12 vs 24 S3 GETs)!",
            trace: `// 1-RTT stripe metadata open:\nReadBatch([IndexStreams(head), StripeFooter(tail)]) -> 158.58 ms vs 212.99 ms S3!`,
            nodes: [
              { id: "cat", x: 355, y: 18, w: 230, label: "Plan::Concat (Stripes)", sub: "1-RTT StripeFooter + Index", state: "done" },
              { id: "s0", x: 185, y: 116, w: 245, label: "Plan::Zoned (Stripe 0)", sub: "OrcRowIndexZoneSource (10K)", state: "active" },
              { id: "s1", x: 510, y: 116, w: 245, label: "Plan::Zoned (Stripe 1)", sub: "OrcRowIndexZoneSource (10K)", state: "active" }
            ],
            edges: [["cat", "s0"], ["cat", "s1"]]
          },
          {
            phase: "Step 3 / 5 · 10,000-Row RowIndex Stride Pruning",
            gets: "0 Extra GETs",
            pruned: "10K-row groups pruned",
            saved: "IEEE-754 float safe",
            traits: "ZoneSource",
            narrative: "OrcRowIndexZoneSource exposes exact 10,000-row stride min/max/null statistics to core ChunkPlanner, pruning dead 10K-row groups inside each stripe before touching any Zstd/Snappy compression blocks.",
            trace: `ZoneBounds::Fixed { zone_len: 10_000, row_count: stripe_rows }\n// Strides 0, 1, 3 falsified -> only Stride 2 [20_000..30_000) survives!`,
            nodes: [
              { id: "z0", x: 350, y: 18, w: 240, label: "Plan::Zoned (Stripe 0)", sub: "4 × 10,000-row RowGroups", state: "done" },
              { id: "g0", x: 60, y: 116, w: 190, label: "0..10K (Pruned)", sub: "0 Stream I/O", state: "pruned" },
              { id: "g1", x: 270, y: 116, w: 190, label: "10K..20K (Pruned)", sub: "0 Stream I/O", state: "pruned" },
              { id: "g2", x: 480, y: 116, w: 195, label: "20K..30K (Live!)", sub: "Surviving stride", state: "active" },
              { id: "g3", x: 695, y: 116, w: 185, label: "30K..40K (Pruned)", sub: "0 Stream I/O", state: "pruned" }
            ],
            edges: [["z0", "g0"], ["z0", "g1"], ["z0", "g2"], ["z0", "g3"]]
          },
          {
            phase: "Step 4 / 5 · Misaligned Compression Block Cache",
            gets: "1 Stream Range GET",
            pruned: "Detached 256 KiB blocks",
            saved: "Zero double-decompression",
            traits: "LeafNode",
            narrative: "ORC compression blocks (e.g. 256 KiB) don't align with 10,000-row stride boundaries! OrcBlockCache detaches and caches boundary-straddling blocks under DetachPolicy so adjacent morsels hit in L2 without re-decompressing.",
            trace: `OrcBlockCache::get_or_decompress(block_offset, DetachPolicy)\n  -> 0 duplicate block decompression across straddling 10K strides!`,
            nodes: [
              { id: "st", x: 355, y: 20, w: 230, label: "Plan::Struct (ORC)", sub: "Projected PRESENT + DATA streams", state: "done" },
              { id: "b1", x: 205, y: 118, w: 240, label: "Plan::Leaf (Col A)", sub: "Detached 256 KiB block cache", state: "active" },
              { id: "b2", x: 495, y: 118, w: 240, label: "Plan::Leaf (Col B)", sub: "Direct Vortex Array decode", state: "active" }
            ],
            edges: [["st", "b1"], ["st", "b2"]]
          },
          {
            phase: "Step 5 / 5 · Mixed-Format Table Ready (S7)",
            gets: "2 GETs / Format",
            pruned: "335.9M rows/s 4-way",
            saved: "1 Unified RecordBatchStream",
            traits: "LeafNode · ZoneSource",
            narrative: "Because ORC lowers into the exact same Plan enum as Vortex, Parquet, and Iceberg, a single Plan::Concat([Vortex, Parquet, Iceberg, ORC]) scans all four formats simultaneously through ONE RecordBatchStream at 335.9M rows/s!",
            trace: `Plan::Concat([vortex_plan, parquet_plan, iceberg_plan, orc_plan])\n  -> 2.97 ms (335.9M rows/s) NVMe · 8 total GETs across all 4 formats on S3!`,
            nodes: [
              { id: "mix", x: 315, y: 62, w: 310, label: "Unified 4-Format Plan::Concat", sub: "Vortex + Parquet + Iceberg + ORC = 2.97 ms!", state: "done" }
            ],
            edges: []
          }
        ]
      }
    };

    function buildSplitterSteps(fmtKey) {
      const fmtTitle = SCENARIOS[fmtKey].name;
      return [
        {
          phase: "Splitter Step 1 / 4 · Coordinator Receives Root Plan",
          gets: "0 GETs",
          pruned: "—",
          saved: "Leaf I/O stays 0",
          traits: "LazyNode",
          narrative: `Spark / Trino / Ballista calls Scan::splitter(plan, 4) for ${fmtTitle}. Splitter starts at the top of the Plan hierarchy to discover splittable file and zone boundaries without touching any column data.`,
          trace: `let mut splitter = Scan::splitter(root_plan, /* target_splits = */ 4)\n  .with_blueprint(blueprint);`,
          nodes: [
            { id: "sp", x: 340, y: 42, w: 260, label: "Scan::splitter(plan, 4)", sub: fmtTitle, state: "active" }
          ],
          edges: []
        },
        {
          phase: "Splitter Step 2 / 4 · Upper-Tree Expansion & Pruning Only",
          gets: "Pioneer Metadata Only",
          pruned: "Dead files + RGs cut",
          saved: "0 Delete / Leaf GETs (R7)",
          traits: "LazyNode · ZoneSource",
          narrative: "Splitter expands ONLY manifest/footer LazyNodes and evaluates Blueprint against ZoneSources—pruning dead files and RowGroups immediately (and obeying R7: 0 Puffin DV GETs on pruned Iceberg files!). It stops above LeafNodes!",
          trace: `// MinimalHierarchy / Pruned splits:\n// Dead shards dropped before balancing; 0 data or delete GETs issued!`,
          nodes: [
            { id: "cat", x: 355, y: 18, w: 230, label: "Expanded Upper Tree", sub: "Stops above Plan::Struct/Leaf!", state: "done" },
            { id: "d0", x: 75, y: 116, w: 225, label: "Shard A (Pruned)", sub: "0 Split · 0 Worker I/O", state: "pruned" },
            { id: "l1", x: 355, y: 116, w: 230, label: "Shard B (58K live rows)", sub: "Skewed large file", state: "active" },
            { id: "l2", x: 635, y: 116, w: 230, label: "Shard C (22K live rows)", sub: "Smaller surviving file", state: "active" }
          ],
          edges: [["cat", "d0"], ["cat", "l1"], ["cat", "l2"]]
        },
        {
          phase: "Splitter Step 3 / 4 · Skew-Balanced Row-Range Cutting",
          gets: "0 Extra GETs",
          pruned: "5.8× file skew balanced",
          saved: "Granularity-aware cuts",
          traits: "ZoneSource",
          narrative: "Even when input files have 5.8× row-count skew, Splitter bisects surviving row ranges (respecting SeekGranularity::RowGroup vs Exact) into 4 balanced 20,000-row splits bit-identical to an unsplit local Scan!",
          trace: `// 80,000 total surviving rows -> 4 × 20,000-row balanced splits:\nSplit[0]: Shard B [0..20_000)\nSplit[1]: Shard B [20_000..40_000)\nSplit[2]: Shard B [40_000..58_000) + Shard C [0..2_000)\nSplit[3]: Shard C [2_000..22_000)`,
          nodes: [
            { id: "bal", x: 350, y: 18, w: 240, label: "Balanced 4-Way Partition", sub: "20,000 live rows each", state: "done" },
            { id: "s0", x: 40, y: 116, w: 195, label: "Split 0 (20K rows)", sub: "Shard B [0..20K)", state: "active" },
            { id: "s1", x: 260, y: 116, w: 195, label: "Split 1 (20K rows)", sub: "Shard B [20K..40K)", state: "active" },
            { id: "s2", x: 480, y: 116, w: 195, label: "Split 2 (20K rows)", sub: "B[40K..58K)+C[0..2K)", state: "active" },
            { id: "s3", x: 700, y: 116, w: 195, label: "Split 3 (20K rows)", sub: "Shard C [2K..22K)", state: "active" }
          ],
          edges: [["bal", "s0"], ["bal", "s1"], ["bal", "s2"], ["bal", "s3"]]
        },
        {
          phase: "Splitter Step 4 / 4 · Wire SplitDescriptors (0 Worker Footer GETs!)",
          gets: "0 Worker Footer GETs!",
          pruned: "Bit-identical output",
          saved: "Prefetched tail shipped",
          traits: "LeafNode",
          narrative: "Each Split serializes into a compact SplitDescriptor { source_id, row_range, prefetched_meta } carrying the sliced footer/zone metadata bytes. Remote workers deserialize and jump straight to coalesced column reads in 1 RTT!",
          trace: `SplitDescriptor::to_bytes() -> shipped to Workers 0..3\n// Remote Worker footer/metadata GETs == 0 (verified in splitter_e2e.rs!)`,
          nodes: [
            { id: "w0", x: 40, y: 64, w: 195, label: "Worker 0", sub: "0 Footer GETs · Direct Scan", state: "done" },
            { id: "w1", x: 260, y: 64, w: 195, label: "Worker 1", sub: "0 Footer GETs · Direct Scan", state: "done" },
            { id: "w2", x: 480, y: 64, w: 195, label: "Worker 2", sub: "0 Footer GETs · Direct Scan", state: "done" },
            { id: "w3", x: 700, y: 64, w: 195, label: "Worker 3", sub: "0 Footer GETs · Direct Scan", state: "done" }
          ],
          edges: []
        }
      ];
    }

    let fmt = "parquet";
    let mode = "scan"; // "scan" | "splitter"
    let stepIdx = 0;

    const svgEl = document.getElementById("ch2-plan-svg");
    const metricsEl = document.getElementById("ch2-plan-metrics");
    const narrativeEl = document.getElementById("ch2-step-narrative");
    const traceEl = document.getElementById("ch2-step-trace");
    const prevBtn = document.getElementById("ch2-prev-btn");
    const nextBtn = document.getElementById("ch2-next-btn");
    const resetBtn = document.getElementById("ch2-reset-btn");

    function currentSteps() {
      return mode === "scan" ? SCENARIOS[fmt].scanSteps : buildSplitterSteps(fmt);
    }

    function renderLab() {
      const steps = currentSteps();
      if (stepIdx >= steps.length) stepIdx = steps.length - 1;
      if (stepIdx < 0) stepIdx = 0;
      const st = steps[stepIdx];

      prevBtn.disabled = stepIdx === 0;
      nextBtn.disabled = stepIdx === steps.length - 1;

      const nodeMap = {};
      st.nodes.forEach((n) => { nodeMap[n.id] = n; });

      const maxY = st.nodes.reduce((acc, n) => Math.max(acc, n.y), 60);
      const H = Math.max(185, maxY + 74);

      const edgesSvg = st.edges.map(([fromId, toId]) => {
        const a = nodeMap[fromId];
        const b = nodeMap[toId];
        if (!a || !b) return "";
        const x1 = a.x + a.w / 2;
        const y1 = a.y + 50;
        const x2 = b.x + b.w / 2;
        const y2 = b.y;
        const midY = (y1 + y2) / 2;
        const pruned = b.state === "pruned";
        const stroke = pruned ? "var(--border-strong)" : "var(--accent)";
        const dash = pruned ? `stroke-dasharray="4 4"` : "";
        return `<path d="M ${x1} ${y1} C ${x1} ${midY}, ${x2} ${midY}, ${x2} ${y2}" fill="none" stroke="${stroke}" stroke-width="1.8" ${dash} />`;
      }).join("");

      const nodesSvg = st.nodes.map((n) => {
        let fill = "var(--bg-elevated)";
        let stroke = "var(--border-strong)";
        let titleColor = "var(--ink)";
        let dash = "";
        if (n.state === "active") {
          fill = "var(--accent-soft)";
          stroke = "var(--accent)";
          titleColor = "var(--accent)";
        } else if (n.state === "done") {
          fill = "var(--teal-soft)";
          stroke = "var(--teal)";
          titleColor = "var(--teal)";
        } else if (n.state === "pruned") {
          fill = "var(--bg-subtle)";
          stroke = "var(--border-strong)";
          titleColor = "var(--ink-faint)";
          dash = `stroke-dasharray="5 3"`;
        }
        return `
          <g>
            <rect x="${n.x}" y="${n.y}" width="${n.w}" height="50" rx="9" fill="${fill}" stroke="${stroke}" stroke-width="1.9" ${dash} />
            <text x="${n.x + n.w / 2}" y="${n.y + 21}" text-anchor="middle" font-size="11.5" fill="${titleColor}" font-family="var(--font-mono)">
              <tspan font-weight="700">${esc(n.label)}</tspan>
            </text>
            <text x="${n.x + n.w / 2}" y="${n.y + 38}" text-anchor="middle" font-size="10.2" fill="var(--ink-muted)" font-family="var(--font-sans)">
              ${esc(n.sub)}
            </text>
          </g>
        `;
      }).join("");

      svgEl.innerHTML = `
        <svg viewBox="0 0 940 ${H}" role="img" aria-label="Plan tree runtime expansion diagram">
          ${edgesSvg}
          ${nodesSvg}
        </svg>
      `;

      metricsEl.innerHTML = `
        <div class="metric-box">
          <span class="k">Expansion Phase</span>
          <span class="v">${esc(st.phase.split("·")[0].trim())}</span>
          <span class="sub">${esc(st.phase.split("·")[1] ? st.phase.split("·")[1].trim() : "")}</span>
        </div>
        <div class="metric-box">
          <span class="k">I/O Issued</span>
          <span class="v" style="color: var(--accent);">${esc(st.gets)}</span>
          <span class="sub">Via sans-IO IoScheduler</span>
        </div>
        <div class="metric-box">
          <span class="k">Pruning / Balance</span>
          <span class="v" style="color: var(--teal);">${esc(st.pruned)}</span>
          <span class="sub">${esc(st.saved)}</span>
        </div>
        <div class="metric-box">
          <span class="k">Active Traits</span>
          <span class="v">${esc(st.traits)}</span>
          <span class="sub">Plain dyn-compatible Rust traits</span>
        </div>
      `;

      narrativeEl.innerHTML = `
        <h4>
          <span>${esc(st.phase)}</span>
          <span class="lab-tag">${esc(SCENARIOS[fmt].name)}</span>
        </h4>
        <p style="margin: 0;">${esc(st.narrative)}</p>
      `;
      traceEl.textContent = st.trace;
    }

    document.querySelectorAll("#ch2-format-tabs [data-fmt]").forEach((btn) => {
      btn.addEventListener("click", () => {
        fmt = btn.getAttribute("data-fmt");
        stepIdx = 0;
        document.querySelectorAll("#ch2-format-tabs [data-fmt]").forEach((b) => {
          b.classList.toggle("active", b.getAttribute("data-fmt") === fmt);
        });
        renderLab();
      });
    });

    document.querySelectorAll("#ch2-mode-toggle [data-mode]").forEach((btn) => {
      btn.addEventListener("click", () => {
        mode = btn.getAttribute("data-mode");
        stepIdx = 0;
        document.querySelectorAll("#ch2-mode-toggle [data-mode]").forEach((b) => {
          b.classList.toggle("primary", b.getAttribute("data-mode") === mode);
        });
        renderLab();
      });
    });

    prevBtn.addEventListener("click", () => {
      if (stepIdx > 0) {
        stepIdx -= 1;
        renderLab();
      }
    });
    nextBtn.addEventListener("click", () => {
      const steps = currentSteps();
      if (stepIdx < steps.length - 1) {
        stepIdx += 1;
        renderLab();
      }
    });
    resetBtn.addEventListener("click", () => {
      stepIdx = 0;
      renderLab();
    });

    renderLab();
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", () => {
      initCh1MxnLab();
      initCh1PatternsLab();
      initCh2PlanLab();
    });
  } else {
    initCh1MxnLab();
    initCh1PatternsLab();
    initCh2PlanLab();
  }
})();
