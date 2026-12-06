// Headless checks for the explainer (no browser): node docs/explainer/tools/smoke.js [page.html ...]
// Loads data.js, glossary.js, glossary/*.js, shell.js and fig.js in a vm without a DOM, then checks
// each page's data-num keys and fallbacks, data-label ids, .term slugs, in-code crate labels,
// thread-table drift, Q6 derived values against Fig.q6Zones, and the coalesce port.
"use strict";
const fs = require("fs"), path = require("path"), vm = require("vm");
const dir = path.resolve(__dirname, "..");
const warnings = [];
const ctx = { console: { log: console.log, error: console.error, warn: (...a) => warnings.push(a.join(" ")) } };
ctx.window = ctx; vm.createContext(ctx);
const load = (f) => vm.runInContext(fs.readFileSync(path.join(dir, f), "utf8"), ctx, { filename: f });
load("data.js"); load("glossary.js");
for (const f of fs.readdirSync(path.join(dir, "glossary")).sort()) load("glossary/" + f);
load("shell.js"); load("fig.js");
const D = ctx.SCANDAL_EXPLAINER_DATA, G = ctx.SCANDAL_GLOSSARY, S = ctx.SCANDAL_SHELL, Fig = ctx.Fig;
let fails = 0;
const fail = (m) => { fails++; console.log("FAIL " + m); };
const ok = (m) => console.log("ok   " + m);

// 1. Q6 derived values match the figure helper.
const z = Fig.q6Zones({ granularity: "zone" }).counts, rg = Fig.q6Zones({ granularity: "rg" }).counts;
const want = { "q6.zones.total": z.total, "q6.zones.kept": z.kept, "q6.zones.skipped": z.skip, "q6.zones.contained": z.contained, "q6.zones.fringe": z.fringe, "q6.rows_kept": z.rowsKept, "q6.rg.total": rg.total, "q6.rg.kept": rg.kept };
for (const [k, v] of Object.entries(want)) (D.canon[k].v === v ? ok : fail)(`${k} = ${D.canon[k].v} (Fig.q6Zones ${v})`);

// 2. Thread stage texts contain their canon value.
for (const st of D.thread.q6.stages) for (const n of st.numbers) if (n.key) {
  const e = D.canon[n.key];
  if (!e) fail(`thread stage ${st.n}: missing key ${n.key}`);
  else if (!S.normalizeNum(n.text).includes(S.normalizeNum(e.text))) fail(`thread stage ${st.n}: "${n.text}" lacks ${e.text}`);
}
ok("thread stage numbers checked");

// 3. Canon entries are complete.
for (const [k, e] of Object.entries(D.canon)) {
  if (!e.src) fail(`canon ${k} has no src`);
  if (/Wave \d|\bR\d+\b|Milestone/.test(e.text)) fail(`canon ${k} text has internal jargon`);
}
ok(Object.keys(D.canon).length + " canon entries have src");

// 4. Coalesce port: object-store preset merges near ranges, splits far ones, skips oversized.
const MiB = 1 << 20;
const r = Fig.coalesce([{ start: 0, end: MiB }, { start: 1.5 * MiB, end: 2 * MiB }, { start: 10 * MiB, end: 11 * MiB }, { start: 2.2 * MiB, end: 30 * MiB }], Fig.coalesce.presets.object_store);
(r.length === 3 && r[0].members.join() === "0,1" && r[1].members.join() === "2" && r[2].members.join() === "3" ? ok : fail)("coalesce object_store: " + JSON.stringify(r.map((x) => x.members)));

// 5. Pages.
const pages = process.argv.slice(2).length ? process.argv.slice(2) : ["index.html", "why.html", "plan.html", "execution.html", "io.html", "patterns.html", "evidence.html", "matrix.html"];
const labels = D.crateMap.map((c) => c.label);
for (const p of pages) {
  const file = fs.existsSync(path.resolve(p)) ? path.resolve(p) : path.resolve(dir, p);
  const html = fs.readFileSync(file, "utf8");
  const strip = (s) => s.replace(/<[^>]+>/g, "").replace(/&amp;/g, "&").trim();
  let n = 0;
  for (const m of html.matchAll(/<([a-z]+)[^>]*data-num="([^"]+)"[^>]*>([\s\S]*?)<\/\1>/g)) {
    n++;
    const e = D.canon[m[2]], fb = strip(m[3]);
    if (!e) fail(`${p}: data-num "${m[2]}" missing`);
    else if (e.v === null) fail(`${p}: data-num "${m[2]}" has no value`);
    else if (fb && S.normalizeNum(fb) !== S.normalizeNum(e.text)) fail(`${p}: data-num "${m[2]}" fallback "${fb}" != "${e.text}"`);
  }
  for (const m of html.matchAll(/data-label="([^"]+)"/g)) if (!D.labels[m[1]]) fail(`${p}: data-label "${m[1]}" unknown`);
  for (const m of html.matchAll(/data-term="([^"]+)"/g)) if (!G[m[1]]) fail(`${p}: data-term "${m[1]}" unknown`);
  for (const m of html.matchAll(/<aside class="in-code">([\s\S]*?)<\/aside>/g)) {
    const crate = (m[1].match(/class="crate">([^<]*)</) || [])[1], pth = (m[1].match(/class="path">([^<]*)</) || [])[1];
    if (!crate) fail(`${p}: in-code without .crate (${pth})`);
    else if (!labels.includes(crate)) fail(`${p}: .crate "${crate}" not in crateMap`);
    else if (pth && S.crateFor(pth) && S.crateFor(pth).label !== crate) fail(`${p}: ${pth} should be "${S.crateFor(pth).label}", got "${crate}"`);
  }
  for (const m of html.matchAll(/<figure[^>]*id="([^"]+)"[^>]*>/g)) {
    const fig = html.slice(m.index, html.indexOf("</figure>", m.index));
    if (/data-illustrative/.test(m[0]) && !/Schematic; not a measurement\.\s*<\/figcaption>/.test(fig)) fail(`${p}: #${m[1]} is illustrative but caption does not end "Schematic; not a measurement."`);
  }
  ok(`${p}: ${n} data-num checked`);
}
const gl = Object.keys(G).filter((s) => !G[s].def).length;
console.log(`info ${Object.keys(G).length} glossary slugs, ${gl} without a definition yet`);
if (warnings.length) { console.log("warnings:"); warnings.forEach((w) => console.log("  " + w)); }
console.log(fails ? `${fails} failure(s)` : "all checks passed");
process.exit(fails ? 1 : 0);
