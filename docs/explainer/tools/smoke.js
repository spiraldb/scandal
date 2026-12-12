// Headless checks for the explainer (no browser): node docs/explainer/tools/smoke.js [page.html ...]
// Loads data.js, glossary.js, glossary/*.js, shell.js and fig.js in a vm without a DOM, then checks
// each page's data-num keys and fallbacks, data-label ids, .term slugs, in-code crate labels,
// thread-table drift and Q6 derived values against Fig.q6Zones.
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

// 3b. Every src is "file[:line] :: exact substring" and the substring exists in the current file.
//     Several sources are joined with "; ". Files outside the repo (~/...) only warn when absent.
const root = path.resolve(dir, "..", "..");
const fileCache = {};
const readSrc = (f) => {
  const ext = f.startsWith("~/");
  const p = ext ? path.join(process.env.HOME || "", f.slice(2)) : path.join(root, f);
  if (!(p in fileCache)) { try { fileCache[p] = fs.statSync(p).isFile() ? fs.readFileSync(p, "utf8") : null; } catch (e) { fileCache[p] = null; } }
  return { text: fileCache[p], ext };
};
let srcBad = 0;
for (const [k, e] of Object.entries(D.canon)) {
  for (const part of e.src.split(/;\s+(?=[\w\/.~\-]+(?::[\d~\-]+)? ::)/)) {
    const m = part.match(/^(.+?) :: ([\s\S]+)$/);
    if (!m) { fail(`canon ${k}: src "${part.slice(0, 60)}" is not "file :: substring"`); srcBad++; continue; }
    const f = m[1].trim().replace(/:[~\d\-]+$/, ""), r = readSrc(f);
    if (r.text === null) { if (r.ext) warnings.push(`canon ${k}: external source ${f} not found`); else { fail(`canon ${k}: src file ${f} not found`); srcBad++; } }
    else if (!r.text.includes(m[2])) { fail(`canon ${k}: "${m[2].slice(0, 60)}" not found in ${f}`); srcBad++; }
  }
}
if (!srcBad) ok("every canon src substring exists in its file");

// 3c. Units and Q6 consistency: GETs are GETs now, and the Q6 values agree with each other.
for (const [k, e] of Object.entries(D.canon)) if (/range request/i.test(e.unit)) fail(`canon ${k} still counts "range requests"`);
const q = (k) => D.canon[k].v;
const near = (a, b, tol) => Math.abs(a - b) <= tol;
(near(q("q6.s3.df_parquet.ms") / q("q6.s3.scandal_pq.ms"), q("q6.s3.speedup_pq"), 0.01) ? ok : fail)("q6.s3.speedup_pq = df_parquet.ms / scandal_pq.ms");
(near(q("q6.s3.df_parquet.ms") / q("q6.s3.scandal_vx.ms"), q("q6.s3.speedup_vx"), 0.01) ? ok : fail)("q6.s3.speedup_vx = df_parquet.ms / scandal_vx.ms");
(near(q("q6.s3.scandal_pq.ms") / q("q6.s3.scandal_vx.ms"), q("q6.s3.vx_vs_pq_ratio"), 0.01) ? ok : fail)("q6.s3.vx_vs_pq_ratio = scandal_pq.ms / scandal_vx.ms");
(near(q("q6.nvme.scandal_pq.ms") / q("q6.nvme.scandal_vx.ms"), q("q6.nvme.vx_vs_pq_ratio"), 0.01) ? ok : fail)("q6.nvme.vx_vs_pq_ratio = pq.ms / vx.ms");
const q6row = D.tpch.perQuery[5];
(q6row.s3.df_parquet_ms === q("q6.s3.df_parquet.ms") && q6row.s3.pq_gets === q("q6.s3.scandal_pq.gets") && q6row.s3.vx_gets === q("q6.s3.scandal_vx.gets") && q6row.s3.df_parquet_gets === q("q6.s3.df_parquet.gets") ? ok : fail)("tpch.perQuery Q6 row agrees with the q6.s3 canon keys");

// 4. Match each stored record to the two SF=1 tables, including the GET count.
const report = (readSrc("docs/BENCHMARKS.md").text || "").split("\n");
const records = D.tpch.perQuery;
if (records.length !== 22 || records.some((r, i) => r.q !== i + 1)) fail("Expected 22 distinct TPC-H queries");
for (const { q, nvme, s3 } of records) {
  const [local, remote] = report.filter(line => line.startsWith("| **Q" + q + "** |"));
  if (!remote || !local) { fail("Missing SF=1 rows for Q" + q); continue; }
  const times = row => Array.from(row.matchAll(/`([\d.,]+) ms`/g), m => Number(m[1].replace(/,/g, "")));
  const gets = Array.from(remote.matchAll(/`([\d,]+)` GETs?/g), m => Number(m[1].replace(/,/g, "")));
  for (const [i, key] of ["df_parquet", "pq", "vx"].entries()) {
    if (times(local)[i] !== nvme[key + "_ms"] || times(remote)[i] !== s3[key + "_ms"] || gets[i] !== s3[key + "_gets"])
      fail("Q" + q + " " + key + " differs from BENCHMARKS.md");
  }
}

// 5. The static contents must agree with the menu even without JavaScript.
const contents = fs.readFileSync(path.join(dir, "index.html"), "utf8");
const entries = [...contents.matchAll(/<li><a href="([^"]+)"><span class="ch-num">([^<]+)<\/span><span class="ch-title">([^<]+)</g)];
if (entries.length !== S.CHAPTERS.length - 1) fail("Unexpected number of contents entries");
S.CHAPTERS.slice(1).forEach((c, i) => {
  const m = entries[i];
  if ((c.n && c.n !== i + 1) || !m || m[1] !== c.href || m[2] !== (c.n ? String(i + 1).padStart(2, "0") : "—") || m[3] !== c.title)
    fail("Contents and navigation disagree at " + c.href);
  const heading = '<h3 id="part-' + (c.part + 1) + '">' + c.label + '</h3>';
  if (m && !contents.startsWith(heading, contents.lastIndexOf("<h3 ", m.index)))
    fail("Unexpected part for " + c.href);
});
const pages = process.argv.length > 2 ? process.argv.slice(2) : S.CHAPTERS.map(c => c.href).concat("_template.html");
const labels = D.crateMap.map((c) => c.label);
for (const p of pages) {
  const file = fs.existsSync(path.resolve(p)) ? path.resolve(p) : path.resolve(dir, p);
  const html = fs.readFileSync(file, "utf8");
  const chapter = S.CHAPTERS.find(c => c.href === path.basename(file));
  if (chapter) {
    if (!html.includes('data-chapter="' + chapter.id + '"') ||
        !html.includes('<h1>' + chapter.title + '</h1>') ||
        !html.includes('<title>' + chapter.title + ' · The ScanDAL Explainer</title>'))
      fail(p + ": page title or chapter ID disagrees with menu");
    const figs = [...html.matchAll(/<figure [^>]*id="([^"]+)"[^>]*data-fig="([^"]+)"/g)];
    if (figs.length) {
      const script = "figs/" + chapter.id + ".js";
      const js = fs.readFileSync(path.join(dir, script), "utf8");
      if (!html.includes('src="' + script + '"')) fail(p + ": missing " + script);
      figs.forEach(([, id, number], i) => {
        if (!js.includes('Fig.mount("' + id + '"')) fail(script + ": missing figure " + id);
        if (number !== chapter.n + "." + (i + 1) || !html.includes('class="fig-num">Figure ' + number + '</span>'))
          fail(p + ": unexpected figure number for " + id);
      });
    }
  }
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
    if (/Schematic; not a measurement/.test(fig)) fail(`${p}: #${m[1]} caption repeats "Schematic; not a measurement."; data-illustrative adds a badge`);
  }
  ok(`${p}: ${n} data-num checked`);
}
// Anchors: every "page.html#id" link in the pages, figure scripts and glossary must resolve.
{
  const htmlFiles = fs.readdirSync(dir).filter((f) => f.endsWith(".html"));
  const ids = {};
  for (const f of htmlFiles) ids[f] = new Set([...fs.readFileSync(path.join(dir, f), "utf8").matchAll(/\bid="([^"]+)"/g)].map((m) => m[1]));
  const refs = [];
  const scan = (file, text) => { for (const m of text.matchAll(/([a-z]+\.html)#([A-Za-z0-9_-]+)/g)) refs.push([file, m[1], m[2]]); };
  for (const f of htmlFiles) scan(f, fs.readFileSync(path.join(dir, f), "utf8"));
  for (const sub of ["figs", "glossary"]) for (const f of fs.readdirSync(path.join(dir, sub))) scan(sub + "/" + f, fs.readFileSync(path.join(dir, sub, f), "utf8"));
  let bad = 0;
  for (const [from, page, id] of refs) {
    if (page === "glossary.html" && id.startsWith("g-")) continue; // generated by glossary.js
    if (!ids[page]) { fail(`${from}: link to missing page ${page}#${id}`); bad++; }
    else if (!ids[page].has(id)) { fail(`${from}: link to missing anchor ${page}#${id}`); bad++; }
  }
  if (!bad) ok(`${refs.length} cross-page anchors resolve`);
}

const gl = Object.keys(G).filter((s) => !G[s].def).length;
if (gl) fail(gl + " glossary terms without a definition");
else ok(Object.keys(G).length + " glossary terms defined");
if (warnings.length) { console.log("warnings:"); warnings.forEach((w) => console.log("  " + w)); }
console.log(fails ? `${fails} failure(s)` : "all checks passed");
process.exit(fails ? 1 : 0);
