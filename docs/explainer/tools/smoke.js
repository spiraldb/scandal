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

// 1. Check the values used by the pruning, I/O and materialization figures.
const q6 = D.thread.q6;
const z = Fig.q6Zones({ granularity: "zone" }).counts, rg = Fig.q6Zones({ granularity: "rg" }).counts;
const date = (q6.shipHi - q6.shipLo) / q6.daySpan;
const discount = q6.discRates.filter(d => d >= q6.discLo && d <= q6.discHi).length / q6.discRates.length;
const quantity = (q6.qtyLt - 1) / q6.qtyMax;
const thousands = n => Math.round(n / 1000) * 1000;
const percent = n => Math.round(n * 1000) / 10;
const want = {
  "q6.zone_rows": q6.zoneRows, "q6.rg_rows": q6.rgRows, "q6.rows": q6.orderGroups * q6.linesPerGroup,
  "q6.zones.total": z.total, "q6.zones.kept": z.kept, "q6.zones.skipped": z.skip,
  "q6.zones.contained": z.contained, "q6.zones.fringe": z.fringe, "q6.rows_kept": z.rowsKept,
  "q6.rg.total": rg.total, "q6.rg.kept": rg.kept, "q6.pq.rule_reads": rg.kept,
  "q6.date_pct": percent(date), "q6.disc_pct": percent(discount), "q6.qty_pct": percent(quantity),
  "q6.rows_date": thousands(q6.rows * date), "q6.rows_out": thousands(q6.rows * date * discount * quantity),
  "q6.rows_out_pct": percent(date * discount * quantity)
};
for (const [k, v] of Object.entries(want)) {
  const entry = D.canon[k];
  if (!entry || entry.v !== v) fail(`${k} expected ${v}, got ${entry && entry.v}`);
}
if (q6.rows !== want["q6.rows"]) fail("Q6 row count disagrees with the order groups");
ok("Q6 layout and selectivity checked");

// 2. Thread stage texts contain their canon value.
for (const st of D.thread.q6.stages) for (const n of st.numbers) if (n.key) {
  const e = D.canon[n.key];
  if (!e) fail(`thread stage ${st.n}: missing key ${n.key}`);
  else if (!S.normalizeNum(n.text).includes(S.normalizeNum(e.text))) fail(`thread stage ${st.n}: "${n.text}" lacks ${e.text}`);
}
ok("thread stage numbers checked");

// 3. The static contents must agree with the menu even without JavaScript.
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
        !html.includes('<title>' + chapter.title + ' · The Scandal Explainer</title>'))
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
  const siteFiles = fs.readdirSync(path.dirname(dir)).filter(f => f.endsWith(".html")).map(f => "../" + f);
  for (const f of htmlFiles.concat(siteFiles)) ids[f] = new Set([...fs.readFileSync(path.join(dir, f), "utf8").matchAll(/\bid="([^"]+)"/g)].map((m) => m[1]));
  const refs = [];
  const scan = (file, text) => { for (const m of text.matchAll(/((?:\.\.\/)?[a-z0-9-]+\.html)#([A-Za-z0-9_-]+)/g)) refs.push([file, m[1], m[2]]); };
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
