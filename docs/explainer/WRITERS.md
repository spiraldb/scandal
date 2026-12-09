# Writing a chapter

The shared infrastructure for "The ScanDAL Explainer". Copy `_template.html`, keep its head, script
list and footer exactly, and put all figure code in `figs/<chapter>.js`. `index.html` is the
working reference.

## Owner decisions that override the spec

- **Light only.** There is no dark mode, no appearance switch, no `sp:appearance` event, no
  `localStorage` key and no head bootstrap script. Figures redraw on resize only.
- **Full ordered chart series.** When a figure shows several categories (formats, engines, phases,
  runs), assign `.is-series-1` … `.is-series-6` in a fixed order. Series 1 is blue: it is the claim
  (`.is-claim` is the same colour). Greys carry context, track and pruned or skipped state. Benchmark
  engines have fixed slots in `data.js` `labels[id].series`, so take them from
  `Fig.seriesClass(id)` and never choose them by hand. The palette validator flags series 2 and 3
  (brown and green) as close for deuteranopes, and series 5 as low-chroma. Every multi-series
  figure therefore needs a legend (`Fig.legend`), and direct labels when there are four series or
  fewer. Red (`.is-error`) marks a failed or wasted request only.

## Files

| File | Owner | Notes |
|---|---|---|
| `styles.css`, `shell.js`, `fig.js`, `data.js`, `glossary.js`, `index.html`, `glossary.html` | WP0 | Frozen for chapter writers. Send requests for new classes, helpers or numbers. |
| `<chapter>.html`, `figs/<chapter>.js`, `glossary/<chapter>.js` | that chapter | `figs/<chapter>.js` must exist, or the page logs a load error. |
| `tools/smoke.js` | WP0 | Headless checks; see Acceptance. |

`body[data-chapter]` must be one of `index why vortex interface plan execution io patterns evidence glossary`.
The chapter title and promise for the top bar, select, index list and prev/next all come from
`SCANDAL_SHELL.CHAPTERS` in `shell.js`. Your `<h1>` and `<title>` must match it.
`<title>` is `"<h1> · The ScanDAL Explainer"`.

The old `evidence.html`, `execution.html` and `io.html` sit where WP3 and WP4 write. Port the labs from
the old labs from git history (`git show a814d0b:docs/explainer/plans.js`, etc.) first, then overwrite the HTML.
Leave the old `.js` files in place.

## Class vocabulary

Do not invent new classes. Chapter `<style>` blocks may only scope existing classes under `#fig-<slug>`.

- **Page:** `page`, `chapter-head`, `eyebrow` (add `live` for a blue marker), `lede`, `chapter-reqs`, `toc`, `prose`, `skip-link`.
- **Figure:** `fig`, `fig-controls`, `fig-stage`, `fig-readout`, `fig-legend` (made by `Fig.legend`), `fig-num`, `seg`, `range`, `btn`, `btn primary` (at most one per view), `btn ghost`.
- **Blocks:**
  - `thread`, `thread side`, `thread-body` and `thread-table`. The table is rendered from `data.js`, and `data-stage` on the aside marks the current row.
  - `internals`: put `data-for` (any of `datafusion duckdb vortex rust`) and the `id` on the section, with no id on its `h3`.
  - `in-code`: the header holds `.crate`, `.path`, `.sym` and `.loc`.
  - `note`, `note prior`, and `limits` (with `h2#limits`).
- **Inline:**
  - `term`: `<a class="term" data-term="slug" href="glossary.html#g-slug">`, on first use per page only.
  - `num`: `<span class="num" data-num="key">fallback</span>`.
  - `<span data-label="df-parquet" data-form="short">`.
  - `tag-m`, `tag-d`, `tag-i`.
- **Tables:**
  - `tbl`. Add `n` on numeric cells.
  - `tbl stack`: below 600px it stacks, and each `td` needs a `data-th` label.
  - Wrap a table in `div.tbl-scroll`. Add `tbl-wide` to let it reach 1040px.
- **SVG figure classes:**
  - **State:** `is-claim`, `is-keep`, `is-skip`, `is-track`, `is-muted`, `is-pair`, `is-error`, and `is-series-1` … `is-series-6`. These set `fill`.
  - **Strokes:** add `line` or `stroke`, as in `class="line is-series-2"`.
  - **HTML swatches:** add `bg`, as in `class="bg is-series-3"`.
  - **Other:** `dashed` sets the stroke dash. `axis`, `grid` and `rule` style axes and gridlines. `mono`, `ink` and `strong` style text.
  - **Selection:** an element with `[data-sel]` takes part in the selection model.

## Editorial policy (owner decision, 2026-12)

The reader knows OLAP: Parquet, DuckDB, DataFusion, zone maps, pushdown, object-store latency. They do not know this codebase and do not want to. Every paragraph must move them from the top of the page to the bottom.

- **No code citations.** Do not use `aside.in-code`, Rust type names, crate names or file paths in chapter prose or figures. The code is for contributors; `DESIGN.md` serves them.
- **No `section.internals`.** "If you know DataFusion/DuckDB/Vortex/Rust" asides are secondary context. If one sentence of it is essential to the story, put that sentence in the prose.
- **No other engines' source.** Compare with DataFusion or DuckDB by behaviour ("prunes row groups, but filters every row it reads"), never by their type or function names.
- **No visible M/D/I tags** in prose. Provenance lives in the `data-num` hover.
- **The Q6 thread** is at most one aside per chapter, a few sentences.
- **No per-chapter `#limits`.** What is not built or was simulated lives in one list, `evidence.html#limits`; what runs where lives in the appendix (`matrix.html`).
- **Benchmark-run footnotes** (which run, which commit, which sweep) belong in `evidence.html#method`, nowhere else.

## Prose rules the shell enforces

- **Numbers.** Every number goes through `data-num`. The fallback text must equal the key's `text`, ignoring spaces, commas and a trailing `x`/`×`. A missing key, a null value or a mismatch logs `console.warn`. Hovering a number shows its scale, storage, baseline and machine. If you need a number that is not in `data.js`, write `<span class="num" data-num="proposed.key">literal</span>` and list it in your hand-back.
- **Raw benchmark ids** (`scandal-df-vx`, `scandal-df-pq`, `vortex-datafusion` as a baseline, `df-parquet`) appear only as `data-label` or `Fig.label()` arguments. Short labels need the long form in the caption or legend.
- **Code citations.** Every `aside.in-code` needs a `.crate` whose text is a `crateMap` label: `vortex-scan`, `vortex-io`, `vortex-scan (host)`, `vortex-layout`, `vortex-parquet (proposed)`, `experimental`, `vortex-datafusion`, `vortex-duckdb` or `upstream gap`. The shell checks the label against the path prefix. For example, `crates/scandal/src/io/` must be `vortex-io` and `crates/scandal/src/host/` must be `vortex-scan (host)`. The inline form is `vortex-scan · crates/scandal/src/scan/worker.rs:331`.
- **Headings.** h2/h3 need hand-set ids. The shell turns them into self-links and builds the TOC from them. Do not use h4 in prose.
- **Q6 thread.** Use `<aside class="thread" data-stage="N">` with an empty `div.thread-table`. Stage texts and M/D/I tags live in `data.js` `thread.q6.stages`.

## Glossary

`glossary.js` seeds every frozen slug as `{term, chapter, group, def: "", where, code}`. Fill your slugs
in `glossary/<chapter>.js` only:

```js
SCANDAL_GLOSSARY.define("plan", {
  falsify: { def: "A statistic proves that no row in a zone can match a conjunct, so the zone is skipped.",
             where: "plan.html#falsify", code: "FalsifyExpr" }
});
```

- **`def`** is at most 40 words of plain text. Longer definitions log a warning.
- **`where`** is the section that defines the term.
- **`code`** is the Rust name. It feeds "Types in the code" on the glossary page.
- **Ownership.** Defining a slug owned by another chapter, or an unknown slug, logs a warning. New slugs go through WP0.
- **Slugs added by owner direction:**
  - `operator-pushdown` belongs to why.
  - `top-k` and `aggregate-pushdown` belong to plan. `aggregate-pushdown` should mention the ladder.
  - `anti-join` belongs to patterns.

## `data.js`

Global: `window.SCANDAL_EXPLAINER_DATA`. Figures receive it as `ctx.data`.

- **`canon[key]`** is `{v, text, unit, scale, storage, baseline, machine, src, tag, note?, run?}`. `v` is a number, `[lo, hi]` or `null`, where `null` means no source records it, so do not print it. `tag` is `M` (measured), `D` (derived, with the arithmetic in `note`) or `I` (illustrative).
- **`thread.q6`** holds the SQL, the setup, `endpointNote`, the generator constants (`rows`, `zoneRows`, `rgRows`, `morselRows`, `dayMin`, `daySpan`, `shipLo`, `shipHi`, `shipOffMin`, `shipOffMax`, `discRates`, …) and `stages[]`.
- **`labels[id]`** is `{long, short, series}`. **`crateMap[]`** is `{label, today, upstream, status, paths}`.
- **`formats[]` / `hosts[]`** are `{id, name, status: live|model|synthetic|not-built, series, note}`.
- **`tpch.perQuery[]`** has 22 rows `{q, s3: {...}, nvme: {...}, run, src}`.
  - Fields are `null` where no doc records them.
  - `unattributed` holds a scan-engine value whose format the source does not name.
  - Values come from three runs (12-query, 17-query and the final sweep), and `run` says which. Say so wherever two runs meet in one figure.
- **`suites`** holds the cleaned standalone-reader, ClickBench 10M and driver cases from the old data.js.

Facts every writer needs:
- **The Q6 endpoint** (1 GET, 111.68 ms, 11.77×) is recorded for the **Parquet file**. Teach the mechanism on the Vortex file and say "measured on the Parquet file through the same core".
- **The Q6 df-parquet wall time** (1,314 ms) is derived (D), not measured.
- **The 405 GETs** are not decomposed anywhere in the repo.
- **Q6 zone counts:** 140 kept, 593 skipped, 82 satisfied, 58 fringe of 733; Parquet keeps 11 of 49 row groups.
  - These are D values. They match an exact per-row replay of the generator's hash, so they are exact for the bench file.
  - They are not counted by the engine.
- **Q21 on NVMe.** At b73d573 Q21 is among the eight NVMe queries where ScanDAL on Parquet is slower than DataFusion Parquet (docs/BENCHMARKS.md); do not cite the older 50.6 → 18.46 ms statistics fix as a current win.
- **`tpch.s3.geomean.*`.** README's 5.65× / 3.46× are "best-format" geomeans, stored as `best_vs_df_parquet` and `best_vs_vortex_df`. Vortex-only is `tpch.s3.geomean.vx_vs_vortex_df` = 2.99×.

## Fig API (`fig.js`, global `Fig`)

Each chapter script is one IIFE that calls `Fig.mount`. Colours come only from classes or `Fig.tokens()`.

```js
// Fig.mount(id, init): sets the stage height from data-h / data-h-sm (below 720px), calls
// init(ctx) once, then calls the returned draw() now and on every stage width change.
// ctx = {root, stage, readout, controls, tokens, data, width(), height()}
Fig.mount("fig-zone-strip", function (ctx) {
  var gran = Fig.seg(ctx.controls, function () { draw(); });
  function draw() { /* rebuild the SVG from state */ }
  return draw;
});

Fig.tokens()          // {ink, inkBody, inkMuted, inkFaint, line, edge, accent, accentSoft, chartMuted, chartTrack,
                      //  chartPair, surface, shade, raised, error, ramp*, series: [c1..c6], fontMono, fontSans,
                      //  fontDisplay, dotInk, dotPulled, dotCore, reducedMotion}. Canvas only; SVG uses classes.
var el = Fig.svg(ctx.stage);                      // clears stage; el.svg, el.w, el.h (stage pixel size)
el("rect", {x: 0, y: 0, width: 10, height: 10, "class": "is-claim"});
Fig.el("text", {x: 4, y: 12, "class": "mono", text: "733"}, el.svg);
Fig.select(ctx.root, node | null);                 // data-active + data-has-active; peers dim to 0.35
Fig.selectable(ctx.root, ".lane", {onSelect: function (node) { /* update readout */ }});
                                                   // pointer, focus, touch and Escape -> Fig.select
var seg = Fig.seg(ctx.controls, function (value, button) {});   // seg.value(), seg.set(v, silent)
var st = Fig.stepper(ctx.root, {steps: 5, initial: "last", onStep: function (i) {}});
                                                   // Play/Step/Reset ([data-step] buttons, created if absent)
Fig.readout(ctx.readout, [{label: "Zones read", value: 140, claim: true}, {label: "Bytes", value: Fig.fmt.bytes(n)}]);
Fig.legend(ctx.root, [{label: Fig.label("df-parquet"), cls: Fig.seriesClass("df-parquet")}, {label: "not built", pattern: "dots"}]);
Fig.fmt.int(21380) /* "21 380" */; Fig.fmt.bytes(1572864) /* "1.50 MiB" */; Fig.fmt.ms(0.302) /* "302 µs" */;
Fig.fmt.ratio(11.77) /* "11.8×" */; Fig.fmt.pct(0.191) /* "19.1%" (takes a fraction) */; Fig.fmt.num(1.5, 2);
var fill = Fig.pattern(el, "hatch" | "dots", {cls: "is-series-2"});   // "url(#…)", token-coloured
var x = Fig.scale.linear([0, 733], [0, el.w]);     // x(v), x.invert(px), x.ticks(n)
var y = Fig.scale.log([1, 25000], [el.h, 0]);      // powers-of-ten ticks
var rnd = Fig.rng(42); rnd(); rnd.int(1, 6); rnd.pick(arr);           // deterministic
Fig.label("scandal-df-vx")                         // "vortex-scan (Vortex files) on DataFusion"
Fig.label("scandal-df-vx", {short: true})          // "vortex-scan · Vortex"
Fig.series("df-parquet") /* 4 */; Fig.seriesClass("df-parquet") /* "is-series-4" */; Fig.seriesClass(2);

// Shared Q6 components: every chapter draws the thread with these.
var zones = Fig.q6Zones({granularity: "zone" | "rg", shipLo: 8766, shipHi: 9131});
// -> [{i, row0, row1, orderMin, orderMax, shipMin, shipMax, verdict: "skip"|"satisfy"|"fringe"}], zones.counts
var strip = Fig.zoneStrip(ctx.stage, {zones: zones, state: function (i) { return zones[i].verdict; },
  onHover: function (i) { /* i or null */ }});    // or Fig.zoneStrip(svgGroup, {x, y, w, h, ...})
strip.update(stateFn); strip.focus(i);             // states: skip keep claim satisfy fringe or any is-* class
Fig.getTimeline(ctx.stage, {lanes: [{label, gets: 405, ms: 1314}, {label, gets: 1, ms: 111.68, claim: true}],
  axisLabel: "wall time", onSelect: function (lane) {}});
Fig.byteStrip(ctx.stage, {total, ranges: [{start, end}], merged: [{start, end}], onHover: function (readIdx) {}});
```

The figure contract:
- **Default state.** The default state is the claim. A stepper defaults to its last step.
- **Fixed layout.** Stage height is fixed. Counters go in `.fig-readout`, a fixed two-line box (`height: 3.5rem; overflow: hidden`). Readouts hold short label/value pairs, never sentences, and every state must fit at 375px wide: hover never changes the size of anything. `tools/hover-probe.js` checks this (see Acceptance).
- **The diagram carries the point.** Text inside the SVG is labels only: a few words each, no sentences, no type names. If the figure cannot be understood without a paragraph of in-graphic text, redraw it or cut it. A text tree or a table drawn in SVG is not a diagram.
- **No hover instructions** in captions ("Hover a bar to…") unless the interaction is not obvious.
- **Illustrative data.** An invented input puts `data-illustrative` on the `<figure>`; Fig adds a "Schematic" badge after the figure number. Do not repeat it in the caption.
- **Caption.** Write `<span class="fig-num">Figure N.M</span>` followed by one sentence saying what to notice.
- **Rendering.** Use SVG everywhere. Canvas is only for the DotField and, if needed, 733+ cells.
- **No animated dots behind text.** The DotField is decoration in its own band (index `.hero-field`) with nothing layered over or under it. Never use it, or any moving texture, as the background of headings, prose, captions, figures or the top bar.
- **Status marks live only in the capabilities grids.** The `.st` marks (Live, Opt-in, Test-only, Design) appear in `matrix.html` and nowhere else. In a chapter, say it in the sentence: "opt-in", "only tests run it", "not built yet". No marks in headings, and table status columns use plain words.
- **Motion.** 160 ms on opacity, fill and stroke only. Play jumps to the end under reduced motion.

## Acceptance (run from `docs/explainer/`)

```sh
P=plan   # your chapter
node --check figs/$P.js glossary/$P.js
node tools/smoke.js $P.html            # data-num keys and fallbacks, data-label, data-term, in-code crates,
                                       # illustrative captions, Q6 derived values
# colour literals (ignores numeric entities like &#215;; inspect any href="#..." hit by eye)
grep -nE '(^|[^&])#[0-9a-fA-F]{3,8}\b' $P.html figs/$P.js | grep -v 'href="#'
grep -nE 'rgba?\(|hsla?\(|oklch\(' $P.html figs/$P.js
# LaTeX and internal jargon (S3 the storage is fine; suite ids S0–S9 only in evidence.html's table)
grep -nE '\$[A-Za-z\\]' $P.html
grep -nE 'Wave [0-9]|Milestone|\bR[0-9]{1,2}\b|\bS[0-9]\b' $P.html | grep -vE '\bS3\b'
# "scandal" only in code paths, <pre>, <code>scandal</code> (the repo name), script src, SCANDAL_* globals, data-num keys, data-label ids
grep -ni scandal $P.html | grep -vE 'class="path"|<script src=|SCANDAL_|data-num="[^"]*scandal|data-label="scandal|<code>scandal</code>'
# raw benchmark ids only as data-label / Fig.label arguments
grep -nE 'scandal-df-(vx|pq)|df-parquet' $P.html figs/$P.js | grep -vE 'data-label="|Fig\.(label|series|seriesClass)\('
# release claims
grep -niE 'released|in a release|available in vortex|ships in|shipped' $P.html
# in a browser on the served explainer (any page), every figure at both widths must report ok:
#   (await import("./tools/hover-probe.js")).probe(["plan"])
```

In a browser (open `$P.html` from `file://`):
- The console has zero errors and zero warnings. Shell and Fig warnings name the problem.
- There are zero network requests.
- At 300px wide, `document.documentElement.scrollWidth <= innerWidth` holds.
- Tab reaches every control with a visible focus ring.
- Each figure's default state can be captioned from a screenshot.
- A heading-only skim reads as a list of facts.
- A tier-1 read uses only defined terms.
