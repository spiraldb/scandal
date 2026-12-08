// Page shell for The ScanDAL Explainer explainer. Global: window.SCANDAL_SHELL.
// Classic script, no network. Needs data.js and glossary.js (+ glossary/*.js) loaded first.
//
// On DOMContentLoaded it: renders the top bar (brand + chapter links, a native <select> below 900px),
// renders glossary.html and the index chapter list, resolves data-num and data-label, adds Internals
// eyebrows, renders Q6 thread tables, checks in-code crate labels, wraps h2/h3 in self-links,
// builds the TOC, wires term popovers and renders the prev/next footer.
// Light appearance only (owner decision 2026-12-04): no appearance switch, no sp:appearance event.
(function () {
  "use strict";

  var CHAPTERS = [
    { id: "index", n: 0, href: "index.html", short: "Overview", title: "A scan engine is a layer",
      promise: "What a scan engine is, the one query this explainer follows, and where to start for your background." },
    { id: "why", n: 1, href: "why.html", short: "Why", title: "The boundary between engine and table is deep",
      promise: "Why the operators that sit on a scan belong below the engine, and why every engine builds its own scanner for every format today." },
    { id: "vortex", n: 2, href: "vortex.html", short: "Vortex", title: "Vortex keeps data compressed until the engine needs a vector",
      promise: "What Vortex is, and the properties that make it a scan engine's working format rather than one more file format." },
    { id: "interface", n: 3, href: "interface.html", short: "Interface", title: "The engine sends a request down and a format sends a plan up",
      promise: "The operators an engine pushes down, the plan a format lowers into, and what comes back, in enough detail to embed or extend." },
    { id: "plan", n: 4, href: "plan.html", short: "Planning", title: "Statistics prove zones out, and sometimes in",
      promise: "How statistics and runtime filters prove each conjunct false or true on zones and rows, and what each proof lets the scan skip: reads, filter work, or the whole aggregate." },
    { id: "execution", n: 5, href: "execution.html", short: "Execution", title: "Workers claim morsels, filter first, and decode last",
      promise: "How surviving row ranges become batches: morsels sized by the medium, a window of reads kept in flight, stealing without a coordinator, and filter columns read before projected ones." },
    { id: "io", n: 6, href: "io.html", short: "I/O", title: "The core never reads; it schedules",
      promise: "How thousands of small wanted byte ranges become a handful of requests under a memory bound, and why the engine's runtime performs them." },
    { id: "patterns", n: 7, href: "patterns.html", short: "Patterns", title: "Probes, merges and deletes run on the same core",
      promise: "Point lookups, sorted probes, merges, deletes and splits, each as the request it takes, what it reuses, and what is new." },
    { id: "evidence", n: 8, href: "evidence.html", short: "Evidence", title: "What was measured, how, and what was not",
      promise: "Every number in the explainer with its method, so a reader can judge it or reproduce it." },
    { id: "matrix", n: 9, href: "matrix.html", short: "Capabilities", title: "Host engines and format capabilities",
      promise: "Side-by-side grids of what each host engine and storage format supports today, opt-in, or planned." },
    { id: "glossary", n: null, href: "glossary.html", short: "Glossary", title: "Terms",
      promise: "Every term, where it is defined, and where each piece of code lives today and where it is going." }
  ];

  var BRAND = "ScanDAL";
  // assets/mark-symbol.svg, inlined (fetch is not available on file://). Fill is currentColor.
  var GLYPH = '<svg viewBox="0 0 106.117 122" aria-hidden="true" focusable="false"><path d="M94.8278 64.9318C86.2497 58.7625 72.5868 55.3756 53.0578 55.3756C36.0423 55.3756 24.0723 53.3537 17.4796 48.6022C12.7183 45.171 10.5955 40.3962 10.5955 33.1196C10.5955 30.4726 11.5244 27.8471 13.3579 25.317C15.3042 22.6306 18.2852 20.0712 21.9792 17.9152C25.926 15.6118 30.559 14.1818 35.7508 12.8999C41.2195 11.5498 47.042 10.8653 53.0578 10.8653C59.0731 10.8653 64.8955 11.5498 70.3642 12.8999C75.5561 14.1818 80.189 15.6118 84.1359 17.9152C87.831 20.0728 90.812 22.6323 92.7582 25.317C94.5912 27.8471 95.5212 30.4726 95.5212 33.1196H106.116C106.116 28.239 104.52 23.5623 101.372 19.2165C98.5347 15.3003 94.5481 11.828 89.5233 8.89442C79.6974 3.15861 66.7476 0 53.0578 0C39.3675 0 26.4176 3.15861 16.5929 8.89442C11.5686 11.828 7.58145 15.3003 4.7445 19.2165C1.59589 23.5607 0 28.239 0 33.1196C0 43.7831 3.67553 51.6168 11.2374 57.0671C19.8003 63.2386 33.48 66.6261 53.0578 66.6261C70.0296 66.6261 81.985 68.649 88.595 73.4016C93.3838 76.8457 95.5195 81.6193 95.5195 88.8804C95.5195 91.528 94.5912 94.1534 92.7571 96.6829C90.8109 99.3693 87.8299 101.929 84.1342 104.085C80.1879 106.388 75.5549 107.819 70.3631 109.1C64.8944 110.45 59.0719 111.135 53.0561 111.135C47.0403 111.135 41.2184 110.45 35.7491 109.1C30.5579 107.819 25.9243 106.388 21.9781 104.085C18.2829 101.927 15.3019 99.3677 13.3568 96.6829C11.5244 94.1534 10.5938 91.528 10.5938 88.8804H0C0 93.7616 1.59589 98.4382 4.7445 102.783C7.58145 106.7 11.5686 110.173 16.5929 113.106C26.4176 118.84 39.3675 122 53.0578 122C66.7476 122 79.6974 118.841 89.5222 113.106C94.5464 110.173 98.5336 106.7 101.371 102.783C104.519 98.4393 106.115 93.7616 106.115 88.8804C106.115 78.2257 102.424 70.3921 94.8278 64.929V64.9318Z"/><path d="M16.594 85.2269C26.4187 90.9616 39.3686 94.1213 53.0589 94.1213C66.7492 94.1213 79.6985 90.9627 89.5233 85.2269C89.6791 85.1365 89.831 85.0434 89.9852 84.9514C89.2828 80.88 87.4582 78.9828 85.5182 77.5883C84.9688 77.1943 84.3578 76.818 83.6885 76.4621C79.8398 78.6453 75.3627 80.3767 70.3642 81.611C64.8955 82.9611 59.0731 83.6451 53.0578 83.6451C47.042 83.6451 41.2195 82.9611 35.7508 81.611C30.559 80.329 25.926 78.5106 21.9792 76.2072C18.284 74.0501 15.303 71.4906 13.3579 68.8053C11.9806 66.9043 11.1135 64.9489 10.7682 62.9714C9.85897 62.4216 8.98619 61.8485 8.15601 61.25C5.35774 59.2336 2.98101 56.902 1.04936 54.2843C0.352031 56.4697 0 58.7149 0 61.0028C0 65.8839 1.59589 70.5606 4.7445 74.9064C7.58145 78.8226 11.5686 82.2949 16.5929 85.2285L16.594 85.2269Z"/><path d="M89.5233 36.7748C79.6997 31.0401 66.7487 27.8804 53.0584 27.8804C39.3686 27.8804 26.4187 31.0384 16.594 36.7748C16.437 36.8663 16.284 36.9594 16.1282 37.0525C16.8244 41.1394 18.6372 43.0327 20.5627 44.4205C21.1143 44.8179 21.7292 45.1965 22.4041 45.555C26.2579 43.3653 30.7445 41.6283 35.7519 40.3918C41.2206 39.0416 47.0431 38.3577 53.0584 38.3577C59.0742 38.3577 64.8966 39.0416 70.3654 40.3918C75.5572 41.6737 80.1901 43.4922 84.137 45.7956C87.8321 47.9527 90.8131 50.5122 92.7593 53.1974C94.1445 55.109 95.0122 57.0743 95.3547 59.0635C96.2426 59.6017 97.0941 60.162 97.908 60.7478C100.725 62.7741 103.117 65.1152 105.061 67.7445C105.763 65.5497 106.117 63.2979 106.117 61C106.117 56.1188 104.521 51.4422 101.373 47.0964C98.5358 43.1801 94.5475 39.7078 89.5233 36.7748Z"/></svg>';

  var INTERNALS_NAMES = { datafusion: "DataFusion", duckdb: "DuckDB", vortex: "Vortex", rust: "Rust", clickhouse: "ClickHouse", velox: "Velox" };

  function D() { return window.SCANDAL_EXPLAINER_DATA || { canon: {}, labels: {}, crateMap: [], thread: { q6: { stages: [] } } }; }
  function GL() { return window.SCANDAL_GLOSSARY || {}; }
  function $all(sel, root) { return Array.prototype.slice.call((root || document).querySelectorAll(sel)); }
  function h(tag, attrs, html) {
    var e = document.createElement(tag);
    Object.keys(attrs || {}).forEach(function (k) { if (attrs[k] !== undefined && attrs[k] !== null) e.setAttribute(k, attrs[k]); });
    if (html !== undefined) e.innerHTML = html;
    return e;
  }
  function esc(s) { return String(s == null ? "" : s).replace(/[&<>"]/g, function (ch) { return { "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[ch]; }); }
  function current() { return (document.body && document.body.getAttribute("data-chapter")) || "index"; }
  function chapter(id) { for (var i = 0; i < CHAPTERS.length; i++) if (CHAPTERS[i].id === id) return CHAPTERS[i]; return null; }
  function chapterName(c) { return c.n === null ? c.short : c.n === 0 ? c.short : "Chapter " + c.n; }

  // ---------- Numbers and labels (DOM-free helpers, also used by the smoke test) ----------
  function normalizeNum(s) {
    return String(s == null ? "" : s).toLowerCase()
      .replace(/[\s,   ]/g, "").replace(/^\+/, "")
      .replace(/x$/, "×").replace(/-/g, "–");
  }
  function num(key) { var e = D().canon[key]; return e || null; }
  function label(id, opts) {
    var l = D().labels[id];
    if (!l) { console.warn("[label] unknown benchmark id \"" + id + "\""); return id; }
    return opts && opts.short ? l.short : l.long;
  }
  // Returns problems for every data-num in root: [{key, kind: "missing"|"mismatch"|"null", fallback, text}].
  function checkNums(root) {
    var out = [];
    $all("[data-num]", root).forEach(function (el) {
      var key = el.getAttribute("data-num");
      var e = num(key);
      var fallback = (el.textContent || "").trim();
      if (!e) { out.push({ key: key, kind: "missing", fallback: fallback }); return; }
      if (e.v === null) out.push({ key: key, kind: "null", fallback: fallback, text: e.text });
      else if (fallback && normalizeNum(fallback) !== normalizeNum(e.text)) out.push({ key: key, kind: "mismatch", fallback: fallback, text: e.text });
    });
    return out;
  }
  function provenance(e) {
    return [e.scale, e.storage, e.baseline ? "vs " + (D().labels[e.baseline] ? D().labels[e.baseline].long : e.baseline) : "", e.machine, e.tag === "D" ? "derived" + (e.note ? ": " + e.note : "") : e.tag === "I" ? "illustrative" : ""]
      .filter(Boolean).join(" · ");
  }
  function resolveNums(root) {
    checkNums(root).forEach(function (p) {
      if (p.kind === "missing") console.warn("[data-num] missing key \"" + p.key + "\" (fallback \"" + p.fallback + "\")");
      else if (p.kind === "null") console.warn("[data-num] \"" + p.key + "\" has no recorded value");
      else console.warn("[data-num] \"" + p.key + "\": fallback \"" + p.fallback + "\" differs from data.js \"" + p.text + "\"");
    });
    $all("[data-num]", root).forEach(function (el) {
      var e = num(el.getAttribute("data-num"));
      if (!e) { el.classList.add("is-missing"); return; }
      el.textContent = e.text;
      el.setAttribute("title", provenance(e));
      if (e.tag) el.setAttribute("data-tag", e.tag);
    });
  }
  function resolveLabels(root) {
    $all("[data-label]", root).forEach(function (el) {
      el.textContent = label(el.getAttribute("data-label"), { short: el.getAttribute("data-form") === "short" });
    });
  }

  // ---------- Top bar ----------
  function renderTopbar() {
    var host = document.getElementById("sp-topbar");
    if (!host) return;
    var cur = current();
    var bar = h("div", { "class": "topbar" });
    var brand = h("a", { "class": "topbar-brand", href: "index.html" }, GLYPH + "<span>" + BRAND + "</span>");
    if (cur === "index") brand.setAttribute("aria-current", "page");
    bar.appendChild(brand);

    var nav = h("nav", { "class": "topbar-nav", "aria-label": "Chapters" });
    CHAPTERS.forEach(function (c) {
      if (c.id === "index") return;
      var a = h("a", { href: c.href, title: c.title }, (c.n ? "<span class=\"tb-num\">" + c.n + "</span>" : "") + esc(c.short));
      if (c.id === cur) a.setAttribute("aria-current", "page");
      nav.appendChild(a);
    });
    bar.appendChild(nav);

    var wrap = h("div", { "class": "topbar-select" });
    var sel = h("select", { id: "sp-chapter-select" });
    CHAPTERS.forEach(function (c) {
      var o = h("option", { value: c.href }, esc((c.n ? c.n + ". " : "") + (c.id === "index" ? "Overview" : c.short)));
      if (c.id === cur) o.selected = true;
      sel.appendChild(o);
    });
    sel.addEventListener("change", function () { window.location.href = sel.value; });
    wrap.appendChild(h("label", { "for": "sp-chapter-select" }, "Chapter"));
    wrap.appendChild(sel);
    bar.appendChild(wrap);
    host.appendChild(bar);
  }

  // ---------- Chapter list (index) and prev/next footer ----------
  function renderChapterList() {
    $all("#chapter-list").forEach(function (ol) {
      ol.classList.add("chapter-list");
      ol.innerHTML = "";
      CHAPTERS.forEach(function (c) {
        if (c.id === "index") return;
        var li = h("li");
        li.appendChild(h("a", { href: c.href },
          '<span class="ch-num">' + (c.n ? String(c.n).padStart(2, "0") : "—") + '</span><span class="ch-title">' + esc(c.title) +
          '</span><span class="ch-promise">' + esc(c.promise) + "</span>"));
        ol.appendChild(li);
      });
    });
  }
  function renderFooter() {
    var host = document.getElementById("sp-chapter-foot");
    if (!host) return;
    var i = CHAPTERS.indexOf(chapter(current()));
    var prev = i > 0 ? CHAPTERS[i - 1] : null;
    var next = i >= 0 && i < CHAPTERS.length - 1 ? CHAPTERS[i + 1] : null;
    var foot = h("nav", { "class": "chapter-foot", "aria-label": "Previous and next chapter" });
    if (prev) foot.appendChild(h("a", { href: prev.href, rel: "prev", "class": "cf-prev" }, '<span class="cf-dir">Previous · ' + esc(chapterName(prev)) + '</span><span class="cf-title">' + esc(prev.title) + "</span>"));
    if (next) foot.appendChild(h("a", { href: next.href, rel: "next", "class": "cf-next" }, '<span class="cf-dir">Next · ' + esc(chapterName(next)) + '</span><span class="cf-title">' + esc(next.title) + "</span>"));
    host.appendChild(foot);
  }

  // ---------- Blocks ----------
  function renderInternals() {
    $all("section.internals").forEach(function (s) {
      if (s.querySelector(":scope > .eyebrow")) return;
      var names = (s.getAttribute("data-for") || "").split(/\s+/).filter(Boolean).map(function (k) {
        if (!INTERNALS_NAMES[k]) console.warn("[internals] unknown data-for \"" + k + "\"");
        return INTERNALS_NAMES[k] || k;
      });
      s.insertBefore(h("p", { "class": "eyebrow" }, esc(["Internals"].concat(names).join(" · "))), s.firstChild);
    });
  }

  function stageNumbers(st) {
    return (st.numbers || []).map(function (n) {
      return '<span class="tag-' + n.tag.toLowerCase() + '" title="' + { M: "measured", D: "derived", I: "illustrative" }[n.tag] + '">' + n.tag + "</span>" + esc(n.text);
    }).join("; ");
  }
  function renderThreadTables() {
    var q6 = D().thread && D().thread.q6;
    if (!q6) return;
    $all(".thread-table").forEach(function (host) {
      var aside = host.closest(".thread");
      var stage = aside && aside.hasAttribute("data-stage") ? Number(aside.getAttribute("data-stage")) : null;
      var t = h("table");
      t.appendChild(h("thead", {}, "<tr><th>Stage</th><th>What happens on Q6</th></tr>"));
      var tb = h("tbody");
      q6.stages.forEach(function (st) {
        var tr = h("tr", st.n === stage ? { "class": "is-current", "aria-current": "step" } : {},
          "<td>" + st.n + " " + esc(st.title) + "</td><td>" + esc(st.what) + '<span class="vals">' + stageNumbers(st) + "</span></td>");
        tb.appendChild(tr);
      });
      t.appendChild(tb);
      host.innerHTML = "";
      host.appendChild(t);
    });
  }

  // in-code header check: every aside.in-code needs .crate with a crateMap label matching its path.
  function crateFor(path) {
    var best = null, bestLen = -1;
    (D().crateMap || []).forEach(function (row) {
      (row.paths || []).forEach(function (p) { if (path.indexOf(p) === 0 && p.length > bestLen) { best = row; bestLen = p.length; } });
    });
    return best;
  }
  function checkCites(root) {
    var labels = (D().crateMap || []).map(function (r) { return r.label; });
    var out = [];
    $all("aside.in-code", root).forEach(function (a, i) {
      var crate = a.querySelector("header .crate");
      var path = a.querySelector("header .path");
      var where = "in-code #" + (i + 1) + (path ? " (" + path.textContent.trim() + ")" : "");
      if (!a.querySelector("header .sym")) out.push(where + ": missing .sym");
      if (!path) out.push(where + ": missing .path");
      if (!crate) { out.push(where + ": missing .crate"); return; }
      var text = crate.textContent.trim();
      if (labels.indexOf(text) < 0) { out.push(where + ": .crate \"" + text + "\" is not a crateMap label"); return; }
      var row = path ? crateFor(path.textContent.trim()) : null;
      if (row && row.label !== text) out.push(where + ": .crate \"" + text + "\" but path maps to \"" + row.label + "\"");
    });
    return out;
  }

  // ---------- Glossary page ----------
  function groupTitle(id) { var g = (GL().groups || []).filter(function (x) { return x.id === id; })[0]; return g ? g.title : id; }
  function whereLink(entry) {
    var href = entry.where || "";
    var file = href.split("#")[0];
    var c = CHAPTERS.filter(function (x) { return x.href === file; })[0];
    if (!c) return "";
    return '<a href="' + esc(href) + '">' + esc(chapterName(c) + " · " + c.short) + "</a>";
  }
  function renderGlossaryPage() {
    if (current() !== "glossary") return;
    var map = document.getElementById("crate-map-table");
    if (map) {
      var rows = (D().crateMap || []).map(function (r) {
        return '<tr><td data-th="Today"><code>' + esc(r.today) + '</code></td><td data-th="Upstream home">' + esc(r.upstream) +
          '</td><td data-th="Label"><code>' + esc(r.label) + '</code></td><td data-th="Status">' + esc(r.status) + "</td></tr>";
      }).join("");
      map.innerHTML = '<table class="tbl stack"><thead><tr><th>Today (scandal repository)</th><th>Upstream home</th><th>Label in code citations</th><th>Status</th></tr></thead><tbody>' + rows + "</tbody></table>";
    }
    var host = document.getElementById("glossary-terms");
    if (!host) return;
    var G = GL();
    var slugs = Object.keys(G).sort(function (a, b) { return G[a].term.toLowerCase().localeCompare(G[b].term.toLowerCase()); });
    (G.groups || []).forEach(function (g) {
      var inGroup = slugs.filter(function (s) { return G[s].group === g.id; });
      if (!inGroup.length) return;
      host.appendChild(h("h2", { id: "g-" + g.id }, esc(g.title)));
      var dl = h("dl", { "class": "glossary-list" });
      inGroup.forEach(function (s) {
        var e = G[s];
        dl.appendChild(h("dt", { id: "g-" + s }, esc(e.term)));
        var meta = [whereLink(e) ? "Defined in " + whereLink(e) : "", e.code ? "In the code: <code>" + esc(e.code) + "</code>" : ""].filter(Boolean).join(" · ");
        dl.appendChild(h("dd", {}, (e.def ? esc(e.def) : '<span class="g-pending">Definition pending.</span>') + (meta ? '<span class="g-meta">' + meta + "</span>" : "")));
      });
      host.appendChild(dl);
    });
    var typed = slugs.filter(function (s) { return G[s].code; }).sort(function (a, b) { return G[a].code.localeCompare(G[b].code); });
    if (typed.length) {
      host.appendChild(h("h2", { id: "g-types" }, "Types in the code"));
      host.appendChild(h("p", {}, "Each Rust name used in the explainer, and the plain term the main line uses for it."));
      var rows2 = typed.map(function (s) { return '<tr><td data-th="In the code"><code>' + esc(G[s].code) + '</code></td><td data-th="Term"><a href="#g-' + s + '">' + esc(G[s].term) + "</a></td></tr>"; }).join("");
      var wrap = h("div", { "class": "tbl-scroll" }, '<table class="tbl stack"><thead><tr><th>In the code</th><th>Term</th></tr></thead><tbody>' + rows2 + "</tbody></table>");
      host.appendChild(wrap);
    }
  }

  // ---------- Headings, TOC ----------
  function selfLinks() {
    $all("main h2[id], main h3[id]").forEach(function (hd) {
      if (hd.querySelector("a.self-link")) return;
      var a = h("a", { "class": "self-link", href: "#" + hd.id });
      while (hd.firstChild) a.appendChild(hd.firstChild);
      hd.appendChild(a);
    });
  }
  function buildToc() {
    var toc = document.querySelector("nav.toc");
    if (!toc) return;
    var heads = $all("main h2[id], main h3[id]").filter(function (x) { return !x.closest(".toc"); });
    if (heads.length < 2) return;
    toc.innerHTML = "";
    toc.appendChild(h("p", { "class": "eyebrow" }, "On this page"));
    var ol = h("ol");
    var links = {};
    heads.forEach(function (hd) {
      var li = h("li", { "class": hd.tagName.toLowerCase() });
      var a = h("a", { href: "#" + hd.id }, esc(hd.textContent.trim()));
      links[hd.id] = a;
      li.appendChild(a);
      ol.appendChild(li);
    });
    toc.appendChild(ol);
    if (typeof IntersectionObserver !== "function") return;
    var last = null;
    function update() {
      var cur = null;
      var limit = 120;
      for (var i = 0; i < heads.length; i++) { if (heads[i].getBoundingClientRect().top <= limit) cur = heads[i]; else break; }
      if (!cur) cur = heads[0];
      if (cur === last) return;
      if (last && links[last.id]) { links[last.id].classList.remove("is-current"); links[last.id].removeAttribute("aria-current"); }
      links[cur.id].classList.add("is-current");
      links[cur.id].setAttribute("aria-current", "location");
      last = cur;
    }
    var io = new IntersectionObserver(update, { rootMargin: "-64px 0px -60% 0px", threshold: [0, 1] });
    heads.forEach(function (hd) { io.observe(hd); });
    window.addEventListener("scroll", function () { window.requestAnimationFrame(update); }, { passive: true });
    update();
  }

  // ---------- Term popovers ----------
  function wireTerms() {
    var terms = $all("a.term");
    if (!terms.length) return;
    var G = GL();
    var pop = h("div", { "class": "popover", role: "tooltip", id: "sp-term-pop" });
    document.body.appendChild(pop);
    var openFor = null;
    var lastPointer = "mouse";
    function close() { pop.removeAttribute("data-open"); if (openFor) openFor.removeAttribute("aria-describedby"); openFor = null; }
    function open(a) {
      var slug = a.getAttribute("data-term");
      var e = G[slug];
      if (!e) { console.warn("[term] unknown glossary slug \"" + slug + "\""); return; }
      var c = chapter(e.chapter);
      var def = e.def || (c ? "Defined in " + chapterName(c) + "." : "");
      pop.innerHTML = '<span class="pop-term">' + esc(e.term) + "</span>" + esc(def) +
        (c && e.def ? '<span class="pop-where">' + esc(chapterName(c) + " · " + c.short) + "</span>" : "");
      pop.style.left = "0px"; pop.style.top = "0px";
      pop.setAttribute("data-open", "");
      var r = a.getBoundingClientRect();
      var pw = pop.offsetWidth, vw = document.documentElement.clientWidth;
      var left = Math.max(8, Math.min(r.left, vw - pw - 8));
      var top = r.bottom + 6;
      if (top + pop.offsetHeight > window.innerHeight - 8 && r.top - pop.offsetHeight - 6 > 0) top = r.top - pop.offsetHeight - 6;
      pop.style.left = (left + window.scrollX) + "px";
      pop.style.top = (top + window.scrollY) + "px";
      a.setAttribute("aria-describedby", pop.id);
      openFor = a;
    }
    terms.forEach(function (a) {
      if (!G[a.getAttribute("data-term")]) console.warn("[term] unknown glossary slug \"" + a.getAttribute("data-term") + "\"");
      a.addEventListener("pointerdown", function (ev) { lastPointer = ev.pointerType || "mouse"; });
      a.addEventListener("pointerenter", function (ev) { if (ev.pointerType !== "touch") open(a); });
      a.addEventListener("pointerleave", function (ev) { if (ev.pointerType !== "touch" && document.activeElement !== a) close(); });
      a.addEventListener("focus", function () { open(a); });
      a.addEventListener("blur", close);
      a.addEventListener("click", function (ev) {
        if (lastPointer === "touch" && openFor !== a) { ev.preventDefault(); open(a); }
      });
    });
    document.addEventListener("keydown", function (ev) { if (ev.key === "Escape") close(); });
    document.addEventListener("pointerdown", function (ev) { if (openFor && !ev.target.closest("a.term")) close(); });
    window.addEventListener("resize", close);
  }

  function init() {
    renderTopbar();
    renderGlossaryPage();
    renderChapterList();
    resolveNums(document);
    resolveLabels(document);
    renderInternals();
    renderThreadTables();
    checkCites(document).forEach(function (m) { console.warn("[in-code] " + m); });
    selfLinks();
    buildToc();
    wireTerms();
    renderFooter();
    wireHashLinks();
    if (window.location.hash) {
      var t = document.getElementById(decodeURIComponent(window.location.hash.slice(1)));
      if (t) { t.scrollIntoView(); markTarget(t); }
    }
  }

  // ---------- In-page links ----------
  // Scroll same-page "#id" links ourselves instead of relying on the browser's fragment navigation,
  // which fails when the page is shown inside a sandboxed or srcdoc frame (file previews, embeds).
  // pushState does not move :target, so mirror it with a class for styles that highlight the target.
  function markTarget(t) {
    $all(".is-target").forEach(function (n) { n.classList.remove("is-target"); });
    t.classList.add("is-target");
  }
  function wireHashLinks() {
    document.addEventListener("click", function (ev) {
      if (ev.defaultPrevented || ev.button !== 0 || ev.metaKey || ev.ctrlKey || ev.shiftKey || ev.altKey) return;
      var a = ev.target.closest && ev.target.closest('a[href^="#"]');
      if (!a) return;
      var id = decodeURIComponent(a.getAttribute("href").slice(1));
      var t = id && document.getElementById(id);
      if (!t) return;
      ev.preventDefault();
      t.scrollIntoView();
      markTarget(t);
      try { window.history.pushState(null, "", "#" + id); } catch (e) { /* opaque origin: keep the scroll */ }
    });
  }

  window.SCANDAL_SHELL = {
    CHAPTERS: CHAPTERS,
    BRAND: BRAND,
    chapter: chapter,
    num: num,
    label: label,
    normalizeNum: normalizeNum,
    checkNums: checkNums,
    checkCites: checkCites,
    crateFor: crateFor,
    resolveNums: resolveNums,
    resolveLabels: resolveLabels
  };

  if (typeof document !== "undefined") {
    if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init);
    else init();
  }
})();
