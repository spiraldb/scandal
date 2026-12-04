// Shared Navigation Shell & Theme Manager for Scandal 6-Chapter Explainer
// Works identically on file:// and GitHub Pages (zero external dependencies).

(function () {
  const CHAPTERS = [
    { num: 1, href: "index.html", short: "1. Overview", title: "What Is a Scan Engine? (And the 3 Access Patterns)" },
    { num: 2, href: "plans.html", short: "2. Plans & Expansion", title: "How Formats Lower Into Plans & Expand at Runtime" },
    { num: 3, href: "evidence.html", short: "3. Evidence & Pruning", title: "Evidence, Zone Pruning & Late Materialization" },
    { num: 4, href: "execution.html", short: "4. Execution & Unnest", title: "Frontiers, Scouts, Work-Stealing & Nested / Unnest Scans" },
    { num: 5, href: "io.html", short: "5. Sans-IO & Embedding", title: "Sans-IO IoScheduler, Memory Budgets & Host Embedding" },
    { num: 6, href: "probe-merge.html", short: "6. Probe, Merge & Results", title: "Beyond Scans: Probe (Sorted & Random), Merge & Live Benchmarks" }
  ];

  function applyTheme(theme) {
    document.documentElement.setAttribute("data-theme", theme);
    try {
      localStorage.setItem("scandal-explainer-theme", theme);
    } catch (_) {}
    const btn = document.getElementById("theme-toggle");
    if (btn) {
      btn.textContent = theme === "dark" ? "Light" : "Dark";
    }
  }

  function initTheme() {
    let saved = "light";
    try {
      const stored = localStorage.getItem("scandal-explainer-theme");
      if (stored === "dark" || stored === "light") {
        saved = stored;
      } else if (window.matchMedia && window.matchMedia("(prefers-color-scheme: dark)").matches) {
        saved = "dark";
      }
    } catch (_) {}
    applyTheme(saved);
  }

  function renderHeader(activeNum) {
    const header = document.createElement("header");
    header.className = "topbar";

    const inner = document.createElement("div");
    inner.className = "topbar-inner";

    const brand = document.createElement("a");
    brand.className = "brand";
    brand.href = "index.html";
    brand.innerHTML = `<span class="brand-mark">S</span><span>scandal</span>`;

    const nav = document.createElement("nav");
    nav.className = "topnav";
    nav.setAttribute("aria-label", "Chapters");
    for (const ch of CHAPTERS) {
      const a = document.createElement("a");
      a.href = ch.href;
      a.textContent = ch.short;
      if (ch.num === activeNum) {
        a.className = "active";
        a.setAttribute("aria-current", "page");
      }
      nav.appendChild(a);
    }

    const toggle = document.createElement("button");
    toggle.id = "theme-toggle";
    toggle.className = "theme-toggle";
    toggle.type = "button";
    toggle.setAttribute("aria-label", "Toggle light/dark theme");
    toggle.addEventListener("click", () => {
      const current = document.documentElement.getAttribute("data-theme") === "dark" ? "dark" : "light";
      applyTheme(current === "dark" ? "light" : "dark");
    });

    inner.appendChild(brand);
    inner.appendChild(nav);
    inner.appendChild(toggle);
    header.appendChild(inner);

    document.body.insertBefore(header, document.body.firstChild);
  }

  function renderFooterNav(activeNum) {
    const idx = CHAPTERS.findIndex((c) => c.num === activeNum);
    if (idx === -1) return;

    const prev = idx > 0 ? CHAPTERS[idx - 1] : null;
    const next = idx < CHAPTERS.length - 1 ? CHAPTERS[idx + 1] : null;

    const nav = document.createElement("nav");
    nav.className = "chapter-footer-nav";
    nav.setAttribute("aria-label", "Chapter navigation");

    if (prev) {
      const a = document.createElement("a");
      a.className = "chapter-nav-btn";
      a.href = prev.href;
      a.innerHTML = `<span class="nav-dir">← Previous</span><span class="nav-title">${prev.short}</span>`;
      nav.appendChild(a);
    } else {
      nav.appendChild(document.createElement("span"));
    }

    if (next) {
      const a = document.createElement("a");
      a.className = "chapter-nav-btn";
      a.href = next.href;
      a.innerHTML = `<span class="nav-dir">Next →</span><span class="nav-title">${next.short}</span>`;
      nav.appendChild(a);
    }

    const main = document.querySelector("main") || document.body;
    main.appendChild(nav);
  }

  window.SCANDAL_SHELL = {
    CHAPTERS,
    init(chapterNum) {
      initTheme();
      renderHeader(chapterNum);
      renderFooterNav(chapterNum);
      const current = document.documentElement.getAttribute("data-theme") === "dark" ? "dark" : "light";
      applyTheme(current);
    }
  };
})();
