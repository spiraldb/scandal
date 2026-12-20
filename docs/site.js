// Share the book's mark and appearance preference across the documentation.
(() => {
  "use strict";
  // Keep source links on the same revision as the rendered PR preview.
  const preview = location.hostname === "raw.githack.com" &&
    location.pathname.match(/^\/spiraldb\/scandal\/([a-f0-9]{40})\/docs\//);
  if (preview) {
    for (const link of document.querySelectorAll('a[href^="https://github.com/spiraldb/scandal/"]')) {
      link.pathname = link.pathname.replace(/\/(blob|tree)\/develop\//, `/$1/${preview[1]}/`);
    }
  }

  const { glyph, appearanceControl } = window.SCANDAL_SHELL;
  const pages = [
    ["index", "Overview"],
    ["benchmarks", "Benchmarks"],
    ["docs", "Documentation"],
    ["explainer/index", "The Book"],
  ];
  const bar = document.createElement("div");
  bar.className = "topbar";
  bar.innerHTML = `<a class="topbar-brand" href="index.html" aria-label="Scandal overview">${glyph}<span>Scandal</span></a>
    <nav aria-label="Main">${pages.map(([id, title]) =>
      `<a href="${id}.html" ${id === document.body.dataset.site ? 'aria-current="page"' : ""}>${id === "docs" ? 'Doc<span class="long-label">umentation</span><span class="short-label">s</span>' : title}</a>`
    ).join("")}</nav>
    <a class="repo" href="https://github.com/spiraldb/scandal">GitHub ↗</a>`;
  bar.append(appearanceControl());
  document.getElementById("sp-topbar").append(bar);

  const nav = document.querySelector(".contents");
  const headings = [...document.querySelectorAll("main h2[id]")];
  const title = document.createElement("strong");
  title.textContent = "On this page";
  nav.append(title);
  const links = headings.map(heading => {
    const link = document.createElement("a");
    link.href = "#" + heading.id;
    link.textContent = heading.textContent;
    nav.append(link);
    return link;
  });
  function highlight() {
    const index = headings.findLastIndex(h => h.getBoundingClientRect().top <= 140);
    const bottom = innerHeight + scrollY >= document.documentElement.scrollHeight - 1;
    links.forEach((link, i) => {
      if (i === (bottom ? links.length - 1 : index)) link.setAttribute("aria-current", "location");
      else link.removeAttribute("aria-current");
    });
  }
  window.addEventListener("scroll", highlight, { passive: true });
  window.addEventListener("load", highlight);
  window.addEventListener("resize", highlight);
})();
