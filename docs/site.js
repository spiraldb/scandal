// Shared topbar, page contents scroll-spy, and interactive SVG diagrams.
(() => {
  "use strict";
  const shell = window.SCANDAL_SHELL;
  if (shell) {
    const { glyph, appearanceControl } = shell;
    const pages = [
      ["index", "Overview"],
      ["benchmarks", "Benchmarks"],
      ["docs", "Documentation"],
      ["explainer/index", "The Book"],
    ];
    const bar = document.createElement("div");
    bar.className = "topbar";
    bar.innerHTML = `<a class="topbar-brand" href="index.html" aria-label="ScanDAL overview">${glyph}<span>ScanDAL</span></a>
      <nav aria-label="Main">${pages.map(([id, title]) =>
        `<a href="${id}.html" ${id === document.body.dataset.site ? 'aria-current="page"' : ""}>${
          id === "docs"
            ? 'Doc<span class="long-label">umentation</span><span class="short-label">s</span>'
            : title
        }</a>`
      ).join("")}</nav>
      <a class="repo" href="https://github.com/spiraldb/scandal">GitHub ↗</a>`;
    bar.append(appearanceControl());
    const topbarHost = document.getElementById("sp-topbar");
    if (topbarHost) topbarHost.append(bar);
  }

  // On-this-page navigation for h2[id] sections.
  const nav = document.querySelector(".contents");
  const headings = [...document.querySelectorAll("main h2[id]")];
  if (nav) {
    if (!headings.length) {
      nav.hidden = true;
    } else {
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
        const index = headings.findLastIndex(
          h => !h.closest("[hidden]") && h.getBoundingClientRect().top <= 140
        );
        const bottom = window.innerHeight + window.scrollY >= document.documentElement.scrollHeight - 1;
        const active = bottom ? links.length - 1 : Math.max(0, index);
        links.forEach((link, i) => {
          if (i === active) link.setAttribute("aria-current", "location");
          else link.removeAttribute("aria-current");
        });
      }
      window.addEventListener("scroll", highlight, { passive: true });
      window.addEventListener("load", highlight);
      window.addEventListener("resize", highlight);
    }
  }

  // Interactive highlight + readout for inline SVG architectural diagrams.
  for (const card of document.querySelectorAll("[data-diagram]")) {
    const svg = card.querySelector("svg.diagram-svg");
    const readout = card.querySelector(".diagram-readout");
    if (!svg || !readout) continue;
    const defaultHtml = readout.innerHTML;
    const nodes = [...svg.querySelectorAll("[data-node]")];
    const edges = [...svg.querySelectorAll("[data-edges]")];
    let selected = null;

    function apply(nodeId) {
      selected = nodeId;
      if (!nodeId) {
        svg.removeAttribute("data-active-node");
        nodes.forEach(n => {
          n.classList.remove("is-active");
          n.setAttribute("aria-pressed", "false");
        });
        edges.forEach(e => e.classList.remove("is-active"));
        readout.innerHTML = defaultHtml;
        return;
      }
      svg.setAttribute("data-active-node", nodeId);
      const activeNode = nodes.find(n => n.dataset.node === nodeId);
      const linked = new Set((activeNode?.dataset.links || "").split(" ").filter(Boolean));
      linked.add(nodeId);
      nodes.forEach(n => {
        const on = linked.has(n.dataset.node);
        n.classList.toggle("is-active", on);
        n.setAttribute("aria-pressed", String(n.dataset.node === nodeId));
      });
      edges.forEach(e => {
        const tags = (e.dataset.edges || "").split(" ");
        e.classList.toggle("is-active", tags.includes(nodeId));
      });
      if (activeNode) {
        const title = activeNode.dataset.title || nodeId;
        const detail = activeNode.dataset.detail || "";
        readout.innerHTML = `<strong>${title}</strong><span>${detail}</span>`;
      }
    }

    for (const node of nodes) {
      node.setAttribute("tabindex", "0");
      node.setAttribute("role", "button");
      node.setAttribute("aria-pressed", "false");
      node.addEventListener("click", () => {
        apply(selected === node.dataset.node ? null : node.dataset.node);
      });
      node.addEventListener("keydown", event => {
        if (event.key === "Enter" || event.key === " ") {
          event.preventDefault();
          apply(selected === node.dataset.node ? null : node.dataset.node);
        } else if (event.key === "Escape") {
          apply(null);
        }
      });
    }
  }
})();
