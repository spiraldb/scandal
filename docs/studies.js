// All tables are in the HTML. Filtering and workload navigation are enhancements.
(() => {
  const filters = document.querySelector("#integrations");
  if (filters) {
    const buttons = [...filters.querySelectorAll("button")];
    const sections = [...document.querySelectorAll(".result")];
    const jump = document.createElement("select");
    jump.setAttribute("aria-label", "Jump to workload");
    jump.className = "jump";
    jump.addEventListener("change", () => {
      if (jump.value) location.hash = jump.value;
      jump.selectedIndex = 0;
    });
    filters.after(jump);
    filters.hidden = false;
    const ranges = document.getElementById("ranges");
    ranges.parentElement.hidden = false;
    function showRanges() {
      document.getElementById("reference").classList.toggle("show-ranges", ranges.checked);
    }
    ranges.addEventListener("change", showRanges);
    showRanges();

    function filter() {
      const name = new URLSearchParams(location.search).get("integration");
      const active = buttons.find(b => b.dataset.filter === name) || buttons[0];
      const value = active.dataset.filter;
      for (const button of buttons) button.setAttribute("aria-pressed", button === active);
      for (const element of document.querySelectorAll("[data-match]")) {
        element.hidden = !!value && !element.dataset.match.split(" ").includes(value);
      }
      jump.replaceChildren(new Option("Jump to workload", ""));
      for (const section of sections) {
        const h = section.querySelector("h2");
        const link = document.querySelector(`.contents a[href="#${h.id}"]`);
        if (link) link.hidden = section.hidden;
        if (!section.hidden) jump.add(new Option(h.textContent, h.id));
      }
      document.querySelector("#guide").hidden = !document.querySelector(".result:not([hidden]) .pairs");
      window.dispatchEvent(new Event("scroll"));
    }

    filters.addEventListener("click", event => {
      const button = event.target.closest("button");
      if (!button || button.getAttribute("aria-pressed") === "true") return;
      const url = new URL(location.href);
      const name = button.dataset.filter;
      if (name) url.searchParams.set("integration", name);
      else url.searchParams.delete("integration");
      url.hash = "";
      history.pushState(null, "", url);
      filter();
    });
    window.addEventListener("popstate", filter);
    filter();
  }

  function reveal() {
    const hash = location.hash.slice(1);
    if (filters) {
      const legacy = {
        local: "sql", sql: "sql", taxi: "storage", storage: "storage",
        "storage-taxi": "storage", "storage-work": "storage", "primitives-iceberg": "iceberg"
      };
      if (Object.hasOwn(legacy, hash)) {
        location.replace("benchmark-" + legacy[hash] + ".html#" + (hash === "taxi" ? "storage-taxi" : hash));
        return;
      }
      if (/^(scaling|primitives|runtime|storage-|datasets)/.test(hash)) {
        location.replace("benchmark-archive.html#" + hash);
        return;
      }
    }
    const target = document.getElementById(hash);
    if (target?.matches("details")) target.open = true;
  }
  window.addEventListener("hashchange", reveal);
  reveal();
})();
